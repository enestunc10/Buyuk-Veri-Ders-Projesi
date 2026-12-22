"""Tasarım kararlarını destekleyen iki ek ölçüm. Yalnız 2021 ve 2022 kullanılır.

    python -m src.streaming.studies

Eğitimin bıraktığı dilim toplamlarını okur, sonuçları stage3_training.json dosyasına ekler.
"""

import json
from concurrent.futures import ProcessPoolExecutor

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from src.config import METRICS_DIR
from src.streaming import history, jobs
from src.streaming.engine import FEATURES, SLOT_SECONDS, Epidemic, generation_weights
from src.streaming.settings import GENERATION_H, GENERATION_LAGS, HORIZON_MIN, STREAM_MODELS_DIR
from src.streaming.train import WORK, labels, live_probability, measure, pipeline

HORIZONS = (0, 60, 120, 240)
REPORT = METRICS_DIR / "stage3_training.json"


def year_table(year):
    """Yılın dilim toplamları. Birden çok eğitim yapıldıysa sonuncusu."""
    folder = max(WORK.glob(f"{year}_*"), key=lambda path: path.stat().st_mtime)
    return pd.concat([pd.read_parquet(path) for path in sorted(folder.glob("*.parquet"))], ignore_index=True)


def generation_study(slots, calibration):
    """Bir sonraki dilimin rötar sayısını en iyi açıklayan kuşak aralığı (Poisson olabilirliği)."""
    country = slots[slots.KEY == "U"].set_index("SLOT")[["y1", "p1"]]
    country = country.reindex(range(int(country.index.min()), int(country.index.max()) + 1, SLOT_SECONDS), fill_value=0.0)
    y, p = country.y1.to_numpy(), country.p1.to_numpy() * calibration[0]
    risk = (y + 1) / (p + 1)
    past = np.stack([np.r_[np.ones(lag), risk[:-lag]] for lag in range(1, GENERATION_LAGS + 1)])
    busy = p > 0.5

    def likelihood(expected):
        return float((y[busy] * np.log(expected[busy]) - expected[busy]).mean())

    scores = [dict(mean_h=float(mean), sd_h=float(sd), gain=likelihood(p * (generation_weights(mean, sd) @ past)) - likelihood(p))
              for mean in np.arange(0.5, 4.01, 0.25) for sd in np.arange(0.5, 3.01, 0.25)]
    used = next(row["gain"] for row in scores if (row["mean_h"], row["sd_h"]) == GENERATION_H)
    return dict(max(scores, key=lambda row: row["gain"]), used_gain=used)


def shifted_features(year, minutes, calibration):
    """PLAN olaylarını başka bir tahmin anına kaydırıp özellikleri yeniden üret. Dilim toplamları değişmez."""
    slots = year_table(year)
    plan = slots.FLIGHT_ID.notna()
    last = slots.SLOT[~plan].max()
    seconds = slots.EVENT_TIME[plan] // 1000 + (HORIZON_MIN - minutes) * 60
    slots.loc[plan, "SLOT"] = (seconds // SLOT_SECONDS * SLOT_SECONDS).astype("int64")
    slots = slots[slots.SLOT.between(slots.SLOT[~plan].min(), last)].sort_values(["SLOT", "KEY"], ignore_index=True)
    table = history.walk(Epidemic(calibration), slots).merge(labels(year), on="FLIGHT_ID", validate="one_to_one")
    path = WORK / f"ufuk_{minutes}_{year}.parquet"
    pq.write_table(pa.Table.from_pandas(table[["LABEL", "LP_FROZEN", *FEATURES]], preserve_index=False), path)
    return str(path)


def main():
    report = json.loads(REPORT.read_text(encoding="utf-8"))
    calibration = json.loads((STREAM_MODELS_DIR / "reference.json").read_text(encoding="utf-8"))["calibration"]
    report["generation"] = generation_study(year_table(2021), calibration)
    print("Kuşak aralığı:", report["generation"], flush=True)

    work = [(year, minutes) for minutes in HORIZONS for year in (2021, 2022)]
    with ProcessPoolExecutor(max_workers=3) as pool:
        paths = dict(zip(work, pool.map(shifted_features, *zip(*work), [calibration] * len(work))))
    spark = jobs.spark_session("YMH421-Stage3-Studies")
    winner, results = report["winner"], []
    for minutes in HORIZONS:
        model = pipeline(winner["algorithm"], winner["params"]).fit(spark.read.parquet(paths[2021, minutes]))
        scored = model.transform(spark.read.parquet(paths[2022, minutes]))
        results.append(dict(minutes=minutes, **measure(scored, live_probability())))
        print(results[-1], flush=True)
    report["horizon"] = results
    REPORT.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    spark.stop()


if __name__ == "__main__":
    main()
