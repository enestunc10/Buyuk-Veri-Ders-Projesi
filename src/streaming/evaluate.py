"""2023 akışının değerlendirilmesi. Yalnız akışın yazdığı tahmin ve nabız dosyaları okunur.

    python -m src.streaming.evaluate <koşu adı>
"""

import argparse
import json

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from src.config import METRICS_DIR
from src.streaming import jobs
from src.streaming.alarms import alarm_lead, classic_episodes, daily_fever, engine_episodes
from src.streaming.live import read_predictions, read_pulse
from src.streaming.settings import HOME, PREDICTIONS_PARQUET, PULSE_PARQUET, STREAM_MODELS_DIR
from src.streaming.static_model import FrozenModel
from src.streaming.train import labels, measure

# Yalnız tarihi ve nedeni kaynakta açıkça yazan günler. Motor bu listeyi kullanmaz.
DOCUMENTED = [
    dict(day="2023-01-11", cause="FAA NOTAM arızası", source="https://www.axios.com/2023/01/12/airline-delays-faa"),
    dict(day="2023-01-02", cause="Florida hava trafik bilgisayarı arızası",
         source="https://www.axios.com/2023/01/12/airline-delays-faa"),
    dict(day="2023-04-01", cause="Fırtına ve hortum dalgası",
         source="https://en.wikipedia.org/wiki/Tornado_outbreak_of_March_31_–_April_1,_2023"),
]

# Resmî saati kaynakta yazan iki olay. Biri ülke, diğeri şirket düzeyinde.
CASES = [
    dict(name="FAA NOTAM arızası", key="U", official="2023-01-11 12:30", event="Ülke çapında durdurma emri",
         source="https://en.wikipedia.org/wiki/2023_FAA_system_outage"),
    dict(name="Southwest güvenlik duvarı arızası", key="S:WN", official="2023-04-18 14:36", event="FAA'nın durdurma duyurusu",
         source="https://www.cbsnews.com/losangeles/news/faa-southwest-airlines-flights-grounded/"),
]


# --- Belirsizlik ---
def weighted_auc(label, score, weight=None):
    """ROC-AUC. Tam sayı ağırlık, gözlemi o kadar kez tekrarlamakla aynıdır."""
    order = np.argsort(score, kind="stable")
    y, s = np.asarray(label)[order], np.asarray(score)[order]
    w = np.ones(len(y)) if weight is None else np.asarray(weight, float)[order]
    group = np.cumsum(np.r_[True, s[1:] != s[:-1]]) - 1
    positive, negative = np.bincount(group, w * (y == 1)), np.bincount(group, w * (y == 0))
    below = np.cumsum(negative) - negative
    return float((positive * (below + negative / 2)).sum() / (positive.sum() * negative.sum()))


def day_bootstrap(label, better, baseline, day, repeats=300, seed=42):
    """AUC farkının %95 aralığı. Aynı günün uçuşları bağımlı olduğundan uçuşlar değil günler yeniden örneklenir."""
    rng = np.random.default_rng(seed)
    codes, days = pd.factorize(day)
    gaps = []
    for _ in range(repeats):
        weight = np.bincount(rng.integers(0, len(days), len(days)), minlength=len(days))[codes]
        gaps.append(weighted_auc(label, better, weight) - weighted_auc(label, baseline, weight))
    return tuple(float(x) for x in np.percentile(gaps, [2.5, 97.5]))


# --- Tahmin ölçümleri ---
def _decision(frame, column, threshold):
    alert = F.col(column) > threshold
    late = F.col("LABEL") == 1
    row = frame.agg(F.sum((alert & late).cast("long")).alias("TP"), F.sum((alert & ~late).cast("long")).alias("FP"),
                    F.sum((~alert & late).cast("long")).alias("FN"), F.sum((~alert & ~late).cast("long")).alias("TN")).first()
    counts = {k: int(row[k]) for k in ("TN", "FP", "FN", "TP")}
    alerts, late = counts["TP"] + counts["FP"], counts["TP"] + counts["FN"]
    return dict(threshold=threshold, alerts=alerts, precision=counts["TP"] / alerts, recall=counts["TP"] / late, **counts)


def evaluate_predictions(spark, run_id, year=2023):
    predictions = read_predictions(run_id)
    if not predictions.FLIGHT_ID.is_unique:
        raise ValueError("Aynı uçuş iki kez puanlanmış.")
    truth = labels(year)
    table = truth.merge(predictions, on="FLIGHT_ID", how="left", validate="one_to_one")
    if table.P_LIVE.isna().any():
        raise ValueError(f"{int(table.P_LIVE.isna().sum())} uçuşun tahmini eksik.")
    path = HOME / "tmp" / f"sonuc-{run_id}.parquet"
    pq.write_table(pa.Table.from_pandas(table, preserve_index=False), path)
    frame = spark.read.parquet(str(path)).cache()

    frozen = FrozenModel.stage2()
    reference = json.loads((STREAM_MODELS_DIR / "reference.json").read_text(encoding="utf-8"))
    result = dict(
        rows=len(table), delay_rate=float(table.LABEL.mean()),
        frozen=measure(frame, F.col("P_FROZEN")), live=measure(frame, F.col("P_LIVE")),
        auc_gain_95=day_bootstrap(*(table[name].to_numpy() for name in ("LABEL", "P_LIVE", "P_FROZEN", "FL_DATE"))),
    )
    decisions = {"frozen": _decision(frame, "P_FROZEN", frozen.alert_threshold),
                 "live": _decision(frame, "P_LIVE", reference["live_threshold"])}
    # Aynı sayıda alarm: canlı modelin en riskli gördüğü N uçuş, N donmuş modelin alarm sayısı.
    ranked = np.sort(table.P_LIVE.to_numpy())[::-1]
    decisions["live_same_alerts"] = _decision(frame, "P_LIVE", float(ranked[decisions["frozen"]["alerts"]]))
    result["decisions"] = decisions

    tenth = len(table) // 10
    result["top_decile"] = {name: float(table.nlargest(tenth, column).LABEL.mean())
                            for name, column in (("frozen", "P_FROZEN"), ("live", "P_LIVE"))}
    result["calibration"] = {}
    for name, column in (("frozen", "P_FROZEN"), ("live", "P_LIVE")):
        groups = pd.qcut(table[column], 10, labels=False, duplicates="drop")
        result["calibration"][name] = [[float(g[column].mean()), float(g.LABEL.mean())] for _, g in table.groupby(groups)]
    months = pd.to_datetime(table.FL_DATE).dt.month
    result["monthly"] = [
        dict(month=int(m), rows=len(g), delay_rate=float(g.LABEL.mean()),
             frozen=weighted_auc(g.LABEL, g.P_FROZEN), live=weighted_auc(g.LABEL, g.P_LIVE)) for m, g in table.groupby(months)]
    return result, predictions


def _airline_alarms(pulse):
    airlines = pulse[pulse.KEY.str.startswith("S:") & (pulse.alarm_since > 0)]
    return len(airlines[["KEY", "alarm_since"]].drop_duplicates())


def evaluate_alarms(pulse):
    rules = json.loads((STREAM_MODELS_DIR / "reference.json").read_text(encoding="utf-8"))["alarms"]
    country = pulse[pulse.KEY == "U"]
    days = daily_fever(pulse).query("day >= '2023-01-01' and day <= '2023-08-31'")
    return dict(
        rules=rules, engine=engine_episodes(country, *rules["engine"]), classic=classic_episodes(country, *rules["classic"]),
        worst_days=[dict(day=f"{r.day:%Y-%m-%d}", fever=float(r.fever), late=int(r.late), expected=float(r.expected))
                    for r in days.nlargest(12, "fever").itertuples()],
        median_day=float(days.fever.median()),
        cases=[alarm_lead(pulse, case) for case in CASES],
        airline_alarms=_airline_alarms(pulse),
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_id")
    parser.add_argument("--report", help="koşunun JSON raporu (performans bölümü için)")
    args = parser.parse_args()
    spark = jobs.spark_session("YMH421-Stage3-Evaluate")
    result, predictions = evaluate_predictions(spark, args.run_id)
    pulse = read_pulse(args.run_id)
    report = dict(run=args.run_id, test=result, alarms=evaluate_alarms(pulse), documented=DOCUMENTED)
    if args.report:
        report["stream"] = json.loads(open(args.report, encoding="utf-8").read())
    (METRICS_DIR / "stage3_metrics.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    # Aşama 4 ve 5'in kullanabileceği ortak tablolar
    for table, path in ((predictions, PREDICTIONS_PARQUET), (pulse, PULSE_PARQUET)):
        path.mkdir(parents=True, exist_ok=True)
        pq.write_table(pa.Table.from_pandas(table, preserve_index=False), path / "part-00000.parquet")
        (path / "_SUCCESS").touch()
    print(json.dumps({k: result[k] for k in ("rows", "frozen", "live", "auc_gain_95", "top_decile")}, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
