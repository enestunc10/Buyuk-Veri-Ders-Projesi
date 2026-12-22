"""Canlı tahmin modelini eğitir ve 2022 doğrulamasıyla seçer.

    python -m src.streaming.train

Her yılın donmuş skoru, o yılı hiç görmemiş bir modelden gelir:
    2021 ← 2019-2020      adayların eğitimi
    2022 ← 2019-2021      aday seçimi, ardından son eğitime katılır
    2023 ← 2019-2022      Aşama 2'nin kayıtlı modeli. Burada kullanılmaz, yalnız canlı akışta test edilir.
"""

import argparse
import json
import time

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier, LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from src.config import FLIGHTS_ML_PARQUET, METRICS_DIR, RANDOM_SEED
from src.streaming import history, jobs
from src.streaming.alarms import select_rules
from src.streaming.engine import FEATURES, Epidemic
from src.streaming.events import flight_ids, load_flights, require_data
from src.streaming.focus import usual_levels
from src.streaming.settings import CANCEL_BASE, HOME, STREAM_MODELS_DIR, VERDICT_MIN
from src.streaming.static_model import FrozenModel, train_frozen

WORK = HOME / "gecmis_gt15"
INPUTS = ["LP_FROZEN", *FEATURES]
CANDIDATES = [
    ("LR", dict(maxIter=60, regParam=0.0)),
    ("LR", dict(maxIter=60, regParam=0.001)),
    ("LR", dict(maxIter=60, regParam=0.01)),
    ("RF", dict(numTrees=40, maxDepth=9)),
    ("GBT", dict(maxDepth=5, maxIter=20)),
    ("GBT", dict(maxDepth=6, maxIter=30)),
]
ESTIMATORS = {"LR": LogisticRegression, "RF": RandomForestClassifier, "GBT": GBTClassifier}


def log(message, start=[time.time()]):
    print(f"[{time.time() - start[0]:6.0f} sn] {message}", flush=True)


def period_model(spark, year, params):
    """Verilen yılı görmeyen donmuş model. Aynı ayarla eğitilmişse diskten okunur."""
    folder = STREAM_MODELS_DIR / f"donmus_gt15_{year}"
    saved = folder / "top_airports.json"
    if saved.exists() and json.loads(saved.read_text(encoding="utf-8"))["params"] == params:
        return FrozenModel.load(folder)
    model = train_frozen(spark.read.parquet(str(FLIGHTS_ML_PARQUET)).filter(f"YEAR < {year}"), params)
    folder.mkdir(parents=True, exist_ok=True)
    model.save(folder)
    log(f"{year} için donmuş model eğitildi, {model.reference['train_rows']:,} uçuş")
    return model


def year_slots(spark, year, airports, frozen, months=12):
    """Yılın dilim toplamları, ay ay. Başına ısınma günleri eklenir."""
    folder = WORK / f"{year}_{frozen.reference['pipeline_uid'][-12:]}"
    folder.mkdir(parents=True, exist_ok=True)
    first = pd.Timestamp(year, 1, 1)
    edges = [first - pd.Timedelta(days=history.WARM_DAYS), *pd.date_range(first, periods=months + 1, freq="MS")]
    parts = []
    for start, end in zip(edges, edges[1:]):
        path = folder / f"{start:%Y%m%d}.parquet"
        if not path.exists():
            table = history.slot_table(spark, history.window_events(start, end), airports, frozen)
            pq.write_table(pa.Table.from_pandas(table, preserve_index=False), path)
        parts.append(pd.read_parquet(path))
    log(f"{year} dilim toplamları hazır")
    return pd.concat(parts, ignore_index=True)


def national_ratio(slots, late, planned, year):
    rows = slots[(slots.KEY == "U") & (slots.SLOT >= pd.Timestamp(year, 1, 1).value // 10**9)]
    return float(rows[late].sum() / rows[planned].sum())


def save_usual_levels(slots, departures):
    """Her havalimanı ve şirketin bir yıllık olağan aksama düzeyi. Odak taraması bununla karşılaştırır."""
    rows = slots[slots.FLIGHT_ID.isna() & (slots.KEY != "SAAT")].groupby("KEY")[["y1", "p1", "y3", "p3", "c", "m"]].sum()
    cases, expected = rows.y1 + rows.y3 + rows.c, departures * (rows.p1 + rows.p3) + CANCEL_BASE * rows.m
    levels = usual_levels({key: (cases[key], expected[key]) for key in rows.index})
    (STREAM_MODELS_DIR / "usual.json").write_text(json.dumps(levels, indent=0), encoding="utf-8")
    return levels


def labels(year):
    """Aşama 2 ile aynı değerlendirme kümesi: tamamlanmış ve varış gecikmesi bilinen uçuşlar."""
    flights = load_flights(f"{year}-01-01", f"{year}-12-31")
    done = (flights.CANCELLED == 0) & (flights.DIVERTED == 0) & flights.ARR_DELAY.notna() & (flights.CRS_ELAPSED_TIME > 0)
    flights = flights[done]
    return pd.DataFrame({"FLIGHT_ID": flight_ids(flights), "LABEL": (flights.ARR_DELAY >= VERDICT_MIN).astype("float64")})


def year_features(year, slots, calibration):
    pulses = []
    table = history.walk(Epidemic(calibration), slots, pulses)
    table = table.merge(labels(year), on="FLIGHT_ID", validate="one_to_one")
    pq.write_table(pa.Table.from_pandas(table.assign(YEAR=year), preserve_index=False), WORK / f"ozellik_{year}.parquet")
    pd.DataFrame(pulses).to_parquet(WORK / f"nabiz_{year}.parquet")
    log(f"{year} özellikleri hazır, {len(table):,} uçuş")


# --- Model seçimi ---
def pipeline(algorithm, params, inputs=INPUTS):
    extra = {} if algorithm == "LR" else {"seed": RANDOM_SEED}
    return Pipeline(stages=[
        VectorAssembler(inputCols=list(inputs), outputCol="features"),
        ESTIMATORS[algorithm](labelCol="LABEL", featuresCol="features", **params, **extra),
    ])


def measure(frame, probability):
    """ROC-AUC, PR-AUC ve log-kayıp. Skor bir olasılık olmalıdır."""
    scores = frame.select("LABEL", probability.alias("score")).cache()
    clipped = F.greatest(F.least("score", F.lit(1 - 1e-6)), F.lit(1e-6))
    loss = -(F.col("LABEL") * F.log(clipped) + (1 - F.col("LABEL")) * F.log(1 - clipped))
    result = {name: BinaryClassificationEvaluator(rawPredictionCol="score", labelCol="LABEL", metricName=metric).evaluate(scores)
              for name, metric in (("ROC_AUC", "areaUnderROC"), ("PR_AUC", "areaUnderPR"))}
    result["LOG_LOSS"] = scores.agg(F.avg(loss)).first()[0]
    scores.unpersist()
    return result


def live_probability():
    return vector_to_array("probability")[1]


def alert_thresholds(frame, frozen, model):
    """Donmuş modelin 0,50 kararıyla aynı sayıda alarm veren canlı eşik (2022'de belirlenir)."""
    share = frame.agg(F.avg((F.col("P_FROZEN") > frozen.alert_threshold).cast("double"))).first()[0]
    scored = model.transform(frame).select(live_probability().alias("p"))
    return dict(alert_share=share, live_threshold=scored.approxQuantile("p", [1 - share], 0.0005)[0])


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--memory", default="4g", help="Spark sürücü belleği")
    args = parser.parse_args()
    require_data()
    from src.config import TOP_AIRPORTS_JSON
    if not TOP_AIRPORTS_JSON.exists() or json.loads(
            TOP_AIRPORTS_JSON.read_text(encoding="utf-8")).get("delay_rule") != "ARR_DELAY > 15":
        raise SystemExit("Yeni eşikle Aşama 2 eğitimini tamamlayın: python -m src.run_notebooks --full")
    METRICS_DIR.mkdir(parents=True, exist_ok=True)
    WORK.mkdir(parents=True, exist_ok=True)
    STREAM_MODELS_DIR.mkdir(parents=True, exist_ok=True)
    spark = jobs.spark_session("YMH421-Stage3-Train", memory=args.memory)
    airports = jobs.airport_table(spark)

    stage2 = FrozenModel.stage2()
    if stage2.reference["algorithm"] != "GBT":
        raise SystemExit(f"Aşama 2 {stage2.reference['algorithm']} seçmiş. Önceki dönem modelleri yalnız GBT için eğitilebiliyor "
                         "(static_model.train_frozen).")
    frozen = {year: period_model(spark, year, stage2.reference["params"]) for year in (2021, 2022)}
    slots = {year: year_slots(spark, year, airports, frozen[year]) for year in (2021, 2022)}
    # Normalin tanımı: 2021'de gözlenen / beklenen oranı 1 olacak şekilde ölçekle.
    calibration = (national_ratio(slots[2021], "y1", "p1", 2021), national_ratio(slots[2021], "y2", "p2", 2021))
    save_usual_levels(slots[2022], calibration[0])
    for year in (2021, 2022):
        year_features(year, slots[year], calibration)

    data = {year: spark.read.parquet(str(WORK / f"ozellik_{year}.parquet")).cache() for year in (2021, 2022)}
    baseline = measure(data[2022], F.col("P_FROZEN"))
    log(f"Donmuş model 2022: {baseline}")
    search = []
    for algorithm, params in CANDIDATES:
        began = time.time()
        scored = pipeline(algorithm, params).fit(data[2021]).transform(data[2022])
        scores = measure(scored, live_probability())
        search.append(dict(algorithm=algorithm, params=params, **scores, seconds=round(time.time() - began, 1)))
        log(f"{algorithm} {params}: {search[-1]['ROC_AUC']:.4f}")
    winner = max(search, key=lambda row: row["ROC_AUC"])

    # Hangi bilgi ne kadar katıyor? Kazanan LR ailesiyle, yalnız 2022'de.
    groups = {
        "Yalnız 1 saatlik havalimanı penceresi": ["K_kalkis_1s"],
        "Havalimanları": [f for f in FEATURES if f[0] in "KV"],
        "Şirket": [f for f in FEATURES if f[0] == "S"],
        "Ülke": [f for f in FEATURES if f[0] == "U"],
        "Hepsi": FEATURES,
    }
    ablation = []
    for name, columns in groups.items():
        scored = pipeline("LR", CANDIDATES[1][1], ["LP_FROZEN", *columns]).fit(data[2021]).transform(data[2022])
        ablation.append(dict(name=name, features=len(columns), **measure(scored, live_probability())))
        log(f"{name}: {ablation[-1]['ROC_AUC']:.4f}")

    selection = pipeline(winner["algorithm"], winner["params"]).fit(data[2021])
    thresholds = alert_thresholds(data[2022], frozen[2022], selection)
    final = pipeline(winner["algorithm"], winner["params"]).fit(data[2021].unionByName(data[2022]))
    final.write().overwrite().save(str(STREAM_MODELS_DIR / "live_model"))
    rows = {str(year): data[year].count() for year in data}
    national = pd.read_parquet(WORK / "nabiz_2022.parquet")
    alarms = select_rules(national[national.SLOT >= pd.Timestamp(2022, 1, 1).value // 10**9])
    reference = dict(pipeline_uid=final.uid, algorithm=winner["algorithm"], params=winner["params"], inputs=INPUTS,
                     calibration=calibration, frozen_uid=stage2.model.uid, alarms=alarms, **thresholds)
    if winner["algorithm"] == "LR":
        classifier = final.stages[-1]
        reference["coefficients"] = dict(zip(INPUTS, classifier.coefficients.toArray().tolist()))
        reference["intercept"] = classifier.intercept
    (STREAM_MODELS_DIR / "reference.json").write_text(json.dumps(reference, indent=2, ensure_ascii=False), encoding="utf-8")
    report = dict(rows=rows, calibration=calibration, frozen_2022=baseline, search=search, winner=winner,
                  ablation=ablation, reference=reference)
    (METRICS_DIR / "stage3_training.json").write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    log(f"Seçilen: {winner['algorithm']} {winner['params']} · {STREAM_MODELS_DIR}")
    spark.stop()


if __name__ == "__main__":
    main()
