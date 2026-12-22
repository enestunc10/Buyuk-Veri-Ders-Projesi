"""Tam veri üzerinde tek bir MLlib ağacıyla hedef ve akış sınırlarını denetle."""
import json
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F
from src.config import FLIGHTS_ML_PARQUET, OUTPUTS_DIR
from src.spark_utils import create_spark_session
from src.streaming.jobs import sliding_delays


def check(spark):
    parts = sorted(str(p) for p in FLIGHTS_ML_PARQUET.glob("part-*.parquet"))
    flights = spark.read.parquet(*parts)
    features = ["CRS_DEP_HOUR", "MONTH", "DAY_OF_WEEK", "DISTANCE"]
    data = VectorAssembler(inputCols=features, outputCol="features").transform(flights).select(
        "YEAR", "features", F.col("IS_DELAYED").cast("double").alias("label"), "ARR_DELAY")
    assert not data.filter("label IS NULL OR label <> CAST(ARR_DELAY > 15 AS INT)").take(1)
    train = data.filter("YEAR < 2023").cache()
    counts = {int(r.label): r["count"] for r in train.groupBy("label").count().collect()}
    train_weighted = train.withColumn("weight", F.when(F.col("label") == 1,
                                                       counts[0] / counts[1]).otherwise(1.0))
    tree = DecisionTreeClassifier(maxDepth=7, minInstancesPerNode=500, seed=42, weightCol="weight")
    model = tree.fit(train_weighted)
    train.unpersist()
    scored = model.transform(data.filter("YEAR = 2023")).select(
        "label", "prediction", vector_to_array("probability")[1].alias("score")).cache()
    auc = BinaryClassificationEvaluator(rawPredictionCol="score").evaluate(scored)
    cm = {(int(r.label), int(r.prediction)): r["count"]
          for r in scored.groupBy("label", "prediction").count().collect()}
    scored.unpersist()
    tp = cm.get((1, 1), 0)
    result = dict(train=sum(counts.values()), test=sum(cm.values()), rule="ARR_DELAY > 15",
                  roc_auc=auc, precision=tp / max(1, tp + cm.get((0, 1), 0)),
                  recall=tp / max(1, tp + cm.get((1, 0), 0)))
    print(result, flush=True)
    events = spark.sql("""SELECT 'KALKTI' EVENT, 'ATL' ORIGIN,
        timestamp '2023-01-11 12:01:00' EVENT_TS, explode(array(15,60,61)) DELAY""")
    windows = sliding_delays(events).collect()
    assert len(windows) == 4 and all(
        x.CRITICAL == 1 and x.DEPARTURES == 3 and abs(x.MEAN_DELAY - 136 / 3) < 1e-6
        for x in windows)
    folder = OUTPUTS_DIR / "demo"
    folder.mkdir(parents=True, exist_ok=True)
    (folder / "mllib.json").write_text(json.dumps(result, indent=2), encoding="utf8")


if __name__ == "__main__":
    session = create_spark_session("MLlib kontrol", master="local[3]", driver_memory="2g",
        shuffle_partitions=4, extra_configs={"spark.ui.enabled":"false","spark.ui.showConsoleProgress":"false"})
    try:
        check(session)
    finally:
        session.stop()
