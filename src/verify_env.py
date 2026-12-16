"""
YMH421 Ortam Doğrulama Scripti.

Şunları tek seferde test eder:
1. SparkSession + Java 17 + Python 3.11 uyumu
2. OpenFlights airports.dat okuma (DataFrame)
3. PySpark RDD MapReduce (map + reduceByKey) -> Python worker doğrulaması
4. Parquet yazma/okuma -> Windows HADOOP_HOME / winutils kontrolü
5. Spark MLlib Pipeline (StringIndexer + OneHotEncoder + VectorAssembler + GBTClassifier)
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent.parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.sql import functions as F

from src.config import RAW_AIRPORTS_DAT, RAW_FLIGHTS_CSV
from src.spark_utils import create_spark_session, print_environment_info


def main() -> None:
    spark = create_spark_session(app_name="YMH421-Env-Verify", driver_memory="2g", shuffle_partitions=4)
    try:
        print_environment_info(spark)

        # 1. OpenFlights DataFrame okuma testi
        assert RAW_AIRPORTS_DAT.exists(), f"Eksik dosya: {RAW_AIRPORTS_DAT}"
        airports_df = spark.read.option("header", "false").option("nullValue", r"\N").csv(str(RAW_AIRPORTS_DAT))
        airport_cnt = airports_df.count()
        print(f"[OK] OpenFlights airports.dat okundu: {airport_cnt:,} satır")

        # 2. PySpark RDD MapReduce (Python worker) testi
        top_countries = (
            airports_df.rdd
            .map(lambda r: (r[3], 1))
            .reduceByKey(lambda a, b: a + b)
            .takeOrdered(3, key=lambda kv: -kv[1])
        )
        print(f"[OK] RDD MapReduce çalıştı — En çok havalimanlı 3 ülke: {top_countries}")

        # 3. Parquet yazma ve okuma testi
        tmp_dir = Path(tempfile.mkdtemp(prefix="ymh421_parquet_test_"))
        try:
            sample_df = spark.createDataFrame(
                [
                    ("AA", "JFK", 10.0, 1.0),
                    ("DL", "ATL", 14.0, 0.0),
                    ("UA", "ORD", 18.0, 1.0),
                    ("WN", "DEN", 8.0, 0.0),
                    ("AA", "LAX", 21.0, 1.0),
                    ("DL", "SEA", 7.0, 0.0),
                ],
                ["AIRLINE_CODE", "ORIGIN", "CRS_DEP_HOUR", "label"],
            )
            pq_path = tmp_dir / "test.parquet"
            sample_df.write.mode("overwrite").parquet(str(pq_path))
            read_back = spark.read.parquet(str(pq_path)).count()
            print(f"[OK] Parquet yazma/okuma çalıştı: {read_back} satır")

            # 4. Spark MLlib Pipeline testi
            pipe = Pipeline(stages=[
                StringIndexer(inputCol="AIRLINE_CODE", outputCol="AIRLINE_IDX", handleInvalid="keep"),
                StringIndexer(inputCol="ORIGIN", outputCol="ORIGIN_IDX", handleInvalid="keep"),
                OneHotEncoder(inputCols=["AIRLINE_IDX", "ORIGIN_IDX"], outputCols=["AIRLINE_OHE", "ORIGIN_OHE"]),
                VectorAssembler(inputCols=["AIRLINE_OHE", "ORIGIN_OHE", "CRS_DEP_HOUR"], outputCol="features"),
                GBTClassifier(featuresCol="features", labelCol="label", maxIter=5, maxDepth=2, seed=42),
            ])
            model = pipe.fit(sample_df)
            preds = model.transform(sample_df).select("prediction").collect()
            if len(preds) != read_back or any(r.prediction not in (0.0, 1.0) for r in preds):
                raise ValueError("GBT testinde eksik veya geçersiz tahmin var.")
            print(f"[OK] Spark MLlib Pipeline (GBTClassifier) çalıştı: {len(preds)} tahmin")
        finally:
            shutil.rmtree(tmp_dir, ignore_errors=True)

        # 5. Kaggle ham veri durumu
        if RAW_FLIGHTS_CSV.exists():
            size_mb = RAW_FLIGHTS_CSV.stat().st_size / (1024 ** 2)
            print(f"[OK] Kaggle uçuş verisi mevcut: {RAW_FLIGHTS_CSV} ({size_mb:.1f} MB)")
        else:
            print(f"[BEKLENİYOR] Kaggle uçuş verisi henüz indirilmedi: {RAW_FLIGHTS_CSV}")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
