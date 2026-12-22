"""Spark Structured Streaming işlemleri.

Fonksiyonların hepsi DataFrame alıp DataFrame döndürür. Aynı kod geçmiş veride (yığın) ve Kafka akışında
çalışır, bu sayede eğitimdeki özelliklerle canlı özellikler aynıdır.
"""

import os
import platform

import pyarrow.parquet as pq
import pyspark
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, IntegerType, LongType, StringType, StructField, StructType

from src.config import AIRPORTS_PARQUET, CRITICAL_DELAY_MIN
from src.spark_utils import create_spark_session
from src.streaming.engine import FEATURE_NAMES, FEATURES, ROLE_FEATURES, ROLES, SUMS
from src.streaming.events import KINDS
from src.streaming.paths import spark_environment
from src.streaming.power import full_speed
from src.streaming.settings import (
    BOOTSTRAP, FUTURE_TOLERANCE_MIN, HOME, JARS_DIR, JDK_DIR, PARTITIONS, SLOT_MIN, VERDICT_MIN, WATERMARK_MIN, packed,
)

EVENT_SCHEMA = StructType([
    StructField("EVENT_ID", StringType()), StructField("EVENT", StringType()), StructField("EVENT_TIME", LongType()),
    StructField("FLIGHT_ID", StringType()), StructField("FL_DATE", StringType()),
    StructField("AIRLINE_CODE", StringType()), StructField("ORIGIN", StringType()), StructField("DEST", StringType()),
    StructField("CRS_DEP_TIME", IntegerType()), StructField("CRS_ELAPSED_TIME", DoubleType()),
    StructField("DISTANCE", DoubleType()), StructField("DELAY", DoubleType()),
])
CORRUPT = "_corrupt_record"
PLAN_FIELDS = ["FLIGHT_ID", "FL_DATE", "AIRLINE_CODE", "ORIGIN", "DEST", "EVENT_TIME", "CRS_ELAPSED_TIME",
               "P_FROZEN", "LP_FROZEN"]


# --- Oturum ve kaynaklar ---
def spark_session(app_name, cores=None, memory="3g", extra=None):
    """Kafka bağlayıcısı ve Windows'ta akıcı kontrol noktası ayarlarıyla SparkSession."""
    if (JDK_DIR / "bin").exists():
        os.environ["JAVA_HOME"] = str(JDK_DIR)  # PySpark 3.5 daha yeni Java sürümleriyle çalışmaz
    os.environ.update(spark_environment(HOME, pyspark.__file__, os.environ.get("JAVA_HOME", "")))
    (HOME / "tmp").mkdir(parents=True, exist_ok=True)
    cores = cores or min(os.cpu_count() or 4, 8)
    settings = {
        # spark.jars dosyaları kopyalar ve Windows kapanışta kilitli kopyayı silemez. Sınıf yolu kopyalamaz.
        "spark.driver.extraClassPath": str(JARS_DIR / "*"),
        # Türkçe Windows'ta "i" harfi "İ" olur ve Kafka istemcisi sabitleri tanıyamaz.
        "spark.driver.extraJavaOptions": "-Duser.language=en -Duser.country=US",
        "spark.local.dir": str(HOME / "tmp"),
        "spark.scheduler.mode": "FAIR",
        "spark.sql.execution.arrow.pyspark.enabled": "true",
        "spark.sql.streaming.numRecentProgressUpdates": "2000",
        "spark.ui.showConsoleProgress": "false",
    }
    if platform.system() == "Windows":
        # Varsayılan sınıf her dosya için winutils süreci başlatır ve yığın başına yaklaşık 1 sn ekler.
        settings["spark.sql.streaming.checkpointFileManagerClass"] = (
            "org.apache.spark.sql.execution.streaming.FileSystemBasedCheckpointFileManager")
    spark = create_spark_session(app_name, driver_memory=memory, shuffle_partitions=PARTITIONS,
                                 master=f"local[{cores}]", extra_configs={**settings, **(extra or {})})
    spark.sparkContext.setLogLevel("ERROR")
    full_speed()
    return spark


def airport_table(spark):
    """Durağan taraf: havalimanı koordinatları."""
    return spark.read.parquet(str(packed(AIRPORTS_PARQUET))).select("IATA_CODE", "LATITUDE", "LONGITUDE")


def airport_places():
    """{"ATL": (enlem, boylam)}"""
    table = pq.read_table(packed(AIRPORTS_PARQUET), columns=["IATA_CODE", "LATITUDE", "LONGITUDE"]).to_pandas().dropna()
    return {r.IATA_CODE: (r.LATITUDE, r.LONGITUDE) for r in table.itertuples()}


def read_kafka(spark, topic, bootstrap=BOOTSTRAP, max_offsets=None):
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", topic)
        .option("startingOffsets", "earliest")
    )
    if max_offsets:
        reader = reader.option("maxOffsetsPerTrigger", max_offsets)
    return reader.load()


# --- Çözme, karantina ve tekilleştirme ---
def parse(raw):
    """JSON'u şemaya oturt ve kabul edilemeyen her mesaja bir gerekçe yaz."""
    schema = StructType([*EVENT_SCHEMA.fields, StructField(CORRUPT, StringType())])
    message = F.from_json(F.col("value").cast("string"), schema, {"columnNameOfCorruptRecord": CORRUPT})
    parsed = (
        raw.select(F.col("value").cast("string").alias("RAW"), F.col("timestamp").alias("PUBLISHED"), message.alias("m"))
        .select("RAW", "PUBLISHED", "m.*")
        .withColumn("EVENT_TS", F.timestamp_millis("EVENT_TIME"))
    )

    def missing(*names):
        return F.greatest(*[F.col(name).isNull() for name in names])

    flight = F.col("EVENT") != "SAAT"
    schedule = missing("FLIGHT_ID", "FL_DATE", "AIRLINE_CODE", "ORIGIN", "DEST", "CRS_DEP_TIME", "DISTANCE")
    clock = F.col("CRS_DEP_TIME")
    reason = (
        F.when(F.col(CORRUPT).isNotNull(), "okunamayan mesaj")
        .when(missing("EVENT_ID", "EVENT", "EVENT_TIME"), "eksik alan")
        .when(~F.col("EVENT").isin(*KINDS), "bilinmeyen olay")
        .when(flight & schedule, "eksik alan")
        .when(F.col("EVENT").isin("KALKTI", "INDI") & F.col("DELAY").isNull(), "eksik alan")
        .when(flight & ((F.col("DISTANCE") <= 0) | ~clock.between(0, 2400) | (clock % 100 > 59)), "geçersiz değer")
        # Bu kontrol su seviyesinden önce olmalı. İleri tarihli tek mesaj su seviyesini sıçratır
        # ve ardından gelen bütün gerçek olaylar "geç kaldı" diye atılır.
        .when(F.col("EVENT_TS") > F.col("PUBLISHED") + F.expr(f"INTERVAL {FUTURE_TOLERANCE_MIN} MINUTES"),
              "gelecek tarihli")
    )
    return parsed.withColumn("REASON", reason).drop(CORRUPT)


def valid(parsed):
    return parsed.filter(F.col("REASON").isNull()).drop("RAW", "PUBLISHED", "REASON")


def quarantined(parsed):
    return parsed.filter(F.col("REASON").isNotNull()).select("PUBLISHED", "REASON", "RAW")


def deduplicate(events, watermark_min=WATERMARK_MIN):
    """Su seviyesini tanımla ve aynı olayın kopyalarını at."""
    if not events.isStreaming:
        return events.dropDuplicates(["EVENT_ID"])
    return (
        events.withWatermark("EVENT_TS", f"{watermark_min} minutes")
        .dropDuplicatesWithinWatermark(["EVENT_ID"])
    )


def since(events, start_ms):
    """Başlangıçtan eski olayları ayıkla. Motor onları sıcak başlangıçta zaten saydı.

    Geç kalan mesajı normalde su seviyesi atar. İlk yığında su seviyesi henüz yoktur, bu süzgeç o boşluğu kapatır.
    """
    return events.filter(F.col("EVENT_TS") >= F.timestamp_millis(F.lit(start_ms)))


# --- Zenginleştirme: durağan tablo + donmuş model ---
def enrich(events, airports, frozen):
    """Aşama 1'in takvim alanlarını ve koordinatlarını ekle, Aşama 2 modeliyle puanla."""
    date, hour = F.to_date("FL_DATE"), F.floor(F.col("CRS_DEP_TIME") / 100) % 24
    month, weekday = F.month(date), F.dayofweek(date)

    def coordinates(column):
        return F.broadcast(airports.select(
            F.col("IATA_CODE").alias(column), F.col("LATITUDE").alias(f"{column}_LAT"),
            F.col("LONGITUDE").alias(f"{column}_LON")))

    featured = (
        events.fillna("?", subset=["AIRLINE_CODE", "ORIGIN", "DEST"])  # saat mesajlarında uçuş alanı yoktur
        .withColumn("MONTH", month)
        .withColumn("DAY_OF_WEEK", weekday)
        .withColumn("IS_WEEKEND", weekday.isin(1, 7).cast("int"))
        .withColumn("CRS_DEP_HOUR", hour.cast("int"))
        .withColumn("SEASON", F.when(month.isin(12, 1, 2), "Winter").when(month.isin(3, 4, 5), "Spring")
                    .when(month.isin(6, 7, 8), "Summer").otherwise("Fall"))
        .withColumn("DEP_TIME_BLOCK", F.when(hour < 6, "Night").when(hour < 12, "Morning")
                    .when(hour < 18, "Afternoon").otherwise("Evening"))
        .join(coordinates("ORIGIN"), "ORIGIN", "left")
        .join(coordinates("DEST"), "DEST", "left")
    )
    return frozen.score(featured)


# --- MapReduce ---
def contributions(enriched):
    """MAP: bir olayı, etkilediği varlıkların sayaçlarına katkı satırlarına aç."""
    kind, delay, p = F.col("EVENT"), F.col("DELAY"), F.col("P_FROZEN")
    is_plan, canceled, departed = kind == "PLAN", kind == "IPTAL", kind == "KALKTI"
    # Zamanında kalkan uçuş kalktığı an, geciken uçuş 15. dakikada kesinleşir. Her uçuş bir kez sayılır.
    departure_known = (kind == "ROTAR") | (departed & (delay < VERDICT_MIN))
    arrival_known = (kind == "VARIS_ROTARI") | ((kind == "INDI") & (delay < VERDICT_MIN))

    def on(condition, value):
        return F.when(condition, value).otherwise(0.0).cast("double")

    late_departure, late_arrival = on(kind == "ROTAR", 1.0), on(kind == "VARIS_ROTARI", 1.0)
    departures = {"y1": late_departure, "p1": on(departure_known, p),
                  "d": on(departed, F.greatest(delay, F.lit(0.0))), "k": on(departed, 1.0)}
    arrivals = {"y2": late_arrival, "p2": on(arrival_known, p)}
    inbound = {"y3": late_departure, "p3": on(departure_known, p)}
    traffic = {"c": on(canceled, 1.0), "m": on(departure_known | canceled, 1.0)}
    empty = F.lit(None).cast(enriched.select(F.struct(*PLAN_FIELDS).alias("x")).schema["x"].dataType)

    def entry(key, condition, values, plan=empty):
        columns = [values.get(name, F.lit(0.0)).alias(name) for name in SUMS]
        return F.when(condition, F.struct(key.alias("KEY"), *columns, plan.alias("PLAN")))

    origin, dest, airline, country = (
        F.concat(F.lit("H:"), "ORIGIN"), F.concat(F.lit("H:"), "DEST"), F.concat(F.lit("S:"), "AIRLINE_CODE"), F.lit("U"))
    leaving = departure_known | departed | canceled
    everywhere = {**departures, **arrivals, **traffic}
    entries = F.array(
        entry(origin, leaving, {**departures, **traffic}),
        entry(dest, departure_known | arrival_known | canceled, {**arrivals, **inbound, **traffic}),
        entry(airline, leaving | arrival_known, everywhere),
        entry(country, leaving | arrival_known, everywhere),
        entry(F.concat(F.lit("F:"), "FLIGHT_ID"), is_plan, {}, F.struct(*PLAN_FIELDS)),
        entry(F.lit("SAAT"), kind == "SAAT", {}),
    )
    return enriched.select("EVENT_TS", F.explode(F.filter(entries, lambda e: e.isNotNull())).alias("e")).select("EVENT_TS", "e.*")


def slot_sums(mapped):
    """REDUCE: 15 dakikalık dilim ve varlık başına topla. Toplama sırası ve bölümleme sonucu değiştirmez."""
    slot = F.window("EVENT_TS", f"{SLOT_MIN} minutes")
    return (
        mapped.groupBy(slot, "KEY")
        .agg(*[F.sum(name).alias(name) for name in SUMS], F.max("PLAN").alias("PLAN"))
        .select(F.col("window.start").cast("long").alias("SLOT"), "KEY", *SUMS, "PLAN")
    )


# --- Tahmin girdisi ---
def attach_features(spark, slots, states):
    """Dilimdeki uçuşlara, dilim başlamadan önceki salgın durumunu ekle.

    states: SLOT, KEY ve FEATURE_NAMES sütunlu pandas tablosu. Küçük olduğu için işçilere yayınlanır (broadcast join).
    pandas + Arrow yolu bilinçli: Python listesi vermek Windows'ta her seferinde yeni işçi süreçleri başlatır.
    """
    names = ", ".join(f"{name} double" for name in FEATURE_NAMES)
    states = F.broadcast(spark.createDataFrame(states, f"SLOT long, KEY string, {names}"))
    plans = slots.filter("PLAN IS NOT NULL").select("SLOT", "PLAN.*")
    for role, (prefix, column) in ROLES.items():
        key = F.concat(F.lit(prefix), F.col(column)) if column else F.lit(prefix)
        side = states.select("SLOT", F.col("KEY").alias(f"KEY_{role}"),
                             *[F.col(name).alias(f"{role}_{name}") for name in ROLE_FEATURES[role]])
        plans = plans.withColumn(f"KEY_{role}", key).join(side, ["SLOT", f"KEY_{role}"], "left").drop(f"KEY_{role}")
    return plans.fillna(0.0, subset=FEATURES)


# --- Yerleşik pencere ve akış-akış birleştirmesi ---
def sliding_delays(events):
    """Havalimanı başına son 60 dakikanın kalkış gecikmesi, 15 dakikada bir kayan pencereyle."""
    minutes = F.greatest(F.col("DELAY"), F.lit(0.0))
    return (
        events.filter("EVENT = 'KALKTI'")
        .groupBy(F.window("EVENT_TS", "60 minutes", f"{SLOT_MIN} minutes"), "ORIGIN")
        .agg(F.count("*").alias("DEPARTURES"), F.avg(minutes).alias("MEAN_DELAY"),
             F.sum((F.col("DELAY") > CRITICAL_DELAY_MIN).cast("int")).alias("CRITICAL"))
        # Saniye olarak verilir. collect(), zaman damgasını bilgisayarın yerel saatine çevirirdi.
        .select(F.col("window.end").cast("long").alias("WINDOW_END"), "ORIGIN", "DEPARTURES", "MEAN_DELAY", "CRITICAL")
    )


def outcomes(events):
    """Gerçek etiket: planlı varıştan 15 dakika sonra uçuşun rötarlı olup olmadığı kesinleşmiştir."""
    known = (F.col("EVENT") == "VARIS_ROTARI") | ((F.col("EVENT") == "INDI") & (F.col("DELAY") < VERDICT_MIN))
    return events.filter(known).select(
        F.col("FLIGHT_ID").alias("DONE_ID"), F.col("EVENT_TS").alias("KNOWN_AT"),
        (F.col("EVENT") == "VARIS_ROTARI").cast("int").alias("LABEL"))


def join_outcomes(predictions, results):
    """Akış-akış birleştirmesi: her tahmin, saatler sonra gelen sonucunu bekler."""
    condition = (
        (F.col("FLIGHT_ID") == F.col("DONE_ID"))
        & (F.col("KNOWN_AT") >= F.col("PLAN_TS"))
        & (F.col("KNOWN_AT") <= F.col("PLAN_TS") + F.expr("INTERVAL 36 HOURS"))
    )
    return predictions.join(results, condition, "inner").drop("DONE_ID")
