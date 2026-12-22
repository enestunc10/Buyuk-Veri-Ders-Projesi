"""
Merkezi proje yapılandırması: dosya yolları, sütun sözleşmeleri ve deney sabitleri.
Tüm ekip üyeleri (Aşama 1-5) aynı yol ve sabitleri buradan kullanabilir.
"""

from pathlib import Path

# --- Proje Kök ve Klasör Yolları ---
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
MODELS_DIR = PROJECT_ROOT / "models"
OUTPUTS_DIR = PROJECT_ROOT / "outputs"
FIGURES_DIR = OUTPUTS_DIR / "figures"
METRICS_DIR = OUTPUTS_DIR / "metrics"
TOOLS_DIR = PROJECT_ROOT / "tools"

# --- Ham Veri Dosyaları ---
RAW_FLIGHTS_CSV = RAW_DIR / "flights_sample_3m.csv"
RAW_AIRLINES_DAT = RAW_DIR / "airlines.dat"
RAW_AIRPORTS_DAT = RAW_DIR / "airports.dat"

# --- Aşama 1 Çıktısı Ortak Parquet Dosyaları (Ekip Veri Sözleşmesi) ---
FLIGHTS_CLEAN_PARQUET = PROCESSED_DIR / "flights_clean.parquet"
FLIGHTS_ML_PARQUET = PROCESSED_DIR / "flights_ml.parquet"
AIRPORTS_PARQUET = PROCESSED_DIR / "airports.parquet"
AIRLINES_PARQUET = PROCESSED_DIR / "airlines.parquet"

# --- Aşama 2 Model Kayıt Yolları ---
BEST_MODEL_DIR = MODELS_DIR / "temporal" / "best_delay_model"
TOP_AIRPORTS_JSON = MODELS_DIR / "temporal" / "top_airports.json"

# --- Domain ve Akademik Deney Sabitleri ---
DELAY_THRESHOLD_MIN = 15.0   # Proje rötar sınırı, kesinlikle büyük (dk)
CRITICAL_DELAY_MIN = 60.0    # Aşama 3 streaming alarm eşiğiyle ortak kritik eşik (dk)

# Pandemi rejim sınırları (WHO pandemi ilanı: Mart 2020)
COVID_START_DATE = "2020-03-01"
COVID_END_DATE = "2021-12-31"

# Seçim tamamlandıktan sonra doğrulama yılı da son eğitime katılır.
FIRST_YEAR = 2019
VALIDATION_YEAR = 2022
TRAIN_MAX_YEAR = VALIDATION_YEAR
TEST_YEAR = 2023
TEST_END_DATE = "2023-08-31"
DEMO_FRACTION = 0.02
RANDOM_SEED = 42

# --- Sütun Grupları (BTS 2019-2023 flights_sample_3m.csv) ---
DELAY_CAUSE_COLUMNS = [
    "DELAY_DUE_CARRIER",
    "DELAY_DUE_WEATHER",
    "DELAY_DUE_NAS",
    "DELAY_DUE_SECURITY",
    "DELAY_DUE_LATE_AIRCRAFT",
]

# Aşama 2 MLlib: YALNIZCA uçuş öncesi bilinen özellikler (Data Leakage önlemi)
PRE_FLIGHT_CATEGORICAL_COLS = [
    "AIRLINE_CODE",
    "ORIGIN",
    "DEST",
    "DEP_TIME_BLOCK",
    "SEASON",
]

PRE_FLIGHT_NUMERIC_COLS = [
    "MONTH",
    "DAY_OF_WEEK",
    "IS_WEEKEND",
    "CRS_DEP_HOUR",
    "CRS_ELAPSED_TIME",
    "DISTANCE",
    "ORIGIN_LAT",
    "ORIGIN_LON",
    "DEST_LAT",
    "DEST_LON",
]

# Uçuş başladıktan sonra oluşan sütunlar — MLlib özelliklerinden BİLİNÇLİ olarak dışlanır
LEAKAGE_COLUMNS = [
    "DEP_TIME",
    "DEP_DELAY",
    "TAXI_OUT",
    "WHEELS_OFF",
    "WHEELS_ON",
    "TAXI_IN",
    "ARR_TIME",
    "ARR_DELAY",
    "ELAPSED_TIME",
    "AIR_TIME",
    "CANCELLED",
    "CANCELLATION_CODE",
    "DIVERTED",
    *DELAY_CAUSE_COLUMNS,
]

# OpenFlights airports.dat başlık şeması (ham dosyada header yoktur)
OPENFLIGHTS_AIRPORTS_COLUMNS = [
    "AIRPORT_ID",
    "AIRPORT_NAME",
    "CITY",
    "COUNTRY",
    "IATA_CODE",
    "ICAO_CODE",
    "LATITUDE",
    "LONGITUDE",
    "ALTITUDE_FT",
    "TIMEZONE_OFFSET",
    "DST",
    "TZ_DATABASE",
    "AIRPORT_TYPE",
    "SOURCE",
]
