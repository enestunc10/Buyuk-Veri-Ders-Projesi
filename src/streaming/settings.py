"""Aşama 3'ün zaman, motor ve dosya ayarları."""

import os
from pathlib import Path

from src.config import DATA_DIR, DELAY_THRESHOLD_MIN, MODELS_DIR, PROCESSED_DIR

# --- Olay zamanı ---
SLOT_MIN = 15                             # Dilim uzunluğu (tumbling window)
HORIZON_MIN = 60                          # Tahmin, planlı kalkıştan bu kadar önceki bilgiyle yapılır
VERDICT_MIN = int(DELAY_THRESHOLD_MIN) + 1  # BTS tam dakika verisinde >15 için ilk dakika
WATERMARK_MIN = 10                        # Geç kalan mesajlar için bekleme süresi
FUTURE_TOLERANCE_MIN = 1                  # Yayın anından bu kadar ileri tarihli mesaj kabul edilir

# --- Salgın motoru ---
TAUS_H = (1, 12)                          # Unutma süreleri: son saat ve son yarım gün
CANCEL_TAU_H = 12
PRIOR_AIRPORT, PRIOR_WIDE = 1.0, 3.0      # Az veride ateşi 1'e çeken önsel ağırlık
PRIOR_CANCEL = 2.0
GENERATION_H = (1.5, 1.5)                 # Kuşak aralığı: gama dağılımının ortalaması ve standart sapması
GENERATION_LAGS = 32                      # 8 saat
R_WINDOW = 8                              # 2 saat
R_PRIOR = 4.0

# --- Odak taraması ---
CANCEL_BASE = 0.02                        # Olağan iptal oranı (2021'de 0,017, 2022'de 0,027)
FOCUS_WINDOWS_H = (1, 2, 3)               # Taranan zaman pencereleri
FOCUS_RADIUS_KM, FOCUS_AIRPORTS = 500, 25 # Bir bölgenin en geniş hâli
FOCUS_SIZE_PENALTY = 2.0                  # Bölge büyüdükçe puandan düşülen: 2·ln(havalimanı sayısı)
FOCUS_SUSPECT = 6.5                       # Rötarlar rastgele dağılsaydı bu puan yaklaşık 100 taramada bir aşılırdı
FOCUS_SIGNIFICANT = 10.0                  # Bu puan ise yaklaşık 1000 taramada bir
USUAL_WEIGHT = 15.0                       # Az uçuşlu varlığın olağan düzeyini ülkeninkine çeker

# --- Akış ---
DEFAULT_SPEED = 240                       # 1 gerçek saniye = 4 dakika
PARTITIONS = 4
# "localhost" yazmak Windows'ta önce IPv6'yı dener ve her bağlantıyı 2 sn geciktirir.
BOOTSTRAP = os.environ.get("YMH421_KAFKA", "127.0.0.1:9092")

# --- OneDrive dışında kalan çalışma dosyaları ---
HOME = Path(os.environ.get("YMH421_HOME") or Path.home() / "ymh421")
JDK_DIR = HOME / "jdk-17"
JARS_DIR = HOME / "jars"
KAFKA_DIR = HOME / "kafka"
RUNS_DIR = HOME / "kosular"

# --- Model ve ekiple paylaşılan tablolar ---
STREAM_MODELS_DIR = MODELS_DIR / "streaming"
PREDICTIONS_PARQUET = PROCESSED_DIR / "stream_predictions.parquet"
PULSE_PARQUET = PROCESSED_DIR / "stream_pulse.parquet"

# --- Sunum paketi: depoyla gelir, Drive'daki tam dosyalar yokken devreye girer ---
PACK = DATA_DIR / "sunum"


def packed(path):
    """Tam dosya varsa onu, yoksa paketteki küçük kopyasını ver."""
    small = PACK / path.name
    return small if small.exists() and not path.exists() else path


# OpenFlights'ta saat dilimi eksik. Tarifedeki yerel varış saatlerinden çözüldü.
TIME_ZONE_FIXES = {"BIH": "America/Los_Angeles", "EAR": "America/Chicago", "XWA": "America/Chicago"}
