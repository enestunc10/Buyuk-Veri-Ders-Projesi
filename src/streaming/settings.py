"""Aşama 3'ün zaman, motor ve dosya ayarları."""

import json
import os
from pathlib import Path

from src.config import BEST_MODEL_DIR, DATA_DIR, DELAY_THRESHOLD_MIN, MODELS_DIR, PROCESSED_DIR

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
DELAY_RULE = f"ARR_DELAY > {DELAY_THRESHOLD_MIN:.0f}"  # Modelin yanındaki top_airports.json bunu taşır
PREDICTIONS_PARQUET = PROCESSED_DIR / "stream_predictions.parquet"
PULSE_PARQUET = PROCESSED_DIR / "stream_pulse.parquet"

# --- Sunum paketi: depoyla gelir, Drive'daki tam dosyalar yokken devreye girer ---
PACK = DATA_DIR / "sunum"


def packed(path):
    """Tam dosya varsa onu, yoksa paketteki küçük kopyasını ver."""
    small = PACK / path.name
    return small if small.exists() and not path.exists() else path


def model_pair():
    """Donmuş ve canlı model birlikte eğitilir, birlikte kullanılır. Döndürür: (temporal, streaming) klasörleri.

    Ekibin tam dosyaları önceliklidir. Biri eksikse, ikisi ayrı eğitimlerdense veya eski rötar sınırıyla eğitildilerse
    yerlerini sunum paketindeki çifte bırakırlar.
    """
    def fitness(pair):
        frozen, live, usual = pair[0] / "top_airports.json", pair[1] / "reference.json", pair[1] / "usual.json"
        if not (frozen.exists() and live.exists() and usual.exists()):
            return 0
        frozen, live = (json.loads(path.read_text(encoding="utf-8")) for path in (frozen, live))
        if frozen["pipeline_uid"] != live["frozen_uid"]:
            return 0
        return 2 if frozen.get("delay_rule") == DELAY_RULE else 1

    full, small = (BEST_MODEL_DIR.parent, STREAM_MODELS_DIR), (PACK / "temporal", PACK / "streaming")
    return max((full, small), key=fitness)  # eşitlikte tam dosyalar


# OpenFlights'ta saat dilimi eksik. Tarifedeki yerel varış saatlerinden çözüldü.
TIME_ZONE_FIXES = {"BIH": "America/Los_Angeles", "EAR": "America/Chicago", "XWA": "America/Chicago"}
