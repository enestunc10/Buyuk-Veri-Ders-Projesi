"""Sunum paketi: canlı gösterimin gereksindiği her şeyin küçük bir kopyası. Git'e girer, Drive gerektirmez.

    python -m src.streaming.pack      paketi ekibin tam dosyalarından yeniler

Üç senaryonun günleri, havalimanı ve şirket tabloları, iki model. Ekibin tam dosyaları varsa her zaman onlar kullanılır.
"""

import shutil

import pandas as pd
import pyarrow.parquet as pq

from src.config import AIRLINES_PARQUET, AIRPORTS_PARQUET, BEST_MODEL_DIR, FLIGHTS_CLEAN_PARQUET, TOP_AIRPORTS_JSON
from src.streaming.events import FLIGHT_COLUMNS
from src.streaming.history import WARM_DAYS
from src.streaming.live import SCENARIOS
from src.streaming.settings import PACK, STREAM_MODELS_DIR

DEMOS = ("faa", "southwest", "sakin")


def days(scenario):
    """Senaryonun okuduğu ilk ve son gün: ısınma, iki günlük UTC payı ve son günün devamı."""
    first = pd.Timestamp(scenario.start) - pd.Timedelta(days=WARM_DAYS + 2)
    return first.date(), (pd.Timestamp(scenario.end) + pd.Timedelta(days=1)).date()


def build():
    if PACK.exists():
        shutil.rmtree(PACK)
    PACK.mkdir(parents=True)
    filters = [[("FL_DATE", ">=", first), ("FL_DATE", "<=", last)] for first, last in (days(SCENARIOS[name]) for name in DEMOS)]
    flights = pq.read_table(FLIGHTS_CLEAN_PARQUET, columns=FLIGHT_COLUMNS, filters=filters)
    pq.write_table(flights, PACK / "flights_clean.parquet", compression="zstd", compression_level=15)
    for source in (AIRPORTS_PARQUET, AIRLINES_PARQUET):
        pq.write_table(pq.read_table(source), PACK / source.name, compression="zstd", compression_level=15)
    shutil.copytree(BEST_MODEL_DIR, PACK / "temporal" / BEST_MODEL_DIR.name)
    shutil.copy(TOP_AIRPORTS_JSON, PACK / "temporal")
    shutil.copytree(STREAM_MODELS_DIR / "live_model", PACK / "streaming" / "live_model")
    for name in ("reference.json", "usual.json"):
        shutil.copy(STREAM_MODELS_DIR / name, PACK / "streaming")
    size = sum(path.stat().st_size for path in PACK.rglob("*") if path.is_file())
    print(f"{PACK}: {flights.num_rows:,} uçuş, {size / 2 ** 20:.1f} MB")


if __name__ == "__main__":
    build()
