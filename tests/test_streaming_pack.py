"""Sunum paketi: ekibin tam dosyaları yoksa depodaki küçük kopya kullanılır, tam dosya varsa hiç karışmaz."""

import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from src.config import FLIGHTS_CLEAN_PARQUET
from src.streaming import events, pack, settings
from src.streaming.live import SCENARIOS

PACKED = (settings.PACK / "flights_clean.parquet").exists()


class ResolveTests(unittest.TestCase):
    def test_full_file_always_wins(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(settings, "PACK", Path(folder) / "paket"):
            full = Path(folder) / "tablo.parquet"
            small = settings.PACK / "tablo.parquet"
            self.assertEqual(settings.packed(full), full)          # ikisi de yoksa eksik olan tam dosya bildirilir
            small.parent.mkdir()
            small.touch()
            self.assertEqual(settings.packed(full), small)
            full.touch()
            self.assertEqual(settings.packed(full), full)


@unittest.skipUnless(PACKED, "Sunum paketi oluşturulmamış: python -m src.streaming.pack")
class PackTests(unittest.TestCase):
    def test_pack_holds_everything_the_demo_opens(self):
        for name in ("airports.parquet", "airlines.parquet", "temporal/top_airports.json", "temporal/best_delay_model/metadata",
                     "streaming/live_model/metadata", "streaming/reference.json", "streaming/usual.json"):
            self.assertTrue((settings.PACK / name).exists(), name)
        size = sum(p.stat().st_size for p in settings.PACK.rglob("*") if p.is_file())
        self.assertLess(size, 5_000_000, "paket Git için büyük")

    def test_every_scenario_is_covered(self):
        with patch.object(events, "FLIGHTS_CLEAN_PARQUET", Path("yok/flights_clean.parquet")):
            for name in pack.DEMOS:
                first, last = pack.days(SCENARIOS[name])
                flights = events.load_flights(first, last)
                self.assertEqual(pd.to_datetime(flights.FL_DATE).nunique(), (last - first).days + 1, name)

    def test_day_outside_the_pack_is_an_explained_error(self):
        with patch.object(events, "FLIGHTS_CLEAN_PARQUET", Path("yok/flights_clean.parquet")):
            with self.assertRaisesRegex(FileNotFoundError, "sunum paketinde yok(.|\n)*Drive"):
                events.load_flights("2023-06-01", "2023-06-02")

    @unittest.skipUnless((FLIGHTS_CLEAN_PARQUET / "_SUCCESS").exists(), "Tam Parquet bulunamadı")
    def test_packed_days_equal_the_full_table(self):
        first, last = pack.days(SCENARIOS["faa"])
        full = events.load_flights(first, last)
        with patch.object(events, "FLIGHTS_CLEAN_PARQUET", Path("yok/flights_clean.parquet")):
            small = events.load_flights(first, last)
        order = ["FL_DATE", "AIRLINE_CODE", "FL_NUMBER", "ORIGIN", "DEST", "CRS_DEP_TIME"]
        pd.testing.assert_frame_equal(full.sort_values(order, ignore_index=True), small.sort_values(order, ignore_index=True))

    @unittest.skipUnless((settings.STREAM_MODELS_DIR / "reference.json").exists(), "Eğitilmiş model bulunamadı")
    def test_packed_model_is_the_current_one(self):
        for name in ("reference.json", "usual.json"):
            full, small = (json.loads((folder / name).read_text(encoding="utf-8"))
                           for folder in (settings.STREAM_MODELS_DIR, settings.PACK / "streaming"))
            self.assertEqual(full, small, f"{name} değişmiş, paketi yenileyin: python -m src.streaming.pack")


if __name__ == "__main__":
    unittest.main()
