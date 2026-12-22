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


class PairTests(unittest.TestCase):
    """Donmuş ve canlı model birlikte eğitilir. Eşi olmayan veya eski sınırla eğitilen model, paketteki çiftin önüne geçmez."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        root = Path(folder.name)
        self.full, self.small = ((place / "temporal", place / "streaming") for place in (root, root / "paket"))
        for name, value in (("BEST_MODEL_DIR", self.full[0] / "best_delay_model"), ("STREAM_MODELS_DIR", self.full[1]),
                            ("PACK", root / "paket")):
            patcher = patch.object(settings, name, value)
            patcher.start()
            self.addCleanup(patcher.stop)

    def put(self, folder, uid, rule="ARR_DELAY > 15"):
        folder.mkdir(parents=True)
        if folder.name == "temporal":
            (folder / "top_airports.json").write_text(json.dumps({"pipeline_uid": uid, "delay_rule": rule}), encoding="utf-8")
        else:
            (folder / "reference.json").write_text(json.dumps({"frozen_uid": uid}), encoding="utf-8")
            (folder / "usual.json").write_text("{}", encoding="utf-8")

    def test_matching_full_models_win(self):
        for folder in self.full:
            self.put(folder, "yeni")
        for folder in self.small:
            self.put(folder, "paket")
        self.assertEqual(settings.model_pair(), self.full)

    def test_stage_two_model_without_its_partner_leaves_the_place_to_the_pack(self):
        self.put(self.full[0], "ekip arkadaşının modeli")
        for folder in self.small:
            self.put(folder, "paket")
        self.assertEqual(settings.model_pair(), self.small)

    def test_models_of_different_trainings_are_never_mixed(self):
        self.put(self.full[0], "bugünkü eğitim")
        self.put(self.full[1], "geçen haftaki eğitim")
        for folder in self.small:
            self.put(folder, "paket")
        self.assertEqual(settings.model_pair(), self.small)

    def test_models_of_the_old_delay_rule_leave_the_place_to_the_pack(self):
        self.put(self.full[0], "eski", rule=None)
        self.put(self.full[1], "eski")
        self.assertEqual(settings.model_pair(), self.full)  # paket yoksa eski çift yine çalışır
        for folder in self.small:
            self.put(folder, "paket")
        self.assertEqual(settings.model_pair(), self.small)

    def test_folder_left_empty_by_an_interrupted_training_is_ignored(self):
        self.full[0].mkdir(parents=True)
        for folder in self.small:
            self.put(folder, "paket")
        self.assertEqual(settings.model_pair(), self.small)

    def test_missing_models_are_reported_by_their_full_path(self):
        self.assertEqual(settings.model_pair(), self.full)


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
