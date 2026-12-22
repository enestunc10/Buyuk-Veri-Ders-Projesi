"""Eğitim adımlarının seçimleri. Spark gerektirmez."""

import json
import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import pandas as pd

from src.streaming import studies, train


class PeriodModelTests(unittest.TestCase):
    """2021 ve 2022'nin donmuş modelleri, Aşama 2'nin 2022'de seçtiği ayarla eğitilir."""

    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        saved = self.root / "donmus_gt15_2021"
        saved.mkdir()
        (saved / "top_airports.json").write_text(json.dumps({"params": {"maxDepth": 6, "maxIter": 30}}), encoding="utf-8")

    def model_for(self, params):
        fresh = MagicMock(reference={"train_rows": 10})
        with (patch.object(train, "STREAM_MODELS_DIR", self.root), patch.object(train, "log"),
              patch.object(train.FrozenModel, "load", return_value="kayıtlı"),
              patch.object(train, "train_frozen", return_value=fresh) as fit):
            model = train.period_model(MagicMock(), 2021, params)
        return "kayıtlı" if model == "kayıtlı" else fit.call_args.args[1]

    def test_saved_model_with_the_selected_settings_is_reused(self):
        self.assertEqual(self.model_for({"maxDepth": 6, "maxIter": 30}), "kayıtlı")

    def test_other_settings_mean_a_new_training(self):
        self.assertEqual(self.model_for({"maxDepth": 4, "maxIter": 30}), {"maxDepth": 4, "maxIter": 30})


class YearTableTests(unittest.TestCase):
    def test_slots_of_the_latest_training_are_read(self):
        with tempfile.TemporaryDirectory() as folder, patch.object(studies, "WORK", Path(folder)):
            for name, value, age in (("2021_aaa", 1, 100), ("2021_zzz", 2, 200), ("2021_bbb", 3, 0)):
                place = Path(folder) / name
                place.mkdir()
                pd.DataFrame({"y": [value]}).to_parquet(place / "20210101.parquet")
                for path in (place / "20210101.parquet", place):
                    os.utime(path, (1_700_000_000 - age, 1_700_000_000 - age))
            self.assertEqual(studies.year_table(2021).y.tolist(), [3])


if __name__ == "__main__":
    unittest.main()
