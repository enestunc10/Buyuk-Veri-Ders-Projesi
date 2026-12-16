"""Spark oturumu gerektirmeyen dönem, seçim ve veri sözleşmesi kontrolleri."""

import json
import tempfile
import unittest
from datetime import date, timedelta
from pathlib import Path
from types import SimpleNamespace

import nbformat
import pyarrow.compute as pc
import pyarrow.parquet as pq

from src.config import AIRPORTS_PARQUET, FLIGHTS_ML_PARQUET, PROJECT_ROOT, TEST_END_DATE
from src.experiment import (
    PERIODS, RunPaths, balanced_weights, classification_metrics, select_validation,
)
from src.run_notebooks import check_reports


class ExperimentTests(unittest.TestCase):
    def test_periods(self):
        train, val, refit, test = [PERIODS[k] for k in ("train", "validation", "refit", "test")]
        self.assertEqual(train[1] + timedelta(days=1), val[0])
        self.assertEqual(val[1] + timedelta(days=1), test[0])
        self.assertEqual(refit, (train[0], val[1]))
        self.assertEqual(test, (date(2023, 1, 1), date(2023, 8, 31)))

    def test_selection_rejects_test_and_invalid_scores(self):
        first = dict(period="validation", AUC_ROC=0.65441)
        second = dict(period="validation", AUC_ROC=0.65442)
        self.assertIs(select_validation([first, second]), second)
        self.assertIs(select_validation([first, first.copy()]), first)
        for bad in [dict(period="test", AUC_ROC=0.99), dict(period="validation", AUC_ROC=float("nan"))]:
            with self.assertRaises(ValueError):
                select_validation([first, bad])

    def test_weight_balance(self):
        weights = balanced_weights({0: 8, 1: 2})
        self.assertEqual(weights[0] * 8, weights[1] * 2)
        with self.assertRaises(ValueError):
            balanced_weights({0: 20})

    def test_metrics(self):
        result = classification_metrics(207232, 142522, 38780, 65879)
        for k, v in [("Accuracy", .6010), ("Precision_Delay", .3161),
                     ("Recall_Delay", .6295), ("F1_Delay", .4209)]:
            self.assertEqual(round(result[k], 4), v)
        self.assertEqual(classification_metrics(8, 0, 2, 0)["F1_Delay"], 0)

    def test_demo_isolation(self):
        demo, full = RunPaths(True), RunPaths(False)
        for key in ("processed", "models", "output"):
            self.assertTrue(getattr(demo, key).is_relative_to(PROJECT_ROOT / "outputs" / "demo"))
            self.assertFalse(getattr(full, key).is_relative_to(demo.output))

    def test_notebooks(self):
        for name in ("01_preprocessing_and_mapreduce.ipynb", "02_mllib_delay_prediction.ipynb"):
            book = nbformat.read(PROJECT_ROOT / "notebooks" / name, as_version=4)
            nbformat.validate(book)
            for cell in book.cells:
                if cell.cell_type == "code":
                    compile(cell.source, cell.id, "exec")

    def test_full_reports(self):
        run = RunPaths(False)
        if not (run.models / "best_delay_model").exists():
            self.skipTest("Tam model bulunamadı")
        check_reports(run)

    def test_demo_reports(self):
        run = RunPaths(True)
        if not (run.output / "metrics" / "stage2_metrics.json").exists():
            self.skipTest("Sunum deneyi henüz tamamlanmadı")
        check_reports(run)

    def test_refit_consistency(self):
        # Kontrol için yalnızca repodaki JSON'ları kullan. Eğitim veya gerçek model gerekmez.
        metrics = PROJECT_ROOT / "outputs" / "metrics"
        report = json.loads((metrics / "stage2_metrics.json").read_text(encoding="utf-8"))
        winner = report["selected_validation"]
        with tempfile.TemporaryDirectory() as folder:
            root = Path(folder)
            run = SimpleNamespace(output=root, models=root, demo=False)
            (root / "metrics").mkdir()
            for name in ("stage1_summary.json", "stage2_metrics.json"):
                (root / "metrics" / name).write_bytes((metrics / name).read_bytes())
            ref = dict(algorithm=winner["algorithm"], best_regime=winner["regime"],
                       protocol=report["protocol"], top_k_airports=50, top_origins=[], top_dests=[],
                       params=winner["params"], train_max_year=2022,
                       train_rows=report["refit_rows"], class_counts={"0": 1, "1": 1})
            (root / "top_airports.json").write_text(json.dumps(ref), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "Yeniden eğitim"):
                check_reports(run)
            report["test_metrics"]["Experiment"] = "başka model"
            (root / "metrics" / "stage2_metrics.json").write_text(json.dumps(report), encoding="utf-8")
            with self.assertRaisesRegex(ValueError, "nihai test"):
                check_reports(run)

    @unittest.skipUnless((AIRPORTS_PARQUET / "_SUCCESS").exists(), "Havalimanı tablosu bulunamadı")
    def test_airport_keys(self):
        codes = pq.read_table(AIRPORTS_PARQUET, columns=["IATA_CODE"])["IATA_CODE"]
        self.assertEqual(pc.count_distinct(codes).as_py(), len(codes))
        self.assertTrue(pc.all(pc.match_substring_regex(codes, "^[A-Z]{3}$")).as_py())

    @unittest.skipUnless((FLIGHTS_ML_PARQUET / "_SUCCESS").exists(), "Tam Parquet bulunamadı")
    def test_flight_data(self):
        data = pq.read_table(FLIGHTS_ML_PARQUET, columns=["FL_DATE", "IS_DELAYED", "ARR_DELAY"])
        dates = data["FL_DATE"]
        self.assertEqual(pc.max(dates).as_py().isoformat(), TEST_END_DATE)
        self.assertEqual(data["IS_DELAYED"].null_count + data["ARR_DELAY"].null_count, 0)
        self.assertTrue(pc.all(pc.equal(pc.greater_equal(data["ARR_DELAY"], 15),
                                        pc.equal(data["IS_DELAYED"], 1))).as_py())
        for role, n in [("train", 1791628), ("validation", 667761),
                        ("refit", 2459389), ("test", 454413)]:
            start, end = PERIODS[role]
            mask = pc.and_(pc.greater_equal(dates, start), pc.less_equal(dates, end))
            self.assertEqual(pc.sum(mask).as_py(), n)


if __name__ == "__main__":
    unittest.main()
