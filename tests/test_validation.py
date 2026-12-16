"""Model seçimi, etiket eşiği ve karar eşiği için regresyon testleri."""
import copy
import json
import unittest

from src.config import OUTPUTS_DIR
from src.validation import best_threshold, check_diagnostics, choose_families, search_grid, threshold_curve


class ValidationTests(unittest.TestCase):
    def candidates(self, demo):
        return [
            dict(algorithm=alg, params=p, seed=42, regime="A", coordinates=True,
                 weighted=True, top_k=50, period="validation", AUC_ROC=.60 + index / 100)
            for alg, grid in search_grid(demo).items() for index, p in enumerate(grid)
        ]

    def test_grid_and_selection(self):
        for demo, size in [(True, 2), (False, 3)]:
            rows = self.candidates(demo)
            self.assertEqual(len(rows), 4 * size)
            leaders = choose_families(rows, demo)
            self.assertEqual([r["algorithm"] for r in leaders], ["LR", "DT", "RF", "GBT"])
            self.assertTrue(all(r["params"] == search_grid(demo)[r["algorithm"]][-1] for r in leaders))
            with self.assertRaises(ValueError):
                choose_families(rows[:-1], demo)

    def test_controls_cannot_win(self):
        for change in (dict(period="test"), dict(top_k=100), dict(weighted=False),
                       dict(seed=73), dict(coordinates=False), dict(regime="C")):
            rows = self.candidates(False)
            rows[1].update(AUC_ROC=1.0, **change)
            with self.assertRaises(ValueError):
                choose_families(rows, False)

    def test_threshold_buckets(self):
        # Bucket 8 includes scores exactly equal to 0.50. They predict zero.
        rows = threshold_curve({(0, 0): 3, (0, 9): 2, (1, 8): 5, (1, 17): 4})
        self.assertEqual(len(rows), 17)
        self.assertEqual(rows[8]["threshold"], .50)
        self.assertEqual([rows[8][k] for k in ("TN", "FP", "FN", "TP")], [3, 2, 5, 4])
        self.assertEqual(best_threshold(rows)["threshold"], .45)
        self.assertEqual(best_threshold(threshold_curve({(1, 17): 2, (0, 0): 7}))["threshold"], .50)

    def test_current_report_rejects_corruption(self):
        data = json.loads((OUTPUTS_DIR / "metrics/stage2_metrics.json").read_text(encoding="utf8"))
        if data["protocol"] != "temporal_v3":
            self.skipTest("Önceki deney sürümü")
        check_diagnostics(data)
        for path, key, value in [
            (["diagnostic", "thresholds", 8], "TP", -1),
            (["controls", 1], "weighted", False),
            (["rf_seeds", 2], "seed", 42),
            (["search_results", 3], "period", "test"),
            (["controls", 0], "F1_Delay", -1),
        ]:
            broken = copy.deepcopy(data)
            row = broken
            for part in path:
                row = row[part]
            row[key] = value
            with self.assertRaises(ValueError):
                check_diagnostics(broken)

