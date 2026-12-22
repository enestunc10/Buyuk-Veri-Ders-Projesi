"""Salgın motoru: unutkan sayaçlar, ateş, R sayısı ve alarm."""

import tempfile
import unittest
from pathlib import Path

import numpy as np

from src.streaming.engine import FEATURE_NAMES, FEATURES, SUMS, AlarmRule, Epidemic, gamma_interval

SLOT = 900
START = 1_673_400_600 // SLOT * SLOT


def sums(**values):
    return [float(values.get(name, 0.0)) for name in SUMS]


def run(series, **options):
    """series: her dilim için {anahtar: {sütun: değer}}"""
    engine = Epidemic(**options)
    for i, rows in enumerate(series):
        engine.advance(START + i * SLOT, list(rows), np.array([sums(**v) for v in rows.values()]).reshape(-1, len(SUMS)))
    return engine


def national(y, p):
    return run([{"U": dict(y1=a, p1=b)} for a, b in zip(y, p)]).pulse()["U"]


class EngineTests(unittest.TestCase):
    def test_fold_equals_brute_force(self):
        rng = np.random.default_rng(7)
        keys, n = ["H:ATL", "S:DL", "U"], 70
        x = rng.poisson(3, (n, len(keys), len(SUMS))).astype(float)
        engine = Epidemic()
        for i in range(n):
            engine.advance(START + i * SLOT, keys, x[i])
        for k, (key, prior) in enumerate(zip(keys, (1.0, 3.0, 3.0))):
            expected = []
            for signal in range(3):
                for tau in (1, 12):
                    weight = np.exp(-0.25 / tau) ** np.arange(n - 1, -1, -1)
                    late, planned = weight @ x[:, k, 2 * signal], weight @ x[:, k, 2 * signal + 1]
                    expected.append(np.log((late + prior) / (planned + prior)))
            weight = np.exp(-0.25 / 12) ** np.arange(n - 1, -1, -1)
            expected.append(weight @ x[:, k, 6] / (weight @ x[:, k, 7] + 2.0))
            np.testing.assert_allclose(engine.features([key])[0], expected, rtol=1e-9)

    def test_names_cover_every_column(self):
        self.assertEqual(len(FEATURE_NAMES), Epidemic().features(["U"]).shape[1])

    def test_flight_sees_its_four_entities(self):
        engine = run([{"H:ATL": dict(y1=5, p1=1), "H:JFK": dict(y2=4, p2=1), "S:DL": dict(y1=9, p1=3), "U": dict(c=5, m=5)}])
        table = engine.flight_features(["ATL", "JFK"], ["JFK", "ATL"], ["DL", "??"])
        self.assertEqual(table.shape, (2, len(FEATURES)))
        first, second = (dict(zip(FEATURES, row)) for row in table)
        self.assertAlmostEqual(first["K_kalkis_1s"], np.log(6 / 2))
        self.assertAlmostEqual(first["V_varis_1s"], np.log(5 / 2))
        self.assertAlmostEqual(first["S_kalkis_12s"], np.log(12 / 6))
        self.assertEqual(second["S_kalkis_12s"], 0)
        self.assertAlmostEqual(second["V_kalkis_1s"], np.log(6 / 2))
        self.assertAlmostEqual(first["U_iptal_12s"], 5 / 7)

    def test_quiet_slot_only_forgets(self):
        engine = run([{"H:ATL": dict(y1=5, p1=1)}])
        hot = engine.features(["H:ATL"])[0, 0]
        for i in range(1, 9):
            engine.advance(START + i * SLOT, ["SAAT"], np.array([sums()]))
        cooled = engine.features(["H:ATL"])[0, 0]
        self.assertTrue(0 < cooled < hot)

    def test_slot_without_any_entity_is_accepted(self):
        engine = Epidemic()
        engine.advance(START, [], np.zeros((0, len(SUMS))))
        engine.advance(START + SLOT, ["SAAT"], np.array([sums()]))
        engine.advance(START + 2 * SLOT, ["U"], np.array([sums(y1=3, p1=1)]))
        self.assertGreater(engine.pulse()["U"]["fever"], 1)

    def test_unknown_entity_is_normal(self):
        engine = run([{"H:ATL": dict(y1=5, p1=1)}])
        np.testing.assert_array_equal(engine.features(["H:YENI", "S:??"]), np.zeros((2, 7)))

    def test_lost_or_repeated_slot_is_an_error(self):
        for jump in (2, 0):
            engine = run([{"U": dict(y1=1, p1=1)}])
            with self.assertRaisesRegex(ValueError, "Dilim"):
                engine.advance(START + jump * SLOT, ["U"], np.array([sums()]))

    def test_saved_state_continues_identically(self):
        rng = np.random.default_rng(3)
        series = [{k: dict(y1=rng.poisson(2), p1=2, y2=rng.poisson(1), p2=1, c=1, m=9, d=40, k=3)
                   for k in ("H:ATL", "S:DL", "U")} for _ in range(50)]
        whole, half = run(series), run(series[:30])
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "durum.npz"
            half.save(path)
            resumed = Epidemic.load(path)
        for i in range(30, 50):
            rows = series[i]
            resumed.advance(START + i * SLOT, list(rows), np.array([sums(**v) for v in rows.values()]))
        np.testing.assert_array_equal(resumed.features(["H:ATL", "S:DL", "U"]), whole.features(["H:ATL", "S:DL", "U"]))
        self.assertEqual(resumed.pulse(), whole.pulse())

    def test_calibration_defines_normal(self):
        engine = run([{"U": dict(y1=30, p1=20, y2=30, p2=60)}], calibration=(1.5, 0.5))
        np.testing.assert_allclose(engine.features(["U"])[0, :4], 0, atol=1e-12)

    def test_r_is_one_when_risk_is_stable(self):
        flat = national([40] * 60, [20] * 60)
        self.assertAlmostEqual(flat["r"], 1.0, delta=0.05)
        self.assertGreater(flat["fever"], 1.8)

    def test_r_ignores_growth_in_traffic(self):
        traffic = np.r_[np.full(40, 10.0), np.linspace(10, 40, 12)]
        self.assertAlmostEqual(national(traffic, traffic)["r"], 1.0, delta=0.05)

    def test_r_rises_and_falls_with_the_outbreak(self):
        p = np.full(52, 20.0)
        rising = np.r_[np.full(44, 20.0), 20 * np.linspace(1.5, 6, 8)]
        falling = np.r_[np.full(44, 100.0), 20 * np.linspace(4, 1, 8)]
        up, down = national(rising, p), national(falling, p)
        self.assertGreater(up["r_lo"], 1.2)
        self.assertLess(down["r_hi"], 0.9)
        self.assertTrue(up["r_lo"] < up["r"] < up["r_hi"])

    def test_gamma_interval_matches_numeric_quantiles(self):
        for shape in (4.0, 12.0, 80.0):
            x = np.linspace(1e-6, shape * 5 + 20, 400_000)
            density = np.exp((shape - 1) * np.log(x) - x - (shape - 1) * np.log(shape) + shape)
            cdf = np.cumsum(density) / density.sum()
            low, high = gamma_interval(shape, 1.0)
            self.assertAlmostEqual(low / x[np.searchsorted(cdf, 0.05)], 1, delta=0.02)
            self.assertAlmostEqual(high / x[np.searchsorted(cdf, 0.95)], 1, delta=0.02)

    def test_alarm_needs_both_signals_and_resists_flicker(self):
        rule = AlarmRule(fever_on=2.0, fever_off=1.3)
        self.assertFalse(rule.next(False, fever=3.0, r_lo=0.9))
        self.assertFalse(rule.next(False, fever=1.6, r_lo=1.2))
        self.assertTrue(rule.next(False, fever=2.0, r_lo=1.1))
        self.assertTrue(rule.next(True, fever=1.5, r_lo=0.7))
        self.assertFalse(rule.next(True, fever=1.2, r_lo=1.5))

    def test_pulse_reports_delay_minutes(self):
        pulse = run([{"U": dict(d=90, k=3)}, {"U": dict(d=30, k=1)}]).pulse()["U"]
        self.assertEqual(pulse["mean_delay"], 30.0)


if __name__ == "__main__":
    unittest.main()
