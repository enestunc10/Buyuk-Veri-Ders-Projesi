"""Odak taraması: aksama nerede toplanıyor? Beklenen sonuçlar kurulan senaryodan bilinir."""

import tempfile
import unittest
from pathlib import Path

import numpy as np

from src.streaming.engine import SUMS, AlarmRule, Epidemic
from src.streaming.focus import FocusScan, likelihood_ratio, usual_levels

SLOT, START = 900, 1_673_400_600 // 900 * 900
PLACES = {
    "DFW": (32.90, -97.04), "DAL": (32.85, -96.85), "AUS": (30.19, -97.67), "IAH": (29.98, -95.34), "LGA": (40.78, -73.87),
    "EWR": (40.69, -74.17), "JFK": (40.64, -73.78), "BOS": (42.36, -71.01), "LAX": (33.94, -118.41), "SFO": (37.62, -122.38),
    "SEA": (47.45, -122.31), "DEN": (39.86, -104.67), "ORD": (41.98, -87.90), "ATL": (33.64, -84.43), "MIA": (25.79, -80.29),
    "MSP": (44.88, -93.22)}
AIRLINES = ("WN", "AA", "DL", "UA")
RISK = 0.2


def country(late, canceled=lambda *flight: 0.0, slots=4, flights=1.0):
    """Her havalimanı çifti arasında dilim başına bir uçuş. late ve canceled, uçuşun aksama payını verir."""
    engine, names, rows = Epidemic(rule=AlarmRule(2.25, 1.35)), list(PLACES), {}

    def add(key, **values):
        row = rows.setdefault(key, np.zeros(len(SUMS)))
        for name, value in values.items():
            row[SUMS.index(name)] += value * flights

    for i, origin in enumerate(names):
        for j, dest in enumerate(names):
            if i != j:
                airline = AIRLINES[(i + j) % 4]
                y, c = late(origin, dest, airline), canceled(origin, dest, airline)
                add(f"H:{origin}", y1=y, p1=RISK, c=c, m=1)
                add(f"H:{dest}", y3=y, p3=RISK, c=c, m=1)
                for key in (f"S:{airline}", "U"):
                    add(key, y1=y, p1=RISK, c=c, m=1)
    for slot in range(slots):
        engine.advance(START + slot * SLOT, list(rows), np.array(list(rows.values())))
    return engine


def focus(engine, usual=None):
    return FocusScan(PLACES, usual).find(engine)


class FocusTests(unittest.TestCase):
    def test_airline_problem_points_to_the_airline(self):
        found = focus(country(lambda o, d, a: 0.9 if a == "WN" else RISK))
        self.assertEqual((found["scope"], found["core"]), ("şirket", "WN"))
        self.assertGreater(found["inside"], 3)
        self.assertAlmostEqual(found["outside"], 0.9, delta=0.15)

    def test_storm_points_to_the_neighbourhood_and_nothing_else(self):
        found = focus(country(lambda o, d, a: 0.9 if {o, d} & {"DFW", "DAL"} else RISK))
        self.assertEqual(found["scope"], "bölge")
        self.assertEqual(set(found["members"]), {"DFW", "DAL"})

    def test_flights_held_elsewhere_point_to_their_destination(self):
        found = focus(country(lambda o, d, a: 0.95 if d == "SFO" else RISK, flights=2))
        self.assertEqual((found["scope"], found["core"]), ("bölge", "SFO"))

    def test_cancellations_count_as_disruption(self):
        found = focus(country(lambda o, d, a: 0.0 if a == "AA" else RISK, lambda o, d, a: 0.8 if a == "AA" else 0.0))
        self.assertEqual((found["scope"], found["core"]), ("şirket", "AA"))

    def test_weak_evidence_is_only_a_suspicion(self):
        def storm(share):
            return focus(country(lambda o, d, a: share if "SEA" in (o, d) else RISK))
        weak, strong = storm(0.42), storm(0.9)
        self.assertEqual((weak["core"], weak["sure"]), ("SEA", False))
        self.assertEqual((strong["core"], strong["sure"]), ("SEA", True))
        self.assertLess(weak["score"], strong["score"])

    def test_when_everyone_is_ill_there_is_no_single_culprit(self):
        found = focus(country(lambda o, d, a: 0.95 if a == "WN" else 0.7))
        self.assertEqual(found["scope"], "ülke")
        self.assertGreater(found["outside"], 2.25)

    def test_ordinary_day_has_no_focus(self):
        self.assertEqual(focus(country(lambda o, d, a: RISK))["scope"], "yok")

    def test_a_few_late_night_flights_are_not_a_crisis(self):
        self.assertEqual(focus(country(lambda o, d, a: 0.9, slots=1, flights=0.03))["scope"], "yok")
        self.assertEqual(focus(Epidemic())["scope"], "yok")

    def test_chronic_lateness_is_not_news(self):
        chronic = country(lambda o, d, a: 0.5 if a == "WN" else RISK)
        self.assertEqual(focus(chronic)["core"], "WN")
        self.assertEqual(focus(chronic, {"S:WN": 2.5})["scope"], "yok")

    def test_saved_engine_gives_the_same_focus(self):
        engine = country(lambda o, d, a: 0.9 if a == "WN" else RISK)
        with tempfile.TemporaryDirectory() as folder:
            engine.save(Path(folder) / "durum.npz")
            again = Epidemic.load(Path(folder) / "durum.npz")
        self.assertEqual(focus(engine), focus(again))

    def test_airport_without_coordinates_is_left_out(self):
        engine = country(lambda o, d, a: 0.9 if a == "WN" else RISK)
        places = {k: v for k, v in PLACES.items() if k != "MSP"}
        self.assertEqual(FocusScan(places).find(engine)["core"], "WN")

    def test_same_scan_follows_a_growing_engine(self):
        scan = FocusScan(PLACES)
        self.assertEqual(scan.find(Epidemic())["scope"], "yok")
        self.assertEqual(scan.find(country(lambda o, d, a: 0.9 if a == "WN" else RISK))["core"], "WN")


class MeasureTests(unittest.TestCase):
    def test_likelihood_ratio_by_hand(self):
        # 100 aksamanın 30'u, beklentinin %10'unu taşıyan bölgede: 30·ln(30/10) + 70·ln(70/90)
        got = float(likelihood_ratio(np.array(30.0), np.array(10.0), 100.0))
        self.assertAlmostEqual(got, 30 * np.log(3) + 70 * np.log(7 / 9))
        self.assertEqual(float(likelihood_ratio(np.array(5.0), np.array(10.0), 100.0)), 0.0)

    def test_usual_level_is_relative_to_the_country_and_shrinks_small_ones(self):
        levels = usual_levels({"U": (2000.0, 1000.0), "S:WN": (600.0, 150.0), "H:XXX": (4.0, 0.0)})
        self.assertAlmostEqual(levels["S:WN"], (15 + 300) / (15 + 150), places=3)
        self.assertAlmostEqual(levels["U"], 1.0, places=3)
        self.assertLess(levels["H:XXX"], 1.2)


if __name__ == "__main__":
    unittest.main()
