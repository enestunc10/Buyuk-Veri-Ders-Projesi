"""Değerlendirme hesapları: ağırlıklı AUC, gün örneklemesi ve alarm dönemleri."""

import unittest
from types import SimpleNamespace

import numpy as np
import pandas as pd

from src.streaming.alarms import alarm_lead, classic_episodes, daily_fever, engine_episodes, select_rules
from src.streaming.diagnosis import lead
from src.streaming.evaluate import day_bootstrap, weighted_auc


class EvaluateTests(unittest.TestCase):
    def setUp(self):
        rng = np.random.default_rng(2)
        self.label = (rng.random(6000) < 0.3).astype(float)
        self.good = self.label * 0.6 + rng.random(6000)
        self.poor = self.label * 0.1 + rng.random(6000)
        self.day = rng.integers(0, 60, 6000)

    def test_weights_equal_repetition(self):
        weights = np.random.default_rng(0).integers(0, 4, 6000)
        repeated = np.repeat(np.arange(6000), weights)
        rounded = self.good.round(1)  # eşit skorlar da sınansın
        ranks = pd.Series(rounded[repeated]).rank().to_numpy()
        y = self.label[repeated]
        exact = (ranks[y == 1].sum() - y.sum() * (y.sum() + 1) / 2) / (y.sum() * (len(y) - y.sum()))
        self.assertAlmostEqual(weighted_auc(self.label, rounded, weights), exact, places=10)

    def test_bootstrap_interval_covers_a_real_difference(self):
        low, high = day_bootstrap(self.label, self.good, self.poor, self.day, repeats=200)
        difference = weighted_auc(self.label, self.good) - weighted_auc(self.label, self.poor)
        self.assertTrue(0 < low < difference < high)
        low, high = day_bootstrap(self.label, self.good, self.good, self.day, repeats=50)
        self.assertEqual((low, high), (0, 0))

    def test_engine_alarm_needs_growth_to_start_but_not_to_continue(self):
        table = pd.DataFrame(dict(SLOT=900 * np.arange(8), fever=[1, 3, 3, 4, 2, 1, 3, 3], r_lo=[2, .5, 1.1, .8, .7, .7, .9, .9]))
        got = engine_episodes(table, 2.5, 1.5)
        self.assertEqual([(e["start"], e["end"], e["peak"]) for e in got], [(3300, 6000, 4)])  # dilim sonu + 10 dk

    def test_classic_alarm_ignores_nearly_empty_hours(self):
        table = pd.DataFrame(dict(SLOT=900 * np.arange(6), mean_delay=[90, 31, 25, 19, 40, 41], departures=[3] + [50] * 5))
        got = classic_episodes(table, 30, 20)
        self.assertEqual([(e["start"], e["end"]) for e in got], [(2400, 4200), (5100, None)])

    def test_rules_keep_the_alarm_budget(self):
        rng = np.random.default_rng(5)
        n = 20_000
        spikes = np.repeat(np.where(rng.random(n // 8) < 0.05, rng.gamma(4, 0.8, n // 8), 1.0), 8)
        table = pd.DataFrame(dict(SLOT=900 * np.arange(n), fever=spikes, r_lo=1.2, mean_delay=spikes * 12, departures=50))
        rules = select_rules(table)
        for name, episodes in (("engine", engine_episodes), ("classic", classic_episodes)):
            self.assertLessEqual(len(episodes(table, *rules[name])), 24)
            lower = max((on for on in rules[f"{name}_counts"] if on < rules[name][0]), default=None)
            if lower is not None:
                self.assertGreater(rules[f"{name}_counts"][lower], 24)

    def test_case_lead_is_measured_from_the_running_alarm(self):
        start = pd.Timestamp("2023-04-18 10:00").value // 10**9
        slots = start + 900 * np.arange(40)
        since = np.where(slots >= start + 900 * 14, start + 900 * 14, 0)
        since[:3] = start - 900 * 5  # sabah kapanmış eski bir alarm
        table = pd.DataFrame(dict(SLOT=slots, KEY="S:WN", alarm_since=since, fever=3.0, r=2.0))
        got = alarm_lead(table, dict(key="S:WN", official="2023-04-18 14:36"))
        self.assertEqual((got["alarm"], got["lead_min"]), ("2023-04-18 13:55", 41))
        self.assertIsNone(alarm_lead(table.assign(alarm_since=0), dict(key="S:WN", official="2023-04-18 14:36"))["alarm"])
        # 13:45'te kapanan dilimin kararı 13:55'te çıkar. 13:50'de henüz alarm yoktu.
        self.assertIsNone(alarm_lead(table, dict(key="S:WN", official="2023-04-18 13:50"))["alarm"])

    def test_focus_lead_waits_for_certainty_and_the_right_source(self):
        begin = pd.Timestamp("2023-04-18 00:00")

        def season(sure_from):
            def find(slot):  # 13:00'te yanlış yer, 13:45'ten sonra doğru kaynak
                clock = begin + pd.Timedelta(minutes=15 * slot)
                scope, core = ("bölge", "DEN") if clock < pd.Timestamp("2023-04-18 13:45") else ("şirket", "WN")
                return dict(scope=scope, core=core, sure=clock >= pd.Timestamp(sure_from))
            return SimpleNamespace(first=begin.value // 10**9, find=find,
                                   slot=lambda moment: int((pd.Timestamp(moment) - begin).total_seconds()) // 900)

        case = dict(name="Southwest", key="S:WN", official="2023-04-18 14:36")
        got = lead(season("2023-04-18 14:00"), case)
        # 14:00'e kadar bilinenler, 10 dakikalık bekleme sonunda kesinleşir.
        self.assertEqual((got["at"], got["lead_min"]), ("2023-04-18 14:10", 26))
        self.assertIsNone(lead(season("2023-04-19"), case)["lead_min"])

    def test_daily_fever_counts_each_hour_once(self):
        slots = 900 * np.arange(192)  # iki gün
        table = pd.DataFrame(dict(SLOT=slots, KEY="U", late=np.where(slots < 86400, 8.0, 2.0), expected=2.0))
        got = daily_fever(table)
        self.assertEqual(got.fever.round(6).tolist(), [4.0, 1.0])
        self.assertEqual(got.late.tolist(), [192.0, 48.0])


if __name__ == "__main__":
    unittest.main()
