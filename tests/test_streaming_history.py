"""Geçmiş özellikler: zaman sızıntısı yok ve canlı yolla aynı."""

import unittest

import numpy as np
import pandas as pd

from src.config import BEST_MODEL_DIR, FLIGHTS_CLEAN_PARQUET
from src.streaming.engine import FEATURE_NAMES, FEATURES, Epidemic
from src.streaming.settings import JDK_DIR
from tests.test_streaming_jobs import FixedRisk

READY = (BEST_MODEL_DIR / "metadata").exists() and (FLIGHTS_CLEAN_PARQUET / "_SUCCESS").exists()
START, END = pd.Timestamp("2023-01-11 10:00"), pd.Timestamp("2023-01-11 22:00")


@unittest.skipUnless(READY and JDK_DIR.exists(), "Java 17, Parquet veya Aşama 2 modeli bulunamadı")
class HistoryTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from src.streaming import history, jobs
        cls.history, cls.jobs = history, jobs
        cls.spark = jobs.spark_session("YMH421-Stage3-Tests", cores=4, memory="2g")
        cls.airports = jobs.airport_table(cls.spark)
        cls.events = history.window_events(START, END)
        cls.slots = history.slot_table(cls.spark, cls.events, cls.airports, FixedRisk())

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def features(self, slots):
        rows = self.history.walk(Epidemic(), slots)
        return rows.set_index("FLIGHT_ID").sort_index()

    def test_window_has_every_slot(self):
        starts = np.sort(self.slots.SLOT.unique())
        self.assertEqual(starts[0], START.value // 10**9)
        self.assertEqual(len(starts), 48)
        self.assertTrue((np.diff(starts) == 900).all())
        self.assertEqual(self.slots.FLIGHT_ID.notna().sum(), (self.events.EVENT == "PLAN").sum())

    def test_future_events_cannot_change_a_prediction(self):
        now = pd.Timestamp("2023-01-11 15:00")
        changed = self.events.copy()
        future = (changed.EVENT_TIME >= now.value // 10**6) & (changed.EVENT == "KALKTI")
        changed.loc[future, "EVENT"] = "ROTAR"  # 15:00'ten sonraki her kalkış rötara dönüşsün
        before = self.features(self.slots)
        after = self.features(self.history.slot_table(self.spark, changed, self.airports, FixedRisk()))
        past = before.PLAN_TIME < now.value // 10**6
        self.assertGreater(past.sum(), 300)
        pd.testing.assert_frame_equal(before[past], after[past])
        self.assertGreater((before[~past][FEATURES] != after[~past][FEATURES]).any(axis=1).mean(), 0.9)

    def test_history_and_live_paths_agree(self):
        expected = self.features(self.slots)
        engine, states = Epidemic(), []
        for slot, keys, sums, _ in self.history.iterate(self.slots):
            table = pd.DataFrame(engine.features(engine.keys), columns=FEATURE_NAMES)
            table.insert(0, "KEY", engine.keys)
            table.insert(0, "SLOT", slot)
            states.append(table)
            engine.advance(slot, keys, sums)
        enriched = self.jobs.enrich(self.history.events_frame(self.spark, self.events), self.airports, FixedRisk())
        slots = self.jobs.slot_sums(self.jobs.contributions(enriched))
        live = self.jobs.attach_features(self.spark, slots, pd.concat(states)).toPandas().set_index("FLIGHT_ID").sort_index()
        self.assertEqual(list(live.index), list(expected.index))
        np.testing.assert_allclose(live[FEATURES], expected[FEATURES], rtol=1e-12, atol=1e-15)


if __name__ == "__main__":
    unittest.main()
