"""Deney masası: verilen arıza veya fırtına yalnız istediğimiz kadarını değiştirir. Kafka ve Spark gerektirmez."""

import json
import threading
import time
import unittest
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.streaming import events
from src.streaming.hub import Hub
from src.streaming.lab import FAULTS, Lab
from src.streaming.producer import CLEAN, Replay

START, END = pd.Timestamp("2023-05-23 13:00"), pd.Timestamp("2023-05-23 23:00")
NOON = START.value // 10**6
PLACES = {"ATL": (33.6, -84.4), "DEN": (39.9, -104.7), "JFK": (40.6, -73.8), "SEA": (47.4, -122.3), "COS": (38.8, -104.7)}


def flights(count=400):
    rng = np.random.default_rng(3)
    airports = np.array(["ATL", "DEN", "JFK", "SEA", "COS"])
    origin = rng.integers(0, 5, count)
    table = pd.DataFrame(dict(
        FL_DATE=pd.Timestamp("2023-05-23"), AIRLINE_CODE="DL", FL_NUMBER=np.arange(count), ORIGIN=airports[origin],
        DEST=airports[(origin + rng.integers(1, 5, count)) % 5], CRS_DEP_TIME=900, CRS_ELAPSED_TIME=90.0, DISTANCE=760.0,
        DEP_DELAY=rng.choice([-5.0, 0.0, 4.0, 40.0], count), ARR_DELAY=0.0, CANCELLED=(rng.random(count) < 0.05).astype(int),
        DIVERTED=0, DEP_UTC=NOON + rng.integers(0, 540, count) * events.MINUTE))
    table["ARR_UTC"] = table.DEP_UTC + 90 * events.MINUTE
    return table


def bench(minute=120):
    """Sanal saati `minute` dakikada duran, gerçek Replay'li bir koşu."""
    table = flights()
    stream = events.to_events(table)
    stream = stream[(stream.EVENT_TIME >= NOON) & (stream.EVENT_TIME < END.value // 10**6)].reset_index(drop=True)
    replay = Replay(stream, "konu", START, END, chaos=CLEAN)
    replay.clock.now = lambda: NOON + minute * events.MINUTE
    replay._thread = SimpleNamespace(is_alive=lambda: True)
    run = SimpleNamespace(replay=replay, flights=table, hub=Hub(), end_ms=END.value // 10**6, sim_ms=replay.clock.now,
                          scan=SimpleNamespace(places=PLACES))
    return run, Lab(run)


class StormTests(unittest.TestCase):
    def test_only_waiting_flights_of_that_region_are_delayed(self):
        run, lab = bench()
        now, table = run.sim_ms(), run.flights.assign(FLIGHT_ID=events.flight_ids(run.flights)).set_index("FLIGHT_ID")
        count = lab.storm("DEN", hours=2)
        hit = table.loc[sorted(run.replay._withdrawn)]
        self.assertGreater(count, 10)
        self.assertEqual(count, len(hit))
        near = {"DEN", "COS"}  # 120 km arayla, aynı fırtınanın altında
        self.assertTrue((hit.ORIGIN.isin(near) | hit.DEST.isin(near)).all())
        self.assertTrue((hit.ORIGIN.eq("COS") | hit.DEST.eq("COS")).any())
        self.assertEqual(run.hub.get("deney")["log"][-1]["members"], ["DEN", "COS"])
        self.assertTrue((hit.DEP_UTC > now).all() and (hit.DEP_UTC < now + 125 * events.MINUTE).all())
        self.assertTrue((hit.CANCELLED == 0).all() and (hit.DEP_DELAY <= 15).all())

    def test_replacements_describe_a_consistent_late_flight(self):
        run, lab = bench()
        lab.storm("DEN", hours=2)
        sent = [json.loads(value) for _, _, value, _ in run.replay._replacements]
        flight = next(m["FLIGHT_ID"] for m in sent if m["EVENT"] == "INDI")
        mine = {m["EVENT"]: m for m in sent if m["FLIGHT_ID"] == flight}
        self.assertEqual(set(mine), {"ROTAR", "KALKTI", "INDI", "VARIS_ROTARI"})
        self.assertTrue(40 <= mine["KALKTI"]["DELAY"] <= 155)
        self.assertLess(mine["ROTAR"]["EVENT_TIME"], mine["KALKTI"]["EVENT_TIME"])
        self.assertTrue(all(moment > run.sim_ms() for moment, *_ in run.replay._replacements))

    def test_second_storm_does_not_touch_a_flight_already_delayed(self):
        run, lab = bench()
        self.assertGreater(lab.storm("DEN", hours=2), 0)
        once = len(run.replay._replacements)
        self.assertEqual(lab.storm("DEN", hours=2), 0)
        self.assertEqual(len(run.replay._replacements), once)

    def test_airport_without_flights_changes_nothing(self):
        run, lab = bench()
        self.assertEqual(lab.storm("XXX"), 0)
        self.assertEqual((run.replay._withdrawn, run.replay._replacements), (set(), []))
        self.assertIsNone(run.hub.get("deney"))


class FaultTests(unittest.TestCase):
    def ends(self, lab, seconds=3):
        limit = time.monotonic() + seconds
        while lab.active and time.monotonic() < limit:
            time.sleep(0.02)
        return lab.active is None

    def test_one_fault_at_a_time_and_it_ends(self):
        run, lab = bench()
        self.assertTrue(lab.fault("sessiz", seconds=0.3))
        self.assertFalse(lab.fault("sel", seconds=0.3))
        self.assertTrue(run.replay.silent)
        self.assertTrue(self.ends(lab))
        self.assertEqual([e["title"] for e in run.hub.get("deney")["log"]], ["Üretici sustu"])

    def test_slow_storage_lasts_until_a_write_has_felt_it(self):
        # Yavaş bilgisayarda yazma seyrektir. Hiçbir yazmaya denk gelmeyen arıza, arıza değildir.
        _, lab = bench()
        lab.slow_storage()                                   # arıza yokken bekletmez
        with patch("src.streaming.lab.WRITE_DELAY_S", 0.2):
            lab.fault("yavas", seconds=0.1)
            self.assertFalse(self.ends(lab, 0.5))
            began = time.monotonic()
            lab.slow_storage()
            self.assertGreater(time.monotonic() - began, 0.15)
            self.assertTrue(self.ends(lab))

    def test_unknown_fault_names_the_choices(self):
        with self.assertRaisesRegex(ValueError, "sel, dengesiz"):
            bench()[1].fault("deprem")

    def test_stop_ends_a_running_fault_at_once(self):
        _, lab = bench()
        lab.fault("yavas", seconds=60)
        lab.stop()
        for thread in threading.enumerate():
            if thread.name == "deney":
                thread.join(2)
        self.assertIsNone(lab.active)

    def test_every_fault_has_a_title(self):
        self.assertEqual(set(FAULTS), {"sel", "dengesiz", "bozuk", "sessiz", "yavas"})


if __name__ == "__main__":
    unittest.main()
