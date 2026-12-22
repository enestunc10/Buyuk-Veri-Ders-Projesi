"""Uçuş kaydından yaşam döngüsü olaylarına: zamanlar, türler ve UTC dönüşümü."""

import unittest
from pathlib import Path
from unittest.mock import patch

import pandas as pd

from src.config import FLIGHTS_CLEAN_PARQUET
from src.streaming import events, settings


def flight(**changes):
    row = dict(
        FL_DATE=pd.Timestamp("2023-01-11"), AIRLINE_CODE="DL", FL_NUMBER=42, ORIGIN="ATL", DEST="JFK",
        CRS_DEP_TIME=830, CRS_ARR_TIME=1045, CRS_ELAPSED_TIME=135.0, DISTANCE=760.0,
        DEP_DELAY=0.0, ARR_DELAY=0.0, CANCELLED=0, DIVERTED=0,
    )
    return {**row, **changes}


def events_of(**changes):
    table = events.add_utc(pd.DataFrame([flight(**changes)]))
    out = events.to_events(table)
    start = pd.Timestamp("2023-01-11 13:30").value // 10**6  # 08:30 EST
    return {e.EVENT: (e.EVENT_TIME - start) / 60_000 for e in out.itertuples()}, out


class EventTests(unittest.TestCase):
    def test_local_schedule_becomes_utc(self):
        table = events.add_utc(pd.DataFrame([flight()]))
        self.assertEqual(pd.Timestamp(table.DEP_UTC[0], unit="ms"), pd.Timestamp("2023-01-11 13:30"))
        self.assertEqual(pd.Timestamp(table.ARR_UTC[0], unit="ms"), pd.Timestamp("2023-01-11 15:45"))

    def test_daylight_saving_and_midnight(self):
        table = events.add_utc(pd.DataFrame([
            flight(FL_DATE=pd.Timestamp("2023-07-01")),                    # EDT, UTC-4
            flight(ORIGIN="PHX", CRS_DEP_TIME=5, FL_DATE=pd.Timestamp("2023-07-01")),  # yaz saati yok, UTC-7
            flight(CRS_DEP_TIME=2400),                                    # günün sonu
        ]))
        got = [str(pd.Timestamp(v, unit="ms")) for v in table.DEP_UTC]
        self.assertEqual(got, ["2023-07-01 12:30:00", "2023-07-01 07:05:00", "2023-01-12 05:00:00"])

    def test_missing_time_zones_are_resolved(self):
        table = events.add_utc(pd.DataFrame([flight(ORIGIN=a, CRS_DEP_TIME=600) for a in ("XWA", "EAR", "BIH")]))
        self.assertEqual([pd.Timestamp(v, unit="ms").hour for v in table.DEP_UTC], [12, 12, 14])
        with self.assertRaisesRegex(ValueError, "QQQ"):
            events.add_utc(pd.DataFrame([flight(ORIGIN="QQQ")]))

    def test_on_time_flight(self):
        got, _ = events_of(DEP_DELAY=-3.0, ARR_DELAY=4.0)
        self.assertEqual(got, {"PLAN": -60, "KALKTI": -3, "INDI": 139})

    def test_late_flight_is_known_before_it_departs(self):
        got, out = events_of(DEP_DELAY=40.0, ARR_DELAY=31.0)
        self.assertEqual(got, {"PLAN": -60, "ROTAR": 16, "KALKTI": 40, "VARIS_ROTARI": 151, "INDI": 166})
        self.assertEqual(list(out.EVENT_TIME), sorted(out.EVENT_TIME))
        delay = out.set_index("EVENT").DELAY
        self.assertEqual((delay["KALKTI"], delay["INDI"]), (40.0, 31.0))
        self.assertTrue(delay[["PLAN", "ROTAR", "VARIS_ROTARI"]].isna().all())

    def test_only_above_fifteen_is_late(self):
        self.assertIn("ROTAR", events_of(DEP_DELAY=16.0)[0])
        self.assertNotIn("ROTAR", events_of(DEP_DELAY=15.0)[0])
        self.assertIn("VARIS_ROTARI", events_of(ARR_DELAY=16.0)[0])
        self.assertNotIn("VARIS_ROTARI", events_of(ARR_DELAY=15.0)[0])

    def test_cancelled_and_diverted(self):
        self.assertEqual(events_of(CANCELLED=1, DEP_DELAY=None, ARR_DELAY=None)[0], {"PLAN": -60, "IPTAL": 0})
        self.assertEqual(set(events_of(DIVERTED=1, ARR_DELAY=None)[0]), {"PLAN", "KALKTI"})

    def test_ids_are_unique_and_readable(self):
        _, out = events_of(DEP_DELAY=40.0)
        self.assertEqual(out.FLIGHT_ID.unique().tolist(), ["2023-01-11|DL|42|ATL|JFK|0830"])
        self.assertTrue(out.EVENT_ID.is_unique)
        self.assertEqual(list(out.columns), events.COLUMNS)

    def test_clock_covers_the_window(self):
        clock = events.clock_events(pd.Timestamp("2023-01-11 10:00"), pd.Timestamp("2023-01-11 10:10"), every_min=5)
        self.assertEqual([pd.Timestamp(t, unit="ms").minute for t in clock.EVENT_TIME], [0, 5, 10])
        self.assertEqual(set(clock.EVENT), {"SAAT"})

    def test_missing_file_names_its_source(self):
        with patch.object(events, "FLIGHTS_CLEAN_PARQUET", Path("yok/flights_clean.parquet")), \
                patch.object(settings, "PACK", Path("yok/paket")):
            with self.assertRaisesRegex(FileNotFoundError, "flights_clean.parquet(.|\n)*Drive"):
                events.require_data()

    @unittest.skipUnless((FLIGHTS_CLEAN_PARQUET / "_SUCCESS").exists(), "Tam Parquet bulunamadı")
    def test_real_schedule_agrees_with_local_arrival(self):
        table = events.load_flights("2023-03-10", "2023-03-14")
        self.assertGreater(len(table), 7000)
        # BTS, 12 Mart'taki yaz saati geçişinin arifesinde bazı uçuş sürelerini bir saat kaymış yazıyor.
        eve = pd.to_datetime(table.FL_DATE) == "2023-03-11"
        self.assertEqual(events.utc_agreement(table[~eve]), 1.0)
        self.assertGreater(events.utc_agreement(table[eve]), 0.98)


if __name__ == "__main__":
    unittest.main()
