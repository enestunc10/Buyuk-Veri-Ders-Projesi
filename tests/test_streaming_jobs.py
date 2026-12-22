"""Spark işlemleri: karantina, Map/Reduce ve yığın ile akış modunun eşdeğerliği."""

import json
import random
import tempfile
import unittest
from pathlib import Path

import numpy as np
import pandas as pd

from src.config import BEST_MODEL_DIR, FLIGHTS_ML_PARQUET
from src.streaming import events
from src.streaming.engine import FEATURE_NAMES
from src.streaming.settings import JDK_DIR

READY = (BEST_MODEL_DIR / "metadata").exists() and (FLIGHTS_ML_PARQUET / "_SUCCESS").exists()
NOON = pd.Timestamp("2023-01-11 12:00").value // 10**6


class FixedRisk:
    """Aşama 2 modeli yerine sabit risk. Toplamları elle hesaplanabilir kılar."""

    def score(self, frame):
        from pyspark.sql import functions as F
        return frame.withColumn("P_FROZEN", F.lit(0.25)).withColumn("LP_FROZEN", F.lit(-1.0986))


def event(kind, minute=0, flight="A", **changes):
    row = dict(EVENT_ID=f"{flight}#{kind}", EVENT=kind, EVENT_TIME=NOON + minute * 60_000, FLIGHT_ID=flight,
               FL_DATE="2023-01-11", AIRLINE_CODE="DL", ORIGIN="ATL", DEST="JFK", CRS_DEP_TIME=700,
               CRS_ELAPSED_TIME=135.0, DISTANCE=760.0, DELAY=None)
    return {**row, **changes}


@unittest.skipUnless(READY and JDK_DIR.exists(), "Java 17, Parquet veya Aşama 2 modeli bulunamadı")
class JobTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        from src.streaming import jobs
        cls.jobs = jobs
        cls.spark = jobs.spark_session("YMH421-Stage3-Tests", cores=4, memory="2g")
        cls.airports = jobs.airport_table(cls.spark)
        from src.streaming.static_model import FrozenModel
        cls.frozen = FrozenModel.stage2()

    @classmethod
    def tearDownClass(cls):
        cls.spark.stop()

    def raw(self, rows, published=NOON + 6 * 3_600_000):
        values = [r if isinstance(r, str) else json.dumps(r) for r in rows]
        frame = self.spark.createDataFrame(pd.DataFrame({"value": values, "ms": published}), "value string, ms long")
        return frame.selectExpr("value", "timestamp_millis(ms) AS timestamp")

    def test_sliding_window_reports_utc_and_counts_a_departure_four_times(self):
        rows = [event("KALKTI", 5, "A", DELAY=30), event("KALKTI", 20, "B", DELAY=90), event("KALKTI", 21, "C", DELAY=-4),
                event("ROTAR", 20, "B")]
        table = self.jobs.sliding_delays(self.jobs.valid(self.jobs.parse(self.raw(rows)))).collect()
        got = {f"{pd.Timestamp(r.WINDOW_END, unit='s'):%H:%M}": (r.DEPARTURES, round(r.MEAN_DELAY, 6), r.CRITICAL) for r in table}
        both = (3, 40.0, 1)  # erken kalkış 0 dakika sayılır
        self.assertEqual(got, {"12:15": (1, 30.0, 0), "12:30": both, "12:45": both, "13:00": both, "13:15": (2, 45.0, 1)})

    def test_events_before_the_start_are_left_to_the_warm_state(self):
        rows = [event("KALKTI", -1, "eski", DELAY=3), event("KALKTI", 0, "ilk", DELAY=3), event("KALKTI", 9, "yeni", DELAY=3)]
        kept = self.jobs.since(self.jobs.parse(self.raw(rows)), NOON).toPandas()
        self.assertEqual(sorted(kept.FLIGHT_ID), ["ilk", "yeni"])

    def summarize(self, rows):
        parsed = self.jobs.valid(self.jobs.parse(self.raw(rows)))
        enriched = self.jobs.enrich(self.jobs.deduplicate(parsed), self.airports, FixedRisk())
        table = self.jobs.slot_sums(self.jobs.contributions(enriched)).toPandas()
        return {(r.SLOT - NOON // 1000, r.KEY): r for r in table.itertuples()}

    def test_quarantine_gives_a_reason(self):
        rows = [event("PLAN"), '{"EVENT_ID": "x", "EVENT": "PL', event("PLAN", ORIGIN=None), event("UCTU"),
                event("KALKTI"), event("PLAN", minute=6 * 60 + 5), event("PLAN", DISTANCE=-3.0),
                dict(EVENT_ID="s", EVENT="SAAT", EVENT_TIME=NOON)]
        got = [r.REASON for r in self.jobs.parse(self.raw(rows)).select("REASON").collect()]
        self.assertEqual(got, [None, "okunamayan mesaj", "eksik alan", "bilinmeyen olay", "eksik alan",
                               "gelecek tarihli", "geçersiz değer", None])

    def test_map_sends_each_event_to_its_entities(self):
        got = self.summarize([event("ROTAR", 1), event("KALKTI", 2, "B", DELAY=5.0), event("KALKTI", 3, DELAY=70.0),
                              event("IPTAL", 4, "C"), event("INDI", 16, "B", DELAY=-2.0), event("VARIS_ROTARI", 17)])
        atl, jfk, dl, us = (got[0, key] for key in ("H:ATL", "H:JFK", "S:DL", "U"))
        self.assertEqual([atl.y1, atl.p1, atl.y3, atl.c, atl.m, atl.d, atl.k], [1, 0.5, 0, 1, 3, 75, 2])
        self.assertEqual([jfk.y1, jfk.y3, jfk.p3, jfk.c, jfk.m, jfk.k], [0, 1, 0.5, 1, 3, 0])
        for row in (dl, us):
            self.assertEqual([row.y1, row.p1, row.c, row.m, row.d, row.k], [1, 0.5, 1, 3, 75, 2])
        for key in ("H:JFK", "S:DL", "U"):
            self.assertEqual([got[900, key].y2, got[900, key].p2], [1, 0.5])
        self.assertNotIn((900, "H:ATL"), got)

    def test_plan_travels_with_its_slot(self):
        got = self.summarize([event("PLAN", 20), dict(EVENT_ID="s", EVENT="SAAT", EVENT_TIME=NOON)])
        plan = got[900, "F:A"].PLAN
        self.assertEqual((plan["ORIGIN"], plan["DEST"], plan["AIRLINE_CODE"], plan["EVENT_TIME"]),
                         ("ATL", "JFK", "DL", NOON + 20 * 60_000))
        self.assertAlmostEqual(plan["LP_FROZEN"], -1.0986)
        self.assertEqual(set(got), {(900, "F:A"), (0, "SAAT")})

    def test_unknown_airport_does_not_break_scoring(self):
        parsed = self.jobs.valid(self.jobs.parse(self.raw([event("PLAN", ORIGIN="ZZZ", AIRLINE_CODE="??")])))
        row = self.jobs.enrich(parsed, self.airports, self.frozen).first()
        self.assertTrue(0 < row.P_FROZEN < 1)

    def test_stream_features_reproduce_stage2_scores(self):
        from pyspark.ml.functions import vector_to_array
        frozen = self.frozen
        day = events.load_flights("2023-02-03", "2023-02-03")
        plans = events.to_events(day).query("EVENT == 'PLAN'")
        rows = json.loads(plans.to_json(orient="records"))
        late = int(plans.EVENT_TIME.max()) + 1
        ours = self.jobs.enrich(self.jobs.valid(self.jobs.parse(self.raw(rows, late))), self.airports, frozen)
        ours = ours.select("FLIGHT_ID", "P_FROZEN").toPandas().set_index("FLIGHT_ID").P_FROZEN
        table = self.spark.read.parquet(str(FLIGHTS_ML_PARQUET)).filter("FL_DATE = '2023-02-03'")
        stage2 = frozen.model.transform(frozen.group_airports(table)).select(
            "FL_DATE", "AIRLINE_CODE", "FL_NUMBER", "ORIGIN", "DEST", "CRS_DEP_TIME",
            vector_to_array("probability")[1].alias("score")).toPandas()
        stage2["FLIGHT_ID"] = events.flight_ids(stage2)
        weights = frozen.weights
        expected = stage2.set_index("FLIGHT_ID").score
        expected = expected * weights[0] / (expected * weights[0] + (1 - expected) * weights[1])
        self.assertGreater(len(expected), 1000)
        np.testing.assert_allclose(ours[expected.index], expected, rtol=1e-9)

    def test_streaming_equals_batch_despite_disorder_and_copies(self):
        flights = events.load_flights("2023-01-11", "2023-01-11")
        window = (NOON, NOON + 6 * 3_600_000)
        table = events.to_events(flights).query("@window[0] <= EVENT_TIME < @window[1]")
        clock = events.clock_events(pd.Timestamp(window[0], unit="ms"), pd.Timestamp(window[1] + 3_600_000, unit="ms"), 5)
        rows = [row for part in (table, clock) for row in json.loads(part.to_json(orient="records"))]
        rng = random.Random(5)
        sent = [(r["EVENT_TIME"] + (0 if r["EVENT"] == "SAAT" else rng.randint(0, 480_000)), json.dumps(r)) for r in rows]
        sent += [(t + 30_000, body) for t, body in sent if rng.random() < 0.05]  # kopyalar
        sent.sort()
        end = window[1] // 1000

        def result(raw):
            enriched = self.jobs.enrich(self.jobs.deduplicate(self.jobs.valid(self.jobs.parse(raw))), self.airports, FixedRisk())
            return self.jobs.slot_sums(self.jobs.contributions(enriched)).filter(f"SLOT < {end}")

        batch = result(self.raw([body for _, body in sent], window[1] + 7_200_000)).drop("PLAN").toPandas()
        parts = []
        with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:
            source = Path(folder) / "mesajlar"
            source.mkdir()
            for i in range(0, len(sent), 1500):
                (source / f"{i:06d}.txt").write_text("\n".join(body for _, body in sent[i:i + 1500]), encoding="utf-8")
            stream = (self.spark.readStream.format("text").option("maxFilesPerTrigger", 1).load(str(source))
                      .selectExpr("value", f"timestamp_millis({window[1] + 7_200_000}) AS timestamp"))
            query = (result(stream).drop("PLAN").writeStream.outputMode("append")
                     .foreachBatch(lambda df, _: parts.append(df.toPandas()))
                     .option("checkpointLocation", str(Path(folder) / "kontrol")).trigger(availableNow=True).start())
            query.awaitTermination(120)
            self.assertIsNone(query.exception())
            dropped = sum(op["numRowsDroppedByWatermark"] for p in query.recentProgress for op in p["stateOperators"])
        self.assertEqual(dropped, 0)
        self.assertGreater(len([p for p in parts if len(p)]), 1)
        order = ["SLOT", "KEY"]
        left, right = (f.sort_values(order, ignore_index=True) for f in (batch, pd.concat(parts)))
        self.assertGreater(len(left), 2000)
        pd.testing.assert_frame_equal(left, right, check_exact=False, rtol=1e-12)

    def test_attach_features_keeps_every_plan(self):
        plans = self.raw([event("PLAN", 20), event("PLAN", 21, "B", ORIGIN="ZZZ")])
        enriched = self.jobs.enrich(self.jobs.valid(self.jobs.parse(plans)), self.airports, FixedRisk())
        slots = self.jobs.slot_sums(self.jobs.contributions(enriched))
        table = pd.DataFrame([(NOON // 1000 + 900, "H:ATL", *np.arange(7.0)), (NOON // 1000 + 900, "U", *np.arange(7.0) + 10),
                              (NOON // 1000, "H:JFK", *[9.0] * 7)],  # başka dilime ait, eşleşmemeli
                             columns=["SLOT", "KEY", *FEATURE_NAMES])
        out = self.jobs.attach_features(self.spark, slots, table).toPandas().set_index("FLIGHT_ID")
        self.assertEqual(len(self.jobs.FEATURES), 24)
        self.assertEqual(out.loc["A", [f for f in self.jobs.FEATURES if f.startswith("K_")]].tolist(), list(np.arange(7.0)))
        self.assertEqual(out.loc["A", [f for f in self.jobs.FEATURES if f.startswith("U_")]].tolist(), [10, 11, 12, 13, 16])
        self.assertEqual(out.loc["A", [f for f in self.jobs.FEATURES if f.startswith("V_")]].tolist(), [0.0] * 7)
        self.assertEqual(out.loc["B", [f for f in self.jobs.FEATURES if f.startswith("K_")]].tolist(), [0.0] * 7)


if __name__ == "__main__":
    unittest.main()
