"""Canlı koşu: karne, yığın tekrarı ve uçtan uca değişmezlik."""

import io
import json
import tempfile
import unittest
import uuid
from contextlib import redirect_stdout
from types import SimpleNamespace
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.streaming import broker
from src.streaming.experiments import invariance
from src.streaming.live import read_pulse
from src.streaming.scorecard import BINS, Scorecard, roc_auc
from src.streaming.settings import BOOTSTRAP, JDK_DIR, STREAM_MODELS_DIR
from src.streaming.show import accounting, airport_table, flight_story, focus_table, known_before, watch_fault, watch_storm
from src.streaming.sinks import BatchState, WindowSink, closing_lags

TRAINED = (STREAM_MODELS_DIR / "reference.json").exists() and JDK_DIR.exists()


class ScorecardTests(unittest.TestCase):
    def test_histogram_auc_matches_exact_ranks(self):
        rng = np.random.default_rng(4)
        label = rng.random(20_000) < 0.25
        score = np.clip(rng.normal(0.2 + 0.1 * label, 0.1), 0, 1)
        ranks = pd.Series(score).rank().to_numpy()
        positive = label.sum()
        exact = (ranks[label].sum() - positive * (positive + 1) / 2) / (positive * (~label).sum())
        card = Scorecard()
        for value in (True, False):
            bins, counts = np.unique((score[label == value] * BINS).astype(int).clip(0, BINS - 1), return_counts=True)
            card.add([("canli", b, False, int(value), n, 0.0) for b, n in zip(bins, counts)])
        self.assertAlmostEqual(card.summary()["canli"]["roc_auc"], exact, places=3)

    def test_ties_count_half_and_empty_class_is_undefined(self):
        self.assertEqual(roc_auc(np.array([0, 5]), np.array([0, 5])), 0.5)
        self.assertEqual(roc_auc(np.array([0, 5]), np.array([5, 0])), 1.0)
        self.assertIsNone(roc_auc(np.array([0, 5]), np.array([0, 0])))

    def test_alerts_are_split_into_caught_and_false(self):
        card = Scorecard()
        card.add([("canli", 700, True, 1, 6, 4.2), ("canli", 700, True, 0, 2, 1.4), ("canli", 100, False, 1, 4, 0.4)])
        got = card.summary()["canli"]
        self.assertEqual((got["n"], got["delayed"], got["caught"], got["alerts"]), (12, 10, 6, 8))
        self.assertAlmostEqual(got["recall"], 0.6)
        self.assertAlmostEqual(got["precision"], 0.75)
        self.assertAlmostEqual(got["expected"], 6.0)
        self.assertIsNone(card.summary()["donmus"]["recall"])

    def test_state_round_trip(self):
        card = Scorecard()
        card.add([("donmus", 30, True, 1, 4, 1.5), ("donmus", 10, False, 0, 6, 0.25)])
        again = Scorecard.from_dict(json.loads(json.dumps(card.to_dict())))
        self.assertEqual(card.summary(), again.summary())
        self.assertEqual(card.summary()["donmus"]["n"], 10)


class BatchStateTests(unittest.TestCase):
    def setUp(self):
        self.folder = tempfile.TemporaryDirectory()
        self.addCleanup(self.folder.cleanup)

    def state(self):
        return BatchState(self.folder.name, {"n": 0}, lambda p: json.loads(p.read_text()),
                          lambda data, p: p.write_text(json.dumps(data)), ".json", keep=3)

    def add(self, state, batch_id, amount):
        data = state.before(batch_id)
        data["n"] += amount
        state.commit(batch_id, data)

    def test_repeated_batch_is_counted_once(self):
        state = self.state()
        for batch_id, amount in enumerate((5, 7, 11)):
            self.add(state, batch_id, amount)
        restarted = self.state()
        self.add(restarted, 2, 11)  # Spark tamamlanmamış yığını aynı numarayla yeniden verir
        self.assertEqual(restarted.latest(), {"n": 23})

    def test_failed_batch_leaves_no_trace(self):
        state = self.state()
        self.add(state, 0, 5)
        state.before(1)["n"] += 100  # yığın yarıda kaldı, commit edilmedi
        self.assertEqual(state.before(1), {"n": 5})

    def test_restart_reads_the_last_state(self):
        self.assertEqual(self.state().latest(), {"n": 0})
        for batch_id in range(6):
            self.add(self.state(), batch_id, 1)
        self.assertEqual(self.state().latest(), {"n": 6})
        with self.assertRaises(FileNotFoundError):
            self.state().before(2)  # silinmiş eski yığına dönülemez


class NotebookTableTests(unittest.TestCase):
    """Defterdeki teşhis tabloları ve deney hücreleri."""

    def test_an_experiment_after_the_stream_says_what_to_do(self):
        ended = SimpleNamespace(replay=SimpleNamespace(finished=True), doctor=SimpleNamespace(log=[], episode=None),
                                lab=SimpleNamespace(storm=lambda center: 0, fault=lambda name: False))
        for watch, what in ((watch_storm, "DFW"), (watch_fault, "yavas")):
            said = io.StringIO()
            with redirect_stdout(said):
                watch(ended, what)
            self.assertIn("Akış bitti", said.getvalue())
            self.assertIn("üstteki hücre", said.getvalue())

    def test_an_experiment_waits_until_the_usual_state_is_learned(self):
        states, asked = iter(["muayene", "muayene", "sağlıklı"]), []

        def state(name):
            asked.append(next(states))
            return {"state": asked[-1]}

        def nothing_near(center):
            self.assertEqual(asked[-1], "sağlıklı")
            return 0

        run = SimpleNamespace(replay=SimpleNamespace(finished=False), lab=SimpleNamespace(storm=nothing_near),
                              hub=SimpleNamespace(get=state), check=lambda: None, done=False)
        with patch("src.streaming.show.time.sleep"), redirect_stdout(io.StringIO()):
            watch_storm(run, "DFW")
        self.assertEqual(asked, ["muayene", "muayene", "sağlıklı"])

    def test_story_of_a_late_flight_is_told_in_plain_words(self):
        with redirect_stdout(io.StringIO()):
            story = flight_story("2023-01-11", "ATL")
        self.assertIn("tahmin yapılır", story["ne oldu"].tolist()[0])
        self.assertEqual(story["ne oldu"].tolist()[-1].split(",")[0], "indi")
        self.assertTrue(any("hâlâ yerde" in said for said in story["ne oldu"]))
        self.assertEqual(story["saat"].tolist(), sorted(story["saat"]))

    def test_airport_table_waits_until_there_is_something_to_show(self):
        window = pd.DataFrame(dict(
            airport=["DFW", "ATL", "ORD", "DEN", "JFK"], window_end=["18:00"] * 5, departures=[12, 9, 8, 7, 5],
            mean_delay=[84.6, 71.0, 60.2, 44.0, 12.5], critical=[7, 5, 3, 2, 0]))
        answers = iter([window[:0], window[:1], window[:1], window, window])
        sink = SimpleNamespace(table=lambda count: next(answers))
        run = SimpleNamespace(sinks={"pencere": sink}, check=lambda: None, done=False)
        with patch("src.streaming.show.time.sleep"):
            table = airport_table(run)
        self.assertEqual(len(table), 5)
        self.assertEqual(table.iloc[0].tolist(), ["DFW", 12, 85, 7])

    def test_known_delays_are_counted_out_of_a_hundred(self):
        card = {"donmus": {"recall": 0.0398}, "canli": {"recall": 0.6305}}
        table = known_before(SimpleNamespace(report=lambda: {"karne": card}))
        self.assertEqual(table.iloc[0].tolist(), [4, 63])
        self.assertEqual(table.shape, (2, 2))

    def test_focus_table_keeps_only_real_changes(self):
        start = int(pd.Timestamp("2023-05-23 13:00").timestamp())
        said = [("yok", True, []), ("yok", True, []), ("bölge", False, ["IAH", "DFW"]), ("bölge", True, ["DFW", "IAH"]),
                ("bölge", True, ["IAH", "DFW"]), ("bölge", True, ["EWR", "LGA"]), ("ülke", True, [])]
        table = pd.DataFrame([dict(SLOT=start + 900 * i, scope=scope, sure=sure, core="".join(members[:1]), members=members,
                                   score=12.0, inside=4.04, outside=0.9) for i, (scope, sure, members) in enumerate(said)])
        with patch("src.streaming.live.read_pulse", lambda run_id, name: table):
            got = focus_table("koşu")
        self.assertEqual(got["odak"].tolist(), ["yok", "bölge: IAH, DFW", "bölge: DFW, IAH", "bölge: EWR, LGA", "ülke"])
        self.assertEqual(got["kesin mi"].tolist(), ["", "şüphe", "kesin", "kesin", "kesin"])
        self.assertEqual(got["karar anı (UTC)"][0], "13:25")           # dilim 13:15'te biter, su seviyesi 10 dakika

    def test_accounting_uses_every_message_really_sent(self):
        report = dict(gonderilen=dict(kopya=5000, bozuk=40, gelecek=2, hayalet=3), kopya_atilan=5000, karantina=42, dusen=3)
        self.assertTrue(accounting(report).tutuyor.all())
        self.assertFalse(accounting(dict(report, kopya_atilan=4999)).tutuyor.all())


class LagTests(unittest.TestCase):
    def test_lag_starts_when_the_slot_could_close(self):
        slot = int(pd.Timestamp("2023-01-11 11:15").timestamp())  # 11:30'da biter, su seviyesiyle 11:40'ta kapanabilir
        now = pd.Timestamp("2023-01-11 11:48").timestamp() * 1000
        self.assertEqual(closing_lags([slot, slot - 900], now, watermark_min=10, speed=240), [2.0, 5.75])


class WindowTableTests(unittest.TestCase):
    def table(self, *departures):
        """departures: (havalimanı, saat, gecikme). Her kalkış, Spark'taki gibi dört kayan pencereye girer."""
        windows, quarter = {}, pd.Timedelta(minutes=15)
        for airport, clock, delay in departures:
            first = pd.Timestamp(f"2023-01-11 {clock}").floor("15min") + quarter
            for step in range(4):
                windows.setdefault((airport, first + step * quarter), []).append(delay)
        rows = [SimpleNamespace(ORIGIN=airport, WINDOW_END=int(end.timestamp()), DEPARTURES=len(delays),
                                MEAN_DELAY=sum(delays) / len(delays), CRITICAL=sum(d > 60 for d in delays))
                for (airport, end), delays in windows.items()]
        sink = WindowSink()
        for row in rows:  # update modunda satırlar farklı yığınlarda gelir
            sink(SimpleNamespace(collect=lambda row=row: [row]), 0)
        return sink.table()

    def test_table_covers_the_last_hour_not_the_newest_window(self):
        table = self.table(("ATL", "11:30", 100), ("ATL", "12:10", 30), ("ATL", "12:40", 10), ("ATL", "12:58", 80))
        self.assertEqual(len(table), 1)
        row = table.iloc[0]
        self.assertEqual((f"{row.window_end:%H:%M}", row.departures, row.mean_delay, row.critical), ("13:00", 3, 40.0, 1))

    def test_single_flights_are_shown_only_while_no_airport_is_busy(self):
        quiet = [("PDX", "09:01", 161), ("ATL", "09:05", 5), ("ATL", "09:12", 7)]
        self.assertEqual(self.table(*quiet).airport.tolist(), ["PDX", "ATL"])
        self.assertEqual(self.table(*quiet, ("ATL", "09:14", 0)).airport.tolist(), ["ATL"])

    def test_airports_without_a_recent_departure_disappear(self):
        self.assertEqual(self.table(("SEA", "11:00", 50), ("ATL", "12:58", 5)).airport.tolist(), ["ATL"])
        self.assertEqual(len(self.table()), 0)


@unittest.skipUnless(TRAINED and broker.port_open(BOOTSTRAP), "Uçtan uca test için model ve açık bir Kafka gerekir")
class EndToEndTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.table, cls.predictions, cls.reports = invariance()

    def test_flaws_and_crash_do_not_change_a_single_prediction(self):
        rows = self.table.set_index("koşu")
        self.assertGreater(rows.tahmin["temiz"], 500)
        self.assertTrue(rows.çöktü["cokme"], "çökme deneyi çökmedi")
        self.assertTrue(rows.aynı_uçuşlar.all())
        self.assertLess(rows.en_büyük_fark.max(), 1e-9)

    def test_report_accounts_for_every_flaw(self):
        for kind in ("kusurlu", "cokme"):
            sent, report = self.reports[kind]["gonderilen"], self.reports[kind]
            self.assertEqual(report["karantina"], sent["bozuk"] + sent["gelecek"], kind)
        self.assertEqual(self.reports["kusurlu"]["dusen"], self.reports["kusurlu"]["gonderilen"]["hayalet"])
        self.assertEqual(self.reports["temiz"]["dusen"], 0)

    def test_first_batch_may_hold_a_message_older_than_the_start(self):
        from src.streaming.live import LiveRun

        # Bütün mesajlar tek yığına sığar. O yığında su seviyesi henüz yoktur, Spark 10:00 tarihli hayaletleri kendisi atmaz.
        run = LiveRun("2023-01-11 12:00", "2023-01-11 14:00", show=False, speed=None, trigger="0 seconds",
                      run_id=f"test-eski-{uuid.uuid4().hex[:6]}").prepare().start_producer()
        try:
            run.replay._thread.join(60)
            run.start_queries(("motor",)).wait(timeout=120, verbose=False)
            self.assertGreater(run.report()["tahmin"], 50)
            self.assertEqual(read_pulse(run.run_id).SLOT.min() * 1000, run.start_ms)
        finally:
            run.stop()
            run.spark.stop()

    def test_running_the_cell_twice_replaces_the_first_run(self):
        from src.streaming.live import LiveRun

        def begin(**options):
            run = LiveRun("2023-01-11 12:00", "2023-01-11 14:00", show=False, **options).prepare()
            return run.start_queries(("motor",)).start_producer()

        first = begin(speed=240, run_id=f"test-ilk-{uuid.uuid4().hex[:6]}")
        second = begin(speed=2400, run_id=f"test-ikinci-{uuid.uuid4().hex[:6]}")
        try:
            self.assertFalse(first.queries["motor"].isActive)
            self.assertTrue(first.replay.finished)
            second.wait(timeout=120, verbose=False)
            self.assertGreater(second.report()["tahmin"], 50)
        finally:
            second.stop()
            second.stop()  # ikinci kapatma zararsız olmalı
            second.spark.stop()


if __name__ == "__main__":
    unittest.main()
