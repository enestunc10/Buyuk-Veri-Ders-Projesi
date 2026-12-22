"""Üretici: kusurlar tekrarlanabilir ve ölçülü, mesajlar şemaya uygun. Kafka gerektirmez."""

import json
import socket
import threading
import time
import unittest
from collections import Counter
from unittest.mock import patch

import numpy as np
import pandas as pd

from src.streaming import broker, events
from src.streaming.producer import CLEAN, Chaos, Replay, SimClock
from src.streaming.settings import PARTITIONS, WATERMARK_MIN

START, END = pd.Timestamp("2023-01-11 12:00"), pd.Timestamp("2023-01-11 18:00")


def table(count=1500):
    rng = np.random.default_rng(1)
    base = START.value // 10**6
    flights = pd.DataFrame(dict(
        FL_DATE=pd.Timestamp("2023-01-11"), AIRLINE_CODE="DL", FL_NUMBER=np.arange(count), ORIGIN="ATL", DEST="JFK",
        CRS_DEP_TIME=830, CRS_ELAPSED_TIME=90.0, DISTANCE=760.0, DEP_DELAY=rng.integers(-5, 60, count).astype(float),
        ARR_DELAY=rng.integers(-5, 60, count).astype(float), CANCELLED=0, DIVERTED=0,
        DEP_UTC=base + rng.integers(60, 200, count) * events.MINUTE))
    flights["ARR_UTC"] = flights.DEP_UTC + 90 * events.MINUTE
    out = events.to_events(flights)
    return out[out.EVENT_TIME < END.value // 10**6].reset_index(drop=True)


def replay(chaos=Chaos(), seed=42, **options):
    return Replay(table(), "konu", START, END, chaos=chaos, seed=seed, **options)


class ProducerTests(unittest.TestCase):
    def test_same_seed_gives_the_same_stream(self):
        first, again, other = replay(), replay(), replay(seed=7)
        self.assertEqual(first.values, again.values)
        np.testing.assert_array_equal(first.publish_ms, again.publish_ms)
        self.assertNotEqual(first.values, other.values)

    def test_clean_stream_is_exactly_the_events(self):
        source, stream = table(), replay(CLEAN)
        sent = [json.loads(v) for v in stream.values]
        flights = [m for m in sent if m["EVENT"] != "SAAT"]
        self.assertEqual([m["EVENT_ID"] for m in flights], source.EVENT_ID.tolist())
        self.assertIsInstance(flights[0]["CRS_DEP_TIME"], int)
        self.assertIsNone(next(m for m in flights if m["EVENT"] == "PLAN")["DELAY"])
        self.assertEqual(stream.counts, {"olay": len(source), "saat": len(sent) - len(source)})

    def test_flaws_are_added_without_losing_originals(self):
        source, stream = table(), replay()
        ids = Counter()
        for value in stream.values:
            try:
                ids[json.loads(value).get("EVENT_ID")] += 1
            except json.JSONDecodeError:
                pass
        self.assertTrue(all(ids[i] >= 1 for i in source.EVENT_ID))
        copies = sum(ids[i] - 1 for i in source.EVENT_ID)
        self.assertEqual(copies, stream.counts["kopya"])
        self.assertAlmostEqual(copies / len(source), Chaos().duplicates, delta=0.02)
        self.assertGreater(stream.counts["bozuk"], 0)
        self.assertEqual((stream.counts["gelecek"], stream.counts["hayalet"]), (Chaos().future, Chaos().ghosts))

    def test_real_events_never_outrun_the_watermark(self):
        stream, original = replay(), set(table().EVENT_ID)
        for published, value in zip(stream.publish_ms, stream.values):
            if '"EVENT_ID"' not in value or not value.endswith("}"):
                continue
            message = json.loads(value)
            wait = (published - message.get("EVENT_TIME", published)) / events.MINUTE
            if message.get("EVENT_ID") in original:
                self.assertTrue(0 <= wait < WATERMARK_MIN)
            elif str(message.get("EVENT_ID")).endswith("#HAYALET"):
                self.assertGreaterEqual(wait, 20 * WATERMARK_MIN)

    def test_clock_reaches_every_partition_until_all_slots_close(self):
        stream = replay(CLEAN)
        ticks = [(p, t) for p, t, k in zip(stream.partitions, stream.publish_ms, stream.keys) if k == "SAAT"]
        self.assertEqual({p for p, _ in ticks}, set(range(PARTITIONS)))
        self.assertGreaterEqual(max(t for _, t in ticks), END.value // 10**6 + 25 * events.MINUTE)
        self.assertTrue((np.diff(stream.publish_ms) >= 0).all())

    def test_clock_can_wait_for_a_slow_reader(self):
        now = [100.0]
        with patch("src.streaming.producer.time.monotonic", lambda: now[0]):
            clock = SimClock(start_ms=0, speed=60)
            now[0] += 2
            self.assertEqual(clock.now(), 120_000)
            clock.pause()
            now[0] += 10
            self.assertEqual(clock.now(), 120_000)
            clock.resume()
            now[0] += 1
            self.assertEqual(clock.now(), 180_000)

    def test_producer_waits_while_spark_is_behind(self):
        behind = threading.Event()
        behind.set()
        stream = replay(CLEAN, speed=1_000_000, gate=lambda now: not behind.is_set())
        stream.clock = SimClock(stream.start_ms, stream.speed)
        target, passed = stream.start_ms + 60_000, threading.Event()
        waiting = threading.Thread(target=lambda: (stream._wait_until(target), passed.set()), daemon=True)
        waiting.start()
        self.assertFalse(passed.wait(0.4), "Spark geride iken yayın sürdü")
        self.assertLess(stream.clock.now(), target + 60_000_000)
        behind.clear()
        self.assertTrue(passed.wait(2))


class FakeKafka:
    """Gönderilen mesajları listede tutar. Üreticinin kendisi gerçek koddur."""

    def __init__(self):
        self.sent = []

    def produce(self, topic, value, key, timestamp=0, on_delivery=None, partition=None):
        self.sent.append(dict(value=value, key=key, timestamp=timestamp, partition=partition))

    def poll(self, *_):
        return 0

    def flush(self, *_):
        return 0

    def messages(self):
        return [json.loads(m["value"]) for m in self.sent if m["value"].endswith("}")]


class InterventionTests(unittest.TestCase):
    """Çalışan akışa sonradan yapılan müdahaleler."""

    def published(self, stream, prepare=lambda stream: None):
        stream.speed, stream.producer = None, FakeKafka()
        prepare(stream)
        stream.run()
        return stream.producer

    def test_a_starting_producer_does_not_look_finished(self):
        stream, seen, start = replay(CLEAN), [], threading.Thread.start
        stream.speed, stream.producer = None, FakeKafka()

        def watched(thread):
            seen.append(stream.finished)  # izleyici tam bu anda bakarsa doktor akışı bitmiş sayardı
            start(thread)

        with patch.object(threading.Thread, "start", watched):
            stream.start()
        self.assertEqual(seen, [False])
        stream.stop()
        self.assertTrue(stream.finished)

    def test_tally_counts_what_was_really_sent(self):
        stream = replay()
        kafka = self.published(stream)
        self.assertEqual(dict(stream.tally), stream.counts)
        self.assertEqual(sum(stream.tally.values()), len(kafka.sent))

    def test_replaced_events_are_sent_once_and_in_time_order(self):
        source = table()
        flight = source[source.EVENT == "KALKTI"].FLIGHT_ID.iloc[100]
        changed = source[(source.FLIGHT_ID == flight) & (source.EVENT == "KALKTI")].copy()
        changed["EVENT_TIME"] += 40 * events.MINUTE
        changed["DELAY"] = 77.0
        stream = replay()
        kafka = self.published(stream, lambda s: s.replace([flight], changed))
        mine = [m for m in kafka.messages() if m.get("FLIGHT_ID") == flight and "#BOZUK" not in m["EVENT_ID"]]
        self.assertEqual({m["EVENT"] for m in mine}, {"PLAN", "KALKTI"})           # iniş olayları da geri çekildi
        self.assertEqual([m["DELAY"] for m in mine if m["EVENT"] == "KALKTI"], [77.0])
        times = [m["timestamp"] for m in kafka.sent]
        self.assertLessEqual(max(a - b for a, b in zip(times, times[1:])), events.MINUTE)
        self.assertEqual(sum(stream.tally.values()), len(kafka.sent))

    def test_flood_repeats_recent_messages_only(self):
        stream = replay(CLEAN)
        stream.producer, stream.sent = FakeKafka(), 900
        stream.burst("sel", 500)
        copies, recent = stream.producer.sent, set(stream.values[:900])
        self.assertEqual((len(copies), stream.tally["kopya"]), (500, 500))
        self.assertTrue({m["value"] for m in copies} <= recent)
        now = stream.publish_ms[899]
        self.assertLessEqual(now - min(m["timestamp"] for m in copies), 3 * events.MINUTE)

    def test_hot_key_lands_in_one_partition(self):
        stream = replay(CLEAN)
        stream.producer, stream.sent = FakeKafka(), 900
        stream.burst("dengesiz", 300)
        self.assertEqual(len({m["partition"] for m in stream.producer.sent}), 1)
        self.assertIsNotNone(stream.producer.sent[0]["partition"])

    def test_broken_schema_is_counted_as_broken(self):
        stream = replay(CLEAN)
        stream.producer, stream.sent = FakeKafka(), 900
        stream.burst("bozuk", 200)
        self.assertEqual(stream.tally["bozuk"], 200)
        self.assertTrue(all(m["ORIGIN"] is None for m in stream.producer.messages()))

    def test_silence_stops_the_clock_and_ends_by_itself(self):
        stream = replay(CLEAN, speed=1_000_000)
        stream.clock = SimClock(stream.start_ms, stream.speed)
        stream.silence(0.5)
        began = time.monotonic()
        stream._wait_until(stream.start_ms + 60_000)
        self.assertGreater(time.monotonic() - began, 0.4)
        self.assertFalse(stream.silent)


class BrokerTests(unittest.TestCase):
    def test_port_used_by_another_program_is_explained(self):
        with socket.create_server(("127.0.0.1", 0)) as other:
            address = f"127.0.0.1:{other.getsockname()[1]}"
            with self.assertRaisesRegex(RuntimeError, "başka bir program(.|\n)*YMH421_KAFKA"):
                broker.ensure_broker(bootstrap=address)

    def test_missing_everything_points_to_setup(self):
        with socket.create_server(("127.0.0.1", 0)) as free:
            address = f"127.0.0.1:{free.getsockname()[1]}"
        with patch.object(broker, "docker_ready", return_value=False), patch.object(broker, "native_ready", return_value=False):
            with self.assertRaisesRegex(RuntimeError, "setup_env"):
                broker.ensure_broker(bootstrap=address)


if __name__ == "__main__":
    unittest.main()
