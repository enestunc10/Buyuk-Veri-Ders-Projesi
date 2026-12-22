"""Üretici: gerçek uçuş olaylarını, seçilen hızda ve gerçek hayattaki kusurlarla Kafka'ya yayımlar."""

import heapq
import json
import threading
import time
from collections import Counter
from dataclasses import dataclass
from itertools import count

import numpy as np
import pandas as pd

from src.streaming.events import MINUTE, clock_events
from src.streaming.settings import BOOTSTRAP, DEFAULT_SPEED, PARTITIONS, SLOT_MIN, WATERMARK_MIN

TEN_YEARS = 10 * 365 * 24 * 60 * MINUTE
HOT_PARTITION = 1


@dataclass(frozen=True)
class Chaos:
    """Akışa eklenen kusurlar. Hiçbiri gerçek bir olayı silmez veya değiştirmez."""
    duplicates: float = 0.05     # iki kez gönderilen olayların payı
    delayed: float = 0.30        # yolda geciken olayların payı
    max_delay_min: float = 8.0   # en uzun gecikme, su seviyesinin altında kalmalı
    malformed: float = 0.002     # okunamayan veya geçersiz mesajların payı
    future: int = 2              # on yıl ileri tarihli mesaj
    ghosts: int = 3              # su seviyesinden çok geride kalmış mesaj


CLEAN = Chaos(0, 0, 0, 0, 0, 0)


class SimClock:
    """Sanal saat: 1 gerçek saniyede `speed` saniye ilerler, istenince bekler."""

    def __init__(self, start_ms, speed):
        self.start_ms, self.speed = start_ms, speed
        self._origin, self._paused_at, self._waited = time.monotonic(), None, 0.0

    def now(self):
        moment = self._paused_at if self._paused_at is not None else time.monotonic()
        return int(self.start_ms + (moment - self._origin - self._waited) * 1000 * self.speed)

    def pause(self):
        self._paused_at = self._paused_at if self._paused_at is not None else time.monotonic()

    def resume(self):
        if self._paused_at is not None:
            self._waited += time.monotonic() - self._paused_at
            self._paused_at = None


def encode(table):
    """Olayları JSON satırlarına çevir. Boş alanlar null, tam sayılar tam sayı kalır."""
    return table.to_json(orient="records", lines=True, force_ascii=False).splitlines() if len(table) else []


def _broken(value, style):
    """Geçerli bir mesajın dört farklı biçimde bozulmuş kopyası."""
    if style == 0:
        return value[:len(value) // 2]                       # yarıda kesilmiş
    message = json.loads(value)
    message["EVENT_ID"] += "#BOZUK"
    if style == 1:
        message["ORIGIN"] = None                             # eksik alan
    elif style == 2:
        message["EVENT"] = "UCTU"                            # tanımsız olay
    else:
        message["DISTANCE"] = -message["DISTANCE"]           # imkânsız değer
    return json.dumps(message)


class Replay:
    """[start, end) aralığındaki olayları yayımlar. speed=None olabildiğince hızlı gönderir."""

    def __init__(self, events, topic, start, end, speed=DEFAULT_SPEED, chaos=Chaos(), seed=42,
                 bootstrap=BOOTSTRAP, clock_every=1, partitions=PARTITIONS, gate=None, watermark_min=WATERMARK_MIN):
        if chaos.max_delay_min + 1.5 >= watermark_min:
            raise ValueError("Yayın gecikmesi su seviyesinden kısa olmalı, yoksa gerçek olaylar atılır.")
        self.topic, self.speed, self.bootstrap, self.gate = topic, speed, bootstrap, gate
        self.start_ms, self.end_ms = (pd.Timestamp(t).value // 10**6 for t in (start, end))
        self.counts, self.sent, self.failed, self.error = {}, 0, 0, None
        self.watermark_min = watermark_min
        self.clock = SimClock(self.start_ms, speed or 1)
        self._thread, self._stop = None, threading.Event()
        # Yayın sürerken yapılan müdahaleler
        self.producer, self.tally, self._lock = None, Counter(), threading.Lock()
        self._withdrawn, self._replacements, self._order, self._silent_until = set(), [], count(), 0.0
        self._build(events, chaos, np.random.default_rng(seed), clock_every, partitions)

    def _build(self, events, chaos, rng, clock_every, partitions):
        n = len(events)
        times, values, flights = events.EVENT_TIME.to_numpy("int64"), encode(events), events.FLIGHT_ID.tolist()
        late = rng.random(n) < chaos.delayed
        publish = times + np.where(late, rng.uniform(0, chaos.max_delay_min * MINUTE, n), 0).astype("int64")
        groups = [("olay", publish, values, flights)]

        copies = np.flatnonzero(rng.random(n) < chaos.duplicates)
        if len(copies):
            again = publish[copies] + rng.uniform(0, 1.5 * MINUTE, len(copies)).astype("int64")
            groups.append(("kopya", again, [values[i] for i in copies], [flights[i] for i in copies]))
        broken = np.flatnonzero(rng.random(n) < chaos.malformed)
        if len(broken):
            bodies = [_broken(values[i], style % 4) for style, i in enumerate(broken)]
            groups.append(("bozuk", publish[broken] + 1000, bodies, [flights[i] for i in broken]))

        def altered(rows, suffix, shift):
            table = events.iloc[rows].copy()
            table["EVENT_ID"] += suffix
            table["EVENT_TIME"] += shift
            return encode(table)

        if chaos.future and n:
            rows = np.sort(rng.integers(n // 4, max(n // 2, n // 4 + 1), chaos.future))
            groups.append(("gelecek", publish[rows], altered(rows, "#GELECEK", TEN_YEARS), [flights[i] for i in rows]))
        if chaos.ghosts and n:
            rows = np.sort(rng.integers(n // 2, n, chaos.ghosts))
            # Su seviyesi yığın başına ilerler. Biraz geç kalan mesaj, dilimi hâlâ açıksa kabul edilir.
            # Kesin atılması için yığının kapsadığı süreden de geride olmalıdır.
            lag = 20 * self.watermark_min * MINUTE
            groups.append(("hayalet", publish[rows], altered(rows, "#HAYALET", -lag), [flights[i] for i in rows]))

        tail = (SLOT_MIN + self.watermark_min + 20) * MINUTE  # son dilimler kapanana kadar saat sürer
        # Saat mesajı her bölüme ayrı gönderilir. Böylece hızlı okumada bölümler aynı ana kadar okunmuş olur.
        ticks = clock_events(pd.Timestamp(self.start_ms, unit="ms"),
                             pd.Timestamp(self.end_ms + tail, unit="ms"), clock_every)
        tick_values, tick_times = encode(ticks[["EVENT_ID", "EVENT", "EVENT_TIME"]]), ticks.EVENT_TIME.to_numpy("int64")
        for partition in range(partitions):
            marked = [v.replace("SAAT#", f"SAAT{partition}#", 1) for v in tick_values]
            groups.append(("saat", tick_times, marked, [partition] * len(ticks)))

        self.counts = {}
        for name, _, bodies, _ in groups:
            self.counts[name] = self.counts.get(name, 0) + len(bodies)
        publish = np.concatenate([g[1] for g in groups])
        order = np.argsort(publish, kind="stable")
        bodies = [v for g in groups for v in g[2]]
        targets = [t for g in groups for t in g[3]]
        labels = [g[0] for g in groups for _ in g[2]]
        self.publish_ms = publish[order]
        self.values = [bodies[i] for i in order]
        self.keys = ["SAAT" if isinstance(targets[i], int) else targets[i] for i in order]
        self.partitions = [targets[i] if isinstance(targets[i], int) else None for i in order]
        self.labels = [labels[i] for i in order]

    # --- Yayın ---
    def _delivered(self, error, _):
        if error is not None:
            self.failed += 1
            self.error = str(error)

    def _wait_until(self, moment):
        while not self._stop.is_set():
            if self.silent or (self.gate is not None and not self.gate(self.clock.now())):
                self.clock.pause()  # Spark geride kaldı, sanal saat onu bekler
                time.sleep(0.1)
                continue
            self.clock.resume()
            ahead = moment - self.clock.now()
            if ahead <= 0:
                return
            time.sleep(min(ahead / 1000 / self.speed, 0.05))

    def _connect(self):
        from confluent_kafka import Producer
        return Producer({
            "bootstrap.servers": self.bootstrap, "enable.idempotence": True, "acks": "all",
            "compression.type": "lz4", "linger.ms": 10, "queue.buffering.max.messages": 500_000,
            "message.timeout.ms": 30_000, "log_level": 2,
        })

    def _send(self, label, value, key, moment, partition=None):
        target = {} if partition is None else {"partition": partition}
        while True:
            try:
                self.producer.produce(self.topic, value, key, timestamp=int(moment), on_delivery=self._delivered, **target)
                break
            except BufferError:
                self.producer.poll(0.2)
        with self._lock:
            self.tally[label] += 1

    def run(self):
        # Enjekte edilen kayıtçı ile çevrimdışı oynatma Kafka kurulumu gerektirmez.
        try:
            from confluent_kafka import KafkaException
        except ModuleNotFoundError as exc:
            if exc.name != "confluent_kafka" or self.producer is None:
                raise
            KafkaException = ()
        self.clock = SimClock(self.start_ms, self.speed or 1)
        try:
            if self.producer is None:
                self.producer = self._connect()
            for i, moment in enumerate(self.publish_ms):
                if self.speed and moment > self.clock.now():
                    self.producer.poll(0)
                    self._wait_until(moment)
                if self._stop.is_set() or self.failed:
                    break
                self._send_replacements(moment)
                if not self._is_withdrawn(i):
                    self._send(self.labels[i], self.values[i], self.keys[i], moment, self.partitions[i])
                self.sent = i + 1
                if i % 1000 == 0:
                    self.producer.poll(0)
            self.producer.flush(30)
        except KafkaException as error:
            self.error = str(error)

    def start(self):
        thread = threading.Thread(target=self.run, name="uretici", daemon=True)
        thread.start()
        self._thread = thread  # başladıktan sonra: yoksa izleyici henüz başlamamış yayını bitmiş sanabilir
        return self

    def stop(self):
        self._stop.set()
        if self._thread:
            self._thread.join(35)

    # --- Çalışan akışa müdahale (deney masası) ---
    def replace(self, flights, events):
        """Bu uçuşların henüz yayımlanmamış olaylarını geri çek, yerlerine verilenleri koy. PLAN olayları kalır."""
        with self._lock:
            self._withdrawn.update(flights)
            for moment, value, flight in zip(events.EVENT_TIME, encode(events), events.FLIGHT_ID):
                heapq.heappush(self._replacements, (int(moment), next(self._order), value, flight))

    def _is_withdrawn(self, i):
        return (self.keys[i] in self._withdrawn and self.labels[i] in ("olay", "kopya")
                and '"EVENT":"PLAN"' not in self.values[i])

    def _send_replacements(self, until):
        while self._replacements and self._replacements[0][0] <= until:
            with self._lock:
                moment, _, value, flight = heapq.heappop(self._replacements)
            self._send("olay", value, flight, moment)

    def _recent(self, kind):
        """Son iki dakikanın yolda gecikmemiş mesajları. Kopyaları su seviyesine takılmaz, tekilleştirmede atılır."""
        last = self.sent
        now = self.publish_ms[last - 1] if last else 0
        for i in range(last - 1, -1, -1):
            if now - self.publish_ms[i] > 2 * MINUTE:
                return
            on_time = f'"EVENT_TIME":{self.publish_ms[i]}' in self.values[i]
            wanted = {"sel": self.labels[i] in ("olay", "saat"), "bozuk": self.labels[i] == "olay",
                      "dengesiz": self.partitions[i] == HOT_PARTITION}[kind]
            if on_time and wanted:
                yield i

    def burst(self, kind, amount):
        """Fazladan mesaj gönder. sel: son mesajların kopyaları. dengesiz: hepsi tek bölüme. bozuk: kalkış alanı silinmiş."""
        pool = list(self._recent(kind))
        for n in range(amount if pool else 0):
            i = pool[n % len(pool)]
            label, value = ("bozuk", _broken(self.values[i], 1)) if kind == "bozuk" else ("kopya", self.values[i])
            self._send(label, value, self.keys[i], self.publish_ms[i], self.partitions[i])
        self.producer.poll(0)

    def silence(self, seconds):
        """Üretici sussun: ne uçuş ne saat mesajı gider, sanal saat durur. Süre dolunca kaldığı yerden sürer."""
        self._silent_until = time.monotonic() + seconds

    @property
    def silent(self):
        return time.monotonic() < self._silent_until

    @property
    def finished(self):
        return self._thread is not None and not self._thread.is_alive()

    @property
    def sim_ms(self):
        """Sanal saatin şu anı. Yayın bittiyse son mesajın anı."""
        last = int(self.publish_ms[max(self.sent - 1, 0)])
        return last if self.finished or not self.speed else min(self.clock.now(), int(self.publish_ms[-1]))
