"""Canlı koşu: üretici, Kafka ve dört Spark sorgusunu birlikte yönetir.

    python -m src.streaming.live                            11 Ocak 2023 senaryosu, tarayıcıda pano
    python -m src.streaming.live --scenario 2023 --speed max   sekiz ayın tamamı
"""

import argparse
import json
import os
import statistics
import sys
import threading
import time
from dataclasses import dataclass

import pandas as pd
from pyspark.sql import functions as F

from src.config import BEST_MODEL_DIR
from src.streaming import broker, history, jobs
from src.streaming.doctor import Doctor
from src.streaming.engine import AlarmRule, Epidemic
from src.streaming.events import load_flights, require_data, to_events
from src.streaming.focus import FocusScan
from src.streaming.hub import Hub
from src.streaming.lab import Lab
from src.streaming.power import full_speed
from src.streaming.producer import CLEAN, Chaos, Replay
from src.streaming.settings import BOOTSTRAP, DEFAULT_SPEED, PACK, RUNS_DIR, STREAM_MODELS_DIR, WATERMARK_MIN, model_pair
from src.streaming.sinks import EngineSink, ScoreSink, WatchSink, WindowSink, write_json
from src.streaming.static_model import FrozenModel, load_pipeline

MAX_LAG_MIN = 90  # Spark sanal saatin bu kadar gerisinde kalırsa üretici bekler


@dataclass(frozen=True)
class Scenario:
    title: str
    start: str
    end: str


SCENARIOS = {
    "faa": Scenario("11 Ocak 2023 · uçuşların durduğu gün", "2023-01-11 08:00", "2023-01-11 20:00"),
    "southwest": Scenario("18 Nisan 2023 · Southwest'in durduğu gün", "2023-04-18 10:00", "2023-04-18 20:00"),
    "sakin": Scenario("23 Mayıs 2023 · sakin bir gün", "2023-05-23 13:00", "2023-05-24 02:00"),
    "2023": Scenario("Ocak–Ağustos 2023 · tamamı", "2022-12-31 12:00", "2023-09-02 00:00"),
}


class LiveRun:
    _active = None

    def __init__(self, start, end, title="", speed=DEFAULT_SPEED, chaos=Chaos(), run_id=None, seed=42,
                 watermark_min=WATERMARK_MIN, max_offsets=None, clock_every=1, crash_after=None, show=True,
                 trigger="1 second", bootstrap=BOOTSTRAP, resume=False):
        self.start, self.end = pd.Timestamp(start), pd.Timestamp(end)
        self.start_ms, self.end_ms = self.start.value // 10**6, self.end.value // 10**6
        self.title, self.speed, self.chaos, self.seed = title, speed, chaos, seed
        self.watermark_min, self.max_offsets, self.clock_every = watermark_min, max_offsets, clock_every
        self.crash_after, self.show, self.trigger = crash_after, show, trigger
        self.bootstrap, self.resume = bootstrap, resume
        self.run_id = run_id or f"{self.start:%Y%m%d}-{time.strftime('%H%M%S')}"
        self.folder = RUNS_DIR / self.run_id
        self.topics = {name: f"{name}-{self.run_id}" for name in ("ucus-olaylari", "tahminler", "karantina")}
        self.hub, self.queries, self.sinks = Hub(), {}, {}
        self.spark = self.replay = self.frozen = self.live_model = self.flights = None
        self.lab, self.doctor, self.probe = Lab(self), None, None
        self._stop, self._watcher, self._began = threading.Event(), None, None

    @classmethod
    def scenario(cls, name="faa", **options):
        chosen = SCENARIOS[name]
        return cls(chosen.start, chosen.end, title=chosen.title, **options)

    # 1. Kafka, Spark, modeller ve sıcak başlangıç
    def prepare(self, spark=None):
        require_data()
        temporal, models = model_pair()
        if models.is_relative_to(PACK) and (BEST_MODEL_DIR.exists() or STREAM_MODELS_DIR.exists()):
            print("models/ klasöründeki iki model eksik, eski veya ayrı eğitimlerden. Sunum paketindeki çift kullanılıyor.")
        if not all((models / name).exists() for name in ("reference.json", "usual.json")):
            raise FileNotFoundError(f"Canlı model yok: {STREAM_MODELS_DIR}\nDrive'dan models/streaming klasörünü kopyalayın "
                                    "veya eğitin: python -m src.streaming.train")
        if LiveRun._active not in (None, self):
            LiveRun._active.stop()  # defterde hücre yeniden çalıştırıldıysa önceki koşuyu kapat
        LiveRun._active = self
        self.broker = broker.ensure_broker(bootstrap=self.bootstrap)
        self.reference = json.loads((models / "reference.json").read_text(encoding="utf-8"))
        self.spark = spark or jobs.spark_session("YMH421-Stage3-RotarSalgini")
        self.airports = jobs.airport_table(self.spark)
        self.frozen = FrozenModel.load(temporal)
        if self.reference["frozen_uid"] != self.frozen.model.uid:
            raise ValueError("Canlı model farklı bir Aşama 2 modeliyle eğitilmiş. python -m src.streaming.train ile yenileyin.")
        self.live_model = load_pipeline(models / "live_model")
        usual = json.loads((models / "usual.json").read_text(encoding="utf-8"))
        self.scan = FocusScan(jobs.airport_places(), usual)
        # İki eşik de 2022'de belirlendi ve o yıl aynı sayıda alarm verdi.
        self.thresholds = {"donmus": self.frozen.alert_threshold, "canli": self.reference["live_threshold"]}

        initial = self.folder / "baslangic.npz"
        if not self.resume:
            if self.folder.exists():
                raise FileExistsError(f"Bu koşu adı kullanılmış: {self.run_id}")
            self.folder.mkdir(parents=True)
            history.warm_engine(self.spark, self.start, self.airports, self.frozen,
                                self.reference["calibration"], AlarmRule(*self.reference["alarms"]["engine"])).save(initial)
            broker.create_topics(self.topics.values(), self.bootstrap)
        self.initial = Epidemic.load(initial)
        full_speed()
        return self

    # 2. Dört sorgu
    def _stream(self, topic):
        return jobs.read_kafka(self.spark, self.topics[topic], self.bootstrap, self.max_offsets)

    def _launch(self, name, frame, sink, mode="append"):
        self.spark.sparkContext.setLocalProperty("spark.scheduler.pool", name)
        self.sinks[name] = sink
        self.queries[name] = (
            frame.writeStream.queryName(f"{name}_{self.run_id.replace('-', '_')}").outputMode(mode).foreachBatch(sink)
            .option("checkpointLocation", str(self.folder / "kontrol" / name))
            .trigger(processingTime=self.trigger).start())

    def event_stream(self):
        """Üç sorgunun ortak girişi: karantina → su seviyesi ve tekilleştirme → başlangıç sınırı."""
        events = jobs.deduplicate(jobs.valid(jobs.parse(self._stream("ucus-olaylari"))), self.watermark_min)
        return jobs.since(events, self.start_ms)

    def motor_stream(self):
        """Kafka'dan 15 dakikalık varlık özetlerine: olaylar → model → Map → Reduce."""
        return jobs.slot_sums(jobs.contributions(jobs.enrich(self.event_stream(), self.airports, self.frozen)))

    def score_stream(self):
        """Tahmin akışı ile sonuç akışını uçuş kimliğinde buluştur."""
        schema = "FLIGHT_ID string, PLAN_TIME long, P_FROZEN double, P_LIVE double"
        predictions = (
            self._stream("tahminler").select(F.from_json(F.col("value").cast("string"), schema).alias("t")).select("t.*")
            .withColumn("PLAN_TS", F.timestamp_millis("PLAN_TIME"))
            .withWatermark("PLAN_TS", f"{self.watermark_min} minutes").dropDuplicatesWithinWatermark(["FLIGHT_ID"]))
        return jobs.join_outcomes(predictions, jobs.outcomes(self.event_stream()))

    def start_queries(self, names=("gozcu", "pencere", "motor", "karne")):
        for name in names:
            if name == "gozcu":
                self._launch(name, jobs.parse(self._stream("ucus-olaylari")), WatchSink(self))
            elif name == "pencere":
                self._launch(name, jobs.sliding_delays(self.event_stream()), WindowSink(), mode="update")
            elif name == "motor":
                self._launch(name, self.motor_stream(), EngineSink(self, self.initial))
            else:
                self._launch(name, self.score_stream(), ScoreSink(self))
        if self.speed and {"gozcu", "motor"} <= set(self.queries):
            self.doctor = Doctor(beat_s=60 * self.clock_every / self.speed)
            self.probe = broker.PartitionEnds(self.topics["ucus-olaylari"], self.bootstrap)
        self.hub.update(kosu=self.run_id)
        self._watcher = threading.Thread(target=self._watch, name="izleyici", daemon=True)
        self._watcher.start()
        return self

    # 3. Üretici
    def start_producer(self):
        if self.resume:
            return self
        day = pd.Timedelta(days=1)
        self.flights = load_flights((self.start - 2 * day).date(), (self.end + day).date())
        events = to_events(self.flights)
        events = events[(events.EVENT_TIME >= self.start_ms) & (events.EVENT_TIME < self.end_ms)].reset_index(drop=True)
        motor = self.sinks.get("motor")
        gate = (lambda now: now - motor.slot_ms < MAX_LAG_MIN * 60_000) if self.speed and motor else None
        self.replay = Replay(events, self.topics["ucus-olaylari"], self.start, self.end, self.speed, self.chaos, self.seed,
                             self.bootstrap, self.clock_every, gate=gate, watermark_min=self.watermark_min)
        write_json(self.replay.counts, self.folder / "gonderilen.json")
        self._began = time.monotonic()
        self.replay.start()
        return self

    # --- İzleme ---
    def sim_ms(self):
        return self.replay.sim_ms if self.replay else self.start_ms

    def _watch(self):
        while not self._stop.wait(0.5):
            try:
                self.hub.update(akis=self.health())
                if self.doctor and self.replay:
                    self.hub.update(teshis=self.examine())
            except Exception:  # JVM kapanırken son okuma başarısız olabilir
                continue

    def examine(self):
        """Doktora yalnız dışarıdan görüleni ver: Kafka'daki bölüm sonları, okunan mesajlar, karantina ve süreler."""
        if self.replay.finished:
            self.doctor.discharge()
        counts, motor = self.sinks["gozcu"].counts, self.sinks["motor"]
        bad, running, now = sum(counts["quarantine"].values()), motor.running, time.monotonic()
        return self.doctor.look(now, self.probe.read(), messages_read(self.queries["motor"].lastProgress),
                                sum(counts["events"].values()) + bad, bad, motor.timing,
                                running and (running[0], now - running[1]))

    def health(self):
        queries = {}
        for name, query in self.queries.items():
            p = query.lastProgress
            if p:
                operators = p["stateOperators"]
                queries[name] = dict(
                    batch=p["batchId"], rows=p["numInputRows"],
                    seconds=round(p["durationMs"].get("triggerExecution", 0) / 1000, 2),
                    rate=round(p.get("processedRowsPerSecond") or 0), watermark=p.get("eventTime", {}).get("watermark"),
                    state=sum(o["numRowsTotal"] for o in operators))
        replay = self.replay
        paused = bool(replay and replay.clock._paused_at is not None)
        timing = self.sinks["motor"].timing if "motor" in self.sinks else None
        return dict(sim=self.sim_ms(), speed=self.speed, waiting=paused, silent=bool(replay and replay.silent),
                    write=timing and round(timing["write"], 1),
                    sent=sum(replay.tally.values()) if replay else 0, total=len(replay.values) if replay else 0,
                    engine=self.sinks["motor"].slot_ms if "motor" in self.sinks else None, queries=queries)

    def totals(self, name="motor"):
        """Sorgunun bütün yığınlarından düşen ve tekrarlanan satır sayısı."""
        progress = self.queries[name].recentProgress
        operators = [o for p in progress for o in p["stateOperators"]]
        busy = [p for p in progress if p["numInputRows"]]
        seconds = sorted(p["durationMs"]["triggerExecution"] / 1000 for p in busy)
        return dict(
            dusen=sum(o["numRowsDroppedByWatermark"] for o in operators),
            kopya_atilan=sum(o.get("customMetrics", {}).get("numDroppedDuplicateRows", 0) for o in operators),
            yigin=len(busy), ortanca_yigin_sn=round(seconds[len(seconds) // 2], 2) if seconds else None,
            islenen=sum(p["numInputRows"] for p in busy))

    def check(self):
        """Bir sorgu veya üretici durduysa nedenini bildir."""
        for name, query in self.queries.items():
            if query.exception() is not None:
                raise RuntimeError(f"{name} sorgusu durdu:\n{str(query.exception())[:2000]}")
        if self.replay is not None and self.replay.error:
            raise RuntimeError(f"Üretici mesaj gönderemedi: {self.replay.error}")

    @property
    def done(self):
        return "motor" in self.sinks and self.sinks["motor"].slot_ms >= self.end_ms

    def wait(self, timeout=3600, every=10, verbose=True):
        """Bütün dilimler işlenene kadar bekle."""
        limit, shown = time.monotonic() + timeout, 0
        while not self.done:
            self.check()
            if time.monotonic() > limit:
                raise TimeoutError("Akış beklenen sürede tamamlanmadı.")
            if verbose and time.monotonic() - shown > every:
                shown = time.monotonic()
                engine = pd.Timestamp(self.sinks["motor"].slot_ms, unit="ms")
                progress = self.hub.get("akis", {}).get("queries", {}).get("motor")
                print(f"motor {engine:%d.%m.%Y %H:%M} UTC · {progress}", flush=True)
            time.sleep(0.25)
        for name in ("gozcu", "karne"):
            if name in self.queries:
                self.queries[name].processAllAvailable()
        self.check()
        return self

    def report(self):
        # Deney masası fazladan mesaj göndermiş olabilir. Üretici bu süreçteyse gerçekten gönderdikleri sayılır.
        planned = json.loads((self.folder / "gonderilen.json").read_text(encoding="utf-8"))
        sent = dict(self.replay.tally) if self.replay else planned
        result = dict(kosu=self.run_id, gonderilen=sent, **self.totals())
        if "gozcu" in self.sinks:
            result["karantina"] = sum(self.sinks["gozcu"].counts["quarantine"].values())
        if "karne" in self.sinks:
            result["karne"] = self.sinks["karne"].card.summary()
        result["tahmin"] = len(read_predictions(self.run_id))
        if "motor" in self.sinks and self.sinks["motor"].lags:
            result["gecikme_sn"] = round(statistics.median(self.sinks["motor"].lags), 1)
        if self._began:
            result["sure_sn"] = round(time.monotonic() - self._began, 1)
        return result

    def stop(self):
        """Üreticiyi ve sorguları kapat. Birden çok kez çağrılabilir."""
        self._stop.set()
        self.lab.stop()
        if self.replay:
            self.replay.stop()
        for query in self.queries.values():
            try:
                query.stop()
            except Exception:  # JVM zaten kapanmış olabilir
                pass
        if self._watcher and self._watcher is not threading.current_thread():
            self._watcher.join(5)
        if self.probe:
            self.probe.close()
            self.probe = None
        if LiveRun._active is self:
            LiveRun._active = None


def messages_read(progress):
    """Sorgunun Kafka'dan bugüne kadar okuduğu mesaj sayısı."""
    end = progress["sources"][0]["endOffset"] if progress else None
    end = json.loads(end) if isinstance(end, str) else end
    return sum(sum(partitions.values()) for partitions in (end or {}).values())


def read_predictions(run_id):
    """Koşunun yazdığı bütün tahminler."""
    folder = RUNS_DIR / run_id / "tahminler"
    parts = [pd.read_parquet(path) for path in sorted(folder.glob("batch=*"), key=lambda p: int(p.name[6:]))]
    return pd.concat([p for p in parts if len(p)], ignore_index=True)


def read_pulse(run_id, name="nabiz"):
    """Koşunun yazdığı dilim dilim salgın ölçümleri. name="odak" odak taramasının sonuçlarını okur."""
    return pd.concat([pd.read_parquet(p) for p in sorted((RUNS_DIR / run_id / name).glob("*.parquet"))], ignore_index=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--scenario", choices=SCENARIOS, default="faa")
    parser.add_argument("--start")
    parser.add_argument("--end")
    parser.add_argument("--speed", default=str(DEFAULT_SPEED), help="hız çarpanı veya max")
    parser.add_argument("--clean", action="store_true", help="kusursuz akış")
    parser.add_argument("--run-id")
    parser.add_argument("--resume", action="store_true", help="aynı koşuya kontrol noktasından devam et")
    parser.add_argument("--crash-after", type=int, help="bu yığından sonra kendini çökert (deney)")
    parser.add_argument("--watermark", type=int, default=WATERMARK_MIN, help="dakika")
    parser.add_argument("--max-offsets", type=int)
    parser.add_argument("--clock-every", type=int, default=1, help="saat mesajı aralığı (dakika)")
    parser.add_argument("--queries", default="gozcu,pencere,motor,karne")
    parser.add_argument("--no-dashboard", action="store_true")
    args = parser.parse_args()
    chosen = SCENARIOS[args.scenario]
    run = LiveRun(
        args.start or chosen.start, args.end or chosen.end, title=chosen.title if not args.start else "",
        speed=None if args.speed == "max" else float(args.speed), chaos=CLEAN if args.clean else Chaos(), run_id=args.run_id,
        watermark_min=args.watermark, max_offsets=args.max_offsets, clock_every=args.clock_every,
        crash_after=args.crash_after, show=not args.no_dashboard, resume=args.resume,
        trigger="0 seconds" if args.speed == "max" else "1 second")
    try:
        run.prepare()
        if not args.no_dashboard:
            from src.streaming.dashboard import Dashboard
            print("Pano:", Dashboard(run).start().url, flush=True)
        if args.speed == "max":
            run.start_producer()
            while run.replay and not run.replay.finished:
                run.check()
                time.sleep(0.2)
        run.start_queries(args.queries.split(","))
        if args.speed != "max":
            run.start_producer()
        run.wait()
        print(json.dumps(run.report(), ensure_ascii=False), flush=True)
        if not args.no_dashboard and sys.stdin.isatty():
            input("Koşu bitti, pano açık kalıyor. Kapatmak için Enter'a basın.")
    except (KeyboardInterrupt, EOFError):
        print("Durduruluyor")
    except Exception as error:
        print(f"HATA: {error}", file=sys.stderr, flush=True)
        os._exit(1)
    run.stop()
    run.spark.stop()


if __name__ == "__main__":
    main()
