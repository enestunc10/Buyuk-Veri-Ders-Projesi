"""Dört sorgunun foreachBatch işlevleri ve yığın numarasıyla saklanan durumları."""

import copy
import json
import os
import time
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from src.config import CRITICAL_DELAY_MIN
from src.streaming import history, jobs
from src.streaming.engine import FEATURE_NAMES, FEATURES, SLOT_SECONDS, SUMS, Epidemic
from src.streaming.scorecard import BINS, Scorecard
from src.streaming.settings import HORIZON_MIN, VERDICT_MIN

PREDICTION = ["FLIGHT_ID", "FL_DATE", "AIRLINE_CODE", "ORIGIN", "DEST", "PLAN_TIME", "P_FROZEN", "P_LIVE"]
PULSE_COLUMNS = ["SLOT", "fever", "fever_lo", "fever_hi", "r", "r_lo", "r_hi", "late", "expected", "mean_delay", "cancel_rate",
                 "alarm_since"]


class BatchState:
    """foreachBatch durumunu yığın numarasıyla saklar.

    Spark, çökmeden önce tamamlanmamış yığını aynı numarayla yeniden çalıştırır. Durum her zaman bir önceki
    yığının sonundan başlatıldığı için aynı veri iki kez sayılmaz.
    """

    def __init__(self, folder, initial, load, save, suffix, keep=10):
        self.folder, self.load, self.save, self.suffix, self.keep = Path(folder), load, save, suffix, keep
        self.folder.mkdir(parents=True, exist_ok=True)
        self._batch, self._state, self._initial = None, None, initial

    def _path(self, batch_id):
        return self.folder / f"{batch_id:08d}{self.suffix}"

    def before(self, batch_id):
        if self._batch is not None and self._batch == batch_id - 1:
            return copy.deepcopy(self._state)
        if batch_id == 0:
            return copy.deepcopy(self._initial)
        if not self._path(batch_id - 1).exists():
            raise FileNotFoundError(f"{batch_id - 1}. yığının durum dosyası yok: {self.folder}")
        return self.load(self._path(batch_id - 1))

    def latest(self):
        """Diske yazılmış son durum. Yeniden başlatılan süreç sayaçlarını buradan sürdürür."""
        saved = sorted(self.folder.glob(f"*{self.suffix}"))
        return self.load(saved[-1]) if saved else copy.deepcopy(self._initial)

    def commit(self, batch_id, state):
        self.save(state, self._path(batch_id))
        self._batch, self._state = batch_id, state
        self._path(batch_id - self.keep).unlink(missing_ok=True)


def write_json(data, path):
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(data, ensure_ascii=False), encoding="utf-8")
    os.replace(temporary, path)


def to_kafka(frame, key, topic, bootstrap):
    (frame.select(key.cast("string").alias("key"), F.to_json(F.struct(*frame.columns)).alias("value"))
     .write.format("kafka").option("kafka.bootstrap.servers", bootstrap).option("topic", topic).save())


def closing_lags(slots, sim_ms, watermark_min, speed):
    """Dilimlerin kapanabildiği andan sonucun yazıldığı ana kadar geçen gerçek süre (saniye)."""
    return [(sim_ms - (int(slot) + SLOT_SECONDS) * 1000 - watermark_min * 60_000) / 1000 / speed for slot in slots]


class EngineSink:
    """Motor: kapanan dilimleri salgın durumuna işler, dilimdeki uçuşları puanlar ve yazar."""

    def __init__(self, run, initial):
        self.run = run
        self.state = BatchState(run.folder / "durum" / "motor", initial, Epidemic.load, Epidemic.save, ".npz")
        slot = self.state.latest().slot
        self.slot_ms = (slot + SLOT_SECONDS) * 1000 if slot is not None else run.start_ms  # işlenen son dilimin sonu
        self.national, self.alarms, self.lags, self.focus, self.timing = [], [], [], None, None
        self.planned = []  # panoda gösterilecek: puanlanmış, kalkmayı bekleyen uçuşlar
        self.running = None  # süren iş ve başladığı an, doktor için

    def __call__(self, batch, batch_id):
        engine, began = self.state.before(batch_id), time.monotonic()
        self.running = ("hesap", began)
        batch = batch.persist()
        try:
            # Sürücüye yalnız dilim ve varlık başına tek satırlık özet gelir, uçuşlar işçilerde kalır.
            sums = batch.filter("PLAN IS NULL").select("SLOT", "KEY", *SUMS).toPandas()
            computed = time.monotonic()
            self.running = ("yazma", computed)
            if len(sums):
                states, pulses, foci = self._advance(engine, sums.sort_values(["SLOT", "KEY"], ignore_index=True))
                self._score(batch, states, batch_id)
                self.run.lab.slow_storage()  # deney masasının arızası, olağan hâlde beklemez
                self._write(foci, "odak", batch_id)
                self._write_pulse(pulses, batch_id)
                self._show(engine)
                self.timing = dict(batch=batch_id, compute=computed - began, write=time.monotonic() - computed)
                if self.run.speed:
                    self.lags += closing_lags(sums.SLOT.unique(), self.run.sim_ms(), self.run.watermark_min, self.run.speed)
        finally:
            batch.unpersist()
            self.running = None
        if self.run.crash_after == batch_id:
            # En kötü an: çıktı yazıldı, Spark yığını henüz tamamlanmış saymıyor.
            print(f"{batch_id}. yığında bilerek çökertiliyor", flush=True)
            self.run.spark._jvm.java.lang.Runtime.getRuntime().halt(1)
        self.state.commit(batch_id, engine)
        if engine.slot is not None:
            self.slot_ms = max(self.slot_ms, (engine.slot + SLOT_SECONDS) * 1000)

    def _advance(self, engine, sums):
        states, pulses, foci = [], [], []
        for slot, keys, values, _ in history.iterate(sums.assign(FLIGHT_ID=None)):
            before = pd.DataFrame(engine.features(engine.keys), columns=FEATURE_NAMES)
            before.insert(0, "KEY", engine.keys)
            before.insert(0, "SLOT", slot)
            states.append(before)
            engine.advance(slot, keys, values)
            self.focus = self.run.scan.find(engine)
            foci.append({"SLOT": slot, **self.focus})
            # Ülke ve şirketler her dilimde, havalimanları saat başında kaydedilir.
            prefixes = ("U", "S:", "H:") if (slot + SLOT_SECONDS) % 3600 == 0 else ("U", "S:")
            pulses += [{"SLOT": slot, "KEY": key, **row} for key, row in engine.pulse(prefixes).items()
                       if not key.startswith("H:") or row["expected"] > 0]
        return pd.concat(states, ignore_index=True), pulses, foci

    def _score(self, batch, states, batch_id):
        run = self.run
        plans = jobs.attach_features(run.spark, batch, states).withColumnRenamed("EVENT_TIME", "PLAN_TIME")
        scored = (run.live_model.transform(plans).withColumn("P_LIVE", vector_to_array("probability")[1])
                  .select(*PREDICTION, *FEATURES).coalesce(1).persist())
        try:
            # Aynı yığın yeniden çalışırsa kendi klasörünün üzerine yazar. Tekrar kayıt oluşmaz.
            scored.write.mode("overwrite").parquet(str(run.folder / "tahminler" / f"batch={batch_id}"))
            to_kafka(scored.select(*PREDICTION), F.col("FLIGHT_ID"), run.topics["tahminler"], run.bootstrap)
            if run.show:
                fresh = scored.select(*PREDICTION).orderBy(F.desc("P_LIVE")).toPandas()
                self.planned += [(r.PLAN_TIME + HORIZON_MIN * 60_000, r.ORIGIN, r.DEST, r.AIRLINE_CODE)
                                 for r in fresh.itertuples()]
                if len(fresh):
                    run.hub.update(riskli=fresh.head(12).to_dict("records"))
        finally:
            scored.unpersist()

    def _write(self, rows, name, batch_id):
        folder = self.run.folder / name
        folder.mkdir(exist_ok=True)
        path = folder / f"{batch_id:08d}.parquet"
        pq.write_table(pa.Table.from_pandas(pd.DataFrame(rows), preserve_index=False), path.with_suffix(".tmp"))
        os.replace(path.with_suffix(".tmp"), path)

    def _write_pulse(self, pulses, batch_id):
        self._write(pulses, "nabiz", batch_id)
        for row in pulses:
            if row["KEY"] == "U":
                self.national.append({name: row[name] for name in PULSE_COLUMNS})
            previous = next((a for a in reversed(self.alarms) if a["key"] == row["KEY"] and a["end"] is None), None)
            if row["alarm_since"] and previous is None:
                self.alarms.append(dict(key=row["KEY"], start=row["SLOT"], end=None, fever=row["fever"], r=row["r"],
                                        peak=row["fever"]))
            elif previous is not None:
                previous["peak"] = max(previous["peak"], row["fever"])
                previous["end"] = None if row["alarm_since"] else row["SLOT"]

    def _waiting(self):
        """Odağa bağlı olup henüz planlı kalkış saati gelmemiş uçuşlar. Uyarılması gereken yolcular bunlardadır."""
        now, focus = self.run.sim_ms(), self.focus
        self.planned = [flight for flight in self.planned if flight[0] > now]
        members = set(focus["members"])
        return {"yok": 0, "ülke": len(self.planned), "şirket": sum(airline == focus["core"] for *_, airline in self.planned),
                "bölge": sum(bool({origin, dest} & members) for _, origin, dest, _ in self.planned)}[focus["scope"]]

    def _show(self, engine):
        if not self.run.show:
            return
        airports = [[key[2:], round(v["fever"], 2), round(v["fever_lo"], 2), round(v["expected"], 2), int(v["late"])]
                    for key, v in engine.pulse(("H:",)).items() if v["expected"] > 0 or v["fever"] > 1.2]
        airlines = [[key[2:], round(v["fever"], 2), round(v["r"], 2), round(v["r_lo"], 2), round(v["expected"], 1),
                     int(v["late"])] for key, v in engine.pulse(("S:",)).items()]
        self.run.hub.update(nabiz=dict(slot=engine.slot, airports=airports, airlines=airlines),
                            ulke=self.national[-400:], alarmlar=self.alarms[-20:],
                            odak=dict(self.focus, slot=engine.slot, waiting=self._waiting()))


class WatchSink:
    """Gözcü: karantinayı ayırır, rötarlı kalkışları ve kritik gecikmeleri anında bildirir."""

    def __init__(self, run):
        self.run = run
        self.state = BatchState(run.folder / "durum" / "gozcu", {"events": {}, "quarantine": {}},
                                lambda p: json.loads(p.read_text(encoding="utf-8")), write_json, ".json")
        self.counts = self.state.latest()
        self.flying, self.critical, self.examples = {}, [], []

    def __call__(self, batch, batch_id):
        counts = self.state.before(batch_id)
        batch = batch.persist()
        try:
            for row in batch.groupBy("EVENT", "REASON").count().collect():
                group, name = ("quarantine", row.REASON) if row.REASON else ("events", row.EVENT)
                counts[group][name] = counts[group].get(name, 0) + row["count"]
            bad = jobs.quarantined(batch).withColumn("PUBLISHED", F.col("PUBLISHED").cast("string"))
            examples = bad.limit(3).collect()
            if examples:
                to_kafka(bad, F.col("REASON"), self.run.topics["karantina"], self.run.bootstrap)
                self.examples = ([dict(reason=r.REASON, raw=r.RAW[:160]) for r in examples] + self.examples)[:6]
            if self.run.show:
                self._late_departures(batch)
        finally:
            batch.unpersist()
        self.state.commit(batch_id, counts)
        self.counts = counts
        self.run.hub.update(gozcu=dict(counts=counts, examples=self.examples))

    def _late_departures(self, batch):
        late = batch.filter(F.col("REASON").isNull() & (F.col("EVENT") == "KALKTI") & (F.col("DELAY") >= VERDICT_MIN))
        for r in late.select("FLIGHT_ID", "AIRLINE_CODE", "ORIGIN", "DEST", "EVENT_TIME", "CRS_ELAPSED_TIME", "DELAY").collect():
            if r.FLIGHT_ID not in self.flying:
                arrival = r.EVENT_TIME + int((r.CRS_ELAPSED_TIME or 120) * 60_000)
                self.flying[r.FLIGHT_ID] = [r.ORIGIN, r.DEST, r.EVENT_TIME, arrival, int(r.DELAY), r.AIRLINE_CODE]
                if r.DELAY > CRITICAL_DELAY_MIN:
                    self.critical.append(dict(flight=r.FLIGHT_ID, time=r.EVENT_TIME, delay=int(r.DELAY)))
        now = self.run.sim_ms()
        self.flying = {k: v for k, v in self.flying.items() if v[3] > now - 600_000}
        self.run.hub.update(ucuslar=list(self.flying.values())[-400:],
                            kritik=dict(total=len(self.critical), last=self.critical[-6:]))


class WindowSink:
    """Canlı pencere: havalimanlarının son 60 dakikası.

    Bir kalkış dört kayan pencereye birden girer. En geç biten pencere daha yeni başlamıştır.
    Son bir saati kapsayan pencere, ondan 45 dakika önce bitendir.
    """

    def __init__(self):
        self.windows = {}  # (havalimanı, pencere sonu) → Spark'ın verdiği son değer

    def _current(self):
        return max(end for _, end in self.windows) - 3 * SLOT_SECONDS

    def __call__(self, batch, _):
        for r in batch.collect():
            self.windows[r.ORIGIN, r.WINDOW_END] = dict(
                airport=r.ORIGIN, window_end=pd.Timestamp(r.WINDOW_END, unit="s"), departures=r.DEPARTURES,
                mean_delay=round(r.MEAN_DELAY, 1), critical=r.CRITICAL)
        if self.windows:
            current = self._current()
            self.windows = {key: row for key, row in self.windows.items() if key[1] >= current}

    def table(self, count=10):
        rows = [row for (_, end), row in self.windows.items() if end == self._current()]
        table = pd.DataFrame(rows, columns=["airport", "window_end", "departures", "mean_delay", "critical"])
        busy = table[table.departures >= 3]
        table = busy if len(busy) else table  # gece az uçuş varken tablo boş kalmasın
        return table.sort_values("mean_delay", ascending=False).head(count).reset_index(drop=True)


class ScoreSink:
    """Karne: sonucu belli olan tahminleri iki modelin puan sayımlarına ekler."""

    def __init__(self, run):
        self.run = run
        self.state = BatchState(run.folder / "durum" / "karne", Scorecard(),
                                lambda p: Scorecard.from_dict(json.loads(p.read_text(encoding="utf-8"))),
                                lambda card, p: write_json(card.to_dict(), p), ".json")
        self.card, self.history = self.state.latest(), []

    def __call__(self, batch, batch_id):
        card = self.state.before(batch_id)

        def scored(model, column):
            box = F.least(F.floor(F.col(column) * BINS), F.lit(BINS - 1))
            alert = F.col(column) > self.run.thresholds[model]
            return F.struct(F.lit(model).alias("model"), box.alias("box"), alert.alias("alert"), F.col(column).alias("p"))

        both = F.explode(F.array(scored("donmus", "P_FROZEN"), scored("canli", "P_LIVE"))).alias("s")
        rows = (batch.select("LABEL", both).groupBy("s.model", "s.box", "s.alert", "LABEL")
                .agg(F.count("*").alias("n"), F.sum("s.p").alias("expected")).collect())
        card.add([(r.model, r.box, r.alert, r.LABEL, r.n, r.expected) for r in rows])
        self.state.commit(batch_id, card)
        self.card = card
        if rows:
            summary = card.summary()
            measure = "roc_auc" if self.run.end - self.run.start > pd.Timedelta(days=2) else "recall"
            self.history.append([self.run.sim_ms(), summary["canli"]["n"],
                                 summary["donmus"][measure], summary["canli"][measure]])
            self.run.hub.update(karne=dict(summary=summary, history=self.history[-400:]))
