"""Geçmiş veriden eğitim özellikleri ve akışın sıcak başlangıç durumu.

Olay üretimi, Map/Reduce ve motor canlı akışla aynı fonksiyonlardır. Yalnız kaynak Kafka yerine tablodur.
"""

import numpy as np
import pandas as pd
from pyspark.sql import functions as F

from src.streaming import jobs
from src.streaming.engine import FEATURES, SUMS, AlarmRule, Epidemic
from src.streaming.events import clock_events, load_flights, to_events
from src.streaming.settings import SLOT_MIN

WARM_DAYS = 5  # 12 saatlik hafıza 5 günde binde birin altına iner
PLAN_COLUMNS = ["FLIGHT_ID", "FL_DATE", "AIRLINE_CODE", "ORIGIN", "DEST", "EVENT_TIME", "P_FROZEN", "LP_FROZEN"]


def window_events(start, end):
    """[start, end) aralığında gerçekleşen bütün olaylar ve her dilimi kapatan saat mesajları (UTC)."""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    day = pd.Timedelta(days=1)
    # Uzun uçuşların varışı ve UTC farkı için iki yana birer gün pay bırakılır.
    flights = load_flights((start - 2 * day).date(), (end + day).date())
    table = to_events(flights)
    first, last = start.value // 10**6, end.value // 10**6
    table = table[(table.EVENT_TIME >= first) & (table.EVENT_TIME < last)]
    clock = clock_events(start, end - pd.Timedelta(minutes=SLOT_MIN), every_min=SLOT_MIN)
    return pd.concat([table, clock.astype({"DELAY": "float64"})], ignore_index=True)


def events_frame(spark, events):
    """Olay tablosunu akıştaki şemayla Spark'a ver."""
    table = events.astype({"CRS_DEP_TIME": "Int32"})
    schema = jobs.EVENT_SCHEMA
    return spark.createDataFrame(table[schema.fieldNames()], schema).withColumn("EVENT_TS", F.timestamp_millis("EVENT_TIME"))


def slot_table(spark, events, airports, frozen):
    """Dilim toplamları ve dilimdeki PLAN'lar, SLOT sırasıyla tek tablo."""
    enriched = jobs.enrich(events_frame(spark, events), airports, frozen)
    slots = jobs.slot_sums(jobs.contributions(enriched))
    plan = [F.col(f"PLAN.{name}").alias(name) for name in PLAN_COLUMNS]
    return slots.select("SLOT", "KEY", *SUMS, *plan).toPandas().sort_values(["SLOT", "KEY"], ignore_index=True)


def iterate(slots):
    """Her dilim için (dilim, varlık anahtarları, toplamlar, PLAN satırları)."""
    starts, first = np.unique(slots.SLOT.to_numpy(), return_index=True)
    keys, sums = slots.KEY.to_numpy(), slots[list(SUMS)].to_numpy()
    is_plan = slots.FLIGHT_ID.notna().to_numpy()
    for slot, low, high in zip(starts, first, np.append(first[1:], len(slots))):
        plans = is_plan[low:high]
        yield int(slot), keys[low:high][~plans].tolist(), sums[low:high][~plans], np.flatnonzero(plans) + low


def walk(engine, slots, pulses=None):
    """Dilimleri sırayla işle. Uçuş, kendi dilimi motora eklenmeden önceki durumu görür."""
    origins, dests, airlines = (slots[name].to_numpy() for name in ("ORIGIN", "DEST", "AIRLINE_CODE"))
    found, order = [], []
    for slot, keys, sums, plans in iterate(slots):
        if len(plans):
            found.append(engine.flight_features(origins[plans], dests[plans], airlines[plans]))
            order.append(plans)
        engine.advance(slot, keys, sums)
        if pulses is not None:
            pulses.append({"SLOT": slot, **engine.pulse(("U",)).get("U", {})})
    if not order:
        return pd.DataFrame(columns=[*PLAN_COLUMNS, *FEATURES]).rename(columns={"EVENT_TIME": "PLAN_TIME"})
    plans = slots.loc[np.concatenate(order), PLAN_COLUMNS].reset_index(drop=True)
    features = pd.DataFrame(np.vstack(found), columns=FEATURES)
    return pd.concat([plans, features], axis=1).rename(columns={"EVENT_TIME": "PLAN_TIME"})


def warm_engine(spark, start, airports, frozen, calibration=(1.0, 1.0), rule=AlarmRule()):
    """Akış başlamadan önceki günleri işleyip motoru hazır durumda döndür."""
    start = pd.Timestamp(start)
    engine = Epidemic(calibration, rule)
    slots = slot_table(spark, window_events(start - pd.Timedelta(days=WARM_DAYS), start), airports, frozen)
    for slot, keys, sums, _ in iterate(slots):
        engine.advance(slot, keys, sums)
    return engine
