"""Deney masası: çalışan akışa canlı arıza veya fırtına verir. Teşhis buradan haber almaz, yalnız belirtileri görür.

Arızalar sonucu değiştirmez: fazladan mesajlar kopya veya bozuktur, sessizlik ve yavaşlık yalnız bekletir.
Fırtına ise kurgusal bir uçuş gecikmesidir. O koşunun sayıları gerçek sonuç sayılmaz ve pano bunu yazar.
"""

import threading
import time

import numpy as np

from src.streaming.events import MINUTE, flight_ids, to_events
from src.streaming.focus import distances
from src.streaming.settings import VERDICT_MIN

FAULTS = {"sel": "Mesaj seli", "dengesiz": "Dengesiz bölüm", "bozuk": "Bozuk veri", "sessiz": "Üretici sustu",
          "yavas": "Yavaş depolama"}
EXTRA_PER_SECOND = {"sel": 4000, "dengesiz": 2500, "bozuk": 250}
WRITE_DELAY_S, WRITE_WAIT_S = 6.0, 20   # yazma başına gecikme ve bir yazmaya denk gelmek için en uzun bekleme
FAULT_S = 12
STORM_H, STORM_KM = 3, 400
STORM_DELAY_MIN = (45, 150)


class Lab:
    def __init__(self, run, seed=7):
        self.run, self.rng = run, np.random.default_rng(seed)
        self.slowed_writes, self.active, self.log = 0, None, []
        self._lock, self._closing = threading.Lock(), threading.Event()

    def _note(self, **entry):
        """Yapılan deneyi günlüğe ve panoya yaz."""
        self.log.append(dict(entry, sim=self.run.sim_ms(), at=time.time()))
        self.run.hub.update(deney=dict(active=self.active, log=[e for e in self.log if e.get("name")][-6:]))

    def fault(self, name, seconds=FAULT_S):
        """Arızayı başlat ve beklemeden dön. Aynı anda tek arıza verilir."""
        if name not in FAULTS:
            raise ValueError(f"Bilinmeyen arıza: {name}. Seçenekler: {', '.join(FAULTS)}")
        with self._lock:
            if self.active or self.run.replay is None or self.run.replay.finished:
                return False
            self.active = name
        self._note(kind="arıza", name=name, title=FAULTS[name], seconds=seconds)
        threading.Thread(target=self._play, args=(name, seconds), name="deney", daemon=True).start()
        return True

    def _play(self, name, seconds):
        replay, end = self.run.replay, time.monotonic() + seconds
        self.slowed_writes = 0
        if name == "sessiz":
            replay.silence(seconds)

        def lasts():
            felt = name != "yavas" or self.slowed_writes or time.monotonic() > end + WRITE_WAIT_S
            return time.monotonic() < end or not felt

        while lasts() and not self._closing.is_set() and not replay.finished:
            if name in EXTRA_PER_SECOND:
                replay.burst(name, EXTRA_PER_SECOND[name] // 10)
            self._closing.wait(0.1)
        self.active = None
        self._note(kind="bitti")

    def slow_storage(self):
        """Motor her yazmadan önce çağırır. Arıza verilmemişse beklemeden döner."""
        if self.active == "yavas":
            self._closing.wait(WRITE_DELAY_S)
            self.slowed_writes += 1

    def _around(self, airport):
        """Fırtınanın altında kalan havalimanları, merkezden dışa doğru."""
        places = self.run.scan.places
        if airport not in places:
            return []
        served = set(self.run.flights.ORIGIN.astype(str))
        names = [airport] + sorted(name for name in places if name in served and name != airport)
        gaps = distances([places[name] for name in names])[0]
        return [names[i] for i in np.argsort(gaps, kind="stable") if gaps[i] <= STORM_KM]

    def storm(self, airport, hours=STORM_H):
        """Kurgusal fırtına: bölgeden kalkacak ve bölgeye gidecek uçuşlar yerde bekler. Etkilenen uçuş sayısını döndürür."""
        replay, flights, members = self.run.replay, self.run.flights, self._around(airport)
        if replay is None or replay.finished:
            return 0
        now = replay.clock.now() + MINUTE  # bu dakikanın mesajları yola çıkmış olabilir
        touches = flights.ORIGIN.isin(members) | flights.DEST.isin(members)
        leaves = flights.DEP_UTC + flights.DEP_DELAY.clip(upper=0) * MINUTE
        waiting = (leaves > now) & (flights.DEP_UTC < now + hours * 60 * MINUTE)
        on_time = (flights.CANCELLED == 0) & (flights.DEP_DELAY < VERDICT_MIN)
        chosen = flights[touches & waiting & on_time]
        if len(chosen):
            late = self.rng.integers(STORM_DELAY_MIN[0], STORM_DELAY_MIN[1] + 1, len(chosen))
            events = to_events(chosen.assign(DEP_DELAY=chosen.DEP_DELAY + late, ARR_DELAY=chosen.ARR_DELAY + late))
            events = events[(events.EVENT != "PLAN") & (events.EVENT_TIME < self.run.end_ms)]
            replay.replace(flight_ids(chosen), events)
            flights.loc[chosen.index, "DEP_DELAY"] += late  # ikinci bir fırtına aynı uçuşu yeniden geciktirmesin
            self._note(kind="fırtına", name=airport, title=f"{airport} fırtınası", members=members, flights=len(chosen),
                       hours=hours)
        return len(chosen)

    def stop(self):
        self._closing.set()
