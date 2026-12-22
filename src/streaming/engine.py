"""Salgın motoru: kapanan 15 dakikalık dilimleri sırayla işleyen saf hesap. Spark'a bağlı değildir.

Anahtarlar: "H:ATL" havalimanı, "S:DL" şirket, "U" ülke.
Dilim toplamları (SUMS), y gözlenen ve p donmuş modelin beklediği rötar sayısı:
  y1, p1  oradan kalkanlar        y2, p2  oraya inenler       y3, p3  oraya gelmekte olanlar
  c, m    iptal ve toplam uçuş    d, k    kalkış gecikmesi (dk) ve kalkan uçak sayısı
"""

import os
from dataclasses import astuple, dataclass
from pathlib import Path

import numpy as np

from src.streaming.settings import (
    CANCEL_BASE, CANCEL_TAU_H, GENERATION_H, GENERATION_LAGS, PRIOR_AIRPORT, PRIOR_CANCEL, PRIOR_WIDE,
    R_PRIOR, R_WINDOW, SLOT_MIN, TAUS_H,
)

SUMS = ("y1", "p1", "y2", "p2", "y3", "p3", "c", "m", "d", "k")
FEATURE_NAMES = [f"{signal}_{tau}s" for signal in ("kalkis", "varis", "gelen") for tau in TAUS_H]
FEATURE_NAMES += [f"iptal_{CANCEL_TAU_H}s"]
# Uçuşun gördüğü dört varlık: anahtar öneki ve uçuş kaydındaki sütun. "gelen" yalnız havalimanında anlamlıdır.
ROLES = {"K": ("H:", "ORIGIN"), "V": ("H:", "DEST"), "S": ("S:", "AIRLINE_CODE"), "U": ("U", None)}
ROLE_FEATURES = {role: [name for name in FEATURE_NAMES if role in "KV" or not name.startswith("gelen")] for role in ROLES}
FEATURES = [f"{role}_{name}" for role, names in ROLE_FEATURES.items() for name in names]
HISTORY = [SUMS.index(name) for name in ("y1", "p1", "d", "k", "y3", "p3", "c", "m")]  # dilim dilim saklananlar
SLOT_SECONDS = SLOT_MIN * 60
HOUR = 60 // SLOT_MIN

DECAY = np.exp(-SLOT_MIN / 60 / np.array(TAUS_H, float))
CANCEL_DECAY = np.exp(-SLOT_MIN / 60 / CANCEL_TAU_H)


def generation_weights(mean=GENERATION_H[0], sd=GENERATION_H[1]):
    """Bir rötarın yeni rötar doğurma olasılığının zamana dağılımı (gama), toplamı 1."""
    shape, scale = (mean / sd) ** 2, sd ** 2 / mean
    hours = (np.arange(GENERATION_LAGS) + 0.5) * SLOT_MIN / 60
    weights = hours ** (shape - 1) * np.exp(-hours / scale)
    return weights / weights.sum()


def gamma_interval(shape, rate, z=1.645):
    """Gama dağılımının %90 aralığı (Wilson–Hilferty yaklaşımı)."""
    spread = z / (3 * np.sqrt(shape))
    center = 1 - 1 / (9 * shape)
    low, high = shape * np.maximum(center - spread, 0) ** 3, shape * (center + spread) ** 3
    return low / rate, high / rate


def reproduction(y, p, weights):
    """R = son 2 saatteki rötar / önceki kuşağın tarifeye göre doğurması beklenen rötar.

    y ve p, son GENERATION_LAGS + R_WINDOW dilimi eskiden yeniye taşır. Beklenen p ile çarpıldığı için
    trafiğin artması R'yi tek başına yükseltmez.
    """
    risk = (y + 1) / (p + 1)
    expected = 0.0
    for back in range(R_WINDOW):
        now = y.shape[1] - 1 - back
        parents = risk[:, now - GENERATION_LAGS:now][:, ::-1]  # bir dilim önceden başlayarak geriye
        expected = expected + p[:, now] * (parents @ weights)
    shape, rate = R_PRIOR + y[:, -R_WINDOW:].sum(1), R_PRIOR + expected
    return shape / rate, *gamma_interval(shape, rate)


@dataclass(frozen=True)
class AlarmRule:
    """Alarm, ateş yüksek VE R'nin alt sınırı 1'in üstündeyken başlar. Ateş düşünce biter."""
    fever_on: float = 2.0
    fever_off: float = 1.3

    def next(self, active, fever, r_lo):
        return bool(fever >= self.fever_off) if active else bool(fever >= self.fever_on and r_lo > 1)


class Epidemic:
    def __init__(self, calibration=(1.0, 1.0), rule=AlarmRule()):
        self.calibration, self.rule = tuple(map(float, calibration)), rule
        self.slot = None
        self.index = {}
        self.memory = np.zeros((0, len(TAUS_H), 6))
        self.cancel = np.zeros((0, 2))
        self.history = np.zeros((0, GENERATION_LAGS + R_WINDOW, len(HISTORY)))
        self.alarm = np.zeros(0, dtype="int64")                      # başladığı dilim, yoksa 0
        self.prior = np.zeros(0)
        self._weights = generation_weights()

    # --- Durumu ilerletme ---
    def _rows(self, keys):
        new = [key for key in dict.fromkeys(keys) if key not in self.index]
        if new:
            first = len(self.index)
            self.index.update({key: first + i for i, key in enumerate(new)})
            for name in ("memory", "cancel", "history", "alarm"):
                old = getattr(self, name)
                setattr(self, name, np.concatenate([old, np.zeros((len(new), *old.shape[1:]), old.dtype)]))
            self._set_prior()
        return [self.index[key] for key in keys]

    def advance(self, slot, keys, sums):
        """Biten dilimin toplamlarını ekle. Önceki her şey üstel olarak unutulur."""
        if self.slot is not None and slot != self.slot + SLOT_SECONDS:
            raise ValueError(f"Dilim atlandı veya yinelendi: {self.slot + SLOT_SECONDS} beklenirken {slot} geldi.")
        self.slot = int(slot)
        real = [i for i, key in enumerate(keys) if key != "SAAT"]
        rows = self._rows([keys[i] for i in real])
        x = np.zeros((len(self.index), len(SUMS)))
        np.add.at(x, rows, np.asarray(sums, float)[real])
        departures, arrivals = self.calibration
        x[:, [1, 3, 5]] *= [departures, arrivals, departures]
        self.memory = self.memory * DECAY[None, :, None] + x[:, None, :6]
        self.cancel = self.cancel * CANCEL_DECAY + x[:, 6:8]
        self.history = np.concatenate([self.history[:, 1:], x[:, None, HISTORY]], axis=1)
        self._update_alarms()

    # --- Ölçümler ---
    @property
    def keys(self):
        return list(self.index)

    def _set_prior(self):
        self.prior = np.array([PRIOR_AIRPORT if key.startswith("H:") else PRIOR_WIDE for key in self.index])

    def features(self, keys):
        """Her anahtar için FEATURE_NAMES sırasıyla log-ateşler ve iptal oranı. Tanınmayan varlık normaldir (0)."""
        prior = self.prior[:, None, None]
        late, planned = self.memory[..., 0::2], self.memory[..., 1::2]
        fever = np.log((late + prior) / (planned + prior)).transpose(0, 2, 1).reshape(len(self.index), 6)
        canceled = self.cancel[:, 0] / (self.cancel[:, 1] + PRIOR_CANCEL)
        table = np.vstack([np.c_[fever, canceled], np.zeros(len(FEATURE_NAMES))])
        return table[[self.index.get(key, -1) for key in keys]]

    def flight_features(self, origins, dests, airlines):
        """Uçuş başına FEATURES sırasıyla 24 özellik. Motorun o anki durumunu okur."""
        n = len(origins)
        table = self.features([f"H:{x}" for x in origins] + [f"H:{x}" for x in dests] + [f"S:{x}" for x in airlines] + ["U"])
        blocks = {"K": table[:n], "V": table[n:2 * n], "S": table[2 * n:3 * n], "U": np.repeat(table[-1:], n, axis=0)}
        return np.hstack([blocks[role][:, [FEATURE_NAMES.index(name) for name in names]]
                          for role, names in ROLE_FEATURES.items()])

    def _measure(self, rows):
        shape = self.prior[rows] + self.memory[rows, 0, 0]
        rate = self.prior[rows] + self.memory[rows, 0, 1]
        low, high = gamma_interval(shape, rate)
        r, r_lo, r_hi = reproduction(self.history[rows, :, 0], self.history[rows, :, 1], self._weights)
        last = self.history[rows, -HOUR:].sum(1)
        return {
            "fever": shape / rate, "fever_lo": low, "fever_hi": high, "r": r, "r_lo": r_lo, "r_hi": r_hi,
            "late": last[:, 0], "expected": last[:, 1], "mean_delay": last[:, 2] / np.maximum(last[:, 3], 1),
            "departures": last[:, 3],
            "cancel_rate": self.cancel[rows, 0] / (self.cancel[rows, 1] + PRIOR_CANCEL),
        }

    def disruptions(self, hours):
        """Varlık başına son saatlerde aksayan (rötarlı veya iptal) uçuş ve tarifeye göre beklenen sayısı.

        Havalimanında oradan kalkanlar ve oraya gidecekler birlikte sayılır, çünkü fırtınada gelecek uçaklar da kalkış yerinde
        bekletilir.
        """
        y1, p1, _, _, y3, p3, canceled, flights = self.history[:, -hours * HOUR:].sum(1).T
        return y1 + y3 + canceled, p1 + p3 + CANCEL_BASE * flights

    def _update_alarms(self):
        wide = [row for key, row in self.index.items() if not key.startswith("H:")]
        if wide:
            now = self._measure(wide)
            for row, fever, r_lo in zip(wide, now["fever"], now["r_lo"]):
                active = self.rule.next(self.alarm[row] > 0, fever, r_lo)
                self.alarm[row] = (self.alarm[row] or self.slot) if active else 0

    def pulse(self, prefix=("S:", "U")):
        """Son dilim itibarıyla seçilen varlıkların nabzı."""
        keys = [key for key in self.index if key.startswith(prefix)]
        rows = [self.index[key] for key in keys]
        if not rows:
            return {}
        columns = {name: values.tolist() for name, values in self._measure(rows).items()}
        columns["alarm_since"] = self.alarm[rows].tolist()
        return {key: {name: values[i] for name, values in columns.items()} for i, key in enumerate(keys)}

    # --- Kalıcılık ---
    def save(self, path):
        """Önce geçici dosyaya yaz, sonra adını değiştir. Yarım kalmış durum dosyası oluşmaz."""
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_suffix(".tmp.npz")
        np.savez(temporary, keys=np.array(self.keys, dtype=str), slot=-1 if self.slot is None else self.slot,
                 memory=self.memory, cancel=self.cancel, history=self.history, alarm=self.alarm,
                 calibration=self.calibration, rule=astuple(self.rule))
        os.replace(temporary, path)

    @classmethod
    def load(cls, path):
        with np.load(path) as data:
            engine = cls(tuple(data["calibration"]), AlarmRule(*map(float, data["rule"])))
            engine.index = {str(key): i for i, key in enumerate(data["keys"])}
            engine.slot = int(data["slot"]) if data["slot"] >= 0 else None
            for name in ("memory", "cancel", "history", "alarm"):
                setattr(engine, name, data[name])
        engine._set_prior()
        return engine
