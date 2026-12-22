"""Odak taraması: aksayan uçuşlar hangi bölgede veya şirkette toplanıyor?

Kulldorff'un tarama istatistiği (1997). Sağlık kurumları salgının çıktığı yeri böyle arar: haritada büyüyen daireler çizilir,
içerideki oranın dışarıdakinden yüksek olduğunu en güçlü biçimde gösteren daire seçilir. Biz her havalimanının çevresini ve her
şirketi deneriz. Odak çıkarılınca ülke hâlâ ateşliyse sorun tek bir yerde değildir, ülke çapındadır.
"""

import numpy as np

from src.streaming.settings import (
    FOCUS_AIRPORTS, FOCUS_RADIUS_KM, FOCUS_SIGNIFICANT, FOCUS_SIZE_PENALTY, FOCUS_SUSPECT, FOCUS_WINDOWS_H, USUAL_WEIGHT,
)

NOTHING = dict(scope="yok", sure=True, core="", members=[], score=0.0, inside=1.0, outside=1.0, cases=0.0, expected=0.0, hours=0)


def likelihood_ratio(cases, expected, total):
    """Odak varsa ile yoksa arasındaki log-olabilirlik farkı. Beklenenlerin ülke toplamı `total` kadardır."""
    with np.errstate(divide="ignore", invalid="ignore"):
        inside = np.where(cases > 0, cases * np.log(cases / expected), 0)
        outside = np.where(total > cases, (total - cases) * np.log((total - cases) / (total - expected)), 0)
    return np.where((cases > expected) & (expected > 0) & (expected < total), inside + outside, 0)


def usual_levels(totals):
    """Varlıkların olağan aksama düzeyi, ülkeye göre. Hep çok rötar yapan şirket her gün odak sayılmasın diye gerekir.

    totals: {anahtar: (aksayan, beklenen)}, bir yılın toplamı.
    """
    country = totals["U"][0] / totals["U"][1]
    return {key: round((USUAL_WEIGHT + cases / country) / (USUAL_WEIGHT + expected), 4)
            for key, (cases, expected) in totals.items()}


def distances(places):
    """(enlem, boylam) çiftleri arasındaki uzaklık, km."""
    lat, lon = np.radians(np.array(places, float).reshape(-1, 2)).T
    a = np.sin((lat[:, None] - lat) / 2) ** 2 + np.cos(lat[:, None]) * np.cos(lat) * np.sin((lon[:, None] - lon) / 2) ** 2
    return 2 * 6371 * np.arcsin(np.sqrt(np.clip(a, 0, 1)))


class FocusScan:
    """places: {"ATL": (enlem, boylam)}. usual: usual_levels çıktısı. Motorun durumunu okur, değiştirmez."""

    def __init__(self, places, usual=None):
        self.places, self.usual, self._size = places, usual or {}, -1

    def _layout(self, engine):
        """Motorda yeni varlık görüldükçe satırları ve komşulukları yeniden kur."""
        if len(engine.index) == self._size:
            return
        self._size, keys = len(engine.index), engine.keys
        self.airports = [i for i, key in enumerate(keys) if key.startswith("H:") and key[2:] in self.places]
        self.airlines = [i for i, key in enumerate(keys) if key.startswith("S:")]
        self.names, self.country = np.array([key[2:] for key in keys]), engine.index.get("U")
        self.level = np.array([self.usual.get(key, 1.0) for key in keys])
        gaps = distances([self.places[self.names[i]] for i in self.airports])
        self.near = np.argsort(gaps, axis=1, kind="stable")[:, :FOCUS_AIRPORTS]     # kendisi ve en yakın komşuları
        self.within = np.take_along_axis(gaps, self.near, 1) <= FOCUS_RADIUS_KM

    def _region(self, cases, expected, total):
        """Bütün daireler bir kerede: komşuların birikimli toplamı."""
        inside, planned = (np.cumsum(np.where(self.within, values[self.near], 0), 1) for values in (cases, expected))
        busy = np.maximum(np.cumsum(self.within & (expected[self.near] > 0.05), 1), 1)
        ratio = np.where(self.within, likelihood_ratio(np.minimum(inside, total), planned, total), 0)
        score = np.where(ratio > 0, ratio - FOCUS_SIZE_PENALTY * np.log(busy), 0)
        center, last = np.unravel_index(np.argmax(score), score.shape)
        circle = self.near[center, :last + 1]
        circle = circle[np.argsort(expected[circle] - cases[circle], kind="stable")]      # en çok aksayan başta
        members = [str(self.names[self.airports[i]]) for i in circle if cases[i] > expected[i]]
        return dict(scope="bölge", members=members, score=float(ratio[center, last]), rank=float(score[center, last]),
                    cases=float(min(inside[center, last], total)), expected=float(planned[center, last]))

    def _airline(self, cases, expected, total):
        ratio = likelihood_ratio(cases, expected, total)
        best = int(np.argmax(ratio))
        return dict(scope="şirket", members=[str(self.names[self.airlines[best]])], score=float(ratio[best]),
                    rank=float(ratio[best]), cases=float(cases[best]), expected=float(expected[best]))

    def find(self, engine):
        """En olası odak: ülke, bölge, şirket veya yok. inside ve outside, beklenenin kaç katı olduğunu söyler.

        sure=False, işaretin henüz şüphe düzeyinde olduğunu gösterir.
        """
        self._layout(engine)
        best = None
        for hours in FOCUS_WINDOWS_H if self.country is not None and self.airports and self.airlines else ():
            cases, expected = engine.disruptions(hours)
            expected = expected * self.level
            total, planned = cases[self.country], expected[self.country]
            if total < 5 or planned <= 0:
                continue
            for part, search, touches in ((self.airports, self._region, 2), (self.airlines, self._airline, 1)):
                # Beklentiler ülkenin aksama toplamına ölçeklenir. Uçuş iki havalimanına, tek şirkete dokunur.
                share = expected[part] * (touches / expected[part].sum())
                found = search(cases[part], share * total, total)
                if best is None or found["rank"] > best["rank"]:
                    best = dict(found, hours=hours, total=float(total), planned=float(planned))
        return self._judge(best, engine.rule.fever_on) if best else dict(NOTHING)

    def _judge(self, best, nationwide):
        total, planned = best["total"], best["planned"]
        inside_planned = best["expected"] * planned / total
        inside = best["cases"] / inside_planned if inside_planned else 1.0
        outside = (total - best["cases"] + 1) / (max(planned - inside_planned, 0) + 1)
        surplus = total * np.log(total / planned) - (total - planned)                     # ülkenin beklentiden sapması
        if outside >= nationwide and surplus >= FOCUS_SIGNIFICANT:
            return dict(scope="ülke", sure=True, core="", members=[], score=round(float(surplus), 1),
                        inside=round(total / planned, 2), outside=round(outside, 2), cases=total, expected=round(planned, 1),
                        hours=best["hours"])
        if best["score"] < FOCUS_SUSPECT or not best["members"]:
            return dict(NOTHING, score=round(best["score"], 1), hours=best["hours"])
        return dict(scope=best["scope"], sure=best["score"] >= FOCUS_SIGNIFICANT, core=best["members"][0],
                    members=best["members"], score=round(best["score"], 1), inside=round(inside, 2), outside=round(outside, 2),
                    cases=best["cases"], expected=round(inside_planned, 1), hours=best["hours"])
