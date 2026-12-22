"""Ülke alarmları: salgın alarmı, karşılaştırma için sıradan gecikme alarmı ve eşik seçimi."""

import numpy as np
import pandas as pd

from src.streaming.engine import SLOT_SECONDS, AlarmRule
from src.streaming.settings import WATERMARK_MIN

# Spark bir dilimi, bitişinden su seviyesi kadar sonra kapatır. Alarm en erken o anda çalabilir.
DECISION_SECONDS = SLOT_SECONDS + 60 * WATERMARK_MIN
BUDGET = 24                 # yılda en çok alarm (ayda iki). İki alarm türü aynı bütçeyle ayarlanır
MIN_DEPARTURES = 20         # sıradan alarm, son saatte bundan az kalkış varsa karar vermez
OFF_RATIO = 0.6             # alarm, başlama eşiğinin bu katının altına inince biter
FEVER_GRID = np.arange(1.5, 4.01, 0.25)
DELAY_GRID = np.arange(15.0, 121.0, 5.0)


def _episodes(national, starts, continues, level):
    """Koşullara göre alarm dönemleri. Zamanlar, kararın verilebildiği andır."""
    episodes, active = [], None
    table = national.sort_values("SLOT")
    for slot, start, stay, value in zip(table.SLOT + DECISION_SECONDS, starts(table), continues(table), table[level]):
        if active is None and start:
            active = dict(start=int(slot), end=None, level=float(value), peak=float(value))
            episodes.append(active)
        elif active is not None:
            active["peak"] = max(active["peak"], float(value))
            if not stay:
                active["end"], active = int(slot), None
    return episodes


def engine_episodes(national, on, off):
    """Salgın alarmı: ateş yüksek ve R'nin alt sınırı 1'in üstünde."""
    rule = AlarmRule(on, off)
    return _episodes(national, lambda t: [rule.next(False, f, r) for f, r in zip(t.fever, t.r_lo)],
                     lambda t: [rule.next(True, f, r) for f, r in zip(t.fever, t.r_lo)], "fever")


def classic_episodes(national, on, off):
    """Sıradan alarm: son 1 saatin ortalama kalkış gecikmesi (dk) eşiği aşınca çalar."""
    enough = national.sort_values("SLOT").departures >= MIN_DEPARTURES
    return _episodes(national, lambda t: enough & (t.mean_delay >= on), lambda t: ~enough | (t.mean_delay >= off), "mean_delay")


def select_rules(national):
    """Bütçeyi aşmayan en duyarlı (en düşük) eşikler. Yalnız doğrulama yılıyla çağrılır."""
    chosen = {}
    for name, grid, episodes in (("engine", FEVER_GRID, engine_episodes), ("classic", DELAY_GRID, classic_episodes)):
        counts = {float(on): len(episodes(national, on, OFF_RATIO * on)) for on in grid}
        on = min((level for level, count in counts.items() if count <= BUDGET), default=max(counts))
        chosen[name] = (on, round(OFF_RATIO * on, 2))
        chosen[f"{name}_counts"] = counts
    return chosen


def alarm_lead(pulse, case):
    """Resmî duyuru anında çalmakta olan alarm, duyurudan kaç dakika önce başlamıştı?"""
    official = pd.Timestamp(case["official"])
    rows = pulse[(pulse.KEY == case["key"]) & (pulse.SLOT + DECISION_SECONDS <= official.timestamp())].sort_values("SLOT")
    since = int(rows.alarm_since.iloc[-1]) if len(rows) else 0
    if not since:
        return dict(case, alarm=None, lead_min=None)
    alarm = pd.to_datetime(since + DECISION_SECONDS, unit="s")
    return dict(case, alarm=f"{alarm:%Y-%m-%d %H:%M}", lead_min=int((official - alarm).total_seconds() // 60))


def daily_fever(pulse):
    """UTC gününe göre gözlenen / beklenen rötar. Saatlik toplamlar üst üste binmesin diye yalnız saat sonları alınır."""
    country = pulse[(pulse.KEY == "U") & ((pulse.SLOT + SLOT_SECONDS) % 3600 == 0)]
    days = pd.to_datetime(country.SLOT // 86400 * 86400, unit="s")
    table = country.groupby(days)[["late", "expected"]].sum()
    return table.assign(fever=table.late / table.expected).rename_axis("day").reset_index()
