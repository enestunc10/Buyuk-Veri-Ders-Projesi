"""Rapor ve sunum grafikleri. Yalnız kayıtlı ölçümleri okur.

    python -m src.streaming.figures
"""

import json

import matplotlib.dates as mdates
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from matplotlib.ticker import ScalarFormatter

from src.config import FIGURES_DIR, METRICS_DIR
from src.streaming.alarms import daily_fever
from src.streaming.lab import FAULTS
from src.streaming.settings import PULSE_PARQUET

INK, QUIET, GRID = "#12283b", "#526776", "#d9e0e0"
LIVE, FROZEN, FEVER, THIRD = "#1757ac", "#7b8f9c", "#b92a28", "#c0861a"
MONTHS = ["Oca", "Şub", "Mar", "Nis", "May", "Haz", "Tem", "Ağu", "Eyl", "Eki", "Kas", "Ara"]
STYLE = {
    "font.family": ["Bahnschrift", "DejaVu Sans"], "font.size": 11, "text.color": INK, "axes.labelcolor": QUIET,
    "xtick.color": QUIET, "ytick.color": QUIET, "axes.edgecolor": GRID, "axes.grid": True, "axes.axisbelow": True,
    "grid.color": GRID, "grid.linewidth": 0.8, "axes.spines.top": False, "axes.spines.right": False,
    "axes.titlelocation": "left", "axes.titlesize": 13, "figure.facecolor": "white",
}


class Comma(ScalarFormatter):
    """Eksen sayılarını Türkçe ondalık virgülle yazar."""

    def __call__(self, value, position=None):
        return super().__call__(value, position).replace(".", ",")


def number(value, digits=2):
    return f"{value:.{digits}f}".replace(".", ",")


def load():
    names = "stage3_training.json", "stage3_metrics.json"
    return [json.loads((METRICS_DIR / name).read_text(encoding="utf-8")) for name in names]


def prediction_gain(training, metrics):
    test = metrics["test"]
    fig, axes = plt.subplots(1, 3, figsize=(15, 4.4), layout="constrained")
    ax = axes[0]
    pairs = [("2022\nseçim", training["frozen_2022"]["ROC_AUC"], training["winner"]["ROC_AUC"]),
             ("2023\ncanlı akış", test["frozen"]["ROC_AUC"], test["live"]["ROC_AUC"])]
    for i, (_, frozen, live) in enumerate(pairs):
        for offset, value, color in ((-0.19, frozen, FROZEN), (0.19, live, LIVE)):
            ax.bar(i + offset, value - 0.5, 0.34, bottom=0.5, color=color)
            ax.text(i + offset, value + 0.004, number(value, 3), ha="center", color=INK)
    ax.set(title="Ayırt etme gücü (ROC-AUC)", xticks=range(2), xticklabels=[p[0] for p in pairs], ylim=(0.5, 0.78))
    ax.grid(axis="x", visible=False)
    ax.text(0.02, 0.97, "0,50 yazı tura", transform=ax.transAxes, va="top", color=QUIET, fontsize=10)

    ax, months = axes[1], pd.DataFrame(test["monthly"])
    for column, color, name in (("frozen", FROZEN, "donmuş"), ("live", LIVE, "canlı")):
        ax.plot(months.month, months[column], color=color, lw=2, marker="o", ms=6, mec="white", mew=1.5)
        ax.text(months.month.iloc[-1] + 0.2, months[column].iloc[-1], name, color=INK, va="center")
    ax.set(title="2023'te ay ay ROC-AUC", xticks=months.month, xticklabels=[MONTHS[m - 1] for m in months.month],
           ylim=(0.5, 0.78), xlim=(0.6, months.month.max() + 1.3))

    ax = axes[2]
    top = 0.65
    ax.plot([0, top], [0, top], color=QUIET, lw=1.5, ls=(0, (6, 4)))
    for key, color, name in (("frozen", FROZEN, "donmuş"), ("live", LIVE, "canlı")):
        points = np.array(test["calibration"][key])
        ax.plot(points[:, 0], points[:, 1], color=color, lw=2, marker="o", ms=6, mec="white", mew=1.5, label=name)
    ax.set(title="Olasılık gerçekle tutuyor mu?", xlabel="Modelin söylediği rötar olasılığı", ylabel="Gerçekleşen rötar oranı",
           xlim=(0, top), ylim=(0, top))
    ax.legend(frameon=False, loc="upper left")
    return fig


def _clock(ax):
    ax.xaxis.set_major_locator(mdates.HourLocator(interval=2))
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))


def outage(pulse, key, start, end, stop, marks, title):
    """Bir varlığın ateşi ve R sayısı. stop: resmî durdurma aralığı, marks: (ad, an, renk) dikey çizgileri."""
    start, end = pd.Timestamp(start), pd.Timestamp(end)
    rows = pulse[pulse.KEY == key].assign(t=lambda d: pd.to_datetime(d.SLOT + 900, unit="s"))
    rows = rows[rows.t.between(start, end)].sort_values("t")
    fig, axes = plt.subplots(2, 1, figsize=(12.5, 6.2), sharex=True, layout="constrained")
    panels = ((axes[0], "fever", FEVER, f"{title}: ateş, beklenenin katı"), (axes[1], "r", INK, "R sayısı"))
    for ax, name, color, heading in panels:
        ax.fill_between(rows.t, rows[f"{name}_lo"], rows[f"{name}_hi"], color=color, alpha=0.13, lw=0)
        ax.plot(rows.t, rows[name], color=color, lw=2)
        ax.axhline(1, color=QUIET, lw=1.5, ls=(0, (6, 4)))
        ax.axvspan(*map(pd.Timestamp, stop[:2]), color=QUIET, alpha=0.18, lw=0)
        ax.set_title(heading)
        ax.set_ylim(0, None)
        for _, moment, line in marks:
            ax.axvline(moment, color=line, lw=1.5)
    top = axes[0].get_ylim()[1]
    axes[0].text(pd.Timestamp(stop[0]), top * 1.02, stop[2], color=QUIET, va="bottom", fontsize=10)
    for i, (name, moment, _) in enumerate(marks):
        axes[0].text(moment + pd.Timedelta(minutes=6 if i else -6), top * 0.95, f"{name}\n{moment:%H:%M}", color=INK,
                     ha="left" if i else "right", va="top")
    axes[1].text(rows.t.iloc[-1], 0.78, "1'in üstünde büyür, altında söner", color=QUIET, ha="right", va="top", fontsize=10)
    axes[1].set_xlabel(f"{start.day} {MONTHS[start.month - 1]} 2023, UTC")
    _clock(axes[1])
    return fig


def outages(pulse, metrics):
    faa, southwest = metrics["alarms"]["cases"]
    morning = pd.Timestamp("2023-01-11 08:00").timestamp()
    classic = pd.to_datetime(next(e["start"] for e in metrics["alarms"]["classic"] if e["start"] >= morning), unit="s")
    stops = [("2023-01-11 12:30", "2023-01-11 14:00", "FAA durdurması"),
             ("2023-04-18 14:36", "2023-04-18 15:00", "Southwest durdurması")]
    return {
        "stage3_faa_outage": outage(
            pulse, "U", "2023-01-11 08:00", "2023-01-12 04:00", stops[0],
            [("salgın alarmı", pd.Timestamp(faa["alarm"]), FEVER), ("sıradan gecikme alarmı", classic, QUIET)], "Ülke"),
        "stage3_southwest_outage": outage(
            pulse, "S:WN", "2023-04-18 10:00", "2023-04-19 02:00", stops[1],
            [("salgın alarmı", pd.Timestamp(southwest["alarm"]), FEVER)], "Southwest Airlines"),
    }


def crisis_days(pulse, names):
    """names: {"2023-01-11": "FAA NOTAM arızası", ...} yalnız kaynağı bulunan günler adlandırılır."""
    days = daily_fever(pulse).query("day >= '2023-01-01' and day <= '2023-08-31'")
    fig, ax = plt.subplots(figsize=(13, 4.4), layout="constrained")
    top = set(days.nlargest(10, "fever").day)
    ax.bar(days.day, days.fever, width=0.8, color=[FEVER if d in top else "#c3ced4" for d in days.day])
    ax.axhline(1, color=QUIET, lw=1.5, ls=(0, (6, 4)))
    for day in sorted(top):
        label = names.get(f"{day:%Y-%m-%d}")
        if label:  # yazı, altında kalan komşu çubukların üstüne yerleşir
            height = days.fever[days.day.between(day, day + pd.Timedelta(days=40))].max()
            ax.annotate(f"{day.day} {MONTHS[day.month - 1]}, {label}", (day, height), xytext=(-3, 4),
                        textcoords="offset points", color=INK, fontsize=10)
    ax.set(title="2023'ün günlük ateşi. Koyu günler sistemin kendi seçtiği en ağır 10 gün", ylabel="Beklenenin katı",
           xlim=(days.day.min() - pd.Timedelta(days=1), days.day.max() + pd.Timedelta(days=1)))
    ax.set_xticks([pd.Timestamp(2023, m, 1) for m in range(1, 9)], [MONTHS[m - 1] for m in range(1, 9)])
    ax.grid(axis="x", visible=False)
    return fig


def design_choices(training):
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.2), layout="constrained", width_ratios=(1.35, 1))
    ax = axes[0]
    rows = [("Donmuş model", training["frozen_2022"]["ROC_AUC"], 0)]
    rows += [(a["name"], a["ROC_AUC"], a["features"]) for a in training["ablation"]]
    names = [f"{n}" + (f"  ({k} özellik)" if k else "") for n, _, k in rows]
    values = [v for _, v, _ in rows]
    ax.barh(range(len(rows)), [v - 0.5 for v in values], left=0.5, height=0.55,
            color=[FROZEN] + ["#8fb0d8"] * (len(rows) - 2) + [LIVE])
    for i, value in enumerate(values):
        ax.text(value + 0.0025, i, number(value, 3), va="center", color=INK)
    ax.set(title="Hangi canlı bilgi ne kadar katıyor? (2022)", xlabel="ROC-AUC, 0,50 yazı tura", xlim=(0.5, 0.74))
    ax.set_yticks(range(len(rows)), names)
    ax.invert_yaxis()
    ax.grid(axis="y", visible=False)
    ax = axes[1]
    horizon = pd.DataFrame(training["horizon"]).sort_values("minutes")
    ax.plot(horizon.minutes, horizon.ROC_AUC, color=LIVE, lw=2, marker="o", ms=7, mec="white", mew=1.5)
    for r in horizon.itertuples():
        ax.text(r.minutes + 6, r.ROC_AUC + 0.0035, number(r.ROC_AUC, 3), color=INK)
    base = training["frozen_2022"]["ROC_AUC"]
    ax.axhline(base, color=FROZEN, lw=1.5, ls=(0, (6, 4)))
    ax.text(horizon.minutes.max() + 40, base + 0.003, f"donmuş model {number(base, 3)}", ha="right", color=INK)
    ax.set(title="Ne kadar önceki bilgi yeter? (2022, ROC-AUC)", xlabel="Bilginin kesildiği an, planlı kalkıştan önce (dakika)",
           xlim=(-15, 285), ylim=(0.63, 0.745), xticks=horizon.minutes)
    return fig


def diagnosis(report):
    """Kurgusal krizlerin bulunma süresi ve canlı akışa verilen arızaların teşhis süresi."""
    fig, axes = plt.subplots(1, 2, figsize=(13, 4.4), layout="constrained")
    ax, synthetic = axes[0], report["synthetic"]
    minutes = synthetic["minutes"]
    names = {"bölge": (FEVER, "fırtına, 400 km"), "ülke": (LIVE, "ülke çapında"), "şirket": (THIRD, "tek şirket")}
    rows = {row["kind"]: row for row in synthetic["rows"] if row["calm"] is None}
    height = -100.0
    for kind in sorted(names, key=lambda kind: rows[kind]["curve"][-1]):  # aşağıdan yukarı, yazılar üst üste binmesin
        (color, name), curve = names[kind], [100 * share for share in rows[kind]["curve"]]
        ax.plot(minutes, curve, color=color, lw=2, marker="o", ms=6, mec="white", mew=1.5)
        height = max(curve[-1], height + 6.5)
        ax.text(minutes[-1] + 5, height, f"{name}, %{curve[-1]:.0f}", color=INK, va="center")
    ax.set(title=f"Kurgusal krizin kaynağı ne kadar sürede bulunuyor? ({3 * rows['ülke']['trials']} kriz)",
           xlabel="Krizin başlamasından sonra (dakika)", ylabel="Kaynağı doğru bulunan krizler (%)", ylim=(0, 100),
           xlim=(25, 245), xticks=minutes)

    ax, faults = axes[1], report["faults"]["rows"]
    order = list(FAULTS)
    for i, key in enumerate(order):
        mine = [row for row in faults if row["fault"] == key]
        right = sorted(row["seconds"] for row in mine if row["found"] == key)
        ax.plot(right, [i] * len(right), "o", color=FEVER, ms=9, mec="white", mew=1.5)
        ax.text(1.005, i, f"{len(right)} / {len(mine)}", transform=ax.get_yaxis_transform(), color=INK, va="center")
    ax.set(title="Canlı akışa verilen arızanın adı kaç saniyede konuyor?",
           xlabel="Arızanın başlamasından sonra (saniye)", xlim=(0, None))
    ax.set_yticks(range(len(order)), [FAULTS[key] for key in order])
    ax.set_ylim(len(order) - 0.5, -0.5)
    ax.text(1.005, -0.5, "doğru", transform=ax.get_yaxis_transform(), color=QUIET, va="bottom")
    return fig


def save_all():
    training, metrics = load()
    pulse = pq.read_table(PULSE_PARQUET).to_pandas()
    names = {row["day"]: row["cause"] for row in metrics.get("documented", [])}
    with plt.rc_context(STYLE):
        figures = {"stage3_prediction_gain": prediction_gain(training, metrics), **outages(pulse, metrics),
                   "stage3_crisis_days": crisis_days(pulse, names)}
        if "horizon" in training:
            figures["stage3_design_choices"] = design_choices(training)
        if (METRICS_DIR / "stage3_diagnosis.json").exists():
            report = json.loads((METRICS_DIR / "stage3_diagnosis.json").read_text(encoding="utf-8"))
            if {"synthetic", "faults"} <= set(report):
                figures["stage3_diagnosis"] = diagnosis(report)
        for name, figure in figures.items():
            for axis in (axis for ax in figure.axes for axis in (ax.xaxis, ax.yaxis)):
                if type(axis.get_major_formatter()) is ScalarFormatter:
                    axis.set_major_formatter(Comma())
            figure.savefig(FIGURES_DIR / f"{name}.png", dpi=150)
            plt.close(figure)
    return [f"{name}.png" for name in figures]


if __name__ == "__main__":
    print("\n".join(save_all()))
