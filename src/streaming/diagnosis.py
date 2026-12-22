"""Teşhisin sınanması. Üç soru: gerçek krizlerin kaynağı bulunuyor mu, rastgele yerleştirilen kurgusal krizlerinki
bulunuyor mu, çalışan akışa verilen arızanın adı doğru konuyor mu?

    python -m src.streaming.diagnosis esik         şüphe ve kesinlik sınırları nereden geliyor? (1 dk)
    python -m src.streaming.diagnosis krizler      belgelenmiş olaylar ve kurgusal krizler (1 dk)
    python -m src.streaming.diagnosis arizalar     canlı akışa 20 arıza (yaklaşık 11 dk, Kafka gerekir)

İlk ikisi eğitimin bıraktığı dilim toplamlarını okur (python -m src.streaming.train).
"""

import json
import sys
import time

import numpy as np
import pandas as pd

from src.config import METRICS_DIR
from src.streaming import jobs
from src.streaming.doctor import KNOWN_SLOTS
from src.streaming.engine import HISTORY, SLOT_SECONDS, SUMS, AlarmRule, Epidemic
from src.streaming.evaluate import CASES
from src.streaming.events import flight_ids, load_flights
from src.streaming.focus import FocusScan, distances
from src.streaming.lab import FAULTS, STORM_KM
from src.streaming.settings import CANCEL_BASE, FOCUS_SIGNIFICANT, FOCUS_SUSPECT, STREAM_MODELS_DIR, VERDICT_MIN, WATERMARK_MIN
from src.streaming.static_model import FrozenModel
from src.streaming.studies import year_table
from src.streaming.train import WORK, year_slots

REPORT = METRICS_DIR / "stage3_diagnosis.json"
KEPT = Epidemic().history.shape[1]          # motorun sakladığı dilim sayısı
CHECK_MIN = (30, 45, 60, 75, 90, 120, 150, 180)

# Liste ve beklenen yanıtlar, algoritma çalıştırılmadan önce haberlerden belirlendi. Sonradan değiştirilmedi.
FLORIDA = ["MCO", "MIA", "FLL", "TPA", "PBI", "RSW"]
DOCUMENTED = [
    ("2021-06-15", "Southwest rezervasyon bilgisayarı", "şirket", ["WN"], "https://www.npr.org/2021/06/15/1006453592/southwest-airlines-resumes-flights-after-tech-glitch-causes-delays-across-the-co"),
    ("2021-08-03", "Spirit Airlines personel krizi", "şirket", ["NK"], "https://www.npr.org/2021/08/03/1024409078/spirit-american-airlines-canceled-hundreds-of-flights"),
    ("2021-10-10", "Southwest hafta sonu krizi", "şirket", ["WN"], "https://www.npr.org/2021/10/11/1045023145/southwest-airlines-flight-cancellations-delays"),
    ("2021-10-31", "American Airlines personel krizi", "şirket", ["AA"], "https://www.npr.org/2021/10/31/1050936006/american-airlines-has-cancelled-nearly-1-600-flights-since-friday"),
    ("2022-04-02", "Florida fırtınaları", "bölge", FLORIDA, "https://www.nbcnews.com/news/airlines-cancel-3300-us-flights-weekend-rcna22758"),
    ("2022-12-27", "Southwest ekip planlama krizi", "şirket", ["WN"], "https://www.npr.org/2022/12/27/1145616523/southwest-airlines-flight-cancellations-2022"),
    ("2023-01-02", "Florida hava trafik bilgisayarı", "bölge", FLORIDA, "https://www.cbsnews.com/miami/news/faa-slows-air-traffic-into-florida-due-to-computer-issue"),
    ("2023-01-11", "FAA NOTAM arızası", "ülke", [], "https://en.wikipedia.org/wiki/2023_FAA_system_outage"),
    ("2023-01-31", "Dallas buz fırtınası", "bölge", ["DFW", "DAL"], "https://www.npr.org/2023/01/31/1152737782/wintry-weather-leads-to-more-than-1-000-flight-cancellations-across-the-u-s"),
    ("2023-03-14", "San Francisco rüzgâr fırtınası", "bölge", ["SFO"], "https://www.aviationpros.com/airports/news/53028514/major-delays-at-sfo-amid-blistering-winds-temporary-faa-ground-stop-order"),
    ("2023-04-18", "Southwest güvenlik duvarı arızası", "şirket", ["WN"], "https://www.cbsnews.com/losangeles/news/faa-southwest-airlines-flights-grounded/"),
    ("2023-06-07", "New York'ta orman yangını dumanı", "bölge", ["LGA", "EWR", "JFK", "PHL"], "https://abc7ny.com/post/nyc-smoke-air-quality-alert-flights-traffic/13355080/"),
    ("2023-06-27", "Newark fırtınaları", "bölge", ["EWR", "LGA", "JFK"], "https://abc7ny.com/thousands-of-flights-canceled-united-ceo-partially-blames-faa-again/13433435/"),
    ("2023-07-12", "Chicago hortumu", "bölge", ["ORD", "MDW"], "https://www.nhpr.org/2023-07-12/tornado-touches-down-near-chicagos-ohare-airport-disrupting-hundreds-of-flights"),
]


class Season:
    """Bir yılın dilim toplamları tek dizide. Motorun belleği istenen ana kurulur, tarama olduğu gibi çalışır."""

    def __init__(self, year):
        reference = json.loads((STREAM_MODELS_DIR / "reference.json").read_text(encoding="utf-8"))
        usual = json.loads((STREAM_MODELS_DIR / "usual.json").read_text(encoding="utf-8"))
        table = year_table(year)
        self.calibration, self.rule = reference["calibration"][0], AlarmRule(*reference["alarms"]["engine"])
        self.risk = table[table.FLIGHT_ID.notna()].set_index("FLIGHT_ID").P_FROZEN * self.calibration
        sums = table[table.FLIGHT_ID.isna() & (table.KEY != "SAAT")]
        self.keys, self.first = sorted(sums.KEY.unique()), int(table.SLOT.min())
        self.index = {key: i for i, key in enumerate(self.keys)}
        names = [SUMS[i] for i in HISTORY]
        self.sums = np.zeros(((int(table.SLOT.max()) - self.first) // SLOT_SECONDS + 1, len(self.keys), len(names)), "float32")
        self.sums[(sums.SLOT.to_numpy() - self.first) // SLOT_SECONDS, sums.KEY.map(self.index).to_numpy()] = sums[names]
        self.sums[..., [names.index("p1"), names.index("p3")]] *= self.calibration
        self.column = {name: names.index(name) for name in names}
        self.scan = FocusScan(jobs.airport_places(), usual)

    def slot(self, moment):
        return (int(pd.Timestamp(moment).timestamp()) - self.first) // SLOT_SECONDS

    def engine(self, end, sums=None):
        """`end` numaralı dilim henüz eklenmemişken motorun belleği."""
        engine = Epidemic((1.0, 1.0), self.rule)
        engine.index = self.index
        engine.history = np.asarray(self.sums[end - KEPT:end] if sums is None else sums, float).transpose(1, 0, 2)
        return engine

    def find(self, end, sums=None):
        return self.scan.find(self.engine(end, sums))


def prepare_2023():
    """Eğitim 2023'e dokunmaz, bu yüzden dilim toplamları burada, akışla aynı fonksiyonlarla üretilir (yaklaşık 3 dk)."""
    if not any(WORK.glob("2023_*/20230801.parquet")):
        spark = jobs.spark_session("YMH421-Stage3-Diagnosis")
        year_slots(spark, 2023, jobs.airport_table(spark), FrozenModel.stage2(), months=8)
        spark.stop()


# --- Eşikler ---
def threshold(season, seconds=45, seed=1):
    """Rötarlar beklentiye göre şansa dağılsaydı taramanın en yüksek puanı ne olurdu? 2022'nin rastgele anlarında denenir."""
    flights = load_flights("2022-02-01", "2022-12-20")
    risk = season.risk.reindex(flight_ids(flights)).to_numpy()
    departure, known = flights.DEP_UTC.to_numpy() // 1000, ~np.isnan(risk)
    order = np.argsort(departure[known])
    departure, risk = departure[known][order], risk[known][order] + CANCEL_BASE
    entities = [flights[column].map(lambda x, p=prefix: season.index[p + x]).to_numpy()[known][order]
                for prefix, column in (("H:", "ORIGIN"), ("H:", "DEST"), ("S:", "AIRLINE_CODE"))]
    entities.append(np.full(len(risk), season.index["U"]))
    # Kurgu zaten beklentiye göre olduğundan olağan düzey 1 alınır. "Ülke" yanıtı kapatılır, yalnız odak puanı ölçülür.
    level, rule, season.scan.usual, season.rule = season.scan.usual, season.rule, {}, AlarmRule(float("inf"), float("inf"))
    rng, scores, stop = np.random.default_rng(seed), [], time.monotonic() + seconds
    y1, p1 = season.column["y1"], season.column["p1"]
    while time.monotonic() < stop:
        end = int(rng.integers(season.slot("2022-02-02"), season.slot("2022-12-19")))
        begin = season.first + (end - 12) * SLOT_SECONDS
        pick = slice(*np.searchsorted(departure, [begin, begin + 12 * SLOT_SECONDS]))
        chance = np.minimum(risk[pick] * rng.choice([1.0, 1.0, 1.5, 2.0]), 0.95)
        late, slot = rng.random(len(chance)) < chance, (departure[pick] - begin) // SLOT_SECONDS + KEPT - 12
        sums = np.zeros((KEPT, len(season.keys), len(HISTORY)))
        for entity in entities:
            np.add.at(sums, (slot, entity[pick], y1), late)
            np.add.at(sums, (slot, entity[pick], p1), risk[pick])
        scores.append(season.find(0, sums)["score"])
    season.scan.usual, season.rule, season.scan._size = level, rule, -1
    quantiles = {str(q): float(np.quantile(scores, q)) for q in (0.5, 0.9, 0.95, 0.99, 0.999)}
    return dict(trials=len(scores), quantiles=quantiles, suspect=FOCUS_SUSPECT, significant=FOCUS_SIGNIFICANT,
                above_suspect=float(np.mean(np.array(scores) >= FOCUS_SUSPECT)),
                above_significant=float(np.mean(np.array(scores) >= FOCUS_SIGNIFICANT)))


# --- Belgelenmiş olaylar ---
def matches(found, scope, names):
    return found["scope"] == scope and (scope == "ülke" or bool(set(found["members"][:4]) & set(names)))


def simplest(season, start, end):
    """Kıyas: tarama yerine, son 3 saatte en ateşli havalimanına veya şirkete bakmak. Tek varlık söyleyebilir."""
    best = (0.0, "")
    parts = np.array([i for i, key in enumerate(season.keys) if key != "U"])
    for slot in range(start, end):
        cases, expected = season.engine(slot).disruptions(3)
        fever = (cases[parts] + 3) / (expected[parts] + 3)
        top = int(np.argmax(fever))
        best = max(best, (float(fever[top]), season.keys[parts[top]]))
    return best[1]


def documented(seasons):
    """Her olay gününün en güçlü bulgusu. Gün, 10:00 UTC'den ertesi gün 07:00 UTC'ye kadardır."""
    rows = []
    for day, name, scope, names, source in DOCUMENTED:
        season = seasons[int(day[:4])]
        start = season.slot(f"{day} 10:00")
        end = min(start + 21 * 4, len(season.sums))
        found = [(season.find(slot), slot) for slot in range(start, end)]
        found = [(focus, slot) for focus, slot in found if focus["scope"] != "yok" and focus["sure"]]
        best, slot = max(found, key=lambda pair: pair[0]["score"]) if found else (dict(scope="yok", members=[], core=""), start)
        naive = simplest(season, start, end)
        rows.append(dict(
            day=day, name=name, expected=scope, expected_names=names, source=source, found=best["scope"], core=best["core"],
            members=best["members"][:6], inside=best.get("inside"), outside=best.get("outside"), score=best.get("score"),
            at=f"{pd.Timestamp(season.first + slot * SLOT_SECONDS, unit='s'):%Y-%m-%d %H:%M}",
            correct=matches(best, scope, names), simple=naive, simple_correct=scope != "ülke" and naive[2:] in names))
        print("✓" if rows[-1]["correct"] else "✗", day, name, "→", best["scope"], ",".join(best["members"][:4]), flush=True)
    return rows


def lead(season, case):
    """Kaynak ne zaman kesin olarak doğru gösterildi? Resmî andan altı saat öncesinden üç saat sonrasına bakılır."""
    official = pd.Timestamp(case["official"])
    scope, core = ("ülke", "") if case["key"] == "U" else ("şirket", case["key"].removeprefix("S:"))
    first = season.slot(official) - 24
    for slot in range(first, first + 36):
        found = season.find(slot)                        # `slot` numaralı dilim başlarken bilinenler
        if (found["scope"], found["core"]) == (scope, core) and found["sure"]:
            decided = pd.Timestamp(season.first + slot * SLOT_SECONDS + WATERMARK_MIN * 60, unit="s")
            return dict(name=case["name"], scope=scope, core=core, at=f"{decided:%Y-%m-%d %H:%M}",
                        lead_min=int((official - decided).total_seconds() // 60))
    return dict(name=case["name"], scope=scope, core=core, at=None, lead_min=None)


# --- Kurgusal krizler ---
class Crises:
    """2023'ün gerçek uçuşlarına rastgele yer ve saatte üç saatlik kriz yerleştirir."""

    def __init__(self, season, seed=11):
        self.season, self.rng = season, np.random.default_rng(seed)
        flights = load_flights("2023-01-08", "2023-08-30")
        flights["RISK"] = season.risk.reindex(flight_ids(flights)).to_numpy()
        settled = (flights.CANCELLED == 1) | flights.DEP_DELAY.notna()
        flights = flights[flights.RISK.notna() & settled].sort_values("DEP_UTC", ignore_index=True)
        self.flights, self.departure = flights, flights.DEP_UTC.to_numpy() // 1000
        delay = flights.DEP_DELAY.to_numpy()
        self.on_time = ((flights.CANCELLED == 0) & (delay < VERDICT_MIN)).to_numpy()
        self.known = np.where(self.on_time, self.departure + 60 * np.nan_to_num(delay), self.departure).astype("int64")
        columns = (("origin", "H:", "ORIGIN"), ("dest", "H:", "DEST"), ("airline", "S:", "AIRLINE_CODE"))
        self.rows = {part: flights[column].map(lambda x, p=prefix: season.index[p + x]).to_numpy()
                     for part, prefix, column in columns}
        busy = flights.ORIGIN.value_counts()
        self.airports, self.airlines = busy.index[:40].tolist(), flights.AIRLINE_CODE.value_counts().index[:12].tolist()
        places = season.scan.places
        served = [name for name in busy.index if name in places]
        gaps = distances([places[name] for name in served])
        self.near = {name: {served[j] for j in np.flatnonzero(gaps[served.index(name)] <= STORM_KM)} for name in self.airports}

    def place(self, kind):
        """Krizin yeri, saati ve rötara dönen uçuşlar."""
        flights, rng = self.flights, self.rng
        day = pd.Timestamp("2023-01-15") + pd.Timedelta(days=int(rng.integers(0, 220)))
        start = self.season.slot(day + pd.Timedelta(hours=int(rng.integers(13, 23))))
        begin = self.season.first + start * SLOT_SECONDS
        window = np.arange(*np.searchsorted(self.departure, [begin, begin + 3 * 3600]))
        part = flights.iloc[window]
        if kind == "bölge":
            target = str(rng.choice(self.airports))
            hit = (part.ORIGIN.isin(self.near[target]) | part.DEST.isin(self.near[target])).to_numpy()
        elif kind == "şirket":
            target = str(rng.choice(self.airlines))
            hit = (part.AIRLINE_CODE == target).to_numpy()
        else:
            target, hit = "", rng.random(len(window)) < 0.6
        return start, target, window[hit & self.on_time[window]]

    def disturbed(self, start, hit):
        """Uçuşların eski katkısını çıkar, 15. dakikada rötar olarak yeniden ekle."""
        season, column = self.season, self.season.column
        low, high = start - KEPT, start + max(CHECK_MIN) // 15 + 1
        sums = season.sums[low:high].astype(float)
        for sign, moment, late in ((-1, self.known[hit], 0.0), (1, self.departure[hit] + VERDICT_MIN * 60, 1.0)):
            slot = (moment - season.first) // SLOT_SECONDS - low
            inside = (slot >= 0) & (slot < len(sums))
            slot, risk = slot[inside], self.flights.RISK.to_numpy()[hit][inside]
            country = np.full(len(slot), season.index["U"])
            for rows, y, p in ((self.rows["origin"][hit][inside], "y1", "p1"), (self.rows["dest"][hit][inside], "y3", "p3"),
                               (self.rows["airline"][hit][inside], "y1", "p1"), (country, "y1", "p1")):
                np.add.at(sums, (slot, rows, column[y]), sign * late)
                np.add.at(sums, (slot, rows, column[p]), sign * risk)
                np.add.at(sums, (slot, rows, column["m"]), sign)
        return sums

    def run(self, kind):
        start, target, hit = self.place(kind)
        before = self.season.find(start)
        sums, found = self.disturbed(start, hit), None
        for minutes in CHECK_MIN:
            end = KEPT + minutes // 15
            focus = self.season.find(0, sums[end - KEPT:end])
            right = {"ülke": focus["scope"] == "ülke", "şirket": focus["scope"] == "şirket" and focus["core"] == target,
                     "bölge": focus["scope"] == "bölge" and focus["core"] in self.near.get(target, ())}[kind]
            if right and focus["sure"]:
                found = minutes
                break
        return dict(kind=kind, target=target, flights=len(hit), calm=before["scope"] == "yok", found_min=found)


def synthetic(season, trials=250):
    crises, rows = Crises(season), []
    for number in range(3 * trials):
        rows.append(crises.run(("bölge", "şirket", "ülke")[number % 3]))
    table, summary = pd.DataFrame(rows), []
    for (kind, calm), group in list(table.groupby(["kind", "calm"])) + [((k, None), g) for k, g in table.groupby("kind")]:
        summary.append(dict(kind=kind, calm=calm if calm is None else bool(calm), trials=len(group),
                            flights=float(group.flights.median()), located=float(group.found_min.notna().mean()),
                            median_min=float(group.found_min.median()),
                            curve=[float((group.found_min <= m).mean()) for m in CHECK_MIN]))
    return dict(minutes=list(CHECK_MIN), storm_km=STORM_KM, rows=summary)


# --- Canlı akışa arıza ---
FAULT_DAYS = ("2023-01-11 09:00", "2023-07-20 11:00")   # kuralların ayarlandığı 23 Mayıs dışında iki gün
FAULT_S, REST_S = 10, 13
REPEATS = 2                                             # günde her arızadan


def faulty_run(start, order):
    """Akışı oynatıp arızaları sırayla ver. Doktorun her arızadan sonraki ilk teşhisini ve gecikmesini kaydet."""
    from src.streaming.live import LiveRun, read_predictions

    begin = pd.Timestamp(start)
    end = begin + pd.Timedelta(seconds=240 * (30 + len(order) * (FAULT_S + REST_S)))
    run = LiveRun(begin, end, run_id=f"ariza-{begin:%m%d}-{time.strftime('%H%M%S')}", show=False).prepare()
    rows = []
    try:
        run.start_queries(("gozcu", "motor", "pencere")).start_producer()
        limit = time.monotonic() + 90                  # yavaş bilgisayarda ilk dilimler geç kapanır
        while len(run.doctor.durations["yavas"]) < KNOWN_SLOTS + 1 and time.monotonic() < limit:
            run.check()
            time.sleep(0.5)
        for name in order:
            began, longest = time.monotonic(), 0.0
            run.lab.fault(name, seconds=FAULT_S)
            while time.monotonic() - began < FAULT_S + REST_S:
                progress = run.queries["motor"].lastProgress
                longest = max(longest, progress["durationMs"].get("triggerExecution", 0) / 1000 if progress else 0)
                run.check()
                time.sleep(0.2)
            rows.append(dict(day=start[:10], fault=name, began=began, longest_batch=round(longest, 2)))
            episodes = [*run.doctor.log, *filter(None, [run.doctor.episode])]
            print(name, [(e["cause"], round(e["since"] - began, 1)) for e in episodes if e["since"] > began], flush=True)
        run.wait(timeout=240, verbose=False)
        report, episodes = run.report(), [*run.doctor.log, *filter(None, [run.doctor.episode])]
    finally:
        run.stop()
        run.spark.stop()
    used = set()
    for row, limit in zip(rows, [*(row["began"] for row in rows[1:]), float("inf")]):
        mine = [i for i, e in enumerate(episodes) if row["began"] <= e["since"] < min(limit, row["began"] + FAULT_S + 5)]
        used.update(mine[:1])
        first = episodes[mine[0]] if mine else None
        row.update(found=first and first["cause"], seconds=first and round(first["since"] - row.pop("began"), 1))
        row.pop("began", None)
    return rows, dict(
        run_id=run.run_id, start=str(begin), end=str(end), sent=report["gonderilen"], repeated=report["kopya_atilan"],
        quarantined=report["karantina"], late=report["dusen"], usual_batch=report["ortanca_yigin_sn"],
        extra=[e["cause"] for i, e in enumerate(episodes) if i not in used]), read_predictions(run.run_id)


def faults(seed=5):
    """İki gün, rastgele sırayla. Ardından aynı saatler arızasız ve en yüksek hızda oynatılıp tahminler karşılaştırılır."""
    from src.streaming.experiments import COLUMNS, launch
    from src.streaming.live import read_predictions

    rng, rows, runs = np.random.default_rng(seed), [], []
    for day in FAULT_DAYS:
        order = rng.permutation(list(FAULTS) * REPEATS).tolist()
        found, info, predictions = faulty_run(day, order)
        clean = info["run_id"] + "-temiz"
        launch(clean, "--start", info["start"], "--end", info["end"], "--clean", "--watermark", 120, "--max-offsets", 4000,
               "--queries", "gozcu,motor")
        a, b = (t.set_index("FLIGHT_ID").sort_index() for t in (predictions, read_predictions(clean)))
        same = a.index.is_unique and a.index.equals(b.index)
        info.update(predictions=len(a), same_flights=same,
                    max_difference=float(np.abs(a[COLUMNS].to_numpy() - b[COLUMNS].to_numpy()).max()) if same else None)
        rows += found
        runs.append(info)
        print(info, flush=True)
    # Kıyas: yalnız yığın süresine bakan sıradan izleme kaç arızada "yavaşladı" derdi? Nedeni o da söyleyemez.
    usual = {run["start"][:10]: run["usual_batch"] for run in runs}
    return dict(rows=rows, runs=runs, correct=sum(r["fault"] == r["found"] for r in rows), trials=len(rows),
                simple_noticed=sum(r["longest_batch"] > 2.5 * usual[r["day"]] for r in rows),
                median_s=float(np.median([r["seconds"] for r in rows if r["seconds"] is not None])))


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    parts = sys.argv[1:] or ["esik", "krizler", "arizalar"]
    report = json.loads(REPORT.read_text(encoding="utf-8")) if REPORT.exists() else {}
    if "esik" in parts:
        report["threshold"] = threshold(Season(2022))
        print("Eşik:", report["threshold"], flush=True)
    if "krizler" in parts:
        prepare_2023()
        seasons = {year: Season(year) for year in (2021, 2022, 2023)}
        report["documented"] = documented(seasons)
        report["leads"] = [lead(seasons[2023], case) for case in CASES]
        report["synthetic"] = synthetic(seasons[2023])
    if "arizalar" in parts:
        report["faults"] = faults()
    REPORT.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    if "documented" in report:
        rows = report["documented"]
        simple = sum(r["simple_correct"] for r in rows)
        print("Belgelenmiş olay:", sum(r["correct"] for r in rows), "/", len(rows), "· en ateşli varlık:", simple)
        for row in report.get("leads", []):
            print("Kaynak kesinleşti:", row)
        for row in report.get("synthetic", {}).get("rows", []):
            before = {True: "sakin", False: "zaten odaklı", None: "hepsi"}[row["calm"]]
            print("Kurgusal", row["kind"], before, row["trials"],
                  f"bulunan %{100 * row['located']:.0f}, ortanca {row['median_min']:.0f} dk")
    if "faults" in report:
        done = report["faults"]
        print("Arıza:", done["correct"], "/", done["trials"], "· ortanca", done["median_s"], "sn")


if __name__ == "__main__":
    main()
