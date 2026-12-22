"""Defterde kullanılan küçük gösterim yardımcıları."""

import inspect
import json
import re
import time

import pandas as pd

from src.config import METRICS_DIR
from src.streaming.alarms import DECISION_SECONDS
from src.streaming.doctor import Number
from src.streaming.events import load_flights, to_events

OPERATORS = {
    "MicroBatchScan": "Kafka'dan yeni mesajları oku",
    "EventTimeWatermark": "Su seviyesini tanımla",
    "StreamingDeduplicateWithinWatermark": "Kopyaları at (durumlu)",
    "BroadcastHashJoin": "Havalimanı koordinatlarını ekle (durağan tablo)",
    "Generate": "MAP: olayı varlıklara dağıt",
    "HashAggregate": "REDUCE: bölüm içinde veya sonrasında topla",
    "ObjectHashAggregate": "REDUCE: bölüm içinde veya sonrasında topla",
    "SortAggregate": "REDUCE: bölüm içinde veya sonrasında topla",
    "Exchange": "Aynı anahtarı aynı işçiye gönder (shuffle)",
    "StateStoreRestore": "Açık dilimlerin ara toplamını durumdan oku",
    "StateStoreSave": "Ara toplamı kaydet, kapanan dilimi çıkar",
    "StreamingSymmetricHashJoin": "Tahmin ile sonucu buluştur (durumlu)",
}


def source(function):
    """Fonksiyonun kaynak kodunu defterde göster. Çalışan kodla gösterilen kod aynıdır."""
    from IPython.display import Code
    return Code(inspect.getsource(function), language="python")


# --- Kısa sunum defteri ---
def flight_story(day="2023-01-11", airport="ATL"):
    """Gerçek bir rötarlı uçuşun Kafka'ya gönderilen mesajları, düz Türkçeyle."""
    flights = load_flights(day, day)
    flight = flights[(flights.ORIGIN == airport) & (flights.DEP_DELAY > 60) & (flights.ARR_DELAY > 60)].iloc[[0]]
    told = {
        "PLAN": "kalkışa 1 saat var, tahmin yapılır",
        "ROTAR": "kalkış saati geçti, uçak hâlâ yerde",
        "KALKTI": "kalktı, {:.0f} dakika geç",
        "VARIS_ROTARI": "varış saati geçti, uçak hâlâ inmedi",
        "INDI": "indi, {:.0f} dakika geç",
    }
    messages = to_events(flight)
    print(f"{flight.ORIGIN.iloc[0]} → {flight.DEST.iloc[0]}")
    return pd.DataFrame({"saat": pd.to_datetime(messages.EVENT_TIME, unit="ms").dt.strftime("%H:%M"),
                         "ne oldu": [told[event].format(delay) for event, delay in zip(messages.EVENT, messages.DELAY)]})


def airport_table(run, count=8):
    """Son 60 dakikada havalimanı başına ortalama gecikme ve 60 dakikayı aşan kalkışlar. Tablo dolana kadar bekler."""
    names = {
        "airport": "havalimanı",
        "departures": "kalkan uçak",
        "mean_delay": "ortalama gecikme (dk)",
        "critical": "60 dakikayı aşan",
    }
    window = run.sinks["pencere"]
    _wait(run, lambda: len(window.table(count)) >= 5, 60)
    return window.table(count)[list(names)].rename(columns=names).round(0).astype({names["mean_delay"]: int})


def known_before(run):
    """100 rötardan kaçını uçak kalkmadan önce bildik? İzlenen gün akıştan, sekiz ay kayıtlı ölçümden gelir."""
    today = run.report()["karne"]
    months = json.loads((METRICS_DIR / "stage3_metrics.json").read_text(encoding="utf-8"))["test"]
    pairs = {
        "az önce izlediğimiz gün": (today["donmus"], today["canli"]),
        f"sekiz ay, {months['rows'] // 1000} bin uçuş": (months["decisions"]["frozen"], months["decisions"]["live_same_alerts"]),
    }
    table = {name: [round(100 * model["recall"]) for model in pair] for name, pair in pairs.items()}
    return pd.DataFrame(table, index=["yalnız tarifeye bakan model", "canlı model"]).T


# --- Ayrıntı defteri ---
def query_table(run):
    """Dört sorgunun son yığını."""
    rows = []
    for name, query in run.queries.items():
        p = query.lastProgress
        if p:
            operators = p["stateOperators"]
            rows.append({
                "sorgu": name, "yığın": p["batchId"], "mesaj": p["numInputRows"],
                "süre (sn)": round(p["durationMs"].get("triggerExecution", 0) / 1000, 2),
                "su seviyesi": (p.get("eventTime", {}).get("watermark") or "")[11:16],
                "durumlu işleç": len(operators), "durum satırı": sum(o["numRowsTotal"] for o in operators),
            })
    return pd.DataFrame(rows)


def plan_table(query):
    """Fiziksel planın temel adımları, kaynaktan çıktıya doğru."""
    text = query._jsq.explainInternal(False)
    steps = []
    for line in reversed(text.splitlines()):
        head = line.split("[")[0]
        name = next((operator for operator in OPERATORS if re.search(rf"\b{operator}\b", head)), None)
        if name and (not steps or steps[-1]["işleç"] != name):
            steps.append({"işleç": name, "ne yapar": OPERATORS[name]})
    return pd.DataFrame(steps)


def accounting(report):
    """Gönderilen her kusurun akıştaki karşılığı."""
    sent = report["gonderilen"]
    rows = [("Kopya mesaj", sent.get("kopya", 0), report["kopya_atilan"], "tekilleştirme"),
            ("Bozuk veya gelecek tarihli", sent.get("bozuk", 0) + sent.get("gelecek", 0), report["karantina"], "karantina"),
            ("Su seviyesinden geç kalan", sent.get("hayalet", 0), report["dusen"], "su seviyesi")]
    table = pd.DataFrame(rows, columns=["kusur", "gönderilen", "yakalanan", "yakalayan"])
    return table.assign(tutuyor=table["gönderilen"] == table["yakalanan"])


# --- Teşhis (defterin 8. bölümü) ---
def focus_table(run_id):
    """Odak taramasının koşu boyunca söyledikleri, yalnız teşhisin değiştiği anlar."""
    from src.streaming.live import read_pulse
    kept, last = [], None
    for row in read_pulse(run_id, "odak").itertuples():
        # Aynı bölgenin en ateşli havalimanı değişince teşhis değişmiş sayılmaz.
        same = last is not None and (row.scope, row.sure) == (last.scope, last.sure) and (
            row.scope in ("yok", "ülke") or bool(set(row.members) & set(last.members)))
        if not same:
            kept.append(row)
        last = row
    rows = pd.DataFrame(kept)
    return pd.DataFrame({
        "karar anı (UTC)": pd.to_datetime(rows.SLOT + DECISION_SECONDS, unit="s").dt.strftime("%H:%M"),
        "odak": [scope if scope in ("yok", "ülke") else f"{scope}: {', '.join(list(members)[:4])}"
                 for scope, members in zip(rows.scope, rows.members)],
        "kesin mi": ["" if scope == "yok" else "kesin" if sure else "şüphe" for scope, sure in zip(rows.scope, rows.sure)],
        "puan": rows.score,
        "odakta": rows.inside.round(1), "dışarıda": rows.outside.round(1)}).reset_index(drop=True)


def _wait(run, question, seconds):
    """question() bir yanıt verene kadar bekle. Döndürür: yanıt ve geçen süre."""
    began = time.monotonic()
    while time.monotonic() - began < seconds and not run.done:
        run.check()
        answer = question()
        if answer:
            return answer, time.monotonic() - began
        time.sleep(0.25)
    return None, time.monotonic() - began


def _ready(run, seconds=30):
    """Deney, akış sürerken ve sistem olağan hâlini öğrendikten sonra yapılabilir."""
    if run.replay is None or run.replay.finished:
        print("Akış bitti. Önce üstteki hücreyi yeniden çalıştırın, akış sürerken bu hücreye gelin.")
        return False
    _wait(run, lambda: (run.hub.get("teshis") or {}).get("state", "muayene") != "muayene", seconds)
    return True


def watch_storm(run, center, seconds=60):
    """Kurgusal fırtınayı başlat ve sistemin yerini bulmasını izle."""
    if not _ready(run):
        return
    flights = run.lab.storm(center)
    if not flights:
        return print(f"{center} çevresinde önümüzdeki saatlerde uçuş yok.")
    members = run.lab.log[-1]["members"]
    print(f"{center} çevresinde fırtına: {flights} uçuş yerde bekleyecek. Sistem yeri bilmiyor.")

    def found():
        focus = run.hub.get("odak") or {}
        return focus if focus.get("scope") == "bölge" and focus["sure"] and set(focus["members"]) & set(members) else None

    focus, took = _wait(run, found, seconds)
    if focus is None:
        return print(f"{took:.0f} saniyede kesin bir odak bulunamadı. Bu bölgede az uçuş olabilir.")
    inside, outside = Number(focus["inside"]), Number(focus["outside"])
    print(f"{took:.0f} saniye sonra sistemin yanıtı: {', '.join(focus['members'][:4])} çevresi. "
          f"Orada rötar normalin {inside:.1f} katı, ülkenin kalanında {outside:.1f} katı.")


def watch_fault(run, name, seconds=40):
    """Arızayı ver ve doktorun teşhisini bekle."""
    if not _ready(run):
        return
    already = len(run.doctor.log) + bool(run.doctor.episode)
    if not run.lab.fault(name):
        return print("Şu an arıza verilemiyor, süren arızanın bitmesini bekleyin.")
    print("Arıza verildi. Doktor hangisi olduğunu bilmiyor.")

    def found():
        answer = run.hub.get("teshis") or {}
        return answer if answer.get("cause") and len(run.doctor.log) + bool(run.doctor.episode) > already else None

    answer, took = _wait(run, found, seconds)
    if answer is None:
        return print(f"{took:.0f} saniyede teşhis konmadı.")
    print(f"{took:.0f} saniye sonra teşhis: {answer['title']}. {answer['evidence']}\nÖneri: {answer['advice']}")


def doctor_table(run):
    """Doktorun son muayenesi: kaynaktan çıktıya doğru her aday neden."""
    checks = (run.hub.get("teshis") or {}).get("checks") or []
    return pd.DataFrame([{
        "halka": c["stage"], "aday neden": c["title"], "ölçüm": c["what"] + (f" ({c['unit']})" if c["unit"] else ""),
        "olağan": c["usual"], "şimdi": c["now"], "sınır": c["limit"],
        "karar": "SUÇLU" if c["guilty"] else "elendi"} for c in checks])
