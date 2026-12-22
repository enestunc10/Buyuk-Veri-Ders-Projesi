"""Tarihsel uçuş kayıtlarını, gerçekleştikleri sırayla yayımlanabilecek olaylara çevirir."""

import numpy as np
import pandas as pd
import pyarrow.parquet as pq

from src.config import AIRPORTS_PARQUET, BEST_MODEL_DIR, FLIGHTS_CLEAN_PARQUET
from src.streaming.settings import HORIZON_MIN, TIME_ZONE_FIXES, VERDICT_MIN, packed

SCHEDULE = ["FLIGHT_ID", "FL_DATE", "AIRLINE_CODE", "ORIGIN", "DEST", "CRS_DEP_TIME", "CRS_ELAPSED_TIME", "DISTANCE"]
COLUMNS = ["EVENT_ID", "EVENT", "EVENT_TIME", *SCHEDULE, "DELAY"]
FLIGHT_COLUMNS = ["FL_DATE", "AIRLINE_CODE", "FL_NUMBER", "ORIGIN", "DEST", "CRS_DEP_TIME", "CRS_ARR_TIME", "CRS_ELAPSED_TIME",
                  "DISTANCE", "DEP_DELAY", "ARR_DELAY", "CANCELLED", "DIVERTED"]
KINDS = ("PLAN", "KALKTI", "ROTAR", "INDI", "VARIS_ROTARI", "IPTAL", "SAAT")
MINUTE = 60_000  # ms


def require_data():
    """Eksik dosyayı, nereden geleceğini söyleyerek bildir."""
    model = packed(BEST_MODEL_DIR.parent)
    needed = [packed(FLIGHTS_CLEAN_PARQUET), packed(AIRPORTS_PARQUET), model / BEST_MODEL_DIR.name, model / "top_airports.json"]
    missing = [str(path) for path in needed if not path.exists()]
    if missing:
        raise FileNotFoundError(
            "Eksik dosyalar:\n  " + "\n  ".join(missing) +
            "\nEkibin Drive klasöründeki data/processed ve models/temporal klasörlerini proje köküne kopyalayın "
            "(README bölüm 6) veya Aşama 1 ve 2'yi tam modda çalıştırın."
        )


def time_zones():
    table = pq.read_table(packed(AIRPORTS_PARQUET), columns=["IATA_CODE", "TZ_DATABASE"]).to_pandas()
    zones = table.dropna().set_index("IATA_CODE").TZ_DATABASE.to_dict()
    return {**zones, **TIME_ZONE_FIXES}


def _hhmm(values):
    return pd.to_timedelta(values // 100 * 60 + values % 100, unit="min")


def _milliseconds(times):
    return times.astype("datetime64[ms]").astype("int64")


def add_utc(flights):
    """Yerel tarifeyi UTC'ye çevir. Varış, kalkışa planlı süre eklenerek bulunur."""
    flights = flights.reset_index(drop=True)
    zones = flights.ORIGIN.astype(str).map(time_zones())
    if zones.isna().any():
        raise ValueError(f"Saat dilimi bilinmeyen havalimanı: {sorted(flights.ORIGIN[zones.isna()].unique())}")
    local = pd.to_datetime(flights.FL_DATE) + _hhmm(flights.CRS_DEP_TIME)
    departure = pd.Series(pd.NaT, index=flights.index, dtype="datetime64[ns]")
    for zone, rows in flights.groupby(zones, observed=True).groups.items():
        # Yaz saatinden çıkışta iki kez yaşanan saat ilk geçişine sabitlenir.
        times = local[rows].dt.tz_localize(zone, ambiguous=np.ones(len(rows), bool), nonexistent="shift_forward")
        departure[rows] = times.dt.tz_convert("UTC").dt.tz_localize(None)
    flights["DEP_UTC"] = _milliseconds(departure)
    flights["ARR_UTC"] = flights.DEP_UTC + flights.CRS_ELAPSED_TIME * MINUTE
    return flights


def utc_agreement(flights):
    """Hesaplanan UTC varışı yerel saate çevrilince tarifedeki varışla uyuşan uçuşların payı."""
    zones = time_zones()
    known = flights.dropna(subset=["ARR_UTC"])
    arrival = pd.to_datetime(known.ARR_UTC, unit="ms", utc=True)
    minutes = pd.Series(np.nan, index=known.index)
    for zone, rows in known.groupby(known.DEST.astype(str).map(zones), observed=True).groups.items():
        local = arrival[rows].dt.tz_convert(zone)
        minutes[rows] = local.dt.hour * 60 + local.dt.minute
    expected = (known.CRS_ARR_TIME // 100 * 60 + known.CRS_ARR_TIME % 100) % 1440
    return float((minutes == expected)[minutes.notna()].mean())


def load_flights(first_day, last_day):
    """Yerel kalkış tarihi verilen aralıkta olan uçuşlar."""
    require_data()
    source, (first, last) = packed(FLIGHTS_CLEAN_PARQUET), (pd.Timestamp(day).date() for day in (first_day, last_day))
    table = pq.read_table(source, columns=FLIGHT_COLUMNS, filters=[("FL_DATE", ">=", first), ("FL_DATE", "<=", last)]).to_pandas()
    if source != FLIGHTS_CLEAN_PARQUET and table.FL_DATE.nunique() < (last - first).days + 1:
        raise FileNotFoundError(f"{first} – {last} arası sunum paketinde yok, paket yalnız canlı senaryoların günlerini taşır.\n"
                                "Öteki günler için Drive'daki data/processed klasörünü proje köküne kopyalayın.")
    return add_utc(table)


def flight_ids(flights):
    dates = pd.to_datetime(flights.FL_DATE).dt.strftime("%Y-%m-%d")
    parts = [flights.AIRLINE_CODE, flights.FL_NUMBER, flights.ORIGIN, flights.DEST]
    ids = dates
    for part in parts:
        ids = ids + "|" + part.astype(str)
    return ids + "|" + flights.CRS_DEP_TIME.astype(str).str.zfill(4)


def to_events(flights, horizon=HORIZON_MIN):
    """Her uçuşu 2-5 olaya aç. ROTAR olayları, uçak kalkmasa bile 15. dakikada yayımlanır."""
    base = flights.assign(FLIGHT_ID=flight_ids(flights),
                          FL_DATE=pd.to_datetime(flights.FL_DATE).dt.strftime("%Y-%m-%d"))
    flown = base.CANCELLED == 0
    departed = flown & base.DEP_DELAY.notna()
    landed = flown & (base.DIVERTED == 0) & base.ARR_DELAY.notna() & base.ARR_UTC.notna()
    # (olay, koşul, başlangıç zamanı, eklenen dakika, taşınan gecikme)
    recipes = [
        ("PLAN", pd.Series(True, index=base.index), base.DEP_UTC, -horizon, None),
        ("KALKTI", departed, base.DEP_UTC, base.DEP_DELAY, base.DEP_DELAY),
        ("ROTAR", departed & (base.DEP_DELAY >= VERDICT_MIN), base.DEP_UTC, VERDICT_MIN, None),
        ("INDI", landed, base.ARR_UTC, base.ARR_DELAY, base.ARR_DELAY),
        ("VARIS_ROTARI", landed & (base.ARR_DELAY >= VERDICT_MIN), base.ARR_UTC, VERDICT_MIN, None),
        ("IPTAL", ~flown, base.DEP_UTC, 0, None),
    ]
    parts = []
    for kind, mask, start, minutes, delay in recipes:
        part = base.loc[mask, SCHEDULE].copy()
        part["EVENT"] = kind
        part["EVENT_TIME"] = (start + minutes * MINUTE)[mask].astype("int64")
        part["DELAY"] = delay[mask].astype("float64") if delay is not None else np.nan
        parts.append(part)
    out = pd.concat(parts, ignore_index=True)
    out["EVENT_ID"] = out.FLIGHT_ID + "#" + out.EVENT
    return out.sort_values(["EVENT_TIME", "EVENT_ID"], ignore_index=True)[COLUMNS]


def clock_events(start, end, every_min=1):
    """Uçuş yokken de olay zamanını ilerleten saat mesajları."""
    first, last = (pd.Timestamp(t).value // 10**6 for t in (start, end))
    times = np.arange(first, last + 1, every_min * MINUTE, dtype="int64")
    clock = pd.DataFrame({"EVENT_ID": [f"SAAT#{t}" for t in times], "EVENT": "SAAT", "EVENT_TIME": times})
    return clock.reindex(columns=COLUMNS)
