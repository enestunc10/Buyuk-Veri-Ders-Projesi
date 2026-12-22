"""Canlı pano: koşunun son durumunu yerel bir web sayfasında gösterir. İnternet gerektirmez."""

import json
import math
import re
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pandas as pd
import pyarrow.parquet as pq

from src.config import AIRLINES_PARQUET, AIRPORTS_PARQUET, FLIGHTS_CLEAN_PARQUET
from src.streaming.alarms import DECISION_SECONDS
from src.streaming.lab import FAULTS, STORM_H, STORM_KM
from src.streaming.settings import HORIZON_MIN, packed

HERE = Path(__file__).parent
HUBS = 24
# Resmî duyurular yalnız ekranda karşılaştırma içindir, motor bunları bilmez.
NOTES = {"2023-01-11": [("2023-01-11 12:30", "2023-01-11 14:00", "FAA durdurması")],
         "2023-04-18": [("2023-04-18 14:36", "2023-04-18 15:00", "Southwest durdurması")]}


# --- Harita izdüşümü (d3.geoAlbersUsa ile aynı, 975 × 610) ---
def _conic(south, north, rotation, center, scale, translate):
    south, north = math.radians(south), math.radians(north)
    n = (math.sin(south) + math.sin(north)) / 2
    c = 1 + math.sin(south) * (2 * n - math.sin(south))
    rho = math.sqrt(c) / n

    def raw(longitude, latitude):
        r = math.sqrt(max(0.0, c - 2 * n * math.sin(math.radians(latitude)))) / n
        angle = math.radians(longitude) * n
        return r * math.sin(angle), rho - r * math.cos(angle)

    x0, y0 = raw(*center)

    def project(longitude, latitude):
        x, y = raw((longitude + rotation + 180) % 360 - 180, latitude)
        return translate[0] + scale * (x - x0), translate[1] - scale * (y - y0)
    return project


_K, _X, _Y = 1300, 487.5, 305
_MAIN = _conic(29.5, 45.5, 96, (-0.6, 38.7), _K, (_X, _Y))
_ALASKA = _conic(55, 65, 154, (-2, 58.5), _K * 0.35, (_X - 0.307 * _K, _Y + 0.201 * _K))
_HAWAII = _conic(8, 18, 157, (-3, 19.9), _K, (_X - 0.205 * _K, _Y + 0.212 * _K))


def albers_usa(longitude, latitude, main_only=False):
    """Boylam ve enlemden harita noktası. Alaska, Hawaii ve Karayipler kendi kutularına taşınır."""
    if main_only:
        return _MAIN(longitude, latitude)
    if longitude > 0 or latitude < 0:                       # Guam, Saipan, Samoa
        return 372 + (longitude % 360 - 145) * 1.2, 592 - latitude * 0.6
    if latitude > 50:
        return _ALASKA(longitude, latitude)
    if longitude < -140:
        return _HAWAII(longitude, latitude)
    if longitude > -68 and latitude < 20:                   # Porto Riko ve Virjin Adaları
        return 915 + (longitude + 66) * 16, 575 - (latitude - 18.2) * 16
    return _MAIN(longitude, latitude)


# --- Sayfanın sabit bilgileri ---
def _short(name):
    """Delta Air Lines Inc. → Delta Air Lines"""
    return re.sub(r"(\s+(Inc|Co|LLC|Corporation|Network)\.?)+$", "", name.split(" d/b/a ")[-1])


def page_meta(run):
    used = pq.read_table(packed(FLIGHTS_CLEAN_PARQUET), columns=["ORIGIN"])["ORIGIN"].to_pandas().value_counts()
    airports = pq.read_table(packed(AIRPORTS_PARQUET)).to_pandas().set_index("IATA_CODE")
    known = [code for code in used.index if code in airports.index]
    places = {}
    for code in known:
        row = airports.loc[code]
        x, y = albers_usa(row.LONGITUDE, row.LATITUDE)
        places[code] = [round(x, 1), round(y, 1), row.AIRPORT_NAME, row.CITY]
    airlines = pq.read_table(packed(AIRLINES_PARQUET)).to_pandas()
    day = f"{run.start:%Y-%m-%d}"
    notes = [{"from": pd.Timestamp(a).value // 10**6, "to": pd.Timestamp(b).value // 10**6, "text": text}
             for a, b, text in NOTES.get(day, [])]
    return dict(
        title=run.title.replace(" · ", ", ") or f"{run.start:%d.%m.%Y %H:%M} – {run.end:%d.%m.%Y %H:%M} UTC",
        run=run.run_id, start=run.start_ms, end=run.end_ms, horizon=HORIZON_MIN * 60_000, decision=DECISION_SECONDS, notes=notes,
        airports=places, order=known[::-1], hubs=known[:HUBS],
        airlines={r.AIRLINE_CODE: _short(r.AIRLINE) for r in airlines.itertuples()},
        map=json.loads((HERE / "us_map.json").read_text(encoding="utf-8")), faults=FAULTS if run.speed else {}, storm=STORM_H,
        storm_km=STORM_KM,
    )


def _plain(value):
    """numpy ve pandas değerlerini JSON'a çevir."""
    return value.isoformat() if hasattr(value, "isoformat") else value.item()


def render(run):
    page = (HERE / "dashboard.html").read_text(encoding="utf-8")
    meta = json.dumps(page_meta(run), ensure_ascii=False, default=_plain).replace("</", "<\\/")
    return page.replace("/*META*/null", meta).encode("utf-8")


def order(lab, request):
    """Deney masası isteği: {"ariza": "sel"} veya {"firtina": "DEN"}"""
    if isinstance(request, dict) and isinstance(request.get("ariza"), str):
        return dict(tamam=lab.fault(request["ariza"]))
    if isinstance(request, dict) and isinstance(request.get("firtina"), str):
        return dict(tamam=True, ucus=lab.storm(request["firtina"]))
    raise ValueError("Tanınmayan istek")


class Dashboard:
    def __init__(self, run, port=8765):
        self.hub, self._closing = run.hub, threading.Event()
        body, lab = render(run), run.lab
        hub, closing = self.hub, self._closing

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                path = self.path.split("?")[0]
                if path == "/":
                    self.send_response(200)
                    self.send_header("Content-Type", "text/html; charset=utf-8")
                    self.send_header("Content-Length", str(len(body)))
                    self.end_headers()
                    self.wfile.write(body)
                elif path == "/akis":
                    self._events()
                else:
                    self.send_error(404)

            def do_POST(self):
                try:
                    # Gövde, reddedilecek istekte de okunur. Okunmadan kapanan bağlantıyı Windows koparır, yanıt ulaşmaz.
                    body = self.rfile.read(min(max(int(self.headers.get("Content-Length") or 0), 0), 1000))
                except ValueError:
                    return self.send_error(400)
                # Tarayıcıda açık başka bir site düğmelere basamasın: istek panonun kendi sayfasından gelmeli.
                host = "127.0.0.1:%d" % self.server.server_address[1]
                if self.path != "/deney" or self.headers.get("Host") != host or self.headers.get("Origin") != f"http://{host}":
                    return self.send_error(403)
                try:
                    answer = json.dumps(order(lab, json.loads(body))).encode("utf-8")
                except ValueError:
                    return self.send_error(400)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(answer)))
                self.end_headers()
                self.wfile.write(answer)

            def _events(self):
                """Yalnız değişen bölümler, saniyede en çok beş kez gönderilir (Server-Sent Events)."""
                self.send_response(200)
                self.send_header("Content-Type", "text/event-stream; charset=utf-8")
                self.send_header("Cache-Control", "no-store")
                self.end_headers()
                version = 0
                try:
                    while not closing.is_set():
                        changed, version = hub.since(version, timeout=5)
                        text = "data: " + json.dumps(changed, ensure_ascii=False, default=_plain) if changed else ": bekliyor"
                        self.wfile.write((text + "\n\n").encode("utf-8"))
                        self.wfile.flush()
                        time.sleep(0.2)
                except OSError:  # sekme kapandı
                    pass

            def log_message(self, *_):
                pass

        for candidate in (port, 0):  # tercih edilen port doluysa boş bir port seç
            try:
                self._server = ThreadingHTTPServer(("127.0.0.1", candidate), Handler)
                break
            except OSError:
                continue
        self._server.daemon_threads = True
        self.url = f"http://127.0.0.1:{self._server.server_address[1]}/"

    def start(self):
        threading.Thread(target=self._server.serve_forever, name="pano", daemon=True).start()
        return self

    def show(self, height=860):
        """Panoyu defterin içinde aç."""
        from IPython.display import IFrame
        return IFrame(self.url, width="100%", height=height)

    def stop(self):
        self._closing.set()
        self._server.shutdown()
        self._server.server_close()
