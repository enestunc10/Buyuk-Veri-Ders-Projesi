"""Değişmezlik deneyi: kusurlar, yığın boyu veya ani çökme tek bir tahmini değiştirir mi?

    python -m src.streaming.experiments

Aynı altı saat üç ayrı süreçte oynatılır:
    temiz     kusursuz mesajlar, büyük yığınlar
    kusurlu   kopya, gecikme, bozuk ve gelecek tarihli mesajlar, küçük yığınlar
    çökme     kusurlu akış. Süreç, çıktıyı yazdıktan hemen sonra ve Spark yığını onaylamadan önce kendini öldürür,
              ardından aynı kontrol noktasından yeniden başlatılır
"""

import json
import os
import subprocess
import sys
import uuid

import numpy as np
import pandas as pd

from src.config import METRICS_DIR, PROJECT_ROOT
from src.streaming.engine import FEATURES

WINDOW = ("2023-01-11 12:00", "2023-01-11 18:00")
COLUMNS = ["P_FROZEN", "P_LIVE", *FEATURES]


def launch(run_id, *arguments, check=True):
    """Canlı koşuyu ayrı bir süreçte çalıştır ve JSON raporunu döndür."""
    command = [sys.executable, "-W", "ignore", "-m", "src.streaming.live", "--run-id", run_id, "--speed", "max",
               "--no-dashboard", *map(str, arguments)]
    done = subprocess.run(command, cwd=PROJECT_ROOT, capture_output=True, text=True, encoding="utf-8", errors="replace",
                          timeout=600, env=dict(os.environ, PYTHONUTF8="1"))
    if done.returncode:
        if check:
            raise RuntimeError(f"{run_id} tamamlanmadı:\n{done.stdout[-1500:]}\n{done.stderr[-1500:]}")
        return None
    # Windows, Spark kapanırken raporun ardına kendi satırlarını ekleyebiliyor.
    return json.loads(next(line for line in reversed(done.stdout.splitlines()) if line.startswith("{")))


def invariance(window=WINDOW, crash_after=3):
    """Üç koşuyu çalıştır. Döndürür: özet tablo ve koşuların tahminleri."""
    from src.streaming.live import read_predictions

    tag = uuid.uuid4().hex[:6]
    names = {kind: f"deney-{kind}-{tag}" for kind in ("temiz", "kusurlu", "cokme")}
    # Hızlı okumada bölümler arası küçük kaymalar olur. Su seviyesi 2 saat tutulur, sonuç bundan etkilenmez.
    common = ["--start", window[0], "--end", window[1], "--watermark", 120]
    small = ["--max-offsets", 900]
    reports = {"temiz": launch(names["temiz"], *common, "--clean", "--max-offsets", 4000),
               "kusurlu": launch(names["kusurlu"], *common, *small)}
    crashed = launch(names["cokme"], *common, *small, "--crash-after", crash_after, check=False) is None
    reports["cokme"] = launch(names["cokme"], *common, *small, "--resume")

    predictions = {kind: read_predictions(name).set_index("FLIGHT_ID").sort_index() for kind, name in names.items()}
    clean, rows = predictions["temiz"], []
    for kind, table in predictions.items():
        same_flights = table.index.is_unique and table.index.equals(clean.index)
        gap = float(np.abs(table[COLUMNS].to_numpy() - clean[COLUMNS].to_numpy()).max()) if same_flights else None
        report = reports[kind]
        rows.append(dict(
            koşu=kind, mesaj=sum(report["gonderilen"].values()), karantina=report["karantina"],
            geç_kalan=report["dusen"] if kind != "cokme" else None,  # Spark'ın bu sayacı süreçle birlikte sıfırlanır
            çöktü=kind == "cokme" and crashed, tahmin=len(table), aynı_uçuşlar=same_flights, en_büyük_fark=gap))
    return pd.DataFrame(rows), predictions, reports


def main():
    sys.stdout.reconfigure(encoding="utf-8")
    table = invariance()[0]
    saved = table.to_json(orient="records", indent=2, force_ascii=False)
    (METRICS_DIR / "stage3_invariance.json").write_text(saved, encoding="utf-8")
    print(table.to_string(index=False))


if __name__ == "__main__":
    main()
