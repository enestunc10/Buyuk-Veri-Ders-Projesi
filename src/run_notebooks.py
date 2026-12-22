"""İki defteri ayrı Jupyter çekirdeklerinde çalıştırıp çıktıları denetle."""

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
from contextlib import contextmanager
from math import isclose
from pathlib import Path

import nbformat
from jupyter_client.kernelspec import KernelSpecManager, NoSuchKernel
from nbclient import NotebookClient

from src.config import PROJECT_ROOT, RAW_AIRLINES_DAT, RAW_AIRPORTS_DAT, RAW_FLIGHTS_CSV, TEST_YEAR, TRAIN_MAX_YEAR
from src.experiment import PERIODS, RunPaths, classification_metrics, select_validation

KERNEL = "ymh421-spark"


def preflight():
    """Eğitim başlamadan önce birbirinden bağımsız kurulum sorunlarını bildir."""
    errors = []
    for path in (RAW_FLIGHTS_CSV, RAW_AIRPORTS_DAT, RAW_AIRLINES_DAT):
        if not path.is_file() or not path.stat().st_size:
            errors.append(f"Ham veri yok veya boş: {path}")
    try:
        with socket.create_server(("127.0.0.1", 0)) as server:
            with socket.create_connection(server.getsockname(), timeout=3):
                pass
    except OSError as error:
        errors.append(f"Jupyter ve Spark için yerel TCP bağlantısı kurulamadı: {error}")

    try:
        registered = KernelSpecManager().get_kernel_spec(KERNEL).argv[0]
    except (NoSuchKernel, OSError, ValueError, IndexError):
        registered = None
    venv = PROJECT_ROOT / ".venv" / ("Scripts/python.exe" if os.name == "nt" else "bin/python")
    failures = []
    for exe in dict.fromkeys([registered, str(venv) if venv.is_file() else None, sys.executable]):
        if not exe:
            continue
        try:
            subprocess.run(
                [exe, "-c", "import ipykernel, pyspark, pandas, pyarrow, matplotlib, seaborn"],
                check=True, timeout=45, capture_output=True,
            )
        except subprocess.CalledProcessError as error:
            detail = error.stderr.decode(errors="replace").strip().splitlines()
            failures.append(f"{exe} → {detail[-1] if detail else error.returncode}")
        except (OSError, subprocess.TimeoutExpired) as error:
            failures.append(f"{exe} → {error}")
        else:
            break
    else:
        errors.append(f"{KERNEL} için uygun Python bulunamadı. README bölüm 3'ü kontrol edin.")
        errors.extend(failures)
    if errors:
        raise SystemExit("\n".join(errors))
    return exe, exe == registered


@contextmanager
def kernel_session():
    exe, registered = preflight()
    if registered:
        yield exe
        return
    # Eski / eksik kullanıcı kaydını değiştirmeden yalnız bu süreçte geçerli bir çekirdek tanımla.
    with tempfile.TemporaryDirectory(prefix="ymh421_") as root:
        folder = Path(root) / "kernels" / KERNEL
        folder.mkdir(parents=True)
        spec = {"argv": [exe, "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                "display_name": "YMH421 Spark", "language": "python"}
        (folder / "kernel.json").write_text(json.dumps(spec), encoding="utf-8")
        previous = os.environ.get("JUPYTER_PATH")
        os.environ["JUPYTER_PATH"] = root + (os.pathsep + previous if previous else "")
        try:
            print(f"Geçici Jupyter çekirdeği → {exe}", flush=True)
            yield exe
        finally:
            if previous is None:
                os.environ.pop("JUPYTER_PATH", None)
            else:
                os.environ["JUPYTER_PATH"] = previous


def check_kernel():
    book = nbformat.v4.new_notebook(cells=[
        nbformat.v4.new_code_cell("from src.verify_env import main\nmain()")
    ])
    NotebookClient(book, kernel_name=KERNEL, timeout=240).execute(cwd=str(PROJECT_ROOT))
    for output in book.cells[0].outputs:
        if output.output_type == "stream":
            print(output.text, end="")
    print("Jupyter çekirdeği ve Spark doğrulandı.")


def check_reports(run):
    def read(name):
        return json.loads((run.output / "metrics" / name).read_text(encoding="utf-8"))

    first = read("stage1_summary.json")
    second = read("stage2_metrics.json")
    mode = "demo" if run.demo else "full"
    if first["mode"] != mode or second["mode"] != mode:
        raise ValueError("Defterlerin çalışma modları farklı.")
    if second["protocol"] == "temporal_v3":
        from src.validation import check_diagnostics, choose_families
        candidates = choose_families(second["search_results"], run.demo)
        if candidates != second["model_comparison"]:
            raise ValueError("Algoritma liderleri doğrulama tablosuyla eşleşmedi.")
        check_diagnostics(second)
    elif second["protocol"] == "temporal_v2":
        candidates = second["model_comparison"] + second["covid_drift_experiment"][1:] + second["gbt_grid"]
    else:
        raise ValueError("Bilinmeyen deney protokolü.")
    winner = select_validation(candidates)
    if winner != second["selected_validation"]:
        raise ValueError("Seçilen model doğrulama sonuçlarıyla eşleşmedi.")
    if second["periods"] != {k: list(map(str, dates)) for k, dates in PERIODS.items()}:
        raise ValueError("Raporun eğitim, doğrulama veya test tarihleri hatalı.")
    if second["without_coordinates"]["coordinates"]:
        raise ValueError("Koordinat kontrolü hatalı.")
    scores = second["test_metrics"]
    if scores["period"] != "test" or scores["Experiment"] != winner["Experiment"]:
        raise ValueError("Seçilen modelin nihai test sonucu eksik.")
    test = next((r for r in first["jan_aug"] if r["Year"] == TEST_YEAR), None)
    if test is None or test["Jan_Aug_Count"] != second["test_rows"]:
        raise ValueError("İki defterin test uçuşu sayıları farklı.")
    keys = ("TN", "FP", "FN", "TP")
    counts = [scores[key] for key in keys]
    if sum(counts) != second["test_rows"] or scores["TP"] + scores["FN"] != test["Jan_Aug_Delayed"]:
        raise ValueError("Hata matrisi test verisiyle eşleşmedi.")
    for name, expected in classification_metrics(*counts).items():
        if not isclose(scores[name], expected, rel_tol=0, abs_tol=1e-9):
            raise ValueError(f"{name} değeri hata matrisiyle tutarsız.")
    ref = json.loads((run.models / "top_airports.json").read_text(encoding="utf-8"))
    if (ref["algorithm"] != winner["algorithm"] or ref["best_regime"] != winner["regime"]
            or ref["params"] != winner["params"]):
        raise ValueError("Model ayarları doğrulamada seçilen adayla eşleşmedi.")
    if second["protocol"] == "temporal_v3" and (
        ref.get("protocol") != second["protocol"] or ref.get("top_k_airports") != winner["top_k"]
        or len(ref["top_origins"]) != len(set(ref["top_origins"]))
        or len(ref["top_dests"]) != len(set(ref["top_dests"]))
    ):
        raise ValueError("Modelin eğitim referansı eksik veya yanlış.")
    # C stratejisi pandemi uçuşlarını atar. 2022 her stratejide son eğitime eklenir.
    expected_rows = winner["train_rows"] + sum(winner[key] for key in keys)
    if (ref["train_max_year"] != TRAIN_MAX_YEAR
            or not (second["refit_rows"] == ref["train_rows"] == sum(ref["class_counts"].values()) == expected_rows)
            or (winner["regime"] != "C" and expected_rows + second["test_rows"] != first["ml_row_count"])):
        raise ValueError("Yeniden eğitim kayıtları dönemlerle veya sınıf sayılarıyla tutarsız.")
    metadata = run.models / "best_delay_model" / "metadata" / "part-00000"
    uid = json.loads(metadata.read_text(encoding="utf-8"))["uid"]
    if ref["demo"] != run.demo or not (ref["pipeline_uid"] == second["pipeline_uid"] == uid):
        raise ValueError("Model, havalimanı listesi ve rapor aynı çalıştırmaya ait değil.")
    if not run.demo and first["aggregate_query_benchmark"] is None:
        raise ValueError("CSV ve Parquet sorguları karşılaştırılamadı.")


def execute_notebooks(run, analytics=False):
    output = run.output / "notebooks"
    output.mkdir(parents=True, exist_ok=True)
    names = (("04_spark_sql.ipynb", "05_graphframes.ipynb") if analytics else
             ("01_preprocessing_and_mapreduce.ipynb", "02_mllib_delay_prediction.ipynb"))
    for name in names:
        source = PROJECT_ROOT / "notebooks" / name
        print(f"Çalışıyor → {source.name}", flush=True)
        book = nbformat.read(source, as_version=4)
        client = NotebookClient(book, kernel_name=KERNEL, timeout=3600, allow_errors=False)
        client.execute(cwd=str(source.parent), env=dict(os.environ, YMH421_DEMO="1" if run.demo else "0"))
        nbformat.write(book, output / name)
    if not analytics:
        check_reports(run)
    print(f"Doğrulandı → {output}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--analytics", action="store_true", help="Tam Aşama 1 verisinden SQL ve graf tablolarını üret.")
    mode.add_argument("--full", action="store_true", help="Tam veriyi işle ve tam deney çıktılarını güncelle.")
    mode.add_argument("--check", action="store_true", help="Jupyter üzerinden kısa bir Spark denemesi yap.")
    mode.add_argument("--present", action="store_true", help="JupyterLab'ı sunum modunda aç.")
    args = parser.parse_args()
    with kernel_session():
        if args.check:
            check_kernel()
        elif args.analytics:
            execute_notebooks(RunPaths(demo=False), analytics=True)
        elif args.present:
            subprocess.run([sys.executable, "-m", "jupyterlab", "--ServerApp.ip=127.0.0.1",
                            "--ServerApp.default_url=/lab/tree/notebooks"],
                           cwd=PROJECT_ROOT, env=dict(os.environ, YMH421_DEMO="1"), check=True)
        else:
            execute_notebooks(RunPaths(demo=not args.full))


if __name__ == "__main__":
    main()
