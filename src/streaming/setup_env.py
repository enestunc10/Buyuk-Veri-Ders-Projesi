"""Aşama 3'ün programlarını (Java 17, Kafka, Spark-Kafka bağlayıcısı) yönetici izni istemeden kurar.

    python -m src.streaming.setup_env            eksikleri indirir ve denetler
    python -m src.streaming.setup_env --check    yalnız denetler
    python -m src.streaming.setup_env --present  denetler ve sunum defterini JupyterLab'da açar

Dosyalar %USERPROFILE%\\ymh421 altına iner. Sistemdeki Java veya Python kurulumlarına dokunulmaz.
Windows'ta Spark'ın gereksindiği iki Hadoop dosyası proje içindeki tools/hadoop/bin klasörüne konur.
"""

import argparse
import hashlib
import json
import os
import platform
import shutil
import subprocess
import sys
import tarfile
import tempfile
import urllib.request
import zipfile
from pathlib import Path

from src.config import AIRPORTS_PARQUET, BEST_MODEL_DIR, FLIGHTS_CLEAN_PARQUET, PROJECT_ROOT, TOOLS_DIR
from src.streaming import broker
from src.streaming.paths import spark_environment
from src.streaming.settings import BOOTSTRAP, HOME, JARS_DIR, JDK_DIR, KAFKA_DIR, PACK, STREAM_MODELS_DIR, packed

NOTEBOOK = "notebooks/03_structured_streaming_rotar_salgini.ipynb"
KAFKA = "3.9.2"
KAFKA_SHA512 = (
    "01186a5086b5ae753811ee71808a797baec1303d4e0d4b1c0acf42c489654a7b"
    "8988136f8469d0b66f0be439f8e3e9b816171ea0b0d7a36462b07aa2d3ef0023")
HADOOP_BIN = TOOLS_DIR / "hadoop" / "bin"
WINUTILS = "https://raw.githubusercontent.com/cdarlint/winutils/master/hadoop-3.3.6/bin/"
WINUTILS_SHA256 = {
    "winutils.exe": "496a591eb1e67df2a620f710d529ba6ddfe1c19149e6647cc4e320bb0efd8553",
    "hadoop.dll": "d7ab36a68518748cef142be2da5069b4c763c2cd764c1d2e6ac48c7200405be3"}
MAVEN = "https://repo1.maven.org/maven2/"
JARS = {  # PySpark 3.5.10, Scala 2.12
    "org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.10/spark-sql-kafka-0-10_2.12-3.5.10.jar":
        "fa0b92857d4e9067955815660f7c8a3b17a1b6f1",
    "org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.10/spark-token-provider-kafka-0-10_2.12-3.5.10.jar":
        "30acb4f0a3bda5b9a90b634495b1046baa382300",
    "org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar":
        "a2f55251deb3d31a21903a0cfbd4d1fa6b7463ca",
    "org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar":
        "8970fd110c965f285ed4c6e40be7630c62db6f68",
}


def _open(url):
    return urllib.request.urlopen(urllib.request.Request(url, headers={"User-Agent": "Mozilla/5.0"}), timeout=60)


def download(url, target, algorithm, expected):
    """İndir ve sağlama toplamını doğrula. Yarım kalan dosya hedef adını almaz."""
    target.parent.mkdir(parents=True, exist_ok=True)
    partial, digest, size = target.with_suffix(target.suffix + ".indiriliyor"), hashlib.new(algorithm), 0
    with _open(url) as source, open(partial, "wb") as out:
        total = int(source.headers.get("Content-Length") or 0)
        while chunk := source.read(1 << 20):
            out.write(chunk)
            digest.update(chunk)
            size += len(chunk)
            print(f"\r  {target.name}  {size >> 20} / {total >> 20} MB", end="", flush=True)
    print()
    if digest.hexdigest() != expected:
        partial.unlink()
        raise RuntimeError(f"{target.name} bozuk indi, sağlama toplamı tutmuyor. Yeniden deneyin.")
    partial.replace(target)
    return target


def _unpack(archive, target):
    """Arşivdeki tek kök klasörü hedef adıyla yerleştir."""
    holding = target.with_name(target.name + ".aciliyor")
    shutil.rmtree(holding, ignore_errors=True)
    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as z:
            z.extractall(holding)
    else:
        with tarfile.open(archive) as t:
            t.extractall(holding, filter="data")
    root = next(p for p in holding.iterdir() if p.is_dir())
    home = root / "Contents" / "Home"  # macOS paketi
    (home if home.exists() else root).replace(target)
    shutil.rmtree(holding, ignore_errors=True)
    archive.unlink()


def install_java():
    system = {"Windows": "windows", "Linux": "linux", "Darwin": "mac"}[platform.system()]
    machine = "aarch64" if platform.machine().lower() in ("arm64", "aarch64") else "x64"
    with _open(f"https://api.adoptium.net/v3/assets/latest/17/hotspot?os={system}&architecture={machine}&image_type=jdk") as r:
        package = json.load(r)[0]["binary"]["package"]
    _unpack(download(package["link"], HOME / "indirilen" / package["name"], "sha256", package["checksum"]), JDK_DIR)


def install_kafka():
    name = f"kafka_2.13-{KAFKA}.tgz"
    url = f"https://archive.apache.org/dist/kafka/{KAFKA}/{name}"
    _unpack(download(url, HOME / "indirilen" / name, "sha512", KAFKA_SHA512), KAFKA_DIR)


def install_jars():
    for path, sha1 in JARS.items():
        target = JARS_DIR / Path(path).name
        if not target.exists():
            download(MAVEN + path, target, "sha1", sha1)


def hadoop_ready():
    return platform.system() != "Windows" or all((HADOOP_BIN / name).exists() for name in WINUTILS_SHA256)


def install_hadoop():
    for name, checksum in WINUTILS_SHA256.items():
        if not (HADOOP_BIN / name).exists():
            download(WINUTILS + name, HADOOP_BIN / name, "sha256", checksum)


def missing_jars():
    return [Path(path).name for path in JARS if not (JARS_DIR / Path(path).name).exists()]


def check():
    """Her gereksinim için (ad, hazır mı, açıklama)."""
    try:
        import confluent_kafka
        import pyspark
        packages = (pyspark.__version__.startswith("3.5."),
                    f"PySpark {pyspark.__version__}, confluent-kafka {confluent_kafka.__version__}")
    except ImportError as error:
        packages = (False, f"{error.name} eksik: pip install -r requirements.txt")
    java = (JDK_DIR / "bin").exists()
    docker = broker.docker_ready()

    def source(path, drive):
        return "sunum paketi (depoda)" if packed(path).is_relative_to(PACK) else drive

    return [
        ("Python 3.11", sys.version_info[:2] == (3, 11), sys.version.split()[0]),
        ("Python paketleri", *packages),
        ("Java 17", java, str(JDK_DIR)),
        ("Spark-Kafka bağlayıcısı", not missing_jars(), str(JARS_DIR)),
        ("Kafka", broker.port_open(BOOTSTRAP) or docker or broker.native_ready(),
         "açık" if broker.port_open(BOOTSTRAP) else "Docker" if docker else "Docker'sız" if broker.native_ready() else "yok"),
        ("Windows dosyaları", hadoop_ready(), "tools/hadoop/bin"),
        ("Aşama 1 tabloları", packed(FLIGHTS_CLEAN_PARQUET).exists() and packed(AIRPORTS_PARQUET).exists(),
         source(FLIGHTS_CLEAN_PARQUET, "data/processed")),
        ("Aşama 2 modeli", (packed(BEST_MODEL_DIR.parent) / BEST_MODEL_DIR.name).exists(),
         source(BEST_MODEL_DIR.parent, "models/temporal")),
        ("Canlı model", (packed(STREAM_MODELS_DIR) / "usual.json").exists(), source(STREAM_MODELS_DIR, "models/streaming")),
    ]


def present(options=()):
    """Sunum defterini bu Python ve Java 17 ile aç. Kayıtlı bir Jupyter çekirdeği veya ham CSV gerekmez."""
    environment = dict(os.environ)
    if (JDK_DIR / "bin").exists():  # aynı pencerede açılan Aşama 1-2 defterleri de bu Java'yı kullansın
        environment.update(JAVA_HOME=str(JDK_DIR), PATH=str(JDK_DIR / "bin") + os.pathsep + os.environ.get("PATH", ""))
    environment.update(spark_environment(HOME, sys.prefix))
    with tempfile.TemporaryDirectory(prefix="ymh421_") as root:
        folder = Path(root) / "kernels" / "ymh421-spark"
        folder.mkdir(parents=True)
        spec = dict(argv=[sys.executable, "-m", "ipykernel_launcher", "-f", "{connection_file}"],
                    display_name="YMH421 Spark", language="python")
        (folder / "kernel.json").write_text(json.dumps(spec), encoding="utf-8")
        subprocess.run([sys.executable, "-m", "jupyterlab", "--ServerApp.ip=127.0.0.1",
                        f"--LabApp.default_url=/lab/tree/{NOTEBOOK}", *options],
                       cwd=PROJECT_ROOT, env=dict(environment, JUPYTER_PATH=root))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="indirme yapma")
    parser.add_argument("--install-only", action="store_true", help="Model eğitimi öncesi altyapıyı kur")
    parser.add_argument("--present", action="store_true", help="indirme yapma, defteri aç. Kalan seçenekler Jupyter'a gider")
    args, options = parser.parse_known_args()
    if not (args.check or args.present):
        steps = [("Java 17", (JDK_DIR / "bin").exists(), install_java), ("Kafka", (KAFKA_DIR / "libs").exists(), install_kafka),
                 ("Spark-Kafka bağlayıcısı", not missing_jars(), install_jars),
                 ("Windows dosyaları", hadoop_ready(), install_hadoop)]
        for name, ready, install in steps:
            if not ready:
                print(f"{name} indiriliyor")
                install()
        if args.install_only:
            return
    rows = check()
    for name, ready, detail in rows:
        print(f"{'hazır' if ready else 'EKSİK':6} {name:26} {detail}")
    if not all(ready for _, ready, _ in rows):
        raise SystemExit(1)
    print("Aşama 3 çalışmaya hazır.")
    if args.present:
        present(options)


if __name__ == "__main__":
    main()
