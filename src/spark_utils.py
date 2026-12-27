"""
Windows ve yerel mod uyumlu Apache Spark oturum (SparkSession) kurulum yardımcısı.

Özellikle Windows ortamında sık yaşanan şu 3 sorunu otomatik önler:
1. Sistem JAVA_HOME'unun JDK 21/23 gibi Spark 3.5 ile uyumsuz bir sürüme bakması -> JDK 17 seçilir.
2. PySpark driver ve worker Python yollarının uyuşmaması -> aktif .venv Python yolu zorlanır.
3. Yerel Parquet yazımında HADOOP_HOME / winutils.exe eksikliği -> tools/hadoop otomatik bağlanır.
"""

from __future__ import annotations

import ctypes
import os
import platform
import re
import sys
from pathlib import Path
from typing import Dict, Optional

from src.config import PROJECT_ROOT, TOOLS_DIR
from src.streaming.paths import spark_environment
from src.streaming.settings import JDK_DIR


def _to_short_path(path_str: str) -> str:
    """Windows'ta boşluk içeren yolları (örn. 'big data') 8.3 kısa yola çevirir."""
    if platform.system() != "Windows" or " " not in path_str:
        return path_str
    buf = ctypes.create_unicode_buffer(512)
    res = ctypes.windll.kernel32.GetShortPathNameW(path_str, buf, len(buf))
    return buf.value if res > 0 else path_str


def _java_major(java_home: str) -> str:
    """Klasör adındaki ana sürüm: 'jdk-17' -> '17', 'jdk-21.0.11.10-hotspot' -> '21'."""
    number = re.search(r"\d+", Path(java_home).name)
    return number.group() if number else ""


def _find_compatible_java_home() -> Optional[str]:
    """Spark 3.5.x için uyumlu bir Java 17 (veya Java 11) kurulumu bulur."""
    candidates = [
        Path(r"C:\Program Files\Java\jdk-17"),
        *sorted(Path(r"C:\Program Files\Microsoft").glob("jdk-17*"), reverse=True),
        *sorted(Path(r"C:\Program Files\Eclipse Adoptium").glob("jdk-17*"), reverse=True),
        *sorted(Path(r"C:\Program Files\Java").glob("jdk-17*"), reverse=True),
        JDK_DIR,  # `python -m src.streaming.setup_env` komutunun kurduğu Java 17
        *sorted(Path(r"C:\Program Files\Eclipse Adoptium").glob("jdk-11*"), reverse=True),
    ]
    for path in candidates:
        if (path / "bin" / "java.exe").exists():
            return str(path)
    return None


def configure_spark_env() -> Dict[str, str]:
    """SparkSession başlatılmadan önce gerekli ortam değişkenlerini ayarlar."""
    applied: Dict[str, str] = {}

    # 1. PySpark driver ve worker için aktif sanal ortam Python'unu sabitle
    py_exe = _to_short_path(sys.executable)
    os.environ["PYSPARK_PYTHON"] = py_exe
    os.environ["PYSPARK_DRIVER_PYTHON"] = py_exe
    applied["PYSPARK_PYTHON"] = py_exe

    # 2. Windows'ta Java 17 LTS'e yönlendir (JDK 21/23 Spark 3.5 SecurityManager hatasını önler)
    if platform.system() == "Windows":
        current_java = os.environ.get("JAVA_HOME", "")
        if _java_major(current_java) not in ("17", "11"):
            compat_java = _find_compatible_java_home()
            if compat_java:
                os.environ["JAVA_HOME"] = compat_java
                java_bin = str(Path(compat_java) / "bin")
                if java_bin not in os.environ.get("PATH", ""):
                    os.environ["PATH"] = java_bin + os.pathsep + os.environ.get("PATH", "")
                applied["JAVA_HOME"] = compat_java

        # 3. Proje içi tools/hadoop/bin/winutils.exe varsa HADOOP_HOME olarak bağla
        local_hadoop = TOOLS_DIR / "hadoop"
        winutils = local_hadoop / "bin" / "winutils.exe"
        if winutils.exists():
            short_hadoop = _to_short_path(str(local_hadoop))
            os.environ["HADOOP_HOME"] = short_hadoop
            os.environ["hadoop.home.dir"] = short_hadoop
            hadoop_bin = str(Path(short_hadoop) / "bin")
            if hadoop_bin not in os.environ.get("PATH", ""):
                os.environ["PATH"] = hadoop_bin + os.pathsep + os.environ.get("PATH", "")
            applied["HADOOP_HOME"] = short_hadoop
        elif os.environ.get("HADOOP_HOME"):
            applied["HADOOP_HOME"] = os.environ["HADOOP_HOME"]

        # 4. Java veya proje klasörünün yolunda Türkçe harf varsa Spark yine açılsın
        os.environ.update(spark_environment(PROJECT_ROOT, sys.prefix, os.environ.get("JAVA_HOME", "")))

    applied.setdefault("JAVA_HOME", os.environ.get("JAVA_HOME", "NOT_SET"))
    return applied


def create_spark_session(
    app_name: str = "YMH421-FlightDelays",
    driver_memory: str = "4g",
    shuffle_partitions: int = 16,
    master: str = "local[*]",
    extra_configs: Optional[Dict[str, str]] = None,
):
    """
    Yerel çalışma ve canlı sunum için optimize edilmiş bir SparkSession döndürür.
    """
    configure_spark_env()

    from pyspark.sql import SparkSession

    builder = (
        SparkSession.builder
        .appName(app_name)
        .master(master)
        .config("spark.driver.memory", driver_memory)
        .config("spark.sql.shuffle.partitions", str(shuffle_partitions))
        .config("spark.sql.parquet.compression.codec", "snappy")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.ui.showConsoleProgress", "true")
    )

    if extra_configs:
        for key, value in extra_configs.items():
            builder = builder.config(key, value)

    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark


def print_environment_info(spark) -> None:
    """Rapor ve canlı sunum için kullanılan tüm platform sürümlerini özetler."""
    import numpy as np
    import pandas as pd
    import pyspark

    jvm_java = spark._jvm.java.lang.System.getProperty("java.version")
    print("=" * 60)
    print("YMH421 - Apache Spark Çalışma Ortamı Özeti")
    print("=" * 60)
    print(f"Proje Kökü     : {PROJECT_ROOT}")
    print(f"Python         : {sys.version.split()[0]} ({sys.executable})")
    print(f"Java (JVM)     : {jvm_java} (JAVA_HOME={os.environ.get('JAVA_HOME')})")
    print(f"HADOOP_HOME    : {os.environ.get('HADOOP_HOME', 'Ayarlı değil')}")
    print(f"PySpark        : {pyspark.__version__}")
    print(f"Spark Master   : {spark.sparkContext.master}")
    print(f"App Name       : {spark.sparkContext.appName}")
    print(f"NumPy / Pandas : {np.__version__} / {pd.__version__}")
    print("=" * 60)
