"""Klasör adında Türkçe harf olan bilgisayarlar: Masaüstü, C:\\Users\\Çağrı. Java böyle yolları iki yerde bozar."""

import os
import platform


def property_text(text):
    """Java ayar dosyasını ISO-8859-1 okur. Harfler kaçış dizisiyle yazılmazsa Kafka yanlış adlı bir klasör arar."""
    return "".join(c if c.isascii() else f"\\u{ord(c):04x}" for c in text)


def spark_environment(*folders):
    """Spark'ın Windows betiği, Java'nın yazdığı başlatma komutunu konsolun kod sayfasıyla okur. Java ise Windows'un
    sayfasıyla yazar (Türkçede 857 ve 1254). Yolda Türkçe harf varsa Spark "Java gateway process exited" der ve açılmaz.
    Döndürür: gerekiyorsa eklenecek ortam değişkeni, gerekmiyorsa boş."""
    if platform.system() != "Windows" or all(str(folder).isascii() for folder in folders):
        return {}
    import ctypes

    console = ctypes.windll.kernel32
    page = console.GetConsoleOutputCP() or console.GetOEMCP()
    option = "-Dsun.stdout.encoding=" + ("UTF-8" if page == 65001 else f"cp{page}")
    present = os.environ.get("JAVA_TOOL_OPTIONS", "")
    return {} if option in present else {"JAVA_TOOL_OPTIONS": f"{present} {option}".strip()}
