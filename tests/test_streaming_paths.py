import os
import platform
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path

from src.config import PROJECT_ROOT
from src.streaming.paths import property_text, spark_environment
from src.streaming.settings import JARS_DIR, JDK_DIR

OPEN_SPARK = """
from src.streaming.jobs import spark_session
spark = spark_session("yol", cores=1, memory="1g")
print("SATIR", spark.range(5).count())
spark.stop()
"""


class TurkishFolderTests(unittest.TestCase):
    """Kullanıcı adı veya proje klasörü Türkçe harf içeren bir bilgisayar."""

    def test_kafka_reads_the_folder_name_unchanged(self):
        # Java ayar dosyasını UTF-8 değil ISO-8859-1 okur.
        folder = "C:/Users/Çağrı Işık/ymh421/kafka-veri"
        written = property_text(folder)
        self.assertTrue(written.isascii())
        self.assertEqual(written.encode("latin-1").decode("unicode_escape"), folder)

    @unittest.skipUnless(platform.system() == "Windows" and (JDK_DIR / "bin").exists() and JARS_DIR.exists(),
                         "Windows ve python -m src.streaming.setup_env gerekir")
    def test_spark_opens(self):
        import _winapi

        root = tempfile.TemporaryDirectory(prefix="Çağrı Işık ")
        self.addCleanup(root.cleanup)
        for program in (JDK_DIR, JARS_DIR):
            link = Path(root.name) / program.name
            _winapi.CreateJunction(str(program), str(link))
            self.addCleanup(os.rmdir, link)  # yalnız bağlantıyı siler, önce o kaldırılır
        done = subprocess.run([sys.executable, "-W", "ignore", "-c", OPEN_SPARK], cwd=PROJECT_ROOT, capture_output=True,
                              text=True, encoding="utf-8", errors="replace", timeout=180,
                              env=dict(os.environ, YMH421_HOME=root.name, PYTHONUTF8="1"))
        self.assertIn("SATIR 5", done.stdout, done.stderr[-800:])

    def test_plain_folder_changes_nothing(self):
        self.assertEqual(spark_environment("C:/Users/Ata/ymh421", "D:/proje/.venv"), {})


if __name__ == "__main__":
    unittest.main()
