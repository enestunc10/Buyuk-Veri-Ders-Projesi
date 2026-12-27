import os
import platform
import tempfile
import unittest
from pathlib import Path
from unittest import mock

from src import spark_utils


@unittest.skipUnless(platform.system() == "Windows", "Java araması yalnız Windows'ta yapılır")
class JavaSearchTests(unittest.TestCase):
    """Aşama 1 ve 2 defterleri, setup_env komutunun kurduğu Java 17'yi bulmalı."""

    def java_home(self, current, user="Ali"):
        """JAVA_HOME `current` iken seçilen Java. None: değişken tanımlı değil. Program Files içinde Java yok sayılır."""
        exists = Path.exists
        with tempfile.TemporaryDirectory() as folder, mock.patch.dict(os.environ):
            installed = Path(folder) / user / "jdk-17"
            (installed / "bin").mkdir(parents=True)
            (installed / "bin" / "java.exe").touch()
            os.environ.pop("JAVA_HOME", None)
            os.environ.pop("JAVA_TOOL_OPTIONS", None)
            if current:
                os.environ["JAVA_HOME"] = current
            with mock.patch.object(spark_utils, "JDK_DIR", installed), \
                    mock.patch.object(Path, "exists", lambda p: "Program Files" not in str(p) and exists(p)):
                spark_utils.configure_spark_env()
            self.options = os.environ.get("JAVA_TOOL_OPTIONS", "")
            chosen = os.environ["JAVA_HOME"]
            return "setup_env" if chosen == str(installed) else chosen

    def test_java_from_setup_env_is_found(self):
        self.assertEqual(self.java_home(None), "setup_env")

    def test_newer_java_is_replaced(self):
        for current in (r"C:\Java\jdk-23", r"C:\Java\jdk-21.0.11.10-hotspot", r"C:\Users\ali17\jdk-23"):
            with self.subTest(current):
                self.assertEqual(self.java_home(current), "setup_env")

    def test_compatible_java_is_kept(self):
        for current in (r"C:\Java\jdk-17.0.12", r"C:\Java\jdk-11.0.26.4-hotspot"):
            with self.subTest(current):
                self.assertEqual(self.java_home(current), current)

    def test_turkish_user_name_gets_the_encoding_option(self):
        self.assertEqual(self.java_home(None, user="Ümit"), "setup_env")
        self.assertIn("-Dsun.stdout.encoding=", self.options)


if __name__ == "__main__":
    unittest.main()
