import http.client
import json
import socket
import subprocess
import sys
import time
import unittest
from urllib.parse import urlsplit

from src.config import PROJECT_ROOT
from src.streaming.setup_env import NOTEBOOK, check

TOKEN = "sinama"


def ask(port, path, method="GET"):
    """Yönlendirme adresini ve yanıtın gövdesini döndür."""
    connection = http.client.HTTPConnection("127.0.0.1", port, timeout=10)
    connection.request(method, path, headers={"Authorization": f"token {TOKEN}"})
    answer = connection.getresponse()
    return answer.getheader("Location"), answer.read()


class PresentTests(unittest.TestCase):
    """sunum.bat ile aynı yol: JupyterLab gerçekten açılır, yalnız tarayıcı başlatılmaz."""

    def setUp(self):
        missing = [name for name, ready, _ in check() if not ready]
        if missing:
            self.skipTest(f"Eksik: {', '.join(missing)}")
        with socket.create_server(("127.0.0.1", 0)) as free:
            self.port = free.getsockname()[1]
        self.server = subprocess.Popen(
            [sys.executable, "-m", "src.streaming.setup_env", "--present", "--no-browser",
             f"--ServerApp.port={self.port}", f"--IdentityProvider.token={TOKEN}"],
            cwd=PROJECT_ROOT, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        self.addCleanup(self.close)
        deadline = time.monotonic() + 90
        while True:
            try:
                ask(self.port, "/api")
                return
            except OSError:
                if time.monotonic() > deadline or self.server.poll() is not None:
                    self.fail("JupyterLab açılmadı")
                time.sleep(0.5)

    def close(self):
        try:
            ask(self.port, "/api/shutdown", "POST")
            self.server.wait(30)
        except (OSError, subprocess.TimeoutExpired):
            self.server.kill()

    def test_lab_opens_on_the_presentation_notebook(self):
        location, _ = ask(self.port, "/")
        self.assertEqual(urlsplit(location).path, f"/lab/tree/{NOTEBOOK}")
        kernels = json.loads(ask(self.port, "/api/kernelspecs")[1])["kernelspecs"]
        self.assertIn("ymh421-spark", kernels)


if __name__ == "__main__":
    unittest.main()
