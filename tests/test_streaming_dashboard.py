"""Pano sunucusu: sayfa, canlı veri ve deney masası düğmeleri. Kafka ve Spark gerektirmez."""

import json
import unittest
import urllib.error
import urllib.request
from types import SimpleNamespace
from unittest.mock import patch

from src.streaming import dashboard
from src.streaming.hub import Hub


class FakeLab:
    def __init__(self):
        self.calls = []

    def fault(self, name):
        if name == "deprem":
            raise ValueError("Bilinmeyen arıza: deprem")
        self.calls.append(("arıza", name))
        return True

    def storm(self, airport):
        self.calls.append(("fırtına", airport))
        return 17


class PageTests(unittest.TestCase):
    def test_page_opens_in_the_plain_view(self):
        page = (dashboard.HERE / "dashboard.html").read_text(encoding="utf-8")
        self.assertIn('<body class="sade">', page)
        self.assertIn('id="more"', page)


class ServerTests(unittest.TestCase):
    def setUp(self):
        self.run = SimpleNamespace(hub=Hub(), lab=FakeLab())
        with patch.object(dashboard, "render", lambda run: b"<html>pano</html>"):
            self.pano = dashboard.Dashboard(self.run, port=0).start()
        self.addCleanup(self.pano.stop)

    def post(self, order, origin=None, **headers):
        body = order if isinstance(order, bytes) else json.dumps(order).encode()
        request = urllib.request.Request(self.pano.url + "deney", data=body, method="POST", headers={
            "Content-Type": "application/json", "Origin": origin or self.pano.url.rstrip("/"), **headers})
        try:
            with urllib.request.urlopen(request, timeout=5) as answer:
                return answer.status, json.loads(answer.read())
        except urllib.error.HTTPError as error:
            return error.code, None

    def test_page_is_served(self):
        with urllib.request.urlopen(self.pano.url, timeout=5) as answer:
            self.assertEqual(answer.read(), b"<html>pano</html>")

    def test_buttons_reach_the_lab(self):
        self.assertEqual(self.post({"ariza": "sel"}), (200, {"tamam": True}))
        self.assertEqual(self.post({"firtina": "DEN"}), (200, {"tamam": True, "ucus": 17}))
        self.assertEqual(self.run.lab.calls, [("arıza", "sel"), ("fırtına", "DEN")])

    def test_other_web_sites_cannot_press_the_buttons(self):
        self.assertEqual(self.post({"ariza": "sel"}, origin="https://example.com")[0], 403)
        self.assertEqual(self.post({"ariza": "sel"}, Host="example.com")[0], 403)
        self.assertEqual(self.run.lab.calls, [])

    def test_nonsense_is_refused_without_harm(self):
        for order in ({"ariza": "deprem"}, {"firtina": 5}, {}, b"bozuk", [1]):
            self.assertEqual(self.post(order)[0], 400, order)
        self.assertEqual(self.post({"ariza": "sel"})[0], 200)


if __name__ == "__main__":
    unittest.main()
