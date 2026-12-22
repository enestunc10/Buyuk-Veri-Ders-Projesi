"""Güç kısıtlaması: Windows'ta süreç kendisini ve çocuklarını tam hıza alabilmeli, başka sistemde zararsız olmalı."""

import os
import platform
import subprocess
import sys
import unittest
from unittest.mock import patch

from src.streaming import power


class PowerTests(unittest.TestCase):
    @unittest.skipUnless(platform.system() == "Windows", "Yalnız Windows")
    def test_process_and_children_are_exempted(self):
        child = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(30)"])
        self.addCleanup(child.wait, 10)
        self.addCleanup(child.kill)
        done = power.full_speed()
        self.assertIn(os.getpid(), done)
        self.assertIn(child.pid, done)
        self.assertEqual((power.exempt(os.getpid()), power.exempt(child.pid)), (True, True))

    @unittest.skipUnless(platform.system() == "Windows", "Yalnız Windows")
    def test_vanished_process_is_ignored(self):
        self.assertEqual(power.full_speed([4_000_000]), [])

    def test_other_systems_are_left_alone(self):
        with patch("src.streaming.power.platform.system", return_value="Linux"):
            self.assertEqual(power.full_speed(), [])


if __name__ == "__main__":
    unittest.main()
