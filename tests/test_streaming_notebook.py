"""Kısa sunum defteri: kısa kalır, hücreleri derlenir, kullandığı her ad ve resim projede vardır."""

import json
import re
import sys
import unittest
import warnings
from unittest.mock import patch

from src.config import PROJECT_ROOT
from src.streaming.setup_env import NOTEBOOK


class ShortNotebookTests(unittest.TestCase):
    def setUp(self):
        cells = json.loads((PROJECT_ROOT / NOTEBOOK).read_text(encoding="utf-8"))["cells"]
        self.code = ["".join(c["source"]) for c in cells if c["cell_type"] == "code"]
        self.text = "\n".join("".join(c["source"]) for c in cells if c["cell_type"] == "markdown")

    def test_it_stays_short(self):
        self.assertLessEqual(len(self.code), 12)
        self.assertLess(len(self.text.split()), 300)

    def test_cells_compile_and_every_import_exists(self):
        for cell in self.code:
            compile(cell, NOTEBOOK, "exec")
        with patch.object(sys, "path", list(sys.path)), warnings.catch_warnings():
            exec(self.code[0], {})

    def test_links_and_pictures_exist(self):
        for target in re.findall(r"\]\((?!http)([^)#]+)\)", self.text):
            self.assertTrue((PROJECT_ROOT / "notebooks" / target).exists(), target)


if __name__ == "__main__":
    unittest.main()
