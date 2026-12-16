"""Başlatma kontrolleri eğitim verisini ve kullanıcı çekirdeklerini değiştirmemeli."""

import io
import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

from jupyter_client.kernelspec import KernelSpecManager, NoSuchKernel

from src import run_notebooks as runner


@patch("sys.stdout", new=io.StringIO())
class LauncherTests(unittest.TestCase):
    @patch.object(runner, "RAW_FLIGHTS_CSV", Path(__file__))
    @patch.object(runner, "RAW_AIRPORTS_DAT", Path(__file__))
    @patch("src.run_notebooks.socket.create_server")
    @patch("src.run_notebooks.socket.create_connection")
    @patch("src.run_notebooks.KernelSpecManager")
    @patch("src.run_notebooks.subprocess.run")
    def test_missing_kernel_uses_available_python(self, run, manager, connect, server):
        manager.return_value.get_kernel_spec.side_effect = NoSuchKernel(runner.KERNEL)
        with patch.object(runner, "PROJECT_ROOT", Path(__file__).parent):
            self.assertEqual(runner.preflight(), (sys.executable, False))
        self.assertEqual(run.call_args.args[0][0], sys.executable)

    @patch("src.run_notebooks.preflight", return_value=(sys.executable, False))
    def test_temporary_kernel_is_discoverable_and_restored_on_failure(self, _):
        with patch.dict(os.environ, JUPYTER_PATH=str(Path(__file__).parent)):
            previous = os.environ["JUPYTER_PATH"]
            with self.assertRaisesRegex(RuntimeError, "kesildi"):
                with runner.kernel_session():
                    spec = KernelSpecManager().get_kernel_spec(runner.KERNEL)
                    self.assertEqual(spec.argv[0], sys.executable)
                    folder = Path(spec.resource_dir)
                    self.assertEqual(folder.parents[1], Path(os.environ["JUPYTER_PATH"].split(os.pathsep)[0]))
                    raise RuntimeError("kesildi")
            self.assertEqual(os.environ["JUPYTER_PATH"], previous)
            self.assertFalse(folder.exists())

    @patch.object(runner, "RAW_FLIGHTS_CSV", Path(__file__).with_suffix(".missing"))
    @patch("src.run_notebooks.socket.create_server", side_effect=PermissionError("10013"))
    @patch("src.run_notebooks.KernelSpecManager")
    @patch("src.run_notebooks.subprocess.run", side_effect=subprocess.CalledProcessError(
        101, ["python"], stderr=b"Python unavailable"))
    def test_reports_all_blockers_before_training(self, run, manager, server):
        manager.return_value.get_kernel_spec.return_value.argv = ["old-python"]
        with patch.object(runner, "execute_notebooks") as train, patch.object(sys, "argv", ["run", "--full"]):
            with self.assertRaises(SystemExit) as caught:
                runner.main()
            train.assert_not_called()
        for reason in (".missing", "10013", "Python unavailable"):
            self.assertIn(reason, str(caught.exception))

    @patch("src.run_notebooks.preflight", return_value=(sys.executable, True))
    @patch("src.run_notebooks.subprocess.run")
    def test_presentation_sets_demo_only_for_child(self, run, _):
        with patch.dict(os.environ, YMH421_DEMO="0"), patch.object(sys, "argv", ["run", "--present"]):
            runner.main()
            self.assertIn("jupyterlab", run.call_args.args[0])
            self.assertEqual(run.call_args.kwargs["env"]["YMH421_DEMO"], "1")
            self.assertEqual(os.environ["YMH421_DEMO"], "0")

    @patch("src.run_notebooks.preflight", return_value=(sys.executable, True))
    @patch("src.run_notebooks.NotebookClient")
    def test_check_executes_only_environment_probe(self, client, _):
        with patch.object(sys, "argv", ["run", "--check"]):
            runner.main()
        book = client.call_args.args[0]
        self.assertEqual(len(book.cells), 1)
        self.assertIn("src.verify_env", book.cells[0].source)
        client.return_value.execute.assert_called_once_with(cwd=str(runner.PROJECT_ROOT))
