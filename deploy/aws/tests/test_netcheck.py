import contextlib
import io
import socket
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import netcheck  # noqa: E402


class Probe(unittest.TestCase):
    def test_open_and_refused(self):
        with socket.create_server(("127.0.0.1", 0)) as server:
            port = server.getsockname()[1]
            self.assertEqual(netcheck.probe("127.0.0.1", port, 5), "open")
        self.assertEqual(netcheck.probe("127.0.0.1", port, 5), "refused")

    def test_timeout_and_other_errors(self):
        for error, result in ((TimeoutError(), "timeout"), (OSError(113, "no route"), "error")):
            with mock.patch("socket.create_connection", side_effect=error):
                self.assertEqual(netcheck.probe("192.0.2.1", 22, 5), result)


class Silent(unittest.TestCase):
    def silent(self, results):
        out = io.StringIO()
        with (
            mock.patch.object(netcheck, "probe", side_effect=lambda h, p, t: results[p]),
            contextlib.redirect_stdout(out),
        ):
            return netcheck.silent("192.0.2.1", list(results)), out.getvalue()

    def test_all_time_out(self):
        self.assertEqual(self.silent(dict.fromkeys(range(1, 7), "timeout")), (True, ""))

    def test_any_other_answer_fails(self):
        for answer in ("open", "refused", "error"):
            silent, out = self.silent(dict.fromkeys(range(1, 6), "timeout") | {22: answer})
            self.assertFalse(silent)
            self.assertEqual(out, f"port 22: {answer}\n")


class Commands(unittest.TestCase):
    def test_listen(self):
        command = [sys.executable, ROOT / "netcheck.py", "listen", "127.0.0.1"]
        with subprocess.Popen(command, stdout=subprocess.PIPE, text=True) as listener:
            self.addCleanup(listener.kill)
            port = int(listener.stdout.readline())
            for _ in range(3):
                self.assertEqual(netcheck.probe("127.0.0.1", port, 5), "open")
            self.assertIsNone(listener.poll())
            listener.kill()

    def test_silent_exits_1_for_a_refusal(self):
        with socket.create_server(("127.0.0.1", 0)) as server:
            port = server.getsockname()[1]
        command = [sys.executable, ROOT / "netcheck.py", "silent", "127.0.0.1", str(port)]
        self.assertEqual(subprocess.run(command, capture_output=True).returncode, 1)


if __name__ == "__main__":
    unittest.main()
