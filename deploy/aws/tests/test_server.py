"""The scripts installed on the server, run in a temporary folder with stub commands."""

import json
import os
import re
import stat
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SERVER = ROOT / "server"


class ServerTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.bin = self.root / "stubs"
        for path in ("stubs", "opt/rtmp-router/config", "var/lib/rtmp-router", "etc", "run"):
            (self.root / path).mkdir(parents=True)

    def stub(self, name, script):
        path = self.bin / name
        path.write_text(f"#!/bin/bash\n{script}\n")
        path.chmod(0o755)

    def run_script(self, name, *args, stdin=""):
        env = os.environ | {
            "RTMP_ROUTER_ROOT": str(self.root),
            "PATH": f"{self.bin}:{os.environ['PATH']}",
        }
        return subprocess.run(
            [SERVER / name, *args], input=stdin, env=env, text=True, capture_output=True, timeout=30
        )


class InstallFiles(ServerTest):
    def setUp(self):
        super().setUp()
        self.config = self.root / "opt/rtmp-router/config"

    def install(self, files):
        return self.run_script("install-files", stdin=json.dumps(files))

    def contents(self):
        return {p.name: p.read_text() for p in self.config.iterdir()}

    def test_writes_each_file_readable_only_by_its_owner(self):
        files = {"config.toml": "a = 1\n", "soop.key": "secret-value"}
        result = self.install(files)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.contents(), files)
        for path in self.config.iterdir():
            self.assertEqual(stat.S_IMODE(path.stat().st_mode), 0o400)
        self.assertNotIn("secret-value", result.stdout + result.stderr)

    def test_replaces_the_whole_set(self):
        self.install({"config.toml": "old", "old.key": "1"})
        self.assertEqual(self.install({"config.toml": "new"}).returncode, 0)
        self.assertEqual(self.contents(), {"config.toml": "new"})

    def test_keeps_the_folder_itself_which_the_container_has_mounted(self):
        before = self.config.stat().st_ino
        self.install({"config.toml": "new"})
        self.assertEqual(self.config.stat().st_ino, before)

    def test_rollback_restores_the_previous_set(self):
        old = {"config.toml": "old", "old.key": "1"}
        self.install(old)
        self.install({"config.toml": "new", "new.key": "2"})
        result = self.run_script("install-files", "--rollback")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(self.contents(), old)

    def test_rollback_goes_back_to_the_last_accepted_set(self):
        good = {"config.toml": "good"}
        self.install(good)
        self.run_script("install-files", "--accept")
        self.install({"config.toml": "bad"})
        self.install({"config.toml": "worse"})
        self.assertEqual(self.run_script("install-files", "--rollback").returncode, 0)
        self.assertEqual(self.contents(), good)

    def test_rollback_after_accept_changes_nothing(self):
        self.install({"config.toml": "older"})
        self.install({"config.toml": "good"})
        self.assertEqual(self.run_script("install-files", "--accept").returncode, 0)
        self.assertEqual(self.run_script("install-files", "--rollback").returncode, 1)
        self.assertEqual(self.contents(), {"config.toml": "good"})

    def test_rollback_without_a_previous_set_fails(self):
        self.assertEqual(self.run_script("install-files", "--rollback").returncode, 1)

    def test_bad_input_changes_nothing(self):
        old = {"config.toml": "old"}
        self.install(old)
        bad = ["not json", "[]", "{}", '{"config.toml": 1}']
        bad += [json.dumps({name: "x"}) for name in ("../x", "a/b", ".hidden", "..", "")]
        for stdin in bad:
            with self.subTest(stdin=stdin):
                self.assertEqual(self.run_script("install-files", stdin=stdin).returncode, 1)
                self.assertEqual(self.contents(), old)


class IdleShutdown(ServerTest):
    def setUp(self):
        super().setUp()
        (self.root / "etc/rtmp-router.env").write_text("SHUTDOWN_AFTER_HOURS=12\n")
        self.stub("systemctl", f'echo "$@" >> {self.root}/systemctl.log')
        self.launched(hours_ago=13)
        self.ingest("idle")

    def launched(self, hours_ago):
        launched = int(time.time() - hours_ago * 3600)
        (self.root / "var/lib/rtmp-router/launched-at").write_text(f"{launched}\n")

    def ingest(self, state):
        body = json.dumps({"ingest": {"state": state}, "destinations": [{"state": "live"}]})
        self.stub("curl", f"cat <<'END'\n{body}\nEND")

    def check(self, times=1):
        for _ in range(times):
            result = self.run_script("idle-shutdown")
            self.assertEqual(result.returncode, 0, result.stderr)

    def powered_off(self):
        log = self.root / "systemctl.log"
        return log.exists() and "poweroff" in log.read_text()

    def test_powers_off_on_the_third_idle_check(self):
        self.check(2)
        self.assertFalse(self.powered_off())
        self.check()
        self.assertTrue(self.powered_off())

    def test_waits_for_the_hours_to_pass(self):
        self.launched(hours_ago=11)
        self.check(5)
        self.assertFalse(self.powered_off())

    def test_never_while_streaming(self):
        for state in ("live", "grace"):
            with self.subTest(state=state):
                self.ingest(state)
                self.check(5)
                self.assertFalse(self.powered_off())

    def test_streaming_resets_the_count(self):
        self.check(2)
        self.ingest("live")
        self.check()
        self.ingest("idle")
        self.check(2)
        self.assertFalse(self.powered_off())
        self.check()
        self.assertTrue(self.powered_off())

    def test_no_answer_counts_as_idle(self):
        self.stub("curl", "exit 7")
        self.check(3)
        self.assertTrue(self.powered_off())


class ReadyCheck(ServerTest):
    def setUp(self):
        super().setUp()
        self.stub("docker", "exit 0")
        self.stub("tailscale", """echo '{"BackendState": "Running"}'""")
        self.stub("nft", "echo 'type filter hook input priority filter - 10; policy drop;'")
        self.stub("sleep", "exit 0")

    def ready(self):
        self.run_script("ready-check")
        return (self.root / "run/rtmp-router-ready").exists()

    def test_ready_when_all_is_up(self):
        self.assertTrue(self.ready())

    def test_not_ready_when_one_is_missing(self):
        for name, script in {
            "docker": "exit 1",
            "tailscale": """echo '{"BackendState": "NeedsLogin"}'""",
            "nft": "echo 'policy accept;'",
        }.items():
            with self.subTest(name=name):
                self.setUp()
                self.stub(name, script)
                self.assertFalse(self.ready())


class Compose(unittest.TestCase):
    def setUp(self):
        self.text = (ROOT / "compose.yaml").read_text()

    def test_image_is_pinned_by_digest(self):
        self.assertRegex(self.text, r"image: ghcr\.io/ianchesal/rtmp-router:\S+@sha256:[0-9a-f]{64}")

    def test_ports_are_local_only(self):
        ports = re.findall(r'- "([^"]*:\d+)"', self.text)
        self.assertEqual(ports, ["127.0.0.1:1935:1935", "127.0.0.1:8088:8080"])


if __name__ == "__main__":
    unittest.main()
