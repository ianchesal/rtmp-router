"""up, push and down, run against tests/stubs/fake.py instead of the outside world."""

import json
import os
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAKE = ROOT / "tests/stubs/fake.py"

COMMANDS = "aws terraform tailscale op curl ffmpeg sleep".split()
# These would reach the real network.
HELPERS = ["tailnet.py", "netcheck.py"]

WORLD = {
    "instances": [],
    "tagged": [],
    "state": [],
    "orphans": [],
    "rules": [],
    "rule_change": {},
    "extra_rules": [],
    "apply_fails": False,
    "op_fails": False,
    "aws_fails": False,
    "home_ip": "8.8.8.8",
    "ready": True,
    "ssh_fails": [],
    "installed": [],
    "ingest": None,
    "destinations": [],
    "real_state": "disabled",
    "stream": {"video_kbps": 8000.0, "dropped_frames": 0},
    "ffmpeg_ok": True,
    "enable_status": 204,
    "silent": True,
    "nft": "policy drop;",
    "reach_home": "blocked",
    "direct": True,
    "reload": [200, {"added": [], "changed": ["SOOP"], "restart_required": []}],
}


class ScriptTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.root = Path(folder.name)
        self.fake = self.root / "fake"
        self.bin = self.root / "bin"
        self.dir = self.root / "aws"
        self.fake.mkdir()
        self.bin.mkdir()
        ignore = shutil.ignore_patterns(".terraform", "tests", "terraform.tfstate*", ".up-complete")
        shutil.copytree(ROOT, self.dir, ignore=ignore)
        for name in COMMANDS:
            (self.bin / name).symlink_to(FAKE)
        for name in HELPERS:
            (self.dir / name).unlink()
            (self.dir / name).symlink_to(FAKE)
        shutil.copy(ROOT / "config.example.toml", self.dir / "config.toml")
        shutil.copy(ROOT / "keys.example", self.dir / "keys")
        self.set_world(**json.loads(json.dumps(WORLD)))

    def world(self):
        return json.loads((self.fake / "world.json").read_text())

    def set_world(self, **changes):
        path = self.fake / "world.json"
        world = self.world() if path.exists() else {}
        path.write_text(json.dumps(world | changes))

    def finished_server(self, ingest="idle", marker="i-1"):
        self.set_world(
            instances=[{"id": "i-1", "state": "running"}],
            tagged=[{"ResourceId": "vpc-1", "ResourceType": "vpc"}],
            state=["aws_vpc.main"],
            ingest=ingest,
        )
        (self.dir / "terraform.tfstate").write_text("{}")
        if marker:
            (self.dir / ".up-complete").write_text(marker + "\n")

    def env(self, **env):
        path = f"{self.bin}:{os.environ['PATH']}"
        return os.environ | {"PATH": path, "FAKE": str(self.fake)} | env

    def run_script(self, name, *args, **env):
        result = subprocess.run(
            [self.dir / name, *args], env=self.env(**env), text=True, capture_output=True, timeout=60
        )
        self.output = result.stdout + result.stderr
        # Wherever a key must not be, in every test.
        self.assertNotIn("SECRET-", self.output + self.log())
        return result.returncode

    def log(self):
        path = self.fake / "log"
        return path.read_text() if path.exists() else ""

    def destroyed(self):
        return "terraform destroy" in self.log()

    def lib(self, command):
        script = f"source ./lib.sh; {command}"
        return subprocess.run(
            ["bash", "-c", script], cwd=self.dir, env=self.env(), text=True, capture_output=True
        )


class Leftovers(ScriptTest):
    def test_a_terminated_instance_is_not_one(self):
        self.set_world(instances=[{"id": "i-old", "state": "terminated"}])
        result = self.lib("leftovers")
        self.assertEqual((result.returncode, result.stdout), (0, ""), result.stderr)

    def test_reports_instances_and_other_resources(self):
        self.finished_server()
        self.assertIn("i-1", self.lib("leftovers").stdout)
        self.assertIn("vpc-1", self.lib("leftovers").stdout)

    def test_reports_what_only_terraform_knows(self):
        self.set_world(state=["data.aws_ami.ubuntu", "tailscale_tailnet_key.join"])
        (self.dir / "terraform.tfstate").write_text("{}")
        self.assertEqual(self.lib("leftovers").stdout, "tailscale_tailnet_key.join\n")

    def test_an_aws_failure_is_not_nothing_left(self):
        self.set_world(aws_fails=True)
        self.assertNotEqual(self.lib("leftovers").returncode, 0)
        self.assertNotEqual(self.lib('found=$(leftovers); echo "$found"').returncode, 0)


class Down(ScriptTest):
    def assert_goes_ahead(self, *args):
        self.assertEqual(self.run_script("down", *args), 0, self.output)
        self.assertTrue(self.destroyed())
        self.assertIn("tailnet.py remove-devices", self.log())
        self.assertFalse((self.dir / ".up-complete").exists())

    def test_nothing_running(self):
        self.assert_goes_ahead()

    def test_after_a_self_shutdown(self):
        for state in ("shutting-down", "terminated"):
            with self.subTest(state=state):
                self.finished_server(ingest=None)
                self.set_world(instances=[{"id": "i-1", "state": state}])
                self.assert_goes_ahead()

    def test_up_never_finished(self):
        for marker in (None, "i-older"):
            with self.subTest(marker=marker):
                self.finished_server(ingest=None, marker=marker)
                self.assert_goes_ahead()

    def test_idle(self):
        self.finished_server()
        self.assert_goes_ahead()

    def test_refuses_while_in_use_or_unknown(self):
        for ingest in ("live", "grace", None):
            with self.subTest(ingest=ingest):
                self.finished_server(ingest=ingest)
                self.assertEqual(self.run_script("down"), 1)
                self.assertFalse(self.destroyed())
                self.assertIn("--force", self.output)

    def test_refuses_when_aws_does_not_answer(self):
        self.finished_server(ingest="live")
        self.set_world(aws_fails=True)
        self.assertEqual(self.run_script("down"), 1)
        self.assertFalse(self.destroyed())

    def test_force(self):
        for ingest in ("live", None):
            with self.subTest(ingest=ingest):
                self.finished_server(ingest=ingest)
                self.assert_goes_ahead("--force")

    def test_an_unknown_option_does_nothing(self):
        self.assertEqual(self.run_script("down", "--forse"), 1)
        self.assertFalse(self.destroyed())

    def test_reports_what_remains(self):
        self.finished_server()
        self.set_world(orphans=[{"ResourceId": "vpc-lost", "ResourceType": "vpc"}])
        self.assertEqual(self.run_script("down"), 1)
        self.assertIn("vpc-lost", self.output)


class Push(ScriptTest):
    def test_sends_the_files_and_reloads(self):
        self.finished_server(ingest="live")
        self.assertEqual(self.run_script("push"), 0, self.output)
        (files,) = self.world()["installed"]
        self.assertEqual(files["soop.key"], "SECRET-op://VAULT/ITEM/FIELD")
        self.assertIn("SOOP", self.output)
        self.assertNotIn("compose", self.log())

    def test_a_bad_config_sends_nothing(self):
        self.finished_server()
        config = self.dir / "config.toml"
        config.write_text(config.read_text().replace("\nenabled = false", "\nenabled = true", 1))
        self.assertEqual(self.run_script("push"), 1)
        self.assertEqual(self.world()["installed"], [])
        self.assertNotIn("reload", self.log())

    def test_no_finished_server(self):
        for prepare in (lambda: None, lambda: self.finished_server(marker=None)):
            prepare()
            self.assertEqual(self.run_script("push"), 1)
            self.assertEqual(self.world()["installed"], [])

    def test_a_rejected_config_is_rolled_back(self):
        self.finished_server()
        self.set_world(reload=[400, {"error": "unknown server"}])
        self.assertEqual(self.run_script("push"), 1)
        self.assertEqual(self.world()["installed"][-1], "rollback")
        self.assertIn("unknown server", self.output)

    def test_no_answer_is_rolled_back(self):
        self.finished_server(ingest=None)
        self.assertEqual(self.run_script("push"), 1)
        self.assertEqual(self.world()["installed"][-1], "rollback")

    def test_says_when_a_restart_is_needed(self):
        self.finished_server()
        plan = {"added": [], "changed": [], "restart_required": ["ingest"]}
        self.set_world(reload=[200, plan])
        self.assertEqual(self.run_script("push"), 0, self.output)
        self.assertRegex(self.output, "(?i)restart.*ingest|ingest.*restart")
        self.assertNotIn("compose", self.log().replace("tailscale ssh", ""))


if __name__ == "__main__":
    unittest.main()
