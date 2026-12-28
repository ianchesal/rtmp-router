"""up, push and down, run against tests/stubs/fake.py instead of the outside world."""

import json
import os
import shutil
import signal
import subprocess
import tempfile
import time
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
FAKE = ROOT / "tests/stubs/fake.py"

COMMANDS = "aws terraform tailscale op curl ffmpeg sleep".split()
# These would reach the real network.
HELPERS = ["tailnet.py", "netcheck.py"]

WORLD = {
    "instances": [],
    "volumes": [],
    "tagged": [],
    "state": [],
    "orphans": [],
    "rules": [],
    "rule_change": {},
    "extra_rules": [],
    "apply_fails": False,
    "op_fails": False,
    "op_signed_in": True,
    "aws_fails": False,
    "home_ip": "8.8.8.8",
    "ready": True,
    "ssh_fails": [],
    "drops_after_install": False,
    "tcp_ports": [443, 1935],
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

    def custom_destination(self, port):
        with (self.dir / "config.toml").open("a") as config:
            config.write(
                f'[[destination]]\nname = "Mine"\npreset = "custom"\nenabled = false\n'
                f'url = "rtmp://live.example.com:{port}/app"\nkey_file = "/etc/rtmp-router/soop.key"\n'
            )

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


class SignIn(ScriptTest):
    def test_each_script_signs_in_to_1password(self):
        for script in ("push", "down", "up"):
            with self.subTest(script=script):
                if script != "up":
                    self.finished_server()
                self.set_world(op_signed_in=False)
                self.assertEqual(self.run_script(script), 0, self.output)
                self.assertIn("op signin", self.log())
                self.assertNotIn("token", self.output)

    def test_does_not_ask_when_signed_in(self):
        self.finished_server()
        self.assertEqual(self.run_script("down"), 0, self.output)
        self.assertNotIn("op signin", self.log())

    def test_a_failed_sign_in_changes_nothing(self):
        self.finished_server()
        self.set_world(op_fails=True)
        for script in ("push", "down"):
            with self.subTest(script=script):
                self.assertEqual(self.run_script(script), 1)
                self.assertIn("could not sign in to 1Password", self.output)
                self.assertNotIn("terraform destroy", self.log())
                self.assertEqual(self.world()["installed"], [])


class Leftovers(ScriptTest):
    def test_a_terminated_instance_is_not_one(self):
        self.set_world(instances=[{"id": "i-old", "state": "terminated"}])
        result = self.lib("leftovers")
        self.assertEqual((result.returncode, result.stdout), (0, ""), result.stderr)

    def test_reports_instances_and_other_resources(self):
        self.finished_server()
        self.assertIn("i-1", self.lib("leftovers").stdout)
        self.assertIn("vpc-1", self.lib("leftovers").stdout)

    def test_tags_of_deleted_resources_are_not_ones(self):
        # AWS listed exactly these right after a real `down`, though all were gone.
        self.set_world(
            instances=[{"id": "i-old", "state": "terminated"}],
            tagged=[
                {"ResourceId": "vol-old", "ResourceType": "volume"},
                {"ResourceId": "sgr-old", "ResourceType": "security-group-rule"},
            ],
        )
        result = self.lib("leftovers")
        self.assertEqual((result.returncode, result.stdout), (0, ""), result.stderr)

    def test_reports_a_volume_unless_it_is_being_deleted(self):
        self.set_world(
            volumes=[{"id": "vol-1", "state": "available"}, {"id": "vol-2", "state": "deleting"}]
        )
        self.assertEqual(self.lib("leftovers").stdout, "volume vol-1\n")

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
        files, accepted = self.world()["installed"]
        self.assertEqual(accepted, "accept")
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

    def test_a_connection_lost_while_sending_is_rolled_back(self):
        self.finished_server()
        self.set_world(drops_after_install=True)
        self.assertEqual(self.run_script("push"), 1)
        self.assertEqual(self.world()["installed"][-1], "rollback")
        self.assertNotIn("reload", self.log())

    def test_says_so_when_it_cannot_roll_back(self):
        self.finished_server()
        self.set_world(ssh_fails=["install-files"])
        self.assertEqual(self.run_script("push"), 1)
        self.assertRegex(self.output, r"\./push again")

    def test_a_port_which_the_server_cannot_reach_sends_nothing(self):
        self.finished_server()
        self.custom_destination(1936)
        self.assertEqual(self.run_script("push"), 1)
        self.assertEqual(self.world()["installed"], [])
        self.assertIn("1936", self.output)
        self.set_world(tcp_ports=[443, 1935, 1936])
        self.assertEqual(self.run_script("push"), 0, self.output)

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


class Up(ScriptTest):
    WARNING = "still costs money"

    def up(self, **env):
        return self.run_script("up", **({"READY_TIMEOUT": "1"} | env))

    def assert_fails_before_apply(self):
        self.assertEqual(self.up(), 1)
        self.assertNotIn("terraform apply", self.log())
        self.assertNotIn(self.WARNING, self.output)

    def assert_left_for_inspection(self, code):
        self.assertEqual(code, 1, self.output)
        self.assertFalse(self.destroyed())
        self.assertIn(self.WARNING, self.output)
        self.assertIn("./down", self.output)
        self.assertFalse((self.dir / ".up-complete").exists())

    def assert_destroyed(self):
        self.assertEqual(self.up(), 1, self.output)
        self.assertTrue(self.destroyed(), self.output)
        self.assertNotIn(self.WARNING, self.output)
        self.assert_no_real_keys_sent()

    def assert_no_real_keys_sent(self):
        for files in self.world()["installed"]:
            self.assertEqual(set(files), {"config.toml", "ingest.key"})
            self.assertNotIn("SECRET", files["ingest.key"])


class UpSucceeds(Up):
    def test_the_whole_run(self):
        self.assertEqual(self.up(), 0, self.output)
        self.assertEqual((self.dir / ".up-complete").read_text(), "i-new\n")
        self.assertIn("rtmp://rtmp-router:1935/live", self.output)
        self.assertIn("http://rtmp-router:8088/", self.output)
        self.assertRegex(self.output, r"shuts itself down after .*\d\d:\d\d")
        self.assertIn("8.8.8.8", self.output)
        self.assertNotIn(self.WARNING, self.output)

        test, real, accepted = self.world()["installed"]
        self.assertEqual(accepted, "accept")
        self.assertNotIn("soop.key", test)
        self.assertEqual(real["soop.key"], "SECRET-op://VAULT/ITEM/FIELD")
        log = self.log()
        self.assertLess(log.index("tailnet.py remove-devices"), log.index("terraform apply"))
        self.assertLess(log.index("install-files"), log.index("ffmpeg"))
        self.assertLess(log.index("nft"), log.rindex("install-files"))
        self.assertLess(log.index("/dev/tcp/"), log.rindex("install-files"))

    def test_soon_after_a_down(self):
        self.set_world(instances=[{"id": "i-old", "state": "terminated"}])
        self.assertEqual(self.up(), 0, self.output)

    def test_home_ip_override(self):
        self.assertEqual(self.up(HOME_IP="9.9.9.9"), 0, self.output)
        self.assertIn("home_ip=9.9.9.9", self.log())
        self.assertNotIn("checkip", self.log())

    def test_a_relayed_path_is_a_warning(self):
        self.set_world(direct=False)
        self.assertEqual(self.up(), 0, self.output)
        self.assertRegex(self.output, "(?i)warning.*relay")


class UpRefuses(Up):
    def test_leftovers(self):
        self.finished_server()
        self.assert_fails_before_apply()
        self.assertIn("./down", self.output)

    def test_bad_config(self):
        (self.dir / "config.toml").write_text("[ingest]\n")
        self.assert_fails_before_apply()

    def test_a_closed_port(self):
        self.custom_destination(1936)
        self.assert_fails_before_apply()
        self.assertIn("extra_tcp_ports", self.output)

    def test_1password(self):
        self.set_world(op_fails=True)
        self.assert_fails_before_apply()

    def test_aws(self):
        self.set_world(aws_fails=True)
        self.assert_fails_before_apply()

    def test_home_address(self):
        for address in ("192.168.1.1", "", "<html>"):
            with self.subTest(address=address):
                self.set_world(home_ip=address)
                self.assert_fails_before_apply()


class UpFailsTheStreamTest(Up):
    def test_apply_fails(self):
        self.set_world(apply_fails=True)
        self.assert_left_for_inspection(self.up())

    def test_never_ready(self):
        self.set_world(ready=False)
        self.assert_left_for_inspection(self.up())
        self.assertIn("Session Manager", self.output)
        self.assertIn("/var/log/cloud-init-output.log", self.output)

    def test_bad_stream(self):
        good = WORLD["stream"]
        for bad in ({"video_kbps": 5000.0}, {"dropped_frames": 1}, {"state": "idle"}):
            with self.subTest(bad=bad):
                self.set_world(**json.loads(json.dumps(WORLD)) | {"stream": good | bad})
                (self.dir / "terraform.tfstate").unlink(missing_ok=True)
                self.assert_left_for_inspection(self.up())
                self.assert_no_real_keys_sent()

    def test_ffmpeg_fails(self):
        self.set_world(ffmpeg_ok=False)
        self.assert_left_for_inspection(self.up())
        self.assert_no_real_keys_sent()

    def test_enable_would_not_work(self):
        self.set_world(enable_status=403)
        self.assert_left_for_inspection(self.up())
        self.assert_no_real_keys_sent()

    def test_interrupted(self):
        self.interrupted_by(signal.SIGINT)

    def test_terminal_closed(self):
        self.interrupted_by(signal.SIGHUP)

    def interrupted_by(self, signum):
        self.set_world(ready=False)
        process = subprocess.Popen(
            [self.dir / "up"],
            env=self.env(READY_TIMEOUT="60"),
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            # A test runner in the background has it ignored, which children inherit.
            preexec_fn=lambda: signal.signal(signal.SIGINT, signal.SIG_DFL),
        )
        deadline = time.monotonic() + 30
        while "rtmp-router-ready" not in self.log() and time.monotonic() < deadline:
            time.sleep(0.05)
        os.killpg(process.pid, signum)
        output, _ = process.communicate(timeout=30)
        self.assertNotEqual(process.returncode, 0)
        self.assertIn(self.WARNING, output)
        # And a plain down then works.
        self.assertEqual(self.run_script("down"), 0, self.output)


class UpFailsTheLockdown(Up):
    def test_a_second_inbound_rule(self):
        rule = {"IsEgress": False, "IpProtocol": "tcp", "FromPort": 22, "ToPort": 22}
        self.set_world(extra_rules=[rule | {"CidrIpv6": "::/0"}])
        self.assert_destroyed()

    def test_a_rule_for_another_address(self):
        self.set_world(rule_change={"CidrIpv4": "0.0.0.0/0"})
        self.assert_destroyed()

    def test_a_port_answers(self):
        self.set_world(silent=False)
        self.assert_destroyed()
        self.assertIn("port 22: refused", self.output)

    def test_no_host_firewall(self):
        self.set_world(nft="policy accept;")
        self.assert_destroyed()

    def test_the_server_reaches_home(self):
        self.set_world(reach_home="connected")
        self.assert_destroyed()

    def test_a_check_which_cannot_run_is_not_a_pass(self):
        for text in ("/dev/tcp/", "nft"):
            with self.subTest(text=text):
                self.set_world(**json.loads(json.dumps(WORLD)) | {"ssh_fails": [text]})
                (self.dir / "terraform.tfstate").unlink(missing_ok=True)
                self.assert_destroyed()


class UpFailsAtTheEnd(Up):
    def test_an_enabled_destination_stops_the_router(self):
        self.set_world(real_state="idle")
        self.assert_left_for_inspection(self.up())
        self.assertRegex(self.log(), "compose.* stop")
        self.assertIsNone(self.world()["ingest"])


if __name__ == "__main__":
    unittest.main()
