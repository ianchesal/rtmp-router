import copy
import json
import os
import subprocess
import sys
import tempfile
import tomllib
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import routercfg  # noqa: E402

KEYS = {"ingest.key": "op://v/ingest/key", "soop.key": "op://v/soop/key"}
VALID = {
    "ingest": {"key_file": "/etc/rtmp-router/ingest.key", "listen": "0.0.0.0:1935"},
    "api": {"listen": "0.0.0.0:8080"},
    "destination": [
        {"name": "test", "preset": "null"},
        {
            "name": "SOOP",
            "preset": "soop",
            "key_file": "/etc/rtmp-router/soop.key",
            "enabled": False,
        },
    ],
}


class Check(unittest.TestCase):
    def setUp(self):
        self.config = copy.deepcopy(VALID)
        self.soop = self.config["destination"][1]

    def one_problem(self, *mentions):
        problems = routercfg.check(self.config, KEYS)
        self.assertEqual(len(problems), 1, problems)
        for text in mentions:
            self.assertIn(text, problems[0])

    def test_valid(self):
        self.assertEqual(routercfg.check(self.config, KEYS), [])

    def test_defaults_for_listen_are_fine(self):
        del self.config["ingest"]["listen"]
        del self.config["api"]
        self.assertEqual(routercfg.check(self.config, KEYS), [])

    def test_enabled_missing(self):
        del self.soop["enabled"]
        self.one_problem("SOOP", "enabled = false")

    def test_enabled_true(self):
        self.soop["enabled"] = True
        self.one_problem("SOOP", "enabled = false")

    def test_key_problems(self):
        for where, table in (("SOOP", self.soop), ("[ingest]", self.config["ingest"])):
            good = table["key_file"]
            for bad in (
                None,
                "/etc/other/soop.key",
                "/etc/rtmp-router/sub/soop.key",
                "/etc/rtmp-router/../soop.key",
                "/etc/rtmp-router/.soop.key",
                "/etc/rtmp-router/config.toml",
                "/etc/rtmp-router/missing.key",
                "soop.key",
            ):
                with self.subTest(where=where, bad=bad):
                    table["key_file"] = bad
                    if bad is None:
                        del table["key_file"]
                    self.one_problem(where)
            table["key_file"] = good

    def test_key_env(self):
        for where, table in (("SOOP", self.soop), ("[ingest]", self.config["ingest"])):
            with self.subTest(where=where):
                good = table.pop("key_file")
                table["key_env"] = "KEY"
                self.one_problem(where, "key_env")
                table["key_file"] = good
                del table["key_env"]

    def test_a_reserved_name_is_not_a_key_file(self):
        name = "TAILSCALE_OAUTH_CLIENT_SECRET"
        self.soop["key_file"] = f"/etc/rtmp-router/{name}"
        problems = routercfg.check(self.config, KEYS | {name: "op://v/t/s"})
        self.assertEqual(len(problems), 1, problems)

    def test_preset_mistakes(self):
        for changes in ({"preset": "twich"}, {"preset": "twitch"}, {"preset": "custom"}):
            with self.subTest(changes=changes):
                self.config = copy.deepcopy(VALID)
                self.config["destination"][1] |= changes
                self.one_problem("SOOP")
        for changes in (
            {"preset": "twitch", "server": "us-east-ohio"},
            {"preset": "twitch", "url": "rtmp://live.example.com/app"},
            {"preset": "custom", "url": "rtmp://live.example.com/app"},
        ):
            with self.subTest(changes=changes):
                self.config = copy.deepcopy(VALID)
                self.config["destination"][1] |= changes
                self.assertEqual(routercfg.check(self.config, KEYS), [])

    def test_ports(self):
        def problems(url, allowed=(443, 1935)):
            self.config["destination"][1] |= {"preset": "custom", "url": url}
            return routercfg.check_ports(self.config, set(allowed))

        for url in (
            "rtmp://h/app",
            "rtmps://h/app",
            "rtmp://h:1935/app?pass={key}",
            "rtmps://h:443/app",
        ):
            self.assertEqual(problems(url), [], url)
        self.assertEqual(problems("rtmp://h:1936/app", (443, 1935, 1936)), [])
        for url, port in (("rtmp://h:1936/app", "1936"), ("rtmps://h/app", "443")):
            (problem,) = problems(url, (1935,))
            self.assertIn("SOOP", problem)
            self.assertIn(port, problem)
        self.assertEqual(len(problems("rtmp://h:notaport/app")), 1)

    def test_presets_match_the_router(self):
        source = (ROOT / "../../crates/rtmp-router/src/presets.rs").read_text()
        for preset in routercfg.PRESETS - {"custom"}:
            self.assertIn(f'"{preset}"', source)

    def test_listen(self):
        self.config["ingest"]["listen"] = "0.0.0.0:1936"
        self.one_problem("[ingest]", "0.0.0.0:1935")
        self.config = copy.deepcopy(VALID)
        self.config["api"]["listen"] = "127.0.0.1:8080"
        self.one_problem("[api]", "0.0.0.0:8080")

    def test_no_ingest_section(self):
        del self.config["ingest"]
        self.one_problem("[ingest]")

    def test_examples_pass(self):
        config = tomllib.loads((ROOT / "config.example.toml").read_text())
        keys = routercfg.load_keys(ROOT / "keys.example")
        self.assertEqual(routercfg.check(config, keys), [])
        self.assertEqual(config["ingest"]["grace_ms"], 30000)
        self.assertLessEqual(routercfg.RESERVED, keys.keys())


class FilesTest(unittest.TestCase):
    def setUp(self):
        folder = tempfile.TemporaryDirectory()
        self.addCleanup(folder.cleanup)
        self.folder = Path(folder.name)
        self.config = self.folder / "config.toml"
        self.config.write_text(
            '[ingest]\nkey_file = "/etc/rtmp-router/ingest.key"\n'
            '[[destination]]\nname = "SOOP"\npreset = "soop"\nenabled = false\n'
            'key_file = "/etc/rtmp-router/soop.key"\n'
        )


class LoadKeys(FilesTest):
    def load(self, text):
        path = self.folder / "keys"
        path.write_text(text)
        return routercfg.load_keys(path)

    def test_comments_blank_lines_and_spaces_in_references(self):
        keys = self.load("# keys\n\nsoop.key = op://My Vault/SOOP main/key\n")
        self.assertEqual(keys, {"soop.key": "op://My Vault/SOOP main/key"})

    def test_a_pasted_key_is_refused_without_repeating_it(self):
        with self.assertRaises(routercfg.Problem) as raised:
            self.load("soop.key=live_1234\n")
        self.assertIn("line 1", str(raised.exception))
        self.assertNotIn("live_1234", str(raised.exception))


class Bundle(FilesTest):
    def test_contents(self):
        keys = KEYS | {"unused.key": "op://v/unused/key"}
        keys |= {name: "op://v/t/x" for name in routercfg.RESERVED}
        files = routercfg.bundle(self.config, keys, lambda ref: f"value of {ref}")
        self.assertEqual(
            files,
            {
                "config.toml": self.config.read_text(),
                "ingest.key": "value of op://v/ingest/key",
                "soop.key": "value of op://v/soop/key",
            },
        )

    def test_empty_value(self):
        for empty in ("", " \n"):
            with self.assertRaisesRegex(routercfg.Problem, "soop.key"):
                routercfg.bundle(self.config, KEYS, lambda r, e=empty: e if "soop" in r else "x")

    def test_failing_read(self):
        def read(reference):
            raise routercfg.Problem("no such item")

        with self.assertRaisesRegex(routercfg.Problem, "ingest.key.*no such item"):
            routercfg.bundle(self.config, KEYS, read)

    def test_bad_config(self):
        self.config.write_text("[ingest]\n")
        with self.assertRaises(routercfg.Problem):
            routercfg.bundle(self.config, KEYS, lambda r: "x")


class Commands(FilesTest):
    """Run from the folder with config.toml and keys, as the scripts do."""

    def setUp(self):
        super().setUp()
        (self.folder / "keys").write_text("".join(f"{n}={r}\n" for n, r in KEYS.items()))
        op = self.folder / "op"
        op.write_text('#!/bin/sh\n[ "$1 $2" = "read --no-newline" ] && printf "value of %s" "$3"\n')
        op.chmod(0o755)

    def run_command(self, *args, **env):
        env = os.environ | {"PATH": f"{self.folder}:{os.environ['PATH']}"} | env
        command = [sys.executable, ROOT / "routercfg.py", *args]
        return subprocess.run(command, cwd=self.folder, env=env, text=True, capture_output=True)

    def test_check(self):
        self.assertEqual(self.run_command("check").returncode, 0)
        self.config.write_text(self.config.read_text().replace("enabled = false\n", ""))
        result = self.run_command("check")
        self.assertEqual(result.returncode, 1)
        self.assertIn("SOOP", result.stderr)

    def test_missing_and_malformed_files(self):
        self.config.write_text("not toml")
        self.assertEqual(self.run_command("check").returncode, 1)
        self.config.unlink()
        result = self.run_command("check")
        self.assertEqual(result.returncode, 1)
        self.assertNotIn("Traceback", result.stderr)

    def test_bundle(self):
        files = json.loads(self.run_command("bundle").stdout)
        self.assertEqual(files["soop.key"], "value of op://v/soop/key")

    def test_test_bundle_has_nothing_real(self):
        files = json.loads(self.run_command("test-bundle", TEST_INGEST_KEY="throwaway").stdout)
        self.assertEqual(files["ingest.key"], "throwaway")
        self.assertEqual(set(files), {"config.toml", "ingest.key"})
        config = tomllib.loads(files["config.toml"])
        self.assertEqual(config["destination"], [{"name": "test", "preset": "null"}])

    def test_read_secret(self):
        result = self.run_command("read-secret", "soop.key")
        self.assertEqual(result.stdout, "value of op://v/soop/key")
        self.assertEqual(self.run_command("read-secret", "nope").returncode, 1)

    def test_check_ip(self):
        self.assertEqual(self.run_command("check-ip", "8.8.8.8").returncode, 0)
        for bad in ("192.168.1.1", "100.64.0.1", "2001:4860:4860::8888", "text", "", "8.8.8.0/24"):
            with self.subTest(bad=bad):
                self.assertEqual(self.run_command("check-ip", bad).returncode, 1)


if __name__ == "__main__":
    unittest.main()
