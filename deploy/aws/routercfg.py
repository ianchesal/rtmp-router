#!/usr/bin/env python3
"""Checks config.toml, and bundles it with the stream keys for the server.

    routercfg.py check                check config.toml and keys, in this folder
    routercfg.py check-ports PORT...  check that destinations use only these ports
    routercfg.py bundle               print the files for the server as JSON
    routercfg.py test-bundle          the same for up's test, with $TEST_INGEST_KEY
    routercfg.py read-secret NAME     print the secret which keys names NAME
    routercfg.py check-ip ADDRESS     fail unless it is a public IPv4 address

Stream keys only ever go to stdout, which must be a pipe.
"""

import ipaddress
import json
import os
import re
import subprocess
import sys
import tomllib
from pathlib import Path
from urllib.parse import urlsplit

MOUNT = "/etc/rtmp-router/"
# In `keys` for the scripts themselves, and never sent to the server.
RESERVED = {"TAILSCALE_OAUTH_CLIENT_ID", "TAILSCALE_OAUTH_CLIENT_SECRET"}
PRESETS = {"soop", "twitch", "youtube", "null", "custom"}
LISTEN = {"ingest": "0.0.0.0:1935", "api": "0.0.0.0:8080"}

TEST_CONFIG = f"""\
[ingest]
key_file = "{MOUNT}ingest.key"

[[destination]]
name = "test"
preset = "null"
"""


class Problem(Exception):
    """Something for the user to fix. Never contains a secret."""


def load_keys(path):
    """File name to 1Password reference."""
    keys = {}
    for number, line in enumerate(path.read_text().splitlines(), 1):
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        name, _, reference = (part.strip() for part in line.partition("="))
        # The line isn't repeated: someone may have pasted the key itself.
        if not name or not reference.startswith("op://"):
            raise Problem(f"{path.name}, line {number}: expected NAME=op://vault/item/field")
        keys[name] = reference
    return keys


def key_name(table):
    """The name of the table's key file, or None if it isn't directly in the mounted folder."""
    path = table.get("key_file")
    if not isinstance(path, str) or not path.startswith(MOUNT):
        return None
    name = path.removeprefix(MOUNT)
    valid = re.fullmatch(r"[A-Za-z0-9_-][A-Za-z0-9._-]*", name)
    return name if valid and name != "config.toml" and name not in RESERVED else None


def check_key(where, table, keys):
    if "key_env" in table:
        return [f"{where}: use key_file, not key_env"]
    name = key_name(table)
    if name is None:
        return [f'{where}: needs key_file = "{MOUNT}<name>.key"']
    if name not in keys:
        return [f"{where}: no line for {name} in the keys file"]
    return []


def keyed_tables(config):
    """Every table which needs a key, with what to call it in messages."""
    yield "[ingest]", config.get("ingest", {})
    for destination in config.get("destination", []):
        if destination.get("preset") != "null":
            yield f"destination {destination.get('name')!r}", destination


def check_preset(where, destination):
    """The likeliest mistakes, as the router itself only sees the config at the end of `up`."""
    preset = destination.get("preset")
    if preset not in PRESETS:
        return [f"{where}: preset must be one of {', '.join(sorted(PRESETS))}"]
    if preset == "custom" and "url" not in destination:
        return [f"{where}: preset custom needs a url"]
    if preset == "twitch" and not destination.keys() & {"server", "url"}:
        return [f'{where}: preset twitch needs a server, such as "us-east-n-virginia"']
    return []


def check_ports(config, allowed):
    """Problems with destinations which the server's firewall would block."""
    problems = []
    for where, destination in keyed_tables(config):
        if "url" not in destination:
            continue  # the presets' own servers use 443 and 1935
        try:
            url = urlsplit(destination["url"])
            port = url.port or (443 if url.scheme == "rtmps" else 1935)
        except ValueError:
            problems.append(f"{where}: the url has a bad port")
            continue
        if port not in allowed:
            problems.append(
                f"{where}: the server can't connect to port {port}. Add it to extra_tcp_ports in "
                "terraform.tfvars. A server which is already up needs ./down and ./up for that"
            )
    return problems


def check(config, keys):
    """Every problem found."""
    problems = []
    for section, address in LISTEN.items():
        if config.get(section, {}).get("listen", address) != address:
            problems.append(f'[{section}]: listen must be "{address}", as compose.yaml relies on it')
    for where, table in keyed_tables(config):
        problems += check_key(where, table, keys)
        if where == "[ingest]":
            continue
        problems += check_preset(where, table)
        if table.get("enabled") is not False:
            problems.append(f"{where}: needs enabled = false, or it goes live with any stream")
    return problems


def load_config(path, keys):
    try:
        config = tomllib.loads(path.read_text())
    except tomllib.TOMLDecodeError as error:
        raise Problem(f"{path.name}: {error}") from None
    problems = check(config, keys)
    if problems:
        raise Problem("\n".join(problems))
    return config


def bundle(config_path, keys, read):
    """File name to content, of all that the server needs."""
    config = load_config(config_path, keys)
    files = {"config.toml": config_path.read_text()}
    for name in sorted({key_name(table) for _, table in keyed_tables(config)}):
        files[name] = read_secret(name, keys, read)
    return files


def read_secret(name, keys, read):
    if name not in keys:
        raise Problem(f"{name}: no line for it in the keys file")
    try:
        value = read(keys[name])
    except Problem as error:
        raise Problem(f"{name}: {error}") from None
    if not value.strip():
        raise Problem(f"{name}: the value in 1Password is empty")
    return value


def op_read(reference):
    command = ["op", "read", "--no-newline", reference]
    result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
    if result.returncode != 0:
        raise Problem(f"1Password: {result.stderr.strip() or 'op read failed'}")
    return result.stdout


def check_ip(text):
    try:
        public = ipaddress.IPv4Address(text).is_global
    except ValueError:
        public = False
    if not public:
        raise Problem(f"{text!r} is not a public IPv4 address")


def print_secret(text):
    if sys.stdout.isatty():
        raise Problem("refusing to print secrets to a terminal")
    sys.stdout.write(text)


def main(args):
    config, keys = Path("config.toml"), Path("keys")
    match args:
        case ["check"]:
            load_config(config, load_keys(keys))
        case ["check-ports", *ports] if ports:
            problems = check_ports(load_config(config, load_keys(keys)), set(map(int, ports)))
            if problems:
                raise Problem("\n".join(problems))
        case ["bundle"]:
            print_secret(json.dumps(bundle(config, load_keys(keys), op_read)))
        case ["test-bundle"]:
            files = {"config.toml": TEST_CONFIG, "ingest.key": os.environ["TEST_INGEST_KEY"]}
            print_secret(json.dumps(files))
        case ["read-secret", name]:
            print_secret(read_secret(name, load_keys(keys), op_read))
        case ["check-ip", address]:
            check_ip(address)
        case _:
            raise Problem(__doc__)


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (Problem, OSError) as error:
        sys.exit(f"error: {error}")
