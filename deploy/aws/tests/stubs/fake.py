#!/usr/bin/env python3
"""Stands in for every outside command that the scripts run, as whichever it is called.

$FAKE holds world.json, which describes the pretend world, and log, with the
arguments of each call. A test changes the world to make something go wrong.
"""

import json
import os
import re
import sys
import time
import tomllib
from pathlib import Path

FAKE = Path(os.environ["FAKE"])
STREAMING = FAKE / "streaming"
NAME, ARGS = Path(sys.argv[0]).name, sys.argv[1:]
TEXT = " ".join(ARGS)
world = json.loads((FAKE / "world.json").read_text())


def save():
    (FAKE / "world.json").write_text(json.dumps(world))


def fail(code=1, message="fake failure"):
    print(message, file=sys.stderr)
    sys.exit(code)


def aws():
    if world["aws_fails"]:
        fail()
    if "get-caller-identity" in ARGS:
        return "{}"
    if "describe-instances" in ARGS:
        states = re.search(r"instance-state-name,Values=(\S+)", TEXT)[1].split(",")
        found = [i for i in world["instances"] if i["state"] in states]
        groups = [{"GroupId": "sg-1"}]
        reservations = [{"Instances": [{"InstanceId": i["id"], "SecurityGroups": groups} for i in found]}]
        return json.dumps({"Reservations": reservations})
    if "describe-tags" in ARGS:
        # AWS goes on listing terminated instances for about an hour.
        tags = [{"ResourceId": i["id"], "ResourceType": "instance"} for i in world["instances"]]
        return json.dumps({"Tags": tags + world["tagged"]})
    if "describe-volumes" in ARGS:
        assert "Name=tag:Project,Values=rtmp-router" in TEXT
        states = re.search(r"Name=status,Values=(\S+)", TEXT)[1].split(",")
        volumes = [{"VolumeId": v["id"]} for v in world["volumes"] if v["state"] in states]
        return json.dumps({"Volumes": volumes})
    if "describe-security-group-rules" in ARGS:
        return json.dumps({"SecurityGroupRules": world["rules"]})
    fail(message=f"unexpected: aws {TEXT}")


def terraform():
    state = Path("terraform.tfstate")
    if ARGS[0] == "init":
        return ""
    if ARGS[:2] == ["state", "list"]:
        return "\n".join(world["state"])
    if ARGS[0] == "console":
        assert sys.stdin.read().strip() == "jsonencode(local.tcp_ports)"
        return json.dumps(json.dumps(world["tcp_ports"]))
    if ARGS[0] == "output" and ARGS[-1] == "tcp_ports":
        return json.dumps(world["tcp_ports"])
    if ARGS[0] == "output":
        return {"instance_id": "i-new", "public_ip": "198.51.100.7", "shutdown_after_hours": "12"}[ARGS[-1]]
    if ARGS[0] == "apply":
        home = re.search(r"home_ip=(\S+)", TEXT)[1]
        state.write_text("{}")
        world["state"] = ["data.aws_ami.ubuntu", "aws_vpc.main"]
        world["instances"].append({"id": "i-new", "state": "running"})
        world["tagged"] = [{"ResourceId": "vpc-1", "ResourceType": "vpc"}]
        rule = {"IsEgress": False, "IpProtocol": "udp", "FromPort": 41641, "ToPort": 41641}
        egress = {"IsEgress": True, "IpProtocol": "tcp", "FromPort": 443, "ToPort": 443, "CidrIpv4": "0.0.0.0/0"}
        world["rules"] = [rule | {"CidrIpv4": f"{home}/32"} | world["rule_change"], egress, *world["extra_rules"]]
        save()
        if world["apply_fails"]:
            fail()
        return ""
    if ARGS[0] == "destroy":
        world["instances"] = [i | {"state": "terminated"} for i in world["instances"]]
        world["tagged"], world["state"] = world["orphans"], []
        save()
        return ""
    fail(message=f"unexpected: terraform {TEXT}")


def tailscale():
    if ARGS[0] == "status":
        return ""
    if ARGS[0] == "ip":
        return "100.64.0.7" if ARGS[-1] == "rtmp-router" else "100.64.0.1"
    if ARGS[0] == "ping":
        return "" if world["direct"] else fail()
    assert ARGS[:2] == ["ssh", "ubuntu@rtmp-router"], ARGS
    remote = " ".join(ARGS[2:])
    if any(text in remote for text in world["ssh_fails"]):
        fail(255, "connection lost")
    if "rtmp-router-ready" in remote:
        return "" if world["ready"] else fail()
    if "--rollback" in remote:
        world["installed"].append("rollback")
    elif "--accept" in remote:
        world["installed"].append("accept")
    elif "install-files" in remote:
        world["installed"].append(json.loads(sys.stdin.read()))
        if world["drops_after_install"]:
            save()
            fail(255, "connection lost")
    elif "compose" in remote and " up " in remote:
        STREAMING.unlink(missing_ok=True)
        config = tomllib.loads(world["installed"][-1]["config.toml"])
        world["destinations"] = [
            {"name": d["name"], "preset": d["preset"], "state": "idle" if d["preset"] == "null" else world["real_state"]}
            for d in config["destination"]
        ]
        world["ingest"] = "idle"
    elif "compose" in remote and (" stop" in remote or " down" in remote):
        world["ingest"] = None
    elif "nft list" in remote:
        return world["nft"]
    elif "/dev/tcp/" in remote:
        return world["reach_home"]
    else:
        fail(message=f"unexpected on the server: {remote}")
    save()
    return ""


def curl():
    url = next(a for a in ARGS if a.startswith("http"))
    code = "\n%{http_code}" in TEXT or r"\n%{http_code}" in TEXT
    if "checkip" in url:
        return world["home_ip"]
    if world["ingest"] is None:
        fail(7)
    if url.endswith("/api/status"):
        destinations = [
            d | ({"state": "publishing"} | world["stream"] if STREAMING.exists() and d["preset"] == "null" else {})
            for d in world["destinations"]
        ]
        return json.dumps({"ingest": {"state": world["ingest"]}, "destinations": destinations})
    if url.endswith("/api/reload"):
        status, body = world["reload"]
        return json.dumps(body) + (f"\n{status}" if code else "")
    if url.endswith("/api/destinations/test/enable"):
        return str(world["enable_status"])
    fail(message=f"unexpected: curl {TEXT}")


def op():
    if world["op_fails"]:
        fail(message="not signed in")
    if ARGS[0] == "signin":
        return 'export OP_SESSION_fake="token"'
    if not world["op_signed_in"] and os.environ.get("OP_SESSION_fake") != "token":
        fail(message="not signed in")
    return "" if ARGS[0] == "whoami" else f"SECRET-{ARGS[-1]}"


def ffmpeg():
    STREAMING.touch()
    return "" if world["ffmpeg_ok"] else fail()


def sleep():
    # Long waits are for the test stream to settle.
    for _ in range(100 if float(ARGS[0]) >= 10 else 0):
        if STREAMING.exists():
            break
        time.sleep(0.05)
    time.sleep(0.01)
    return ""


def tailnet_py():
    return "removed"


def netcheck_py():
    if ARGS[0] == "silent":
        return "" if world["silent"] else fail(message="port 22: refused")
    print(40000, flush=True)
    time.sleep(30)


with (FAKE / "log").open("a") as log:
    log.write(f"{NAME} {TEXT}\n")
output = globals()[NAME.replace(".", "_")]()
if output:
    print(output, end="" if "--no-newline" in ARGS else "\n")
