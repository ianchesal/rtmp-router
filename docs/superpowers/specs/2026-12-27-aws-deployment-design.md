# AWS per-show deployment design

**Date:** 2026-12-27
**Status:** implemented; the checks by hand under Testing are still to be done

## Purpose

Run `rtmp-router` on a short-lived AWS server, so that the outbound streams don't use the home connection. The server
is created before a show and destroyed after it. It is reachable only over a private Tailscale network: to anyone
else, its public address doesn't answer.

This extends `2026-12-26-rtmp-router-design.md`, which still defines how the router behaves. It replaces that spec's
"Cloud deployment" non-goal. RTMPS ingest and API authentication stay non-goals, because Tailscale covers both: the
stream from OBS crosses the internet inside WireGuard, which encrypts it.

## Goals

- `up` builds a working, tested server from nothing. `down` removes everything that costs money.
- The only inbound port is Tailscale's, and only the home address can reach it. More than one layer enforces that.
- A compromised server can't open connections to home devices, or use AWS for anything but its own emergency console.
- Stream keys never enter git, Terraform state, cloud-init or a command line.
- Nothing goes live until someone clicks Enable.
- No changes to the Rust code.

## Non-goals

- Automatic failover, or surviving the loss of the server mid-show. The router on the home machine is the manual
  fallback.
- Alerting. The status page is enough.
- Remembering Enable and Disable across a restart.
- Hiding that the server exists. It needs a public address for outbound traffic, and each service it streams to sees it.
- Absorbing a denial-of-service flood aimed at the address, beyond what AWS does by default.
- Other cloud providers, ARM, and more than one server at a time.

## Overview

```
 OBS (Windows, on the tailnet)
   │  rtmp://rtmp-router:1935/live       inside WireGuard
   ▼
 EC2 t3.small, us-east-1 ── security group: Tailscale UDP from the home IP only
   tailscaled ─ serve :1935 → 127.0.0.1:1935 ─┐
              ─ serve :8088 → 127.0.0.1:8088 ─┤
              ─ Tailscale SSH                 ▼
                                   rtmp-router container ──→ SOOP, Twitch, YouTube
   ▲
   │  up / down, status page
 control machine (Linux, on the tailnet)
```

Expected cost is about $3 in a typical month (24 hours, two 6 Mbps destinations) and $15 in the worst one (24 hours,
three at 8 Mbps). Nearly all of it is outbound data.

## Lockdown

The rule: **a probe of the public address gets silence**. AWS security groups drop what they don't allow, so a scan
times out instead of being refused. The one open port is invisible from anywhere but home, and even from there
Tailscale ignores packets that aren't authenticated.

| Layer | Setting |
|---|---|
| Security group, inbound | **One rule**: UDP 41641 (Tailscale) from the home IPv4 address, as a `/32`. No SSH, RTMP, HTTP or ICMP. |
| Security group, outbound | TCP 443 and 1935, and UDP to any port (Tailscale). A variable adds TCP ports for custom destinations. Port 80 stays closed, so cloud-init switches the apt sources to `https://` before its first update. |
| VPC | Its own, with one public subnet and no IPv6. The VPC's default security group has no rules. |
| Host firewall | nftables drops inbound traffic except loopback, replies, the Tailscale interface, and the same single UDP rule. It uses its own table, so Docker's and Tailscale's rules are untouched. It still protects the server if the security group is ever changed by mistake. |
| Listeners | The container's ports are published on `127.0.0.1` only. `tailscale serve` forwards both as raw TCP, not through its HTTP proxy, so the router's `Origin` check sees the real `Host`. |
| SSH | OpenSSH's server is masked, and the instance has no key pair. Logins are by Tailscale SSH as `ubuntu`, or the emergency console below. |
| AWS access from the server | One instance role, which can only run the emergency console. IMDSv2 is required, with a hop limit of 1, so the container can't use the metadata service. |
| Container | Pinned by digest, non-root, read-only root filesystem, all capabilities dropped, `no-new-privileges`, and limits on memory, processes and log size. |
| Disk | Encrypted, and deleted with the instance. |
| Tailnet policy | The owner's devices can reach each other and the server, as in Tailscale's default policy. The server can open connections to **nothing** on the tailnet. |

Notes:

- **The tailnet policy matters as much as the security group.** A new tailnet lets every device reach every other, so
  the policy must be replaced before the first `up`. The repo has one ready to paste, including Tailscale's built-in
  policy tests for the rules above. Its SSH rule uses `accept`, as `check` can ask for a browser login mid-script.
- **Scripts connect with `tailscale ssh`**, which gets each server's host key from the tailnet. Every server has the same
  name and a new host key, so plain `ssh` would report a mismatch. Host key checking is never turned off.
- **The home address** is looked up by `up` on each run, from `https://checkip.amazonaws.com`, and shown before anything
  is created. A variable overrides it. If it changes, run `down` and `up`. An existing server may keep working
  meanwhile, as Tailscale also tries to connect outwards and can use its relays. The same goes for streaming from
  somewhere other than home.
- **Emergency console:** AWS Session Manager gives a shell in the AWS web console if Tailscale doesn't come up. The
  server connects out to AWS for it, so it needs no inbound port. Access is controlled by the AWS account's login, which
  must have MFA. The server runs Ubuntu 24.04 LTS, whose AWS images include the agent, so it works even if cloud-init
  fails early.
- **The console's role is minimal.** It allows only the Session Manager messaging calls. AWS's ready-made policy for
  this also allows reading the account's stored parameters, so it isn't used. The console is controlled by the
  `emergency_console` variable, on by default. Turning it off removes the role from the next server.
- **The status page is plain HTTP** inside WireGuard. A Tailscale HTTPS certificate would publish the machine's name in
  public certificate logs.
- The server ignores routes and DNS settings from the tailnet.
- `rtmp://` destinations such as SOOP still receive their key unencrypted, as they do today.

## Files

```
deploy/aws/
  up, down              # bash; the only commands needed for a show
  push                  # sends config.toml and the keys to a running server
  README.md             # first-time setup, show-day steps, fallback, troubleshooting
  lib.sh, *.py          # shared code for the scripts
  *.tf, .terraform.lock.hcl
  server/               # scripts, firewall rules and systemd units installed on the server
  tests/                # terraform test with mocked providers, and tests of the scripts
  cloud-init.yaml.tftpl
  compose.yaml          # the hardened service
  tailnet-policy.hujson # for the Tailscale admin console
  iam-policy.json       # for the AWS profile
  console-role/         # trust policy and permissions policy for the emergency console's role
  config.example.toml
  keys.example
```

These are gitignored, and exist only on the control machine:

| File | Contents |
|---|---|
| `terraform.tfstate*` | State, readable only by its owner |
| `terraform.tfvars` | Personal settings |
| `config.toml` | The real destinations, each with `enabled = false` and a `key_file` |
| `.up-complete` | Marks that `up` finished, and for which instance. `down` uses it. |
| `keys` | One `<file name>=op://…` line per key: 1Password references, never the keys. Two more lines name the Tailscale OAuth client, and are never sent to the server. |

## Secrets

| Secret | Where it lives | How it travels |
|---|---|---|
| Destination keys, ingest key | 1Password | `op read` piped into SSH's standard input. Never an argument, and never on the control machine's disk. |
| Tailscale OAuth client | 1Password | An environment variable for Terraform and the scripts |
| Tailscale join key | Terraform state and cloud-init | Single-use, expires in an hour, and can only create a node with the server's tag |
| AWS credentials | The `rtmp-router` AWS profile | Never sent to the server |

On the server, key files belong to uid 65532 with mode 0400, in a folder mounted read-only. They're on the encrypted
disk rather than in memory, so that the router can restart after a reboot. Every key, including the
ingest key, is a `key_file`.

**`push`** checks the config and keys (below), sends them, and reloads the router, so a wrong destination key can be fixed
mid-show without interrupting the others. It reports changes to `[ingest]`, including its key, as needing a restart,
and never restarts the router itself. If the router rejects the new config, or the connection
breaks off, `push` goes back to the last files that a router accepted. `up` uses the same code to send the files.

**The config check** runs on the control machine and parses `config.toml` rather than searching its text. It requires:
- an explicit `enabled = false` on every destination other than `null`, because leaving it out means enabled. This
  doesn't switch off a live channel on `push`: a reload keeps what was enabled by hand, unless `enabled` changed in the
  file.
- `key_file`, never `key_env`, for `[ingest]` and every destination other than `null`
- each `key_file` to be in the mounted folder, with a matching line in `keys`
- a known preset, with a `server` for Twitch and a `url` for `custom`
- every `url` to use a port which the server may connect to. Opening another one needs a new server.

The AWS profile's policy covers only the EC2 and VPC actions Terraform needs, in us-east-1, for `t3.small`. Its
only IAM permission is to give a server the emergency console's role. That role and the $20 monthly budget alert are
therefore created once by hand.

## `up`

1. **Check first, change nothing.** The tools are installed; 1Password, AWS and Tailscale all respond; the config check
   passes; every key reference resolves; and the home address is found. If 1Password isn't signed in, `up` runs
   `op signin` first, as `push` and `down` do too. Nothing may be left from an earlier server,
   either in Terraform's state or in AWS under the project's tag. If anything is, `up` stops and says to run `down`.
   This includes the network left by a self-shutdown, whose join key is used up.
2. Remove any leftover tailnet device that has the server's name and tag. Otherwise the new one would be named
   `rtmp-router-1`, and OBS wouldn't find it.
3. `terraform apply`. Cloud-init installs security updates, Docker and Tailscale, applies the lockdown, joins the
   tailnet, and turns off automatic updates. It then **reboots once**, which loads any new kernel and proves that
   everything starts at boot. After that reboot, the server checks that Docker, Tailscale and the firewall are up, and
   writes a ready marker. `up` waits up to 10 minutes for the marker, and does nothing on the server before it. If it
   never appears, `up` points to the emergency console and the cloud-init log.
4. Start the router with a throwaway ingest key and only a `null` destination. Nothing can go live at this point, and
   no real key is on the server yet.
5. **Stream test:** send a 30-second, 8 Mbps `ffmpeg` test pattern over the tailnet. The `null` destination must be
   `publishing`, at 7 to 9 Mbps once 15 seconds have passed, with no dropped frames. The encoder pads to a constant
   rate, as a test pattern otherwise falls short of its target. A POST with a matching `Origin` must also succeed
   through the tailnet address, which proves that Enable will work.
6. **Lockdown test.** Any failure here destroys the server:
   - AWS reports exactly one inbound rule for the instance: UDP 41641 from the home address.
   - Connections to the public address on 22, 80, 443, 1935, 8080 and 8088 **time out**. Being refused is a failure.
   - `up` opens a temporary listener on the control machine's tailnet address and checks that it accepts a local
     connection. A connection to it from the server must then fail.
   - On the server, the nftables table is loaded and drops by default. No probe can show this, because the security
     group hides it.
7. **Path test:** the Tailscale connection must be direct. Tailscale falls back to shared relays when it can't connect
   directly, and those may be too slow for video. A relayed connection is a loud warning rather than a failure.
8. Send the real config and keys, and restart the router. It must be healthy and, as a second check on the
   config, every destination other than `null` must be `disabled`. If one isn't, the router is stopped and `up` fails.
9. Print the OBS server address, the status page address, and when the server will shut itself down.

A failure at any other step leaves the server up for inspection. `up` then warns prominently that it still costs money,
and says to run `down`.

## `down`

1. Ask AWS whether the server is running. If it isn't, or `up` never finished for it, go on. Otherwise read the ingest
   state. If it's `live` or `grace`, or the router doesn't answer, stop unless given `--force`.
2. `terraform destroy`, then remove the tailnet device.
3. Search AWS for anything still carrying the project's tag, and list it. This also catches resources orphaned by a
   lost state file.

## Reliability

- **Crashes and reboots:** Docker, Tailscale and `tailscale serve` start at boot, and the container has
  `restart: unless-stopped`. After a restart, destinations are `disabled` until enabled by hand.
- **Home internet blips:** the example config sets `grace_ms = 30000`. The channels therefore stay live for up to 30
  seconds after OBS stops.
- **No surprises mid-show:** the image is pinned, and automatic updates are off. Each server is patched when built.
- **Forgotten servers:** 12 hours after launch, a timer starts checking the ingest every 10 minutes. After three checks
  in a row that aren't `live` or `grace`, or get no answer, the server powers off. AWS is set to terminate it on
  power-off, which stops the instance, disk and address charges. A reboot doesn't trigger this, and the 12 hours count
  from launch. The launch time is saved to disk on first boot. The network left behind is free, and `down` removes it.
  Cloud-init sets the timer up as early as it can, but if it fails before that, only `down` stops the charges.
- **Losing the server mid-show:** switch OBS to a second profile pointing at the home machine, and enable the
  destinations there. If the AWS router can still be reached, disable them there first.

## Testing

**In CI**, as extra steps in the existing `lint` job, so the required check names don't change:

- A setup step for a pinned Terraform, at least 1.7, which mocked providers need
- `terraform fmt -check`, `terraform validate` and `shellcheck`
- Tests of the config check, with configs that break each rule
- `terraform test` with mocked providers. It fails if the security group has any inbound rule but
  the expected one, if that rule isn't a single address, or if the instance has a key pair, a role other than the
  console's, IMDSv1 or an unencrypted disk.

**By hand, once, before the first real show.** These are assumptions this design makes but hasn't proved:

- [ ] A scan of all TCP ports and the common UDP ports, from outside the home network (a phone hotspot, for
      example), gets no reply.
- [x] Tailscale connects directly from the OBS machine.
- [ ] The emergency console works with Tailscale stopped, and its role can do nothing else.
- [ ] `tailscale serve` carries a stream for a full show's length (4 hours) without drops.
- [ ] The server rejoins the tailnet, with the same name, after a reboot.
- [ ] Each service accepts a stream from an AWS address. (SOOP and a custom RTMP server do. Twitch and YouTube are untested.)
- [ ] Each service tolerates a 30-second gap.
- [ ] The self-shutdown works, using a shortened timer.
- [ ] The $0.09 per GB rate is right for us-east-1.

## Changes to existing docs

These land in the same change as the implementation:

- **`2026-12-26-rtmp-router-design.md`:** drop the "Cloud deployment" non-goal and point here. Say that ingest and the
  API belong on a LAN or a private network.
- **`README.md`:** link to `deploy/aws/README.md`, and extend the security notes to cover private networks. Add "update the
  image digest in `deploy/aws/compose.yaml`" to the release steps.
- **`SECURITY.md`:** add this deployment to the scope. The rule never to expose either port to the internet stays.
- **`.github/dependabot.yml`:** cover the image and the Terraform providers in `deploy/aws`.
- **`AGENTS.md`:** add `deploy/aws` and its checks, and correct "runs locally".

## One-time setup

1. Create the Tailscale account, paste in the tailnet policy, and create the OAuth client.
2. Install Tailscale on the OBS machine and the control machine.
3. Turn on MFA for the AWS login. Create the AWS profile from `iam-policy.json`, the console's role and
   instance profile from `console-role/`, and the budget alert. The README gives the exact commands.
4. Install Terraform on the control machine.
5. Put the ingest key, destination keys and OAuth client in 1Password.
6. Fill in `terraform.tfvars`, `config.toml` and `keys`.
