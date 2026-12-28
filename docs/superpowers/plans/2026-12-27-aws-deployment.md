# AWS per-show deployment Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add `deploy/aws`, whose `up`, `push` and `down` commands create, update and destroy a locked-down AWS server that
runs the published `rtmp-router` image and is reachable only over Tailscale.

**Architecture:** Terraform creates the network, the instance and a single-use Tailscale key. Cloud-init only writes files
and runs one `setup` script, so setup stops at its first error. Bash scripts on the control machine run the steps. Python
helpers (standard library only) do the parsing, secrets, API and socket work, where bash would be fragile.

**Tech Stack:** Terraform 1.17.3, AWS provider 6.x, Tailscale provider 0.30.x, bash, Python 3.11+ standard library,
Ubuntu 24.04, Docker Compose, nftables, `op`, `aws`, `tailscale`, `ffmpeg`, `jq`, `curl`.

**Spec:** `docs/superpowers/specs/2026-12-27-aws-deployment-design.md`

## Global Constraints

- No changes under `crates/`.
- Region `us-east-1`, type `t3.small`, one server at a time. AWS profile, tailnet hostname and `Project` tag are all
  `rtmp-router`. The tailnet tag is `tag:rtmp-router`.
- Exactly one inbound rule: UDP 41641 from the home IPv4 `/32`. Outbound: TCP 443 and 1935, all UDP, and
  `extra_tcp_ports`. Never TCP 80.
- Image: `ghcr.io/ianchesal/rtmp-router:1.0.0@sha256:0ce3f34f6d920d0975fa32a59383284c7a65c7eefe17c42ce6fae22d299f6ad7`
- Stream keys never appear in git, Terraform, cloud-init, an argument list, output, or a file on the control machine.
- Never turn off SSH host key checking. Connect only with `tailscale ssh ubuntu@rtmp-router`.
- Commit no real IP addresses, account IDs, emails, tailnet names or `op://` references. Use documentation values
  (`203.0.113.10`, `you@example.com`).
- Scripts start with `set -euo pipefail` and `umask 077`, and pass `shellcheck`.
- Automated tests touch no real AWS, Tailscale, 1Password or streaming service. **Nothing runs a real `terraform apply`
  before Task 8.**
- CI job names stay `lint`, `test` and `docker`.
- Prerequisite: Terraform on the control machine (`brew install hashicorp/tap/terraform`).

Every task ends with this passing, called **the checks** below, as far as the files exist:

```sh
cd deploy/aws && terraform fmt -check -recursive && terraform init -backend=false && terraform validate \
  && terraform test && python3 -m unittest discover -s tests \
  && shellcheck up down push lib.sh server/setup server/ready-check server/idle-shutdown
```

## Review Focus

1. **`up` soon after `down`:** AWS lists terminated instances, with their tags, for about an hour. They must not count as
   leftovers. (Task 5)
2. **A check that fails to run:** if SSH breaks during the lockdown test, that must fail, not read as "blocked". (Task 6)
3. **A pushed config that the router rejects:** the old files must be put back, or a later crash would leave a router that
   can't start. (Tasks 2 and 5)
4. **An empty or missing 1Password value:** refuse before sending, and name the file but never the value. (Task 3)
5. **Ctrl-C or a lost connection during `up`:** the "still costs money" warning must print, and a plain `down` must then
   work. (Tasks 5 and 6)

## File Structure

```
deploy/aws/
  versions.tf variables.tf network.tf instance.tf outputs.tf .terraform.lock.hcl
  cloud-init.yaml.tftpl      # writes the files below, runs setup, reboots
  compose.yaml
  server/                    # installed to /opt/rtmp-router/bin unless noted
    setup ready-check idle-shutdown install-files
    nftables.conf.tftpl      # /etc/nftables.conf
    rtmp-router-ready.service rtmp-router-idle.service rtmp-router-idle.timer   # /etc/systemd/system
  lib.sh up down push
  routercfg.py               # config check, key bundle, home address
  tailnet.py                 # removes old devices through the Tailscale API
  netcheck.py                # probes and the temporary listener
  tests/                     # infra.tftest.hcl, test_*.py, stubs/
  tailnet-policy.hujson iam-policy.json console-role/{trust,permissions}.json
  config.example.toml keys.example terraform.tfvars.example README.md .gitignore
```

---

### Task 1: Terraform

**Files:** Create `versions.tf`, `variables.tf`, `network.tf`, `instance.tf`, `outputs.tf`, `.terraform.lock.hcl`,
`.gitignore`, `terraform.tfvars.example`, a minimal `cloud-init.yaml.tftpl` (`#cloud-config` only), and
`tests/infra.tftest.hcl`. Modify `.github/workflows/ci.yml` (`lint` job).

**Interfaces — produces:**
- Variables: `home_ip` (string, no default, must be a plain IPv4 address), `extra_tcp_ports` (`list(number)`, `[]`, must
  not contain 80), `emergency_console` (bool, `true`), `shutdown_after_hours` (number, `12`, at least 0)
- Outputs: `instance_id`, `public_ip`
- Resources: `aws_vpc.main`, `aws_subnet.public`, `aws_default_security_group.closed`, `aws_security_group.router`,
  `aws_vpc_security_group_ingress_rule.tailscale`, `aws_vpc_security_group_egress_rule.{tcp,udp}`, `aws_instance.router`,
  `tailscale_tailnet_key.join`
- `local.user_data` (string): the rendered cloud-init

- [ ] **Step 1: Write `tests/infra.tftest.hcl`** with `mock_provider "aws" {}` and `mock_provider "tailscale" {}`,
  `command = apply`, and `home_ip = "203.0.113.10"`. One `run` block per group:
  - `ingress`: the rule is `udp`, ports 41641 to 41641, `cidr_ipv4 == "203.0.113.10/32"`. `aws_security_group.router` and
    `aws_default_security_group.closed` declare no inline rules.
  - `egress`: TCP ports are exactly `[443, 1935]`; with `extra_tcp_ports = [1936]` they are `[443, 1935, 1936]`.
  - `instance`: type `t3.small`; `key_name` unset; profile `rtmp-router-console`; `http_tokens == "required"`;
    `http_put_response_hop_limit == 1`; root disk encrypted and deleted on termination;
    `instance_initiated_shutdown_behavior == "terminate"`
  - `console_off`: with `emergency_console = false`, there is no instance profile
  - `join_key`: not reusable, not ephemeral, preauthorized, `expiry == 3600`, tags `["tag:rtmp-router"]`
  - `rejects_bad_input`: `expect_failures` for `home_ip` of `"203.0.113.0/24"` and `"nope"`, and `extra_tcp_ports = [80]`
- [ ] **Step 2: Run `terraform test`.** Expected: it fails, because the resources don't exist.
- [ ] **Step 3: Write the Terraform.** Decisions the tests don't show:
  - `required_version = ">= 1.7"`; providers `hashicorp/aws ~> 6.75` and `tailscale/tailscale ~> 0.30`; local state
  - `default_tags { Project = "rtmp-router" }`, and the same tag set explicitly on the root disk
  - VPC `10.90.0.0/24` with one public subnet and an internet gateway
  - Newest AMI from owner `099720109477` matching `ubuntu/images/hvm-ssd-gp3/ubuntu-noble-24.04-amd64-server-*`
  - 16 GB `gp3` root disk; `user_data_base64 = base64gzip(local.user_data)`; ignore later changes to the AMI and user data
  - The join key isn't ephemeral, because Tailscale deletes ephemeral devices that go offline, and this one must survive a
    reboot. The scripts remove old devices instead.
- [ ] **Step 4: Write `.gitignore`:** `.terraform/`, `terraform.tfstate*`, `terraform.tfvars`, `/config.toml`, `/keys`,
  `.up-complete`, `__pycache__/`. Confirm each with `git check-ignore`. Lock the providers for `linux_amd64`,
  `darwin_arm64` and `darwin_amd64` with `terraform providers lock`.
- [ ] **Step 5: Add the CI steps** to the `lint` job: `hashicorp/setup-terraform` (use its newest major version, and set
  `terraform_version: 1.17.3`), then the checks. Skip parts whose files don't exist yet; Task 6 completes the list.
- [ ] **Step 6: Run the checks.** Expected: pass.
- [ ] **Step 7: Commit** `feat(deploy): add Terraform for the AWS server`

### Task 2: What runs on the server

**Files:** Create everything in `server/`, `compose.yaml`, and `tests/test_server.py`. Complete `cloud-init.yaml.tftpl`.
Extend `tests/infra.tftest.hcl`.

**Interfaces — produces (paths on the server):**
- `/run/rtmp-router-ready`: exists once the boot after setup is healthy. It is in `/run`, so each boot must earn it.
- `/opt/rtmp-router/compose.yaml`, and `/opt/rtmp-router/config/`, mounted at `/etc/rtmp-router`
- `sudo /opt/rtmp-router/bin/install-files`: reads a JSON object of file name to content on stdin and replaces the
  config folder's contents. `--rollback` restores the previous contents. Exit 0 or 1; it prints file names only.
- Table `inet rtmp_router`, chain `input`

- [ ] **Step 1: Write the failing tests.** `test_server.py` runs the scripts with `RTMP_ROUTER_ROOT` set to a temporary
  folder and stub commands on `PATH`:
  - `install-files` writes each file with mode 0400, removes files not in the bundle, and restores the exact old set with
    `--rollback`. It rejects names with `/`, `..` or a leading `.`, and bad JSON, leaving the folder unchanged. `chown` is
    skipped when not root.
  - `idle-shutdown` powers off (stub `systemctl poweroff`) on the third idle check in a row, once 12 hours have passed
    since launch. It doesn't before 12 hours, or when the state is `live` or `grace`, and either state resets the count.
    No answer counts as idle.
  - `compose.yaml`, read as text: the image contains `@sha256:`, and every published port starts with `127.0.0.1:`

  In `infra.tftest.hcl`: `yamldecode(local.user_data)` works; the gzipped, base64-encoded data is under 21,000 characters
  (AWS allows 16 KB decoded); the rendered nftables file contains `203.0.113.10` and `policy drop`.
- [ ] **Step 2: Run them.** Expected: fail.
- [ ] **Step 3: Write `nftables.conf.tftpl`.** Create, delete and recreate only our own table, and never
  `flush ruleset`, which would erase Docker's and Tailscale's rules. The input chain has policy drop and accepts:
  established and related traffic, `lo`, `tailscale0`, DHCP replies (UDP source 67, destination 68), and UDP 41641 from
  `home_ip`.
- [ ] **Step 4: Write `compose.yaml`:** the pinned image; ports `127.0.0.1:1935:1935` and `127.0.0.1:8088:8080`; config
  mounted read-only; `read_only: true`; `cap_drop: [ALL]`; `security_opt: [no-new-privileges:true]`; `mem_limit: 512m`;
  `pids_limit: 128`; `json-file` logs of 10 MB × 3; `restart: unless-stopped`; the existing health check, every 10s.
- [ ] **Step 5: Write `setup`,** in this order, so that a failure still leaves a closed server which shuts itself down:
  1. Save the launch time to `/var/lib/rtmp-router/launched-at`, and enable the idle timer
  2. Load nftables and enable its service; mask `ssh.service` and `ssh.socket`
  3. Disable `apt-daily.timer`, `apt-daily-upgrade.timer` and `unattended-upgrades`; run `snap refresh --hold`
  4. Change `http://` to `https://` in `/etc/apt/sources.list.d/ubuntu.sources`
  5. `apt-get update` and `full-upgrade`, with `DPkg::Lock::Timeout=300`. Install `docker.io` and `docker-compose-v2`, then
     `tailscale` from `https://pkgs.tailscale.com/stable/ubuntu` (`noble`), with its signing key in a keyring file
  6. Pull the image
  7. `tailscale up --auth-key=file:<path> --hostname=rtmp-router --ssh --accept-dns=false --accept-routes=false`, then
     delete the key file
  8. `tailscale serve --bg --tcp=1935 tcp://127.0.0.1:1935`, and the same for 8088
  9. Enable `rtmp-router-ready.service` without starting it, then create `/var/lib/rtmp-router/setup-done`
- [ ] **Step 6: Write the rest:**
  - `cloud-init.yaml.tftpl`: `write_files` with base64 content, the join key at mode 0600, and `runcmd` to run `setup`.
    `power_state` reboots only if `setup-done` exists.
  - `ready-check`: for up to 2 minutes, waits for `docker info`, a `Running` Tailscale backend, and the nftables chain with
    `policy drop`. It then creates the ready marker.
  - The idle timer runs every 10 minutes. `idle-shutdown` reads `http://127.0.0.1:8088/api/status` and keeps its count in
    `/run`.
- [ ] **Step 7: Run the checks,** plus `docker compose -f compose.yaml config -q`. Expected: pass.
- [ ] **Step 8: Commit** `feat(deploy): set up and lock down the AWS server`

### Task 3: Config check and key bundle

**Files:** Create `routercfg.py`, `config.example.toml`, `keys.example`, `tests/test_routercfg.py`.

**Interfaces — produces:**
- `load_keys(path: Path) -> dict[str, str]`: file name to `op://` reference. Blank lines and `#` comments are allowed.
- `check(config: dict, keys: dict[str, str]) -> list[str]`: every problem found; empty means valid
- `bundle(config_path: Path, keys: dict[str, str], read: Callable[[str], str]) -> dict[str, str]`
- `RESERVED = {"TAILSCALE_OAUTH_CLIENT_ID", "TAILSCALE_OAUTH_CLIENT_SECRET"}`: lines in `keys` for the scripts themselves,
  never sent to the server
- Commands, all exiting 1 with messages on stderr:
  - `routercfg.py check`
  - `routercfg.py bundle`: JSON on stdout; refuses to write to a terminal
  - `routercfg.py test-bundle`: the test config, with the ingest key from `$TEST_INGEST_KEY`
  - `routercfg.py check-ip ADDRESS`: must be a public IPv4 address

- [ ] **Step 1: Write the failing tests.** Start from a valid config and break one rule at a time. Each must give exactly
  one problem, naming the destination:
  - `enabled` missing; `enabled = true`; `key_env` used; `key_file` missing; the same key problems for `[ingest]`
  - `key_file` outside `/etc/rtmp-router/`, in a subfolder, or called `config.toml`; no matching line in `keys`
  - A `null` destination needs neither `enabled` nor a key
  - A wrong `[ingest] listen` or `[api] listen` port (must be 1935 and 8080), since the container's ports depend on them
  - `config.example.toml` with `keys.example` passes

  For `bundle`: it holds `config.toml` plus one entry per key file used, and nothing from `RESERVED`. An empty value and a
  failing `read` each raise an error that names the file and doesn't contain the value. For `check-ip`: rejects
  `192.168.1.1`, `100.64.0.1`, IPv6 and text.
- [ ] **Step 2: Run `python3 -m unittest discover -s tests`.** Expected: fail on the missing module.
- [ ] **Step 3: Implement,** using `tomllib` and `ipaddress`. The real `read` runs `op read --no-newline <reference>`. The
  test config is `[ingest]` with `key_file`, `[api]`, and one `null` destination called `test`.
- [ ] **Step 4: Write the examples.** `config.example.toml` sets `grace_ms = 30000`, and has a `null` destination plus SOOP,
  Twitch (`us-east-n-virginia`) and YouTube, all `enabled = false`.
- [ ] **Step 5: Run the checks.** Expected: pass.
- [ ] **Step 6: Commit** `feat(deploy): check the config and bundle the keys`

### Task 4: Tailnet and network helpers

**Files:** Create `tailnet.py`, `netcheck.py`, `tests/test_tailnet.py`, `tests/test_netcheck.py`.

**Interfaces — produces:**
- `tailnet.py remove-devices`: deletes devices whose hostname is `rtmp-router` **and** whose tags include
  `tag:rtmp-router`, and prints how many. It reads `TAILSCALE_OAUTH_CLIENT_ID` and `TAILSCALE_OAUTH_CLIENT_SECRET` from
  the environment. Function: `remove_devices(base_url: str, client_id: str, client_secret: str) -> int`
- `netcheck.py silent HOST PORT...`: exit 0 only if **every** port times out after 5 seconds, tried at the same time.
  Otherwise it prints each port as `open`, `refused` or `error`. Function: `probe(host: str, port: int, timeout: float) -> str`
- `netcheck.py listen HOST`: listens on a free port, connects to itself to prove that it works, prints the port, and runs
  until stopped

- [ ] **Step 1: Write the failing tests.**
  - `remove_devices` against a local `http.server`: it deletes the matching device, but not one with only the name or only
    the tag. An API error raises without including the secret.
  - `probe`: a listening local port is `open`, and a closed one is `refused`. With `socket.create_connection` mocked,
    `TimeoutError` is `timeout` and any other `OSError` is `error`. `silent` fails if one of six ports isn't `timeout`.
  - `listen` prints a port that accepts a connection
- [ ] **Step 2: Run them.** Expected: fail.
- [ ] **Step 3: Implement** with `urllib.request`. Calls: `POST /api/v2/oauth/token`, `GET /api/v2/tailnet/-/devices`,
  `DELETE /api/v2/device/{id}` on `https://api.tailscale.com`.
- [ ] **Step 4: Run the checks.** Expected: pass.
- [ ] **Step 5: Commit** `feat(deploy): add tailnet cleanup and network probes`

### Task 5: `lib.sh`, `push` and `down`

**Files:** Create `lib.sh`, `push`, `down`, `tests/stubs/`, `tests/test_scripts.py`.

**Interfaces — consumes:** Tasks 2 to 4. **Produces**, in `lib.sh`, which also exports `AWS_PROFILE` and `AWS_REGION`:
- `die MESSAGE`
- `need COMMAND...`: stops, naming every missing tool
- `load_tailscale_credentials`: exports the two OAuth variables, read with `op`
- `running_instance`: prints the ID of the tagged instance that is `pending`, `running`, `stopping`, `stopped` or
  `shutting-down`, or nothing
- `leftovers`: prints tagged AWS resources still in existence, and anything in Terraform's state
- `server_ip`: the server's tailnet IPv4, from `tailscale ip -4 rtmp-router`, so that it works without MagicDNS
- `on_server COMMAND...`: runs over `tailscale ssh ubuntu@rtmp-router`
- `router_status`: `/api/status` JSON
- `destroy_all`: `terraform destroy`, `tailnet.py remove-devices`, and removal of `.up-complete`

- [ ] **Step 1: Write the test harness.** The tests copy `deploy/aws` to a temporary folder and put stubs for `aws`,
  `terraform`, `tailscale`, `op`, `curl` and `ffmpeg` first on `PATH`. Each stub appends its arguments to a log, and
  answers from files that the test provides.
- [ ] **Step 2: Write the failing tests.**
  - `leftovers` ignores a `terminated` instance that `describe-tags` still lists, and reports a `running` one and a VPC
  - `down` destroys without asking when: nothing is running; `.up-complete` is missing or names another instance; or the
    ingest is `idle`
  - `down` refuses, and never calls `terraform destroy`, when a completed server is `live`, in `grace`, or not answering.
    With `--force` it goes ahead.
  - `down` exits 1 and lists what it found if tagged resources remain afterwards
  - `push` with a bad config sends nothing. When the reload returns 400, it runs `install-files --rollback`, prints the
    router's error and exits 1. When the reply's `restart_required` is set, it says that a restart is needed and doesn't
    restart anything.
  - No stub's log contains a key value, in either script
- [ ] **Step 3: Run them.** Expected: fail.
- [ ] **Step 4: Implement.** Details that the tests leave open:
  - `destroy_all` passes `-var home_ip=192.0.2.1`, because the variable is required but unused when destroying
  - `leftovers` uses `aws ec2 describe-tags` for everything but instances, and `describe-instances` for those. A missing
    state file counts as empty.
  - `push` pipes `routercfg.py bundle` straight into `on_server sudo /opt/rtmp-router/bin/install-files`, then POSTs to
    `/api/reload`. Read the reply's exact shape in `crates/rtmp-router/src/reload.rs`.
- [ ] **Step 5: Run the checks.** Expected: pass.
- [ ] **Step 6: Commit** `feat(deploy): add push and down`

### Task 6: `up`

**Files:** Create `up`. Extend `tests/test_scripts.py`. Complete the CI steps from Task 1.

**Interfaces — consumes:** everything above. **Produces:** `.up-complete`, holding the instance ID. `HOME_IP=… ./up`
overrides the looked-up address.

- [ ] **Step 1: Write the failing tests.** A full run with well-behaved stubs exits 0, writes `.up-complete`, and prints
  `rtmp://rtmp-router:1935/live`, the status page address and the shutdown time. Then, changing one thing at a time:
  - Leftovers, a bad config, a failing `op`, or a private `HOME_IP`: stops before `terraform apply`
  - The ready marker never appears: exits 1, and mentions Session Manager and `/var/log/cloud-init-output.log`. The wait
    comes from `READY_TIMEOUT` (default 600 seconds), so that the test is quick.
  - The stream is at 5000 kbps, drops a frame, or isn't `publishing`: exits 1, and the real keys are never sent
  - A second inbound rule, a rule for another address, a port that answers, a missing nftables policy, or a server that
    reaches the control machine: `terraform destroy` runs
  - **SSH fails during the "can the server reach home" check: this also counts as a lockdown failure**
  - The path is relayed: exits 0 with a warning
  - A real destination isn't `disabled` at the end: stops the router and exits 1
  - Every failure after `terraform apply` starts, including SIGINT, prints that the server still costs money and to run
    `./down`, unless the server was destroyed
  - `install-files` receives the test bundle before the stream test, and the real one only after the lockdown test
- [ ] **Step 2: Run them.** Expected: fail.
- [ ] **Step 3: Implement the spec's nine steps,** one function each, called in order from `main`. Decisions:
  - Starting the router: `docker compose -f /opt/rtmp-router/compose.yaml up -d --force-recreate --wait`, over
    `on_server sudo`
  - Test key: `openssl rand -hex 16`. It appears in `ffmpeg`'s arguments, which is fine as it's thrown away.
  - Stream: `testsrc2` at 1280×720, 30 fps, plus `sine`; `libx264` with `-b:v`, `-minrate` and `-maxrate` at 8M,
    `-bufsize 8M`, `-x264-params nal-hrd=cbr:force-cfr=1`, `-g 60`; AAC 160k; `-re -t 30`; sent to `server_ip`. Read the
    status at 18 seconds: `video_kbps` from 7000 to 9000, `dropped_frames` 0.
  - `Origin` check: POST to `/api/destinations/test/enable` with a matching `Origin` returns 204
  - Inbound rules: `aws ec2 describe-security-group-rules` for every group on the instance, compared with `jq`
  - Reaching home: run `netcheck.py listen` on this machine's `tailscale ip -4`. On the server, a 5-second connection
    attempt prints `blocked` or `connected`. **Only the literal `blocked` passes.**
  - Path: `tailscale ping --until-direct --c 10 rtmp-router`; a failure means relayed
- [ ] **Step 4: Run the checks.** Expected: pass.
- [ ] **Step 5: Commit** `feat(deploy): add up, with stream and lockdown tests`

### Task 7: Policies and docs

**Files:** Create `tailnet-policy.hujson`, `iam-policy.json`, `console-role/trust.json`, `console-role/permissions.json`,
`deploy/aws/README.md`, `tests/test_policies.py`. Modify `README.md`, `SECURITY.md`, `AGENTS.md`,
`.github/dependabot.yml` and both specs.

- [ ] **Step 1: Write the failing tests** for the JSON files:
  - `iam-policy.json`: no `iam:` action except `iam:PassRole`, which is limited to `role/rtmp-router-console` and
    `ec2.amazonaws.com`. No `*` or `ec2:*` action. `ec2:RunInstances` on instances requires `t3.small`. Every EC2 statement
    requires `us-east-1`.
  - `console-role/permissions.json`: exactly `ssm:UpdateInstanceInformation` and `ssmmessages:` `CreateControlChannel`,
    `CreateDataChannel`, `OpenControlChannel`, `OpenDataChannel`
  - `console-role/trust.json`: only `ec2.amazonaws.com`
- [ ] **Step 2: Run them.** Expected: fail.
- [ ] **Step 3: Write the policies.** The tailnet policy has:
  - `tagOwners`: `tag:rtmp-router` belongs to `autogroup:admin`
  - One grant: `autogroup:member` to `tag:rtmp-router` on `tcp:22`, `tcp:1935` and `tcp:8088`. Nothing has the tag as a
    source.
  - One SSH rule: `accept`, from `autogroup:member`, as `ubuntu`
  - `tests` and `sshTests` for those rules, including that the tag can't reach `you@example.com:22`
- [ ] **Step 4: Write `deploy/aws/README.md`:**
  - First-time setup, following the spec's list with exact commands: the OAuth client's scopes (`auth_keys` and
    `devices:core`, with the tag), the console role and its instance profile, the AWS profile, the budget alert, and signing
    in to `op` on a machine without a desktop
  - Show day: `up`, start OBS, check the picture, click Enable, `push` if needed, stop OBS, `down`
  - Falling back to the home router, the emergency console, troubleshooting, and costs
  - The acceptance checklist from the spec
- [ ] **Step 5: Update the existing docs** as the spec's "Changes to existing docs" lists. Dependabot gets
  `docker-compose` and `terraform` entries for `/deploy/aws`. Mark the AWS spec as implemented, pending acceptance.
- [ ] **Step 6: Run the checks,** then `cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test`.
  Expected: pass. Search the diff for real addresses, emails and `op://` references. Expected: only example values.
- [ ] **Step 7: Commit** `docs: explain the AWS deployment`

### Task 8: Acceptance on real AWS

**This costs money and uses the owner's accounts. Get their go-ahead before the first `up`.** They must first finish the
README's first-time setup.

- [ ] **Step 1:** Run `up`. Expected: exit 0. Fix what fails, adding a test for each bug that a stub could have caught.
  Expect gaps in `iam-policy.json`; add only the action that was denied.
- [ ] **Step 2:** Reboot the server. Expected: it returns to the tailnet with the same name, the router is healthy, and real
  destinations are `disabled`.
- [ ] **Step 3:** Stop Tailscale from the emergency console. Expected: the console still works. From the server,
  `aws ssm get-parameters` and `aws ec2 describe-instances` are denied.
- [ ] **Step 4:** With the owner, scan the public address from a phone hotspot: all TCP ports and the common UDP ports.
  Expected: no replies.
- [ ] **Step 5:** `push` a changed key, then a config the router rejects. Expected: a reload, then a rollback.
- [ ] **Step 6:** Run `down`, then `up` again straight away. Expected: both succeed.
- [ ] **Step 7:** Set `shutdown_after_hours = 0`, rebuild, and leave it idle. Expected: terminated within about 40 minutes,
  and `down` then cleans up.
- [ ] **Step 8:** With the owner, from OBS: a direct connection, a 4-hour stream to `null` without drops, then a short stream
  to each real service, including a 30-second gap.
- [ ] **Step 9:** Confirm the outbound rate on AWS's pricing page. Tick the spec's checklist, record anything that didn't
  hold, and commit `docs: record the AWS acceptance results`.
