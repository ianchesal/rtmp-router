# AGENTS.md

rtmp-router copies one OBS stream (RTMP in) to several upstream services (RTMP/RTMPS out) **without transcoding**.
It runs in Docker: locally on `tranquility`, or for the length of a show on an AWS server (`deploy/aws`).

## Sources of truth

- **Behavior:** `docs/superpowers/specs/2026-12-26-rtmp-router-design.md`. Read the section you're touching before
  changing behavior, and update the spec in the same change when behavior moves. The spec has to stay true.
- **Running and config:** `README.md`.
- **AWS deployment:** `docs/superpowers/specs/2026-12-27-aws-deployment-design.md` and `deploy/aws/README.md`.
- **The original build plan:** `docs/superpowers/plans/2026-12-26-rtmp-router.md`. It's history; the spec wins
  where they differ.

## Done means

`cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test` is green, and the spec matches the code.
For changes in `deploy/aws`, so are the commands under "Development" in its README.

## Crate boundaries

- `crates/rtmp-core` is **sans-IO**: pure state machines with no tokio, no sockets and no async. Bytes go in, and
  bytes plus events come out. Protocol logic lives here, so it can be tested against recorded captures.
- `crates/rtmp-router` (lib + bin) does all I/O. Data flows: ingest → hub (sequence headers, GOP cache, timestamp
  rewrite) → one `OutputQueue` per destination → output task (RTMP client or null sink).
- Every crate root has `#![forbid(unsafe_code)]`.

## Secrets

- Stream keys and the ingest key live only in `Secret` (its Debug/Display print `[redacted]`). They reach the
  process through `key_env`/`key_file`, never through the TOML.
- `Command`, `Message`, `Amf0Value`, `ClientConfig` and `RtmpTarget` derive `Debug`, and they carry keys or
  tokens (publish args, `tc_url`, `app`). Log only destination names, `host:port`, remote addresses and fixed error
  kinds. Keep every one of those values out of logs, errors, API bodies, `/metrics` and the status page.
- Capture files from `--capture-ingest` contain the key. Record them only with a throwaway key
  (`crates/rtmp-core/testdata/README.md`).

## Testing

- Automated tests talk only to local sinks (`crates/rtmp-router/tests/common/sinks.rs`), never to real streaming
  services.
- Interop truth comes from the **independent sink**, an ffmpeg listener. A sink built on `rtmp-core` shares our
  own misreadings of the protocol. The ffmpeg sink is how we found that ffmpeg sends commands without a
  transaction id.
- Tests that need ffmpeg start with `if !common::require_ffmpeg() { return; }`. HEVC tests also need `libx265`.
- Bind test listeners to `127.0.0.1:0`. Port 8080 is taken on tranquility, which is also why compose publishes the
  API on `${RTMP_ROUTER_API_PORT:-8088}`.
- Timestamps are wrapping `u32` milliseconds and can step backwards. Code that handles them uses wrapping or
  saturating arithmetic and must never panic on them.

## Protocol and lifecycle decisions the code depends on

- `ServerSession::feed` returns right after `PublishRequested`. After `accept_publish`, call `feed(&[])` to process
  media that was pipelined in the same read.
- The client doesn't check that S2 echoes C1, because SOOP's S2 doesn't.
- The hub swallows sequence-end tags. The router ends upstream streams itself when the grace period expires.
- Queue overflow is timed on the queued **video** span. The audio purge and the byte cap bound the rest.
- An output resets its failure count and backoff only after a publish has lasted `STABLE_PUBLISH` (10 s). This
  stops accept-then-reject servers from being retried in a tight loop.
- Outputs react to `HubState.generation`. On a bump, an output clears its queue, reconnects and takes the
  `startup_burst()` again. An output joining without a keyframe in the burst starts in skip mode.
- Output tasks are supervised. A panic restarts the task with backoff, which relies on `panic = "unwind"` in the
  release profile.

## AWS deployment

- The security group has one inbound rule, Tailscale's UDP port from the home address. The tests fail on any other.
- Stream keys go from 1Password to the server through pipes. Keep them out of Terraform, cloud-init, argument lists,
  output and files on the control machine.
- Never run `terraform apply`, `up` or `down` without being asked: they act on a real AWS account and cost money. The tests
  replace every outside command with `tests/stubs/fake.py`.

## Dependencies and toolchain

- TLS is rustls with the `ring` provider only. Both `cargo tree -i openssl` and `cargo tree -i aws-lc-rs` must print
  nothing.
- The Rust version is pinned in five places: `rust-toolchain.toml`, the `Dockerfile` (twice: `RUSTUP_TOOLCHAIN`
  and `rustup toolchain install`) and `.github/workflows/ci.yml` (twice: `lint` and `test`). Bump all five together. The
  Dockerfile starts from `rust:1.100` only because no `rust:1.101` image exists yet.

## CI and releases

- The CI job names `lint`, `test` and `docker` are the required checks in the `require-status-check` ruleset on
  `main`. Rename a job and the ruleset together, or no PR can merge.
- Releases are cut by pushing a `v*` tag that matches the workspace version (README, "Cutting a release").

## Commits

Use conventional prefixes scoped by crate: `feat(core)`, `feat(router)`, `fix(router)`, `test(core)`, `docs`,
`build`.
