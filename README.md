# rtmp-router

A small RTMP fan-out relay. OBS streams once to `rtmp-router`, which copies the stream, without transcoding,
to any number of destinations at the same time: SOOP, Twitch, YouTube, any other RTMP/RTMPS server, or several
accounts on the same service. A `null` destination discards the stream and reports on it, so you can test without
going live.

A slow or failed destination does not affect OBS or the other destinations, failed connections are retried,
and a short OBS restart or network blip does not end the upstream streams.

## Quick start

You need an x86-64 machine with Docker Compose on the same network as OBS. In this README, `ROUTER` stands for
its host name or IP address.

1. In an empty folder, download the example config and secrets files:

   ```sh
   mkdir config
   base=https://raw.githubusercontent.com/ianchesal/rtmp-router/v1.0.0
   curl -fsSL "$base/crates/rtmp-router/config.example.toml" -o config/config.toml
   curl -fsSL "$base/.env.example" -o .env
   ```

   Next to them, create `compose.yaml`:

   ```yaml
   services:
     rtmp-router:
       image: ghcr.io/ianchesal/rtmp-router:1.0
       ports:
         - "1935:1935"
         - "${RTMP_ROUTER_API_PORT:-8088}:8080"
       volumes:
         - ./config:/etc/rtmp-router:ro
       env_file: .env
       restart: unless-stopped
       healthcheck:
         test: ["CMD", "/rtmp-router", "healthcheck"]
         interval: 30s
   ```

   To build the image yourself instead, see [Building from source](#building-from-source).

2. In `.env`, set `RTMP_ROUTER_INGEST_KEY` to a long random string, for example the output of
   `openssl rand -hex 16`.

3. In `config/config.toml`, keep the `test` destination and comment out `soop`, `twitch` and `youtube` for now.
   The router does not start if a listed destination has no key, **even with `enabled = false`**.

4. Start it:

   ```sh
   docker compose up -d
   docker compose ps        # "healthy" after about 30s
   docker compose logs -f
   ```

5. [Set up OBS](#obs-setup), start streaming, and open the status page at `http://ROUTER:8088/`. The ingest should
   be `live` and `test` should be `publishing`.

6. [Add your real destinations](#destinations), one at a time.

To use another port for the status page, set `RTMP_ROUTER_API_PORT` in `.env`.

### Building from source

Clone the repo, which has its own `compose.yaml`, and replace step 1 with:

```sh
cp crates/rtmp-router/config.example.toml config/config.toml
cp .env.example .env
```

Git ignores both files. In step 4, start it with `docker compose up -d --build`.

### Image tags

| Tag | What you get |
|---|---|
| `1.0.0` | exactly that release |
| `1.0` | the newest 1.0.x release |
| `latest` | the newest release |

All [releases](https://github.com/ianchesal/rtmp-router/releases) are for x86-64 (linux/amd64) only.

### Running on AWS

To keep the outbound streams off your home connection, [`deploy/aws`](deploy/aws/README.md) puts the router on an AWS
server for the length of a show. OBS reaches it over a private Tailscale network.

## OBS setup

| Setting | Value |
|---|---|
| Service | Custom |
| Server | `rtmp://ROUTER:1935/live` |
| Stream key | the value of `RTMP_ROUTER_INGEST_KEY` |
| Enhanced Broadcasting (multitrack video) | **off** |
| Video codec | H.264 |
| Rate control | CBR |
| Keyframe interval | 2s |
| Video bitrate | within the lowest limit of your destinations, see below |

Every destination gets the same stream, so the strictest one sets the limit:

| Preset | Video codecs | Video kbps | Audio kbps |
|---|---|---|---|
| `soop` | H.264 | 8000 | 192 |
| `twitch` | H.264 | 6000 | 320 |
| `youtube` | H.264, HEVC, AV1 | 51000 | 160 |

A stream over a bitrate limit gets a warning but is still sent. A destination that does not accept the stream's
codec is shown as `refused` and is not connected.

Each destination is a separate upload. Three destinations at 7500 kbps need about 23 Mbps, plus headroom.

## Destinations

Each `[[destination]]` block in `config/config.toml` is one output. Names must be unique and can contain spaces.

```toml
[[destination]]
name = "SOOP"
preset = "soop"
key_env = "SOOP_STREAM_KEY"
enabled = false
```

With `enabled = false`, the destination waits until you click **Enable** on the status page. Without it, **you go
live there whenever OBS starts streaming**.

Twitch also needs a regional `server`, such as `us-west-oregon`; an unknown name gives an error listing the valid
ones. YouTube uses its primary server unless you set another.

All fields, with their types and defaults, are in the
[destination field table](docs/superpowers/specs/2026-12-26-rtmp-router-design.md#destination-fields) of the
design spec, and all servers are under
[Presets](docs/superpowers/specs/2026-12-26-rtmp-router-design.md#presets). There is also a complete
[example config](crates/rtmp-router/config.example.toml).

### Stream keys

Keys never go in `config.toml`. Each destination names one of these instead:

| Field | Where the key is | To add or change a key |
|---|---|---|
| `key_env` | a variable in `.env` | `docker compose up -d`, which **interrupts every stream** |
| `key_file` | a file of its own | reload the config; other destinations keep streaming |

For `key_file`, save the key, and nothing else, in a file in `config/`. The container sees that folder as
`/etc/rtmp-router/` and runs as uid 65532, which must be able to read the files in it.

### Several accounts on one service

Add one block per account, each with its own name and key. There is no limit on how many can stream at once. For
two SOOP accounts, save each key in a file, such as `config/soop-main.key` and `config/soop-second.key`, then:

```toml
[[destination]]
name = "SOOP main"
preset = "soop"
key_file = "/etc/rtmp-router/soop-main.key"
enabled = false

[[destination]]
name = "SOOP second"
preset = "soop"
key_file = "/etc/rtmp-router/soop-second.key"
enabled = false
```

Click **Reload config**, then **Enable** on each account. You can add accounts this way while you are live on others.
This works the same for every preset. Check that the service's rules allow the same stream on several accounts.

### Custom servers

Any other RTMP or RTMPS server works with the `custom` preset:

```toml
[[destination]]
name = "My server"
preset = "custom"
url = "rtmp://live.example.com/app"  # without the stream key
key_env = "MY_SERVER_STREAM_KEY"
```

If the server takes the key or password as a URL parameter, as MediaMTX does, put `{key}` where it belongs. It is
percent-encoded for you, and no separate stream key is sent:

```toml
url = "rtmp://live.example.com/obs?user=obs&pass={key}"
```

`custom` has no codec or bitrate limits of its own. Set `video_codecs`, `max_video_kbps` or `keyint_s` to get
the same checks as the built-in presets.

### Testing without going live

A `null` destination goes through the same queue as a real one and then discards the stream. It also shows whether
your OBS settings suit SOOP, Twitch and YouTube.

To record what OBS sends, set `record_path = "/recordings/test.flv"` on it, add
`- ./recordings:/recordings` under `volumes` in `compose.yaml`, and create `recordings/` writable by uid 65532.

## Applying changes

| You changed | Do this | Interrupts |
|---|---|---|
| a destination or `[defaults]` in `config.toml`, or a `key_file` | click **Reload config** | only the destinations that changed |
| `[ingest]` or `[api]` in `config.toml` | `docker compose restart` | every stream |
| `.env` or `compose.yaml` | `docker compose up -d` | every stream |
| the router itself, to update it | `docker compose pull && docker compose up -d` | every stream |
| the same, when building from source | `git pull && docker compose up -d --build` | every stream |

Enable and Disable are not saved: after a restart, each destination goes back to its `enabled` setting.

Leave `[api] listen` on port 8080, because the container's health check uses it.

## Status page

The page refreshes every second.

| State | Meaning |
|---|---|
| `idle` | enabled, and waiting for OBS |
| `connecting` | connecting for the first time |
| `publishing` | the server accepted the stream |
| `reconnecting` | the connection failed or was lost, and is being retried |
| `refused` | the destination does not accept the stream's codec |
| `failed` | given up after repeated failures; click **Retry** |
| `disabled` | switched off |

These are highlighted when they need attention:

- **Dropped** counts frames the router skipped because that destination could not keep up. It starts again from 0
  when you enable the destination. Frames lost between OBS and the router are not included; OBS shows those itself.
- **Queue** is how far behind the destination is. At 3 seconds, the router starts dropping frames to catch up.
- **Reconnects** counts attempts to connect again.

If OBS stops, destinations stay connected for 10 seconds (`grace_ms`), so a quick restart does not end your streams.

## Troubleshooting

| Problem | Likely cause |
|---|---|
| The router does not start | `docker compose logs` names the setting. Often a key is missing, or a `url` has no path after the host |
| `NetStream.Publish.Unauthorized` or `NetStream.Publish.BadName` | wrong stream key, user name or password |
| `connect failed` | wrong host or port, or the server is down |
| `closed before publish start` | the server did not accept the path or the key |
| `connection lost` a few seconds after `publishing` | the server ended the stream. Check the path in `url`, then the server's log |
| Dropped frames on one destination | that service, or the route to it, is slow |
| Dropped frames on every destination | not enough upload speed; lower the bitrate or disable a destination |
| OBS cannot connect | the stream key in OBS differs from `RTMP_ROUTER_INGEST_KEY`, or the server is not `rtmp://ROUTER:1935/live` |

## API

| Method and path | Purpose |
|---|---|
| `GET /` | Status page |
| `GET /api/status` | Ingest and destination status as JSON |
| `POST /api/destinations/{name}/enable`, `.../disable` | Switch a destination on or off until the next restart |
| `POST /api/reload` | Reread `config.toml` and return what changed, by destination name |
| `GET /metrics` | Prometheus metrics |

Percent-encode names in a URL. For a destination called `SOOP second`:

```sh
curl -X POST http://ROUTER:8088/api/destinations/SOOP%20second/enable
```

## Security notes

To report a vulnerability, see [SECURITY.md](SECURITY.md).

- **The API has no authentication, by design.** Anyone who can reach the port can read status and metrics,
  switch destinations and reload the config.
- A POST whose `Origin` names another host is rejected, so an ordinary web page open in a LAN browser cannot
  change the router. This is **not** protection against DNS rebinding.
- **Do not expose the API beyond your LAN or a private network** such as Tailscale: no port forward, public reverse
  proxy or public tunnel.
- RTMP ingest is unencrypted, so the same goes for it. The ingest key crosses a LAN in the clear; a private network such
  as Tailscale encrypts it.
- `.env` and the files in `config/` hold your stream keys. Git ignores both; keep it that way.
- An `rtmp://` destination gets its key unencrypted over the internet. Use `rtmps://` where the service has it.

## Unverified

Not confirmed yet:

- Streaming to Twitch and YouTube. Only SOOP and a custom server have been used for real.
- Twitch's global ingest alias and Twitch RTMPS support. Use the regional hosts. You can still point `url` at
  either.
- How SOOP fails with Enhanced Broadcasting.
- The minimum ffmpeg version for publishing HEVC over Enhanced RTMP (only the test suite depends on this).

## Development

The toolchain is pinned in `rust-toolchain.toml`. Some tests need `ffmpeg` and `ffprobe` and skip themselves
without them.

```sh
cargo fmt --check && cargo clippy --all-targets -- -D warnings && cargo test
```

`main` takes changes through pull requests, which need an approval and passing `lint`, `test` and `docker` checks.
Repository admins can bypass this. Dependabot proposes dependency updates weekly.

## Cutting a release

Releases are tag-driven. Pushing a `v*` tag runs `.github/workflows/release.yml`, which checks that the tag
matches the version in `Cargo.toml`, pushes a Docker image (linux/amd64) to `ghcr.io/ianchesal/rtmp-router`
tagged `X.Y.Z`, `X.Y` and `latest`, and creates a GitHub Release with generated notes.

1. Set `version` under `[workspace.package]` in `Cargo.toml`, then run `cargo check` to update `Cargo.lock`.
   Update the version in the README quick start: the download URL, the image tag and the tag table.
2. Merge that to `main` as `chore: bump version to X.Y.Z`.
3. Tag the merged commit: `git switch main && git pull && git tag vX.Y.Z && git push origin vX.Y.Z`.

4. Update the image in `deploy/aws/compose.yaml`, tag and digest. Dependabot also proposes this. The digest is the first
   one that `docker buildx imagetools inspect ghcr.io/ianchesal/rtmp-router:X.Y.Z` prints.

Published releases are immutable, so fix a bad one by releasing a new version.

## License

[MIT](LICENSE)
