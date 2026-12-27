# rtmp-router

A small RTMP fan-out relay. OBS streams once to `rtmp-router`, which copies the stream, without transcoding,
to SOOP, Twitch, YouTube or any other RTMP/RTMPS server at the same time. A `null` destination discards the
stream and reports on it, so you can test without going live.

A slow or failed destination does not affect OBS or the other destinations, failed connections are retried,
and a short OBS restart or network blip does not end the upstream streams.

## Quick start

```sh
cp crates/rtmp-router/config.example.toml config/config.toml
cp .env.example .env
```

In `.env`, set `RTMP_ROUTER_INGEST_KEY` to a long random string (for example the output of
`openssl rand -hex 16`).

Every network destination in `config/config.toml` needs a non-empty key, **even with `enabled = false`**, or the
router stops at startup. For a first run, comment out the `soop`, `twitch` and `youtube` blocks and keep
`test`. Then:

```sh
docker compose up -d --build
docker compose ps        # "healthy" after about 30s
docker compose logs -f
```

The status page is at `http://tranquility:8088/`. The host port is `RTMP_ROUTER_API_PORT` from `.env`
(default 8088, because 8080 is already taken on tranquility). Inside the container the API stays on 8080.

After editing `config/config.toml`, click **Reload config** on the status page or run
`curl -X POST http://tranquility:8088/api/reload`. Only the destinations you changed reconnect. Changes to
`[ingest]` or `[api]` need `docker compose restart`, and changes to `.env` need `docker compose up -d`; both
interrupt every stream.

If your `config.toml` is still in the repo root, where earlier versions read it, move it before you update:
`mv config.toml config/`.

## OBS setup

| Setting | Value |
|---|---|
| Service | Custom |
| Server | `rtmp://tranquility:1935/live` |
| Stream key | the value of `RTMP_ROUTER_INGEST_KEY` |
| Enhanced Broadcasting (multitrack video) | **off** |
| Keyframe interval | 2s |
| Video codec | H.264 |
| Video bitrate | 6000 kbps or less if Twitch is a destination |

Every destination gets the same stream, so Twitch's 6000 kbps limit applies to all of them. SOOP and Twitch
accept only H.264; a destination which does not accept the stream's codec is shown as `refused` and is not
connected.

## Smoke test checklist

Null destination only (`soop`, `twitch` and `youtube` commented out):

- [ ] Start streaming in OBS. The status page shows the ingest `live` and `test` `publishing`.
- [ ] Video is `h264` and audio is `aac`.
- [ ] Bitrates and frame rate match the OBS settings.
- [ ] The keyframe interval is 2s.
- [ ] Every preset verdict is what you expect (`soop`, `twitch` and `youtube` all `ok`).
- [ ] Dropped frames stay at 0.

Then the real services, **one at a time**. For each: uncomment its block, set its key in `.env`, set
`enabled = true` (the example has YouTube off), check the Twitch `server`, and run `docker compose up -d`
(or just reload if only `config.toml` changed).

- [ ] SOOP: the destination reaches `publishing` and the stream shows on SOOP.
- [ ] Twitch: the same, on Twitch.
- [ ] YouTube: the same, in YouTube Studio.
- [ ] All three together.

Destinations can be switched while streaming, from the status page or with
`curl -X POST http://tranquility:8088/api/destinations/NAME/disable` (or `enable`). Toggles are not saved
across restarts.

## Configuration

`config/config.toml` has `[ingest]`, `[api]`, optional `[defaults]`, and one `[[destination]]` per output; start from
[the example](crates/rtmp-router/config.example.toml). Every destination field, with its type and default, is
in the [destination field table](docs/superpowers/specs/2026-12-26-rtmp-router-design.md#destination-fields)
of the design spec, and the built-in servers are under
[Presets](docs/superpowers/specs/2026-12-26-rtmp-router-design.md#presets). Twitch needs a regional `server`,
such as `us-west-oregon`; an unknown name gives an error listing the valid ones.

### Custom destinations

Any other RTMP or RTMPS server works with the `custom` preset. Put its key in `.env` under a name of your choice,
and name that variable in `key_env`:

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

### Stream keys

Stream keys never go in `config.toml`. Each comes from an environment variable (`key_env`) or a file
(`key_file`). A rotated `key_file` is picked up by a reload. In the container the router runs as uid 65532,
which must be able to read `config.toml` and any key file you mount.

To record what OBS sends, set `record_path = "/recordings/test.flv"` on the `null` destination, uncomment the
`./recordings:/recordings` volume in `compose.yaml`, and create `recordings/` writable by uid 65532.

The container healthcheck queries `http://127.0.0.1:8080/api/status`, so leave `[api] listen` on port 8080.

## API

| Method and path | Purpose |
|---|---|
| `GET /` | Status page |
| `GET /api/status` | Ingest and destination status as JSON |
| `POST /api/destinations/{name}/enable`, `.../disable` | Runtime toggle |
| `POST /api/reload` | Reread `config.toml` |
| `GET /metrics` | Prometheus metrics |

## Security notes

To report a vulnerability, see [SECURITY.md](SECURITY.md).

- **The API has no authentication, by design.** Anyone who can reach the port can read status and metrics,
  switch destinations and reload the config.
- A POST whose `Origin` names another host is rejected, so an ordinary web page open in a LAN browser cannot
  change the router. This is **not** protection against DNS rebinding.
- **Do not expose the API beyond the LAN**: no port forward, public reverse proxy or tunnel.
- RTMP ingest is unencrypted, so keep it on the LAN too. The ingest key crosses the network in the clear.
- `.env` holds your stream keys. It is gitignored; keep it that way.

## Unverified

Open items from the design spec, none of them confirmed:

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
2. Merge that to `main` as `chore: bump version to X.Y.Z`.
3. Tag the merged commit: `git switch main && git pull && git tag vX.Y.Z && git push origin vX.Y.Z`.

Published releases are immutable, so fix a bad one by releasing a new version.

## License

[MIT](LICENSE)
