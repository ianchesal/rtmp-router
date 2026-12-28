# rtmp-router design

**Date:** 2026-12-26
**Status:** approved design, revised after spec review; not yet implemented

## Purpose

A small, efficient RTMP fan-out relay. OBS on a LAN machine streams once to `rtmp-router`, running in Docker
on `tranquility`. The router copies that stream, without transcoding, to several upstream services at the
same time. SOOP (sooplive.co.kr), Twitch and YouTube are supported out of the box. A built-in `null`
destination lets you test the OBS-to-router side without streaming to a live service.

## Goals

- Copy the stream with no transcoding. Each frame is held in memory once and shared by every output. Data is
  copied per output only where it can't be avoided: chunk headers, and TLS encryption for RTMPS.
- A slow or failed destination never affects OBS or the other destinations.
- Destinations recover on their own after failures, and the whole service rides out a short OBS restart or
  network blip.
- Live status for each destination, and enable/disable while streaming.
- A single static binary in a small Docker image.

## Non-goals (v1)

- Transcoding, rescaling or bitrate adaptation for individual destinations.
- Enhanced RTMP multitrack (OBS "Enhanced Broadcasting"). OBS must send a single track.
- Enhanced RTMP audio (Opus/FLAC/AC-3 via FourCC). Audio is legacy AAC only. Enhanced RTMP video is
  supported.
- More than one ingest route at a time. The internals are keyed by route, so adding this later is cheap.
- SRT, WHIP, HLS or any protocol other than RTMP/RTMPS.
- RTMPS ingest. Ingest stays on a LAN or a private network.
- API authentication. The API is only for a LAN or a private network.
- Persisting runtime toggles across restarts.

## Deployment shape

This is the local deployment. The router can also run on an AWS server for the length of a show, reachable only over a
private network: see `2026-12-27-aws-deployment-design.md`.

```
 OBS (LAN machine)                tranquility (Docker)                      upstreams
 ──────────────────               ──────────────────────────                ─────────
 rtmp://tranquility:1935/live  →  rtmp-router  ──RTMP──→  stream.soop.live
   stream key = ingest key        :1935 ingest ──RTMP──→  Twitch regional ingest
                                  :8080 API    ──RTMPS─→  a.rtmps.youtube.com
                                               ──null──→  (discarded, stats only)
```

- Docker bridge networking, with 1935/tcp (ingest) and 8080/tcp (API, status page, metrics) published to the LAN.
  The API's host port is `${RTMP_ROUTER_API_PORT:-8088}`, as 8080 is already taken on tranquility.
- `config.toml` is mounted read-only, by mounting its folder. Destination stream keys come from a gitignored `.env` file (or Docker secrets).
- The binary reads `--config <path>`, defaulting to `/etc/rtmp-router/config.toml`.

## Language and stack

**Rust.** Reasons:
- Fan-out shares `bytes::Bytes` buffers, so each frame is stored once and every output sends a refcounted
  handle to it.
- No GC pauses, which keeps latency steady.
- Small memory footprint and a static musl binary.

Go would also be fast enough, since a few outputs at 8 Mbps is I/O-bound. Rust was chosen for predictability
and control over buffering.

- Runtime: `tokio`
- TLS (outbound RTMPS): `rustls` with the **`ring`** crypto provider (the musl build stays simple, with no
  cmake), plus `webpki-roots`. No OpenSSL.
- Config: `serde` + `toml`
- HTTP API: `axum`
- Logging: `tracing` + `tracing-subscriber`. Output is JSON when stdout is not a TTY and readable text when it is.
- Metrics: `prometheus-client` (or equivalent)
- The release profile keeps `panic = "unwind"`, so panics in output tasks can be caught.

The RTMP protocol is our own minimal implementation, not an existing crate. Copying the stream needs only a
small part of RTMP, and owning it keeps buffering and backpressure under our control.

## Crate layout

A Cargo workspace:

```
crates/
  rtmp-core/     # sans-IO: no tokio, no sockets
    handshake    # simple handshake (C0/C1/C2 ↔ S0/S1/S2); the server side also accepts a digest-format C1
    chunk        # chunk stream reader/writer: fmt 0-3, chunk size changes, extended timestamps, ack windows
    amf0         # encode/decode enough AMF0 for the command set below
    message      # RTMP message types (protocol control, user control, command, data, audio, video)
    flv          # FLV tag header parsing: legacy codec ids + Enhanced RTMP video (ExVideoTagHeader, FourCC)
    url          # destination URL + key → tcUrl / app / stream name
    session      # server-side publish session + client-side publish session state machines
  rtmp-router/   # the binary
    config       # TOML schema, preset merge, secret resolution, validation
    presets      # built-in soop / twitch / youtube / null
    ingest       # TCP listener, ingest key auth, takeover, drives rtmp-core server session
    hub          # per-route fan-out: sequence headers, metadata, GOP cache, timestamp rewrite
    output       # per-destination task: RTMP client output, or the null sink
    api          # axum: status page, status JSON, toggles, reload, /metrics
```

Each `rtmp-core` state machine takes input bytes and returns output bytes plus events. This is what lets us
test it against recorded captures without sockets.

## RTMP command set

**Ingest (server side) handles:**
- Handshake: simple S0/S1/S2. It also accepts a C1 in digest format; the reply is still a simple handshake.
- Protocol control: Set Chunk Size, Abort, Acknowledgement, Window Ack Size, Set Peer Bandwidth.
- User control: Ping Request → Ping Response. The ingest sends Stream Begin after publish.
- Commands:
  - `connect` → `_result` (`NetConnection.Connect.Success`). Before replying, the ingest sends Window Ack
    Size, Set Peer Bandwidth and Set Chunk Size (4096).
  - `releaseStream` and `FCPublish` → `_result` (or ignored)
  - `createStream` → `_result` with stream id
  - `publish(key, "live")` → key check, then `onStatus NetStream.Publish.Start`
  - `FCUnpublish` and `deleteStream` → end of publish
  - Unknown commands get an `_error` response or are ignored. Neither closes the connection.
- Data: `@setDataFrame("onMetaData", obj)` (what OBS sends) and a bare `onMetaData`. Both are stored as
  metadata.

**Output (client side) sends:**
- Handshake, then Set Chunk Size (4096 or larger).
- `connect` with `app` and `tcUrl` (and `fourCcList` only if the stream uses Enhanced RTMP video).
- `releaseStream`, `FCPublish`, `createStream`, `publish(streamName, "live")`.
- `@setDataFrame("onMetaData", …)`, then media.
- On a clean stop: `FCUnpublish` and `deleteStream`, then close.

**Every output keeps reading its upstream socket for its whole life.** It answers Ping Requests, honors Set
Chunk Size, Window Ack Size and Set Peer Bandwidth, sends Acknowledgements, and handles `onStatus`/`_error`.
This includes idle periods during the grace window.

Outbound writes are vectored, so chunk headers are interleaved with slices of the shared `Bytes` payload and
the payload is never copied (`write_vectored`). Plain RTMP writes the payload straight to the socket. RTMPS
encrypts it, so ciphertext is produced separately for each output.

## Destination URL rule (`rtmp-core::url`)

Given a destination `url` and a `key`:
- Scheme `rtmp` defaults to port 1935, and `rtmps` to port 443.
- `app` is the URL path with leading and trailing `/` removed, **plus the query string if there is one**.
  For example, `rtmps://b.rtmps.youtube.com:443/live2?backup=1` gives app `live2?backup=1`.
- The stream name is the key.
- `tcUrl` is the URL as configured, without the key (scheme, host, explicit port if given, path and query).
- **`{key}` in the query string** is for servers which take the key as a URL parameter, such as MediaMTX. For
  example, `rtmp://host/obs?user=obs&pass={key}`. The percent-encoded key replaces it in `app` and `tcUrl`, and the
  stream name is empty. `{key}` anywhere else in the URL is a config error. The key is filled in only when
  connecting, so the config never holds it in the URL, and it is redacted from anything the server says.
- Unit tests cover every preset URL, including the YouTube backup.

## Data flow

1. **Ingest** accepts a TCP connection and completes the handshake and the command sequence above.
   - The `publish` key is compared to the configured ingest key in constant time. On a mismatch the ingest
     sends `NetStream.Publish.BadName` and closes the connection.
   - **Takeover:** a new publisher with the correct key replaces an existing session. The old connection is
     closed, and the hub treats the switch like an OBS reconnect within the grace period.
   - **Idle timeout:** if no media arrives for 5s (`ingest.idle_timeout_ms`), the session is closed and the
     grace period starts. Together with takeover, this means a half-open TCP connection can never block OBS
     from reconnecting.
   - **Limits:** a peer can use only so much before it has shown the key. These are constants, not settings.

     | Limit | Value |
     |---|---|
     | Payload buffered for unfinished messages, per connection | 32 MiB |
     | Message size until a publish is accepted | 64 KiB (16 MiB after) |
     | Time without an accepted publish, from connecting or from the end of the last publish | 10s |
     | Time to write the replies to one read | 5s |
     | Concurrent ingest connections | 16 |

     Going past one closes the connection. At the connection limit, new ones are closed as soon as they are
     accepted, with a warning. Data messages are ignored, without decoding their AMF0, unless publishing.
   - **Unmatchable settings** are config errors: an ingest key containing `?` (the session cuts a publisher's key
     there), an `app` starting or ending with `/`, and `idle_timeout_ms = 0`.
2. Each audio, video or data message becomes a `MediaFrame { kind, timestamp, is_keyframe, is_sequence_header,
   payload: Bytes }`. The payload is the FLV tag body exactly as received; the router never touches the media
   bytes.
3. The **hub** for the route keeps:
   - the latest audio and video sequence headers
   - the latest metadata
   - a **GOP cache**: every frame since the last video keyframe. It is capped at 16 MiB
     (`gop_cache_max_bytes`). If the cap is exceeded, the cache is cleared and starts again at the next
     keyframe, and an output connecting in the meantime waits for that keyframe: it is sent the headers and
     audio, but no inter frames.
   - `last_ingest_ts`: the most recent timestamp ingested, across audio and video
   - `ts_offset`: the offset used for rewriting after a reconnect (see Grace period)
   - the last-ingest timestamp, used to measure output lag

   The hub broadcasts each frame to every enabled output. Sending never blocks. Two things are not forwarded:
   - **Sequence-end tags** (legacy AVC and Enhanced RTMP). OBS sends one when it stops, and passing it on would end
     the upstream's sequence while the stream may still resume in the grace period. The router ends the publish
     itself.
   - Metadata which, once re-encoded with `@setDataFrame`, no longer fits an RTMP message. It is dropped with a
     warning.

### Output lifecycle

- Outputs are not connected at startup. An output connects once the ingest is publishing **and** both audio
  and video sequence headers have arrived. If only one arrives within 3s (`ingest.seq_header_wait_ms`), it
  connects anyway, for audio-only or video-only streams. The hub needs the sequence headers before `connect`
  because they drive the codec verdict and decide whether to send `fourCcList`.
- On (re)connect, the output sends metadata, then sequence headers, then the GOP cache, then live frames.
- An output that is not currently publishing (connecting, reconnecting, disabled or failed) **discards
  frames**. It doesn't buffer them, and starts again from the GOP cache when it next connects.
- Reconnect attempts continue while the ingest is live **and during the grace window**. They stop when the
  grace window expires.

### Queue and drop policy (per output)

Each output has a queue between the hub and its socket writer. These are the definitions:

- **Queue span** = timestamp of the newest queued audio or video frame minus that of the oldest. This is what the
  status shows.
- **Video span** = the same, counting video frames only. Overflow is measured on this one: the audio kept in skip
  mode can itself span `queue_max_ms`, so counting it would restart skipping right after every keyframe.
- **Queue bytes** = total payload bytes queued.
- **Write stall** = wall-clock time since the writer last finished a socket write while frames were queued.

| Setting | Default | Behavior |
|---|---|---|
| `queue_max_ms` | 3000 | Overflow threshold on the queued video span. Also the most audio kept, see below |
| `queue_max_bytes` | 8 MiB | Overflow threshold on queue bytes, so a timestamp jump can't leave the queue unbounded |
| `stall_reconnect_ms` | 10000 | If the write stall goes past this, close the connection and reconnect, starting from the GOP cache |
| `backoff_initial_ms` / `backoff_max_ms` | 1000 / 30000 | Exponential backoff with full jitter |
| `max_publish_failures` | 5 | See Error handling |

**Drop algorithm on overflow:**
1. The output enters **skip-to-keyframe** mode. Incoming video frames are discarded until the next video
   keyframe arrives. An output also starts in this mode if there is no keyframe in what it is sent on connecting.
2. When that keyframe arrives, every queued *video* frame older than it is purged, and the keyframe is queued.
3. Audio keeps flowing during skip mode. Queued audio older than `queue_max_ms` behind the newest audio is
   purged, because stale audio is useless.
4. Sequence headers and metadata are never dropped. They are small, so they don't defeat the caps.
5. Every discarded frame is counted in `dropped_frames`.

### Ingest drop grace period

- `ingest.grace_ms` defaults to 10000. If the ingest session ends (disconnect, idle timeout or takeover),
  outputs stay connected and idle for `grace_ms`, still answering pings.
- If OBS republishes within the window:
  - **Timestamp rewrite (hub-level):** `ts_offset = last_ingest_ts + frame_interval - first_new_ts`.
    `frame_interval` comes from `onMetaData.framerate`, falls back to the observed average gap between video
    frames, and defaults to 33 ms. Every frame sent to every output after that gets `ts + ts_offset`.
  - If the new sequence headers match the old ones byte for byte, they are resent and streaming carries on.
  - If they differ, each output **disconnects and reconnects** (a full new RTMP session, not a republish on the
    same connection) so the upstream starts a new stream. Timestamps reset to the new ingest's own values.
- When the window expires, each output sends `FCUnpublish`/`deleteStream` and disconnects.
- `grace_ms = 0` ends the upstream streams as soon as the ingest session ends.

## Codecs

- Legacy FLV codec ids are parsed (AVC = 7, AAC = 10), along with Enhanced RTMP video (`IsExHeader` bit,
  FourCC `avc1`/`hvc1`/`av01`).
- At publish start, and again whenever sequence headers change, the hub works out the stream's video and audio
  codecs. Each destination then gets one of two outcomes:
  - **refused** if the codec is not in its `video_codecs`/`audio_codecs` list. Its status says, for example,
    "codec hevc not accepted by soop", and it is not connected.
  - **warning** (it still connects) if `onMetaData` shows a bitrate above `max_video_kbps`/`max_audio_kbps`,
    or the observed keyframe interval differs from `keyint_s` by more than 0.5s.

## Presets

Built in and compiled into the binary. Any field can be overridden per destination. The values come from
OBS's `plugins/rtmp-services/data/services.json` (read 2026-12-26).

| Preset | Servers (`server` key → URL) | Default `server` | Video codecs | Max video / audio kbps | keyint |
|---|---|---|---|---|---|
| `soop` | `default` → `rtmp://stream.soop.live/app/` | `default` | h264 | 8000 / 192 | 2s |
| `twitch` | 13 regional keys (for example `us-west-oregon`, `asia-pacific-seoul`) → `rtmp://<region>.contribute.live-video.net/app/` | none (config error if unset) | h264 | 6000 / 320 | 2s |
| `youtube` | `primary` → `rtmps://a.rtmps.youtube.com:443/live2`; `backup` → `rtmps://b.rtmps.youtube.com:443/live2?backup=1`; legacy `primary-rtmp` → `rtmp://a.rtmp.youtube.com/live2`; `backup-rtmp` → `rtmp://b.rtmp.youtube.com/live2?backup=1` | `primary` | h264, hevc, av1 | 51000 / 160 | 2s |
| `null` | none (in-process sink, no network) | — | any | none | none |

Audio codec for every network preset: aac.

- The Twitch host list is copied from OBS's services.json. Each `server` key is a slug of the OBS server name, for
  example `us-west-oregon`. Twitch's global `live.twitch.tv` alias and Twitch RTMPS are **unverified**, so they
  aren't presets.
  You can still point `url` at either.
- If Twitch is a destination, every destination is effectively capped by Twitch's 6000 kbps, because there is
  no transcoding. The status page notes this.

### The `null` destination (testing the OBS-to-router side)

`preset = "null"` is an in-process output with no network connection and no key. It consumes frames from the
hub through the **same queue and drop machinery** as a real output, so it exercises everything except the
upstream socket. It then throws the frames away. Its status entry shows:
- connection state (it goes `publishing` as soon as sequence headers arrive)
- received bitrate (video and audio, averaged over 10s) and frame rate (over 1s)
- detected video and audio codecs
- measured keyframe interval
- dropped frames
- the codec and bitrate verdict **against every network preset**, for example "soop: ok, twitch: over 6000
  kbps". You can check that OBS settings suit every service without going live anywhere.

Optional `record_path = "/tmp/rtmp-router-test.flv"` also writes the stream to an FLV file, so you can inspect
it with `ffprobe` or play it back. Without `record_path`, nothing is written. The sample config enables a
`null` destination by default.

## Configuration

```toml
[ingest]
listen = "0.0.0.0:1935"
app = "live"
key_env = "RTMP_ROUTER_INGEST_KEY"
grace_ms = 10000
idle_timeout_ms = 5000
seq_header_wait_ms = 3000

[api]
listen = "0.0.0.0:8080"

[defaults]               # optional output defaults; any destination can override
queue_max_ms = 3000
queue_max_bytes = 8388608
stall_reconnect_ms = 10000

[[destination]]
name = "test"
preset = "null"
# record_path = "/tmp/rtmp-router-test.flv"

[[destination]]
name = "soop"
preset = "soop"
key_env = "SOOP_STREAM_KEY"

[[destination]]
name = "twitch"
preset = "twitch"
server = "us-west-oregon"
key_file = "/run/secrets/twitch_key"

[[destination]]
name = "youtube"
preset = "youtube"
key_env = "YOUTUBE_STREAM_KEY"
enabled = false
```

### Destination fields

| Field | Type | Default | Notes |
|---|---|---|---|
| `name` | string | required | Unique. Used in the API and metrics. |
| `preset` | `soop` \| `twitch` \| `youtube` \| `null` \| `custom` | required | `custom` requires `url` |
| `server` | string | preset default | Picks one of the preset's named servers. Unknown key = config error. |
| `url` | string | from preset/server | Overrides the server URL completely. Not allowed with `server`. `{key}` in its query string is replaced by the key. |
| `key_env` / `key_file` | string | — | Exactly one is required for network presets; neither is allowed for `null` |
| `enabled` | bool | `true` | Starting state |
| `video_codecs` / `audio_codecs` | list of strings | preset | `h264`, `hevc`, `av1` / `aac` |
| `max_video_kbps` / `max_audio_kbps` | int | preset | Warning thresholds only |
| `keyint_s` | float | preset | Warning threshold only |
| `queue_max_ms`, `queue_max_bytes`, `stall_reconnect_ms`, `backoff_initial_ms`, `backoff_max_ms`, `max_publish_failures` | int | `[defaults]`, then built-in | See Queue and drop policy |
| `record_path` | string | none | `null` preset only |

- Stream keys are never written in the TOML. Keys live in a `Secret` wrapper whose `Debug`/`Display` print
  `[redacted]`. They never appear in logs, API responses, the status page or error messages, including
  upstream URLs echoed in errors.
- Config is validated at startup and on reload: unique names, known presets and servers, `url`/`server`
  conflicts, resolvable keys and valid URLs. A startup error stops the process with a clear message. A reload
  error is rejected and the running config is kept.

## Control API (port 8080, no auth)

Every POST with an `Origin` header that doesn't match its `Host` gets a 403. Without authentication, any web page
open on the LAN could otherwise use the API. Clients which send no `Origin`, such as curl, are not affected.

| Method / path | Purpose |
|---|---|
| `GET /` | Status page: one static HTML file built into the binary (`include_str!`). No frontend build step. It polls `/api/status` every second. It is always dark. It highlights dropped frames, reconnects and a queue of 1s or more, and dims itself while the router cannot be reached. On narrow screens each destination is a block instead of a table row. |
| `GET /api/status` | JSON: ingest state (idle / live / grace), plus per destination: state (`idle`, `connecting`, `publishing`, `reconnecting`, `disabled`, `refused`, `failed`), bitrate (averaged over 10s, so that keyframes don't make it swing) and frame rate (over 1s), queue span and bytes, dropped frames, reconnect count, last error and codec verdict |
| `POST /api/destinations/{name}/enable` / `disable` | Runtime-only toggle. Disabling cleanly unpublishes the output. Enabling a `failed` destination clears its failure count and retries. |
| `POST /api/reload` | Reread `config.toml` and diff it against the running config per destination. See below. |
| `GET /metrics` | Prometheus metrics: `rtmp_router_ingest_*`, `rtmp_router_output_{bytes_total,dropped_frames_total,reconnects_total,queue_ms,state}{destination=…}` |

**Reload:**
- A destination counts as changed if any field changed **or its resolved key changed**, so a rotated
  `key_file` or edited env value counts. Env values only change if the process environment changes, so in
  practice key rotation means using `key_file`.
- Changed destinations reconnect. Added destinations start, and removed ones stop. Unchanged ones keep
  streaming.
- **Every destination in `failed` is retried**, even if it is unchanged.
- Runtime toggles stay in place for destinations whose `enabled` field didn't change in the file. If the file
  changed `enabled`, the file wins.
- Changes to `[ingest]` or `[api]` are rejected with "restart required". The rest of the reload still applies.

`rtmp-router healthcheck` is a subcommand that queries `/api/status` on localhost and exits 0 or 1. It exists
for the compose `healthcheck`, because distroless has no shell or curl.

## Error handling

- An upstream connect, publish or write error moves that output to `reconnecting` with backoff. Nothing else
  is affected.
- **Publish failures:** an attempt counts as a publish failure if the TCP connection and handshake succeed but
  no `NetStream.Publish.Start` arrives. That covers an explicit rejection such as `BadName`, a close before
  `Publish.Start`, and a 10s timeout. A publish which the server rejects or drops within 10s of its start counts
  too, as some servers accept a bad key and only then end the stream. After `max_publish_failures` (5) failures
  in a row, the output goes to `failed` and stops retrying, because looping on a bad key can trigger rate limits.
  The count and the backoff reset only after a publish has stayed up for 10s. A `failed` output retries after an
  enable toggle or any reload. Network-level failures (DNS, connect refused, TLS) never count toward `failed`;
  they keep backing off.
- An ingest protocol error closes the ingest connection, which starts the grace period.
- **Output task supervision:** each output runs in a task of its own under a supervisor. If the task panics, the
  supervisor has the hub skip the output, empties its queue, sets its last error to "output task panicked", shows it
  as `reconnecting` and starts it again with the destination's backoff. That backoff starts over if the task had
  run for 10s. A panic doesn't count as a publish failure.

## Testing

- **Unit tests (`rtmp-core`):**
  - Recorded byte captures from OBS and ffmpeg publishing, checked into `testdata/`. Captures are recorded with
    a debug flag (`--capture-ingest <dir>`, hidden from normal help) that writes the raw inbound TCP bytes of
    each ingest session to a file.
  - Handshake, including a digest-format C1 on the server side.
  - Chunk-size changes mid-stream, fmt 0–3 header compression, and extended timestamps (≥ 0xFFFFFF).
  - AMF0 round trips, and parsing of the full command set listed above.
  - Legacy and Enhanced RTMP FLV video headers.
  - URL rule tests for every preset server.
  - Property tests for chunk reader/writer round trips.
- **Integration tests (`rtmp-router`):** `ffmpeg` publishes a generated test pattern
  (`-f lavfi testsrc2` + `sine`, libx264 + aac) to the router.
  - Sinks:
    - **independent sinks**: `ffmpeg -listen 1 -i rtmp://127.0.0.1:<port>/app/key`, output checked with
      `ffprobe` for stream continuity and increasing timestamps. Using a different implementation from ours
      catches spec misreadings that client and server would otherwise share.
    - **self-as-sink**: the router's own ingest, which counts bytes and frames exactly
    - the **`null` destination**
  - Cases:
    - every sink receives the full, ordered stream
    - a stalled sink (stops reading) doesn't affect the others, and is dropped and reconnected after
      `stall_reconnect_ms`
    - the drop algorithm: skip to the next keyframe, with audio kept
    - reconnect backoff
    - publish-failure counting: a sink that closes before `Publish.Start` ends up `failed` after 5 attempts
    - takeover and idle timeout
    - the grace period: kill ffmpeg, restart it within the window, and check with ffprobe that timestamps
      keep increasing
    - a codec mismatch is refused: HEVC publish with `libx265` to a `soop` destination pointed at a local
      sink. This needs ffmpeg ≥ 6.1 for Enhanced RTMP output (unverified) and is skipped if the version or
      libx265 is missing.
    - reload semantics
    - key redaction, by grepping captured logs for test keys
  - Tests that need `ffmpeg` are skipped with a clear message if it is not on PATH. CI installs it.
- **Manual smoke test:** a documented checklist:
  1. OBS → router with only the `null` destination. Check codecs, bitrate, keyint and every preset verdict on
     the status page.
  2. Stream to SOOP, Twitch and YouTube with real keys.

  Nothing automated ever touches real services.

## Packaging and CI

- Multi-stage `Dockerfile`: a `rust` builder compiles `x86_64-unknown-linux-musl`, and the final image is
  `gcr.io/distroless/static:nonroot`.
- `compose.yaml` for tranquility:
  - publishes 1935, and the API's 8080 on host port `${RTMP_ROUTER_API_PORT:-8088}`
  - mounts `./config:/etc/rtmp-router:ro`. It mounts the folder because a mounted file goes stale when an editor
    saves by replacing it, and then a reload would not see the edit
  - sets `env_file: .env` and `restart: unless-stopped`
  - runs `healthcheck` with `["CMD", "/rtmp-router", "healthcheck"]`
  - if `record_path` is used, mounts a writable volume for it
- `.gitignore` covers `target/`, `.env` and `*.flv`. `.env.example` is committed.
- Public GitHub repo `ianchesal/rtmp-router` with an MIT license.
- GitHub Actions (`ci.yml`) runs three jobs on pull requests and on `main`: `lint` (`cargo fmt --check`, `cargo clippy
  --all-targets -- -D warnings` and the dependency-tree check), `test` (`cargo test` with ffmpeg installed) and
  `docker` (builds the image).
- Rulesets on `main` require a pull request with one approval and those three checks passing on an up-to-date
  branch. Admins can bypass them. Force-pushes and deletion are blocked.
- Pushing a `v*` tag (`release.yml`) publishes the image to `ghcr.io/ianchesal/rtmp-router` and creates a GitHub
  Release. The tag must match the workspace version in `Cargo.toml`.
- Dependabot proposes Cargo, GitHub Actions and Docker updates weekly.

## Build order

The implementation plan builds in phases, so a working relay exists before the extras:
1. `rtmp-core`: handshake, chunking, AMF0, FLV headers, URL rule
2. Ingest + hub + `null` destination + `/api/status`. At this point OBS → router can be tested.
3. RTMP/RTMPS output, queue and drop policy, reconnect, publish-failure handling
4. Presets, codec verdicts, grace period, takeover and idle timeout
5. Status page, toggles, reload
6. `/metrics`, Docker/compose, CI

## Resolved during review

- **SOOP handshake:** probed `stream.soop.live:1935` on 2026-12-26 with a plain simple handshake (C1 version
  field zero). SOOP replied with S0 = 3 and a valid S1/S2 (S2 echoed C1's random bytes), accepted C2, and held
  the connection open waiting for `connect`. **No digest handshake is needed for SOOP.** No stream key was sent.

## Open items

- Confirm Twitch's global ingest alias and Twitch RTMPS support. Until then, use the regional hosts.
- Confirm SOOP's exact Enhanced Broadcasting failure. The help-center article returned 404 on 2026-12-26.
- Confirm the minimum ffmpeg version for Enhanced RTMP (HEVC) publishing, which the codec-refusal test needs.
