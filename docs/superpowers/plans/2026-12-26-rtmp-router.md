# rtmp-router Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a Rust RTMP fan-out relay that takes one OBS stream on the LAN and copies it, without
transcoding, to SOOP, Twitch, YouTube and a `null` test sink. It ships as a Docker image for tranquility.

**Architecture:**
- A sans-IO `rtmp-core` crate holds the protocol as pure state machines: AMF0, handshake, chunking,
  messages, FLV headers, URL rule, and server and client sessions.
- The `rtmp-router` crate (lib + bin) runs it on tokio:
  - an ingest task feeds a `Hub`
  - the hub holds sequence headers, metadata and the GOP cache, and does timestamp rewrite
  - the hub pushes shared `Bytes` frames into one non-blocking `OutputQueue` per destination
  - each destination task (RTMP/RTMPS client or null sink) drains its queue
  - an axum API exposes status, toggles, reload and metrics

**Tech Stack:** Rust 1.101 (edition 2024), tokio, bytes, rustls (ring) + tokio-rustls + webpki-roots, serde +
toml, axum, clap, tracing + tracing-subscriber, prometheus-client, proptest, subtle (constant-time compare),
thiserror, anyhow (bin only). ffmpeg/ffprobe 9.1 is used in integration tests.

**Spec:** `docs/superpowers/specs/2026-12-26-rtmp-router-design.md`

## Global Constraints

- Workspace with crates `crates/rtmp-core` (no tokio, no sockets, no async) and `crates/rtmp-router`
  (lib + bin `rtmp-router`).
- Edition 2024. Every crate root has `#![forbid(unsafe_code)]`.
- TLS: `rustls` with the `ring` provider only (`default-features = false, features = ["ring", "std", "tls12"]`).
  `cargo tree -i openssl` and `cargo tree -i aws-lc-rs` must both print nothing.
- Release profile keeps `panic = "unwind"`.
- Outbound chunk size is 4096. The ingest sends Window Ack Size, Set Peer Bandwidth and Set Chunk Size (4096)
  before `_result` for `connect`.
- Defaults:

  | Setting | Default |
  |---|---|
  | `grace_ms` | 10000 |
  | `idle_timeout_ms` | 5000 |
  | `seq_header_wait_ms` | 3000 |
  | `queue_max_ms` | 3000 |
  | `queue_max_bytes` | 8388608 |
  | `stall_reconnect_ms` | 10000 |
  | `backoff_initial_ms` | 1000 |
  | `backoff_max_ms` | 30000 |
  | `max_publish_failures` | 5 |
  | `gop_cache_max_bytes` | 16777216 |
  | publish-start timeout | 10s |
  | keyint warning tolerance | 0.5s |
  | default `frame_interval` | 33 ms |

- Stream keys are wrapped in `Secret`, whose `Debug`/`Display` print `[redacted]`. A key never reaches a log
  line, API body or error string.
- Default config path is `/etc/rtmp-router/config.toml`, overridable with `--config`.
- Destination states are exactly `idle`, `connecting`, `publishing`, `reconnecting`, `disabled`, `refused` and
  `failed`. Ingest states are exactly `idle`, `live` and `grace`.
- Never touch real streaming services in automated tests.
- Tests that need ffmpeg call `common::require_ffmpeg()`, which prints `skipping: ffmpeg not on PATH` and
  returns early when ffmpeg is missing.
- Each task ends with these passing: `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings` and
  `cargo test`.

## Review Focus

1. **`key_file` with a trailing newline.** Editors and `echo` add `\n`, and an untrimmed key is rejected
   upstream with a confusing failure. Trim trailing ASCII whitespace. Test: Task 8
   `key_file_trailing_newline_is_trimmed`.
2. **OBS server URL with a trailing slash** (`rtmp://tranquility:1935/live/`) gives app `live/`. That should
   still be accepted as app `live`. Test: Task 6 `connect_app_trailing_slash_normalized`.
3. **An unreachable destination** (DNS failure, refused port) at stream start must not delay or break the
   other destinations or the ingest. Test: Task 13 `unreachable_destination_does_not_affect_others`.
4. **Non-monotonic timestamps.** OBS interleaves audio and video whose DTS can step backwards slightly, and
   `ts_offset` arithmetic can underflow. Queue span and the encoder must never panic or overflow. Tests:
   Task 9 `out_of_order_timestamps_do_not_panic`, Task 3 `encoder_handles_backwards_timestamp`.
5. **Missing or empty ingest key env var.** It must stop startup with a clear error and must never accept any
   key, including the empty string. Test: Task 8 `empty_ingest_key_rejected`.

---

## Phase 1: rtmp-core

### Task 1: Workspace scaffold + AMF0

**Files:**
- Create: `Cargo.toml` (workspace), `LICENSE` (MIT, "Ian Chesal", 2026), `rust-toolchain.toml` (channel `1.101`)
- Create: `crates/rtmp-core/Cargo.toml`, `crates/rtmp-core/src/lib.rs`, `crates/rtmp-core/src/amf0.rs`

**Interfaces:**
- Produces:
  - `pub enum Amf0Value { Number(f64), Boolean(bool), String(String), Object(Vec<(String, Amf0Value)>), Null, Undefined, EcmaArray(Vec<(String, Amf0Value)>), StrictArray(Vec<Amf0Value>) }`
  - `impl Amf0Value { pub fn get(&self, key: &str) -> Option<&Amf0Value>; pub fn as_str(&self) -> Option<&str>; pub fn as_f64(&self) -> Option<f64> }`. `get` works on Object and EcmaArray.
  - `pub fn encode_into(values: &[Amf0Value], out: &mut BytesMut)`
  - `pub fn encode(values: &[Amf0Value]) -> Bytes`
  - `pub fn decode_all(buf: &[u8]) -> Result<Vec<Amf0Value>, Amf0Error>`
  - `#[derive(thiserror::Error)] pub enum Amf0Error { Truncated, UnsupportedMarker(u8), InvalidUtf8 }`

- [ ] **Step 1: Write failing tests** in `amf0.rs` `#[cfg(test)]`:
  - `roundtrip_connect_command`: encode `[String("connect"), Number(1.0), Object([("app", String("live")), ("tcUrl", String("rtmp://h/live"))])]`, decode, and assert equal.
  - `decodes_ecma_array_metadata`: hand-built bytes for marker 0x08 with count 2 (`width`=1920, `framerate`=30), then `decode_all(...)[0].get("framerate").unwrap().as_f64() == Some(30.0)`.
  - `truncated_input_errors`: `decode_all(&[0x00, 0x40])` is `Err(Amf0Error::Truncated)`.
  - `unsupported_marker_errors`: `decode_all(&[0x11])` is `Err(UnsupportedMarker(0x11))`.
  - `long_string_marker_decodes`: marker 0x0C with a 4-byte length.
  - `proptest_roundtrip`: arbitrary nested values to depth 3 survive encode→decode. Use `prop_assume!` to skip NaN.
- [ ] **Step 2:** Run `cargo test -p rtmp-core amf0`. Expected: compile failure / FAIL.
- [ ] **Step 3: Implement** the markers 0x00 number, 0x01 bool, 0x02 string, 0x03 object (ends with `00 00 09`), 0x05 null, 0x06 undefined, 0x08 ECMA array, 0x0A strict array and 0x0C long string. Encoding uses long string when the length is over 65535.
- [ ] **Step 4:** Run `cargo test -p rtmp-core amf0`. Expected: PASS. Also run `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings`.
- [ ] **Step 5:** Commit: `feat(core): workspace scaffold and AMF0 codec`

### Task 2: Handshake

**Files:** Create `crates/rtmp-core/src/handshake.rs`

**Interfaces:**
- Produces:
  - `pub struct ServerHandshake; impl ServerHandshake { pub fn new() -> Self; pub fn feed(&mut self, input: &[u8]) -> Result<HandshakeStep, HandshakeError> }`
  - `pub struct ClientHandshake; impl ClientHandshake { pub fn start() -> (Self, Vec<u8> /* C0+C1 */); pub fn feed(&mut self, input: &[u8]) -> Result<HandshakeStep, HandshakeError> }`
  - `pub struct HandshakeStep { pub send: Vec<u8>, pub done: bool, pub leftover: Vec<u8> }`. `leftover` holds bytes received past the end of the handshake. These are chunk data and must be passed to the chunk decoder.
  - `pub enum HandshakeError { UnsupportedVersion(u8) }`

- [ ] **Step 1: Write failing tests:**
  - `client_server_roundtrip`: pipe client bytes to server and back until both are `done`.
  - `server_s2_echoes_c1_random`: S2[8..1536] equals C1[8..1536].
  - `server_accepts_digest_format_c1`: a C1 whose bytes 4..8 are `0x80 0x00 0x07 0x02` (Flash-style version) gets a valid simple S0/S1/S2 back.
  - `leftover_after_c2_preserved`: server is fed C2 plus 10 extra bytes, and `leftover.len() == 10`.
  - `byte_at_a_time_feed`: the handshake completes when input arrives one byte at a time.
  - `rejects_version_6`: C0 = 6 gives `UnsupportedVersion(6)`.
- [ ] **Step 2:** Run `cargo test -p rtmp-core handshake`. Expected: FAIL.
- [ ] **Step 3: Implement.** Both sides are simple handshakes with 1536-byte packets. S1 and C1 are a 4-byte time, 4 zero bytes and 1528 random bytes (use `rand`). S2 echoes C1 and C2 echoes S1. The client does not check S2's contents, because SOOP's S2 time field differs from C1's (observed 2026-12-26).
- [ ] **Step 4:** Run `cargo test -p rtmp-core handshake`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): simple RTMP handshake`

### Task 3: Chunk stream decoder/encoder

**Files:** Create `crates/rtmp-core/src/chunk.rs`

**Interfaces:**
- Produces:
  - `#[derive(Clone, Debug, PartialEq)] pub struct RawMessage { pub csid: u32, pub timestamp: u32 /* absolute */, pub type_id: u8, pub stream_id: u32, pub payload: Bytes }`
  - `pub struct ChunkDecoder; impl ChunkDecoder { pub fn new() -> Self; pub fn push(&mut self, data: &[u8]); pub fn next_message(&mut self) -> Result<Option<RawMessage>, ChunkError>; pub fn set_chunk_size(&mut self, n: u32); pub fn abort(&mut self, csid: u32); pub fn bytes_received(&self) -> u64 }`
  - `pub struct ChunkEncoder; impl ChunkEncoder { pub fn new() -> Self; pub fn set_chunk_size(&mut self, n: u32); pub fn encode(&mut self, msg: &RawMessage) -> Vec<Bytes> }`
  - `pub enum ChunkError { InvalidChunkSize(u32), Fmt3WithoutPrevious(u32), MessageTooLarge(u32) }`. Cap a message at 16 MiB.
- The decoder does **not** apply Set Chunk Size itself. The session calls `set_chunk_size`.

- [ ] **Step 1: Write failing tests:**
  - `decodes_fmt0_single_chunk`, `decodes_fmt1_fmt2_fmt3_deltas`: the absolute timestamps accumulate correctly.
  - `decodes_extended_timestamp`: a timestamp of 0x01000000 uses the 0xFFFFFF marker plus 4 extra bytes, including on fmt3 continuation chunks.
  - `chunk_size_change_midstream`: a message after `set_chunk_size(4096)` splits correctly.
  - `interleaved_csids`: two messages on csid 4 and csid 6 with interleaved chunks both come out whole.
  - `csid_2_byte_and_3_byte_forms`: csid 64 and csid 320.
  - `encoder_payload_is_zero_copy`: for a 10000-byte payload at chunk size 4096, every non-header segment returned by `encode` satisfies `seg.as_ptr()` lies within `payload.as_ptr()..payload.as_ptr()+len`.
  - `encoder_handles_backwards_timestamp`: encode a message at ts 1000 and then one at ts 990 on the same csid. Decoding both gives ts 1000 and 990, with no panic.
  - `proptest_encode_decode_roundtrip`: random message sequences (csid 3..10, ts, sizes 0..20000, chunk sizes 128..65536) decode equal after encoding.
- [ ] **Step 2:** Run `cargo test -p rtmp-core chunk`. Expected: FAIL.
- [ ] **Step 3: Implement.**
  - Encoder header choice per csid: fmt0 for the first message, or when the stream id changes, or when the timestamp goes backwards. fmt1 when the length or type changed. fmt2 when only the delta changed. fmt3 for continuation chunks.
  - Headers go in a small `BytesMut` segment, and payload segments are `payload.slice(..)`.
  - The default chunk size is 128 on both sides.
- [ ] **Step 4:** Run `cargo test -p rtmp-core chunk`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): chunk stream decoder and zero-copy encoder`

### Task 4: Messages + FLV tag headers

**Files:** Create `crates/rtmp-core/src/message.rs`, `crates/rtmp-core/src/flv.rs`

**Interfaces:**
- Consumes: `RawMessage` (Task 3), `Amf0Value`/`decode_all`/`encode` (Task 1)
- Produces:
  - `pub struct Command { pub name: String, pub transaction_id: f64, pub command_object: Amf0Value, pub args: Vec<Amf0Value> }`
  - `pub enum UserControl { StreamBegin(u32), StreamEof(u32), PingRequest(u32), PingResponse(u32), Other(u16, Bytes) }`
  - `pub enum Message { SetChunkSize(u32), Abort(u32), Ack(u32), WindowAckSize(u32), SetPeerBandwidth(u32, u8), UserControl(UserControl), Command { stream_id: u32, cmd: Command }, Data { stream_id: u32, timestamp: u32, payload: Bytes /* AMF0 body, undecoded */ }, Audio { stream_id: u32, timestamp: u32, payload: Bytes }, Video { stream_id: u32, timestamp: u32, payload: Bytes }, Unknown(RawMessage) }`
  - `impl Message { pub fn decode(raw: RawMessage) -> Result<Message, MessageError>; pub fn into_raw(self) -> RawMessage }`. Csids are fixed: 2 for protocol and user control, 3 for commands, 4 for audio, 5 for data, 6 for video. Type ids: 1 set chunk size, 2 abort, 3 ack, 4 user control, 5 window ack, 6 peer bandwidth, 8 audio, 9 video, 18 data, 20 command. Type 17 (AMF3 command) whose first byte is 0x00 is decoded as AMF0 after that byte.
  - `pub enum VideoCodec { H264, Hevc, Av1, Other(u32) }` and `pub enum AudioCodec { Aac, Other(u8) }`. Both are `Copy + Eq + Hash`. `impl VideoCodec { pub fn name(&self) -> &'static str }` returns `"h264"`, `"hevc"` or `"av1"`. AudioCodec likewise returns `"aac"`.
  - `pub struct VideoTagInfo { pub codec: VideoCodec, pub is_keyframe: bool, pub is_sequence_header: bool, pub is_ex_header: bool }`
  - `pub fn parse_video_tag(p: &[u8]) -> Result<VideoTagInfo, FlvError>`
  - `pub struct AudioTagInfo { pub codec: AudioCodec, pub is_sequence_header: bool }`
  - `pub fn parse_audio_tag(p: &[u8]) -> Result<AudioTagInfo, FlvError>`
  - `pub enum FlvError { Empty, Truncated, Multitrack }`

- [ ] **Step 1: Write failing tests:**
  - `command_roundtrip`: `Message::Command` goes through `into_raw` and `decode` unchanged.
  - `amf3_command_type17_decoded`
  - `user_control_ping`: bytes `00 06 00 00 00 2A` decode to `PingRequest(42)`.
  - `peer_bandwidth_roundtrip`
  - `legacy_avc_keyframe_seq_header`: `[0x17, 0x00, ...]` gives `H264` with is_keyframe and is_sequence_header both true.
  - `legacy_avc_inter_frame`: `[0x27, 0x01, ...]` gives is_keyframe = false.
  - `ex_header_hevc_sequence_start`: byte0 = `0x80 | (1<<4) | 0`, then FourCC `hvc1`, gives `Hevc`, is_ex_header, keyframe and seq header.
  - `ex_header_av1_coded_frames`: packet type 1, FourCC `av01`.
  - `ex_header_coded_frames_x_not_seq`: packet type 3.
  - `ex_header_multitrack_rejected`: packet type 6 gives `Err(FlvError::Multitrack)`.
  - `aac_sequence_header`: `[0xAF, 0x00, ...]`.
  - `aac_raw`: `[0xAF, 0x01, ...]`.
  - `empty_payload_errors`
- [ ] **Step 2:** Run `cargo test -p rtmp-core message flv`. Expected: FAIL.
- [ ] **Step 3: Implement.** For the Enhanced RTMP video byte0: bit 7 is IsExHeader, bits 4–6 are the frame type (1 = key), bits 0–3 are the packet type (0 SequenceStart, 1 CodedFrames, 2 SequenceEnd, 3 CodedFramesX, 4 Metadata, 5 MPEG2TSSequenceStart, 6 Multitrack). Bytes 1–4 are the FourCC.
- [ ] **Step 4:** Run `cargo test -p rtmp-core`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): RTMP messages and FLV/Enhanced RTMP tag parsing`

### Task 5: Destination URL rule

**Files:** Create `crates/rtmp-core/src/url.rs`

**Interfaces:**
- Produces:
  - `pub struct RtmpTarget { pub tls: bool, pub host: String, pub port: u16, pub app: String, pub tc_url: String }`
  - `impl RtmpTarget { pub fn parse(url: &str) -> Result<RtmpTarget, UrlError> }`
  - `pub enum UrlError { BadScheme, MissingHost, BadPort, MissingApp }`

- [ ] **Step 1: Write failing tests.** Use spec values verbatim:
  - `soop_default`: `rtmp://stream.soop.live/app/` gives tls false, port 1935, app `app`, tc_url `rtmp://stream.soop.live/app/`.
  - `youtube_primary`: `rtmps://a.rtmps.youtube.com:443/live2` gives tls true, port 443, app `live2`.
  - `youtube_backup_query_kept_in_app`: `rtmps://b.rtmps.youtube.com:443/live2?backup=1` gives app `live2?backup=1` and tc_url equal to the input.
  - `twitch_regional`: `rtmp://apn20.contribute.live-video.net/app/` gives app `app`.
  - `rtmps_default_port_443`
  - `http_scheme_rejected`
  - `no_path_rejected` (`MissingApp`)
- [ ] **Step 2:** Run `cargo test -p rtmp-core url`. Expected: FAIL.
- [ ] **Step 3: Implement** by hand-parsing the scheme, `host[:port]` and the path plus query. Don't add a URL crate.
- [ ] **Step 4:** Run `cargo test -p rtmp-core url`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): destination URL to tcUrl/app rule`

### Task 6: Server publish session

**Files:** Create `crates/rtmp-core/src/session/mod.rs`, `crates/rtmp-core/src/session/server.rs`

**Interfaces:**
- Consumes: Tasks 1–4
- Produces:
  - `pub struct ServerSession; impl ServerSession { pub fn new(out_chunk_size: u32) -> Self; pub fn feed(&mut self, input: &[u8]) -> Result<Vec<ServerEvent>, SessionError>; pub fn drain_output(&mut self) -> Vec<Bytes>; pub fn accept_publish(&mut self); pub fn reject_publish(&mut self, code: &str, description: &str) }`
  - `pub enum ServerEvent { PublishRequested { app: String, stream_key: String }, Metadata { values: Vec<Amf0Value> /* onMetaData args, "@setDataFrame" and "onMetaData" names stripped */ }, Audio { timestamp: u32, payload: Bytes }, Video { timestamp: u32, payload: Bytes }, Unpublished }`
  - `pub enum SessionError { Handshake(HandshakeError), Chunk(ChunkError), Message(MessageError), Protocol(String) }`
- Behavior, from the spec's RTMP command set:
  - Answer pings.
  - Send an Ack each time `bytes_received` crosses the peer's window.
  - On `connect`: send Window Ack Size (2500000), Set Peer Bandwidth (2500000, dynamic), Set Chunk Size (`out_chunk_size`), then `_result` `NetConnection.Connect.Success`.
  - `releaseStream`/`FCPublish` → `_result`.
  - `createStream` → `_result` with stream id 1.
  - `publish` → `PublishRequested`. App is from `connect` with a trailing `/` stripped. Stream key is `publish` arg 0, up to the first `?`.
  - `accept_publish` sends Stream Begin and `onStatus NetStream.Publish.Start`.
  - `FCUnpublish`/`deleteStream` → `Unpublished`.
  - Unknown commands with a transaction id other than 0 get `_error`. Others are ignored.
  - Audio and video before `accept_publish` are dropped.

- [ ] **Step 1: Write failing tests.** Drive the session with a scripted client built from `ClientHandshake` + `ChunkEncoder` + `Message`:
  - `full_obs_publish_sequence`: connect, releaseStream, FCPublish, createStream, publish("abc", "live"), then `PublishRequested { app: "live", stream_key: "abc" }`. After `accept_publish`, the output contains an onStatus with `code == "NetStream.Publish.Start"`.
  - `connect_app_trailing_slash_normalized`: app `live/` gives `app == "live"`.
  - `stream_key_query_stripped`: publish("abc?foo=1") gives `stream_key == "abc"`.
  - `set_data_frame_metadata`: data `["@setDataFrame", "onMetaData", {framerate: 30}]` gives `Metadata { values: [Object/EcmaArray with framerate] }`.
  - `bare_onmetadata_also_accepted`
  - `ping_answered`: PingRequest(7) gives PingResponse(7) in the output.
  - `ack_sent_after_window`: with the client's Window Ack Size at 1000, feeding 1500 bytes of media makes the output contain `Ack`.
  - `client_set_chunk_size_honored`: the client sets chunk size 8192, then a 20000-byte video message decodes whole.
  - `reject_publish_sends_badname`: output contains `NetStream.Publish.BadName`.
  - `media_before_accept_ignored`
  - `unknown_command_gets_error_and_session_continues`
- [ ] **Step 2:** Run `cargo test -p rtmp-core session::server`. Expected: FAIL.
- [ ] **Step 3: Implement.** Internally the session is a state machine (Handshake → Connected → Publishing). Handshake `leftover` goes to the decoder.
- [ ] **Step 4:** Run `cargo test -p rtmp-core`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): server publish session`

### Task 7: Client publish session

**Files:** Create `crates/rtmp-core/src/session/client.rs`

**Interfaces:**
- Consumes: Tasks 1–6 (the tests use `ServerSession` as the peer)
- Produces:
  - `pub struct ClientConfig { pub app: String, pub tc_url: String, pub stream_name: String, pub fourcc_list: Option<Vec<String>>, pub chunk_size: u32 }`
  - `pub struct ClientSession; impl ClientSession { pub fn new(cfg: ClientConfig) -> Self /* queues C0+C1 */; pub fn feed(&mut self, input: &[u8]) -> Result<Vec<ClientEvent>, SessionError>; pub fn drain_output(&mut self) -> Vec<Bytes>; pub fn is_publishing(&self) -> bool; pub fn send_data(&mut self, timestamp: u32, payload: Bytes); pub fn send_audio(&mut self, timestamp: u32, payload: Bytes); pub fn send_video(&mut self, timestamp: u32, payload: Bytes); pub fn unpublish(&mut self) }`
  - `pub enum ClientEvent { PublishStarted, PublishRejected { code: String, description: String } }`
  - The `send_*` methods append encoder segments to the output queue, so a payload `Bytes` is never copied. They panic in debug builds if called before `PublishStarted`.
- Sequence: handshake → Set Chunk Size(cfg.chunk_size) → `connect{app, tcUrl, type:"nonprivate", flashVer:"FMLE/3.0", fourCcList?}` → on `_result`, `releaseStream`, `FCPublish`, `createStream` → on `_result`, `publish(stream_name, "live")` → on `onStatus` Publish.Start, `PublishStarted`. An `onStatus` with level `error`, or an `_error` for connect or publish, gives `PublishRejected`. `unpublish` sends `FCUnpublish` + `deleteStream`. Pings, peer chunk size, window ack and acks are handled as in Task 6.

- [ ] **Step 1: Write failing tests**, with client and server piped in memory:
  - `publishes_against_server_session`: the server sees `PublishRequested { app, stream_key: stream_name }`. After accept, the client emits `PublishStarted`.
  - `media_arrives_byte_identical`: 50 video payloads of random sizes up to 30000 bytes arrive equal, with equal timestamps.
  - `metadata_arrives`: `send_data` with an encoded `["@setDataFrame","onMetaData",{framerate:30}]` gives server `Metadata`.
  - `rejected_publish_reported`: the server calls `reject_publish("NetStream.Publish.BadName", "bad key")`, giving `PublishRejected { code: "NetStream.Publish.BadName", .. }`.
  - `fourcc_list_sent_when_configured`: the server-side connect command object has `fourCcList` as a StrictArray `["hvc1"]`. Expose this through a test-only accessor on ServerSession, `last_connect_object()`.
  - `fourcc_list_absent_by_default`
  - `server_ping_answered`
- [ ] **Step 2:** Run `cargo test -p rtmp-core session::client`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-core`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(core): client publish session`

## Phase 2: ingest, hub, null sink (OBS → router testable)

### Task 8: Router crate scaffold, config, presets, secrets

**Files:**
- Create: `crates/rtmp-router/Cargo.toml`, `src/lib.rs`, `src/secret.rs`, `src/config.rs`, `src/presets.rs`, `config.example.toml`

**Interfaces:**
- Consumes: `RtmpTarget::parse` (Task 5), `VideoCodec`/`AudioCodec` (Task 4)
- Produces:
  - `pub struct Secret(String); impl Secret { pub fn expose(&self) -> &str }`. `Debug`/`Display` print `[redacted]`. `PartialEq` uses `subtle::ConstantTimeEq`.
  - `pub struct CodecRules { pub video_codecs: Option<Vec<VideoCodec>> /* None = any */, pub audio_codecs: Option<Vec<AudioCodec>>, pub max_video_kbps: Option<u32>, pub max_audio_kbps: Option<u32>, pub keyint_s: Option<f64> }`
  - `pub struct Preset { pub name: &'static str, pub servers: &'static [(&'static str, &'static str)], pub default_server: Option<&'static str>, pub rules: fn() -> CodecRules }`
  - `pub fn preset(name: &str) -> Option<&'static Preset>`
  - `pub fn network_presets() -> &'static [Preset]` returns soop, twitch and youtube.
  - `pub struct OutputLimits { pub queue_max_ms: u32, pub queue_max_bytes: usize, pub stall_reconnect_ms: u64, pub backoff_initial_ms: u64, pub backoff_max_ms: u64, pub max_publish_failures: u32 }`
  - `pub enum DestinationKind { Null { record_path: Option<PathBuf> }, Rtmp { target: RtmpTarget, key: Secret } }`
  - `pub struct Destination { pub name: String, pub preset: String, pub kind: DestinationKind, pub enabled: bool, pub rules: CodecRules, pub limits: OutputLimits }`. Derive `PartialEq` so reload can diff. The comparison covers the resolved key.
  - `pub struct IngestConfig { pub listen: SocketAddr, pub app: String, pub key: Secret, pub grace_ms: u64, pub idle_timeout_ms: u64, pub seq_header_wait_ms: u64 }`
  - `pub struct ApiConfig { pub listen: SocketAddr }`
  - `pub struct Config { pub ingest: IngestConfig, pub api: ApiConfig, pub gop_cache_max_bytes: usize, pub destinations: Vec<Destination> }`
  - `impl Config { pub fn from_toml_str(s: &str, env: &dyn Fn(&str) -> Option<String>) -> Result<Config, ConfigError>; pub fn load(path: &Path) -> Result<Config, ConfigError> }`
  - `ConfigError` messages name the destination and field. They never contain key values.
- Preset data:
  - SOOP, YouTube and the rules come from the spec's Presets table.
  - Twitch servers are copied at implementation time from `https://raw.githubusercontent.com/obsproject/obs-studio/master/plugins/rtmp-services/data/services.json`. Take all 13 Twitch entries. Each key is a slug of the OBS server name: lowercase, `(`/`)`/`,`/`:` removed, other runs of non-alphanumerics replaced by `-`, ends trimmed. For example `Asia Pacific (Seoul)` becomes `asia-pacific-seoul`.
  - Put a comment above the table citing the source and date.
  - Update the spec's example `server = "us-west"` in `config.example.toml` to a real slug.
- Validation (spec "Destination fields"):
  - Names are unique.
  - The preset is known, and `custom` requires `url`.
  - `url` and `server` together is an error. An unknown server key is an error.
  - Twitch without `server` or `url` gives the error `destination "<name>": preset twitch requires server (one of: ...)`.
  - Network presets need exactly one of `key_env`/`key_file`. `null` must have neither, and only `null` may have `record_path`.
  - Key values are trimmed of trailing ASCII whitespace. An empty key after trimming is an error.
  - Per-destination limits override `[defaults]`, which override the built-in values in Global Constraints.
  - Rule fields set on a destination (`video_codecs`, `audio_codecs`, `max_video_kbps`, `max_audio_kbps`,
    `keyint_s`) replace the preset's value for that field. `custom` and `null` start with every rule set to
    `None` (accept anything).
  - Add a test, `rule_override_replaces_preset_field`: a soop destination with `max_video_kbps = 6000`
    gives 6000, while its `video_codecs` is still `[H264]`.

- [ ] **Step 1: Write failing tests** in `config.rs`/`presets.rs`/`secret.rs`:
  - `example_config_parses`: `config.example.toml` loads with a fake env that supplies every key.
  - `secret_debug_redacted`: `format!("{:?}", cfg)` does not contain any test key value.
  - `key_file_trailing_newline_is_trimmed`: a temp file holding `abc\n` gives `expose() == "abc"`.
  - `empty_ingest_key_rejected`: an env value of `""` gives an Err that mentions `ingest.key_env`.
  - `missing_env_var_rejected`
  - `twitch_requires_server`
  - `url_and_server_conflict`
  - `unknown_server_rejected`
  - `null_with_key_rejected`
  - `record_path_on_network_preset_rejected`
  - `duplicate_names_rejected`
  - `limits_precedence`: destination value, then `[defaults]`, then built-in.
  - `youtube_backup_server_resolves`: `server = "backup"` gives app `live2?backup=1`.
  - `soop_rules_match_spec`: h264 only, aac, 8000/192, keyint 2.0.
  - `twitch_rules_match_spec`: h264, 6000/320, keyint 2.0, and 13 servers.
  - `youtube_rules_match_spec`: h264/hevc/av1, 51000/160.
  - `twitch_server_keys_are_slugs`: every key matches `^[a-z0-9]+(-[a-z0-9]+)*$`.
- [ ] **Step 2:** Run `cargo test -p rtmp-router`. Expected: FAIL.
- [ ] **Step 3: Implement.** Serde structs mirror the TOML, then a `resolve` step builds `Config`.
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): config, presets and secret handling`

### Task 9: OutputQueue with drop policy

**Files:** Create `crates/rtmp-router/src/media.rs`, `crates/rtmp-router/src/queue.rs`

**Interfaces:**
- Produces:
  - `#[derive(Clone, Debug)] pub enum FrameKind { Audio, Video, Data }`
  - `#[derive(Clone, Debug)] pub struct MediaFrame { pub kind: FrameKind, pub timestamp: u32, pub is_keyframe: bool, pub is_sequence_header: bool, pub payload: Bytes }`
  - `pub struct QueueLimits { pub max_ms: u32, pub max_bytes: usize }`
  - `pub struct OutputQueue; impl OutputQueue { pub fn new(l: QueueLimits) -> Self; pub fn push(&mut self, f: MediaFrame) -> u32 /* frames dropped by this push */; pub fn pop(&mut self) -> Option<MediaFrame>; pub fn span_ms(&self) -> u32; pub fn bytes(&self) -> usize; pub fn len(&self) -> usize; pub fn clear(&mut self) }`
- Algorithm, from the spec's "Drop algorithm on overflow":
  - Overflow means `span_ms() > max_ms || bytes() > max_bytes`, checked after a push.
  - On overflow, enter skip mode. In skip mode, incoming non-keyframe video is discarded (counted).
  - The next video keyframe purges every queued non-sequence-header video frame, is queued, and ends skip mode.
  - Audio is never discarded on input. Queued audio more than `max_ms` older than the newest audio is purged
    (counted).
  - Data frames and sequence headers are never dropped.
  - `span_ms` uses `saturating_sub` on wrapping u32 timestamps. If newest < oldest, span = 0.

- [ ] **Step 1: Write failing tests:**
  - `under_limits_nothing_dropped`
  - `overflow_skips_to_next_keyframe`: 30 fps video, keyframe every 60 frames, `max_ms` 3000, nothing popped. Once the span passes 3000, inter frames are dropped until a keyframe, and after that keyframe the queue's first video frame is that keyframe.
  - `audio_kept_during_skip`
  - `stale_audio_purged`: audio spanning 5000 ms gives the oldest audio at least newest − 3000.
  - `sequence_headers_never_dropped`
  - `byte_cap_triggers_skip`: `max_bytes` 1000 with 300-byte frames at the same timestamp.
  - `out_of_order_timestamps_do_not_panic`: timestamps 1000, 990, 1010, 0, u32::MAX give no panic, and `span_ms()` stays ≤ max over pushes.
  - `dropped_count_returned`
- [ ] **Step 2:** Run `cargo test -p rtmp-router queue`. Expected: FAIL.
- [ ] **Step 3: Implement** with a `VecDeque<MediaFrame>` and running byte total.
- [ ] **Step 4:** Run `cargo test -p rtmp-router queue`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): per-output queue with skip-to-keyframe drop policy`

### Task 10: Hub

**Files:** Create `crates/rtmp-router/src/hub.rs`, `crates/rtmp-router/src/stream_info.rs`

**Interfaces:**
- Consumes: `MediaFrame`, `OutputQueue`, `QueueLimits` (Task 9), `parse_video_tag`/`parse_audio_tag` (Task 4), `Amf0Value`
- Produces:
  - `pub struct StreamInfo { pub video: Option<VideoCodec>, pub audio: Option<AudioCodec>, pub ex_video: bool, pub framerate: Option<f64>, pub video_kbps: Option<f64>, pub audio_kbps: Option<f64>, pub keyint_s: Option<f64> /* observed */ }`. The kbps values come from `onMetaData.videodatarate`/`audiodatarate`.
  - `pub struct SharedQueue { pub queue: Mutex<OutputQueue> /* std::sync */, pub notify: tokio::sync::Notify, pub accepting: AtomicBool, pub dropped: AtomicU64 }`
  - `pub enum Phase { Idle, Live, Grace }`
  - `#[derive(Clone)] pub struct HubState { pub phase: Phase, pub generation: u64, pub ready: bool, pub info: StreamInfo }`. `ready` is true once the sequence headers are in, or after the wait timeout. `generation` increments when the stream must be restarted.
  - `pub struct Hub; impl Hub { pub fn new(gop_cache_max_bytes: usize) -> (Hub, watch::Receiver<HubState>); pub fn subscribe(&mut self, name: &str, limits: QueueLimits) -> Arc<SharedQueue>; pub fn unsubscribe(&mut self, name: &str); pub fn publish_start(&mut self); pub fn on_metadata(&mut self, values: &[Amf0Value]); pub fn on_audio(&mut self, ts: u32, payload: Bytes); pub fn on_video(&mut self, ts: u32, payload: Bytes) -> Result<(), FlvError>; pub fn mark_ready(&mut self) /* seq-header wait timeout */; pub fn publish_end(&mut self) /* → Grace */; pub fn grace_expired(&mut self) /* → Idle */; pub fn startup_burst(&self) -> Vec<MediaFrame> /* metadata, seq headers, GOP cache, in that order */ }`
  - The hub is owned as `Arc<Mutex<Hub>>` (std mutex, held only for short pushes).
- Behavior:
  - `on_*` applies `ts_offset` (wrapping add), updates `last_ingest_ts`, updates the GOP cache and pushes into every subscribed queue whose `accepting` is true. Each push adds its returned drop count to `dropped`, followed by `notify.notify_one()`.
  - A video keyframe that isn't a sequence header resets the GOP cache. A cache over `gop_cache_max_bytes` is cleared and stays cleared until the next keyframe.
  - Metadata is stored as an encoded `["@setDataFrame","onMetaData",obj]` `Data` frame.
  - The observed keyint is the timestamp gap between the last two keyframes.
  - `publish_start` while in Grace: when the first sequence headers arrive, compare them byte for byte with the stored ones.
    - If they're equal, set `ts_offset = last_ingest_ts + frame_interval - first_new_ts` (wrapping). `frame_interval` comes from metadata framerate, then the observed average video gap, then 33.
    - If they differ, set `ts_offset = 0`, increment `generation` and clear the GOP cache.
  - Multitrack (`FlvError::Multitrack`) is returned to the caller.

- [ ] **Step 1: Write failing tests:**
  - `frames_fan_out_to_all_accepting_queues`: two queues, and the payloads popped from each are the **same allocation** (`as_ptr` equal).
  - `non_accepting_queue_gets_nothing`
  - `ready_after_both_seq_headers`
  - `gop_cache_resets_on_keyframe`
  - `startup_burst_order`: metadata, video seq, audio seq, then the GOP from the latest keyframe.
  - `gop_cache_cap_clears_until_next_keyframe`
  - `grace_resume_same_headers_rewrites_ts`: last ts 5000, framerate 30, new stream starts at ts 0, gives the first new frame at ts 5033 and generation unchanged.
  - `grace_resume_changed_headers_bumps_generation`
  - `ts_offset_wraps_without_panic`: last ts near u32::MAX.
  - `keyint_observed`: keyframes at 0 and 2000 give `keyint_s == Some(2.0)`.
  - `metadata_parsed_into_stream_info`
  - `multitrack_video_errors`
- [ ] **Step 2:** Run `cargo test -p rtmp-router hub`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-router hub`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): hub with GOP cache and timestamp rewrite`

### Task 11: Ingest server, null output, status API, binary — first runnable

**Files:**
- Create: `src/ingest.rs`, `src/output/mod.rs`, `src/output/null.rs`, `src/status.rs`, `src/api.rs`, `src/app.rs`, `src/main.rs`
- Create: `tests/common/mod.rs`, `tests/ingest_null.rs`

**Interfaces:**
- Consumes: `Config` (Task 8), `Hub`/`SharedQueue`/`HubState` (Task 10), `ServerSession` (Task 6)
- Produces:
  - `#[derive(Serialize, Clone, Copy, PartialEq)] #[serde(rename_all = "lowercase")] pub enum DestState { Idle, Connecting, Publishing, Reconnecting, Disabled, Refused, Failed }`
  - `#[derive(Serialize, Clone)] pub struct DestStatus { pub name: String, pub preset: String, pub state: DestState, pub video_kbps: f64, pub audio_kbps: f64, pub fps: f64, pub queue_ms: u32, pub queue_bytes: usize, pub dropped_frames: u64, pub reconnects: u64, pub bytes_sent: u64, pub last_error: Option<String>, pub verdict: Option<VerdictView>, pub preset_verdicts: Option<Vec<(String, VerdictView)>> /* null only */, pub detected: Option<StreamInfoView> }`
  - `VerdictView` is `{ level: "ok"|"warn"|"refused", messages: Vec<String> }`. It stays `None` until Task 14.
  - `#[derive(Serialize)] pub struct StatusReport { pub ingest: IngestStatus { state: "idle"|"live"|"grace", remote: Option<String>, video_kbps: f64, audio_kbps: f64 }, pub destinations: Vec<DestStatus> }`
  - `pub struct StatusBoard` is shared state, held as `Arc<RwLock<...>>`. Its methods are `report() -> StatusReport` and `update(name, FnOnce(&mut DestStatus))`.
  - A `RateMeter` helper computes kbps and fps over a 1s window.
  - `pub struct StartOptions { pub config_path: Option<PathBuf>, pub capture_dir: Option<PathBuf> }`
  - `pub struct RouterHandle { pub ingest_addr: SocketAddr, pub api_addr: SocketAddr }`. It has `async fn shutdown(self)`.
  - `pub async fn start(cfg: Config, opts: StartOptions) -> anyhow::Result<RouterHandle>` is in `app.rs`. It binds the listeners, so port 0 works for tests, and spawns ingest, outputs and API.
  - `output::spawn_null(dest: &Destination, hub, hub_state_rx, status) -> OutputTask`. `OutputTask { pub name: String, cancel: CancellationToken, join: JoinHandle<()> }`.
- Ingest:
  - One accept loop. A connection runs `ServerSession`.
  - On `PublishRequested`, the app must equal `ingest.app` and the key is compared with `Secret` constant-time eq. Otherwise reject.
  - On acceptance, call `hub.publish_start()`. Media goes to `hub.on_*`.
  - When `seq_header_wait_ms` passes after the first media frame, call `mark_ready()`.
  - Multitrack gives the log `multitrack (Enhanced Broadcasting) is not supported; disable it in OBS`, and the session is closed.
  - On session end, call `publish_end()`, and when `grace_ms` expires call `grace_expired()`. Takeover and idle timeout come in Task 15.
  - `--capture-ingest DIR` writes the raw inbound bytes of each session to `DIR/ingest-<unix_ms>.bin`.
- Null output:
  - It waits for `ready`, sets `accepting`, takes the `startup_burst`, then pops on `notify`.
  - It updates status: state Publishing, rates, fps, detected info, dropped frames.
  - `record_path` writes an FLV file: the header `FLV\x01\x05...`, then tags with previous-tag-size fields, using the frame timestamp.
  - On Phase Idle, it clears `accepting` and goes to Idle.
- API: `GET /api/status` returns JSON `StatusReport`. Task 16 adds the rest.
- main:
  - `clap` options: `rtmp-router [--config PATH] [--capture-ingest DIR (hidden)]`, and `rtmp-router healthcheck [--url http://127.0.0.1:8080/api/status]`. The URL must be plain `http://`; it uses a minimal HTTP/1.1 GET over `TcpStream` and exits 0 when the response is 200, 1 otherwise.
  - Logging is JSON when stdout isn't a TTY (`std::io::IsTerminal`) and pretty otherwise. Use `RUST_LOG` with default `info`.
  - Ctrl-C/SIGTERM shuts down gracefully.
- Test harness (`tests/common/mod.rs`):
  - `require_ffmpeg() -> bool`
  - `async fn start_router(toml: &str, env: &[(&str, &str)]) -> RouterHandle`
  - `fn ffmpeg_publish(url: &str, secs: u32, codec: &str /* "libx264" | "libx265" */) -> Child`. It runs `-re -f lavfi -i testsrc2=size=640x360:rate=30 -f lavfi -i sine -c:v <codec> -g 60 -c:a aac -t <secs> -f flv <url>`.
  - `async fn status(api: SocketAddr) -> StatusReport-like serde_json::Value`
  - `async fn wait_for(api, pred, timeout) -> serde_json::Value`

- [ ] **Step 1: Write failing integration tests** in `tests/ingest_null.rs`:
  - `ffmpeg_to_null_destination`: publish for 4s. The null destination reaches `publishing`, `detected.video == "h264"`, `detected.audio == "aac"`, fps is in 25..35, and `dropped_frames == 0`.
  - `wrong_ingest_key_rejected`: ffmpeg exits non-zero, and ingest state stays `idle`.
  - `wrong_app_rejected`
  - `null_record_path_writes_valid_flv`: `ffprobe -v error -show_streams <file>` reports h264 and aac streams.
  - `healthcheck_subcommand`: run the built binary (`env!("CARGO_BIN_EXE_rtmp-router")`) with `healthcheck --url http://<api>/api/status`, and it exits 0.
  - `grace_expires_to_idle`: with `grace_ms = 1000`, the ingest state goes `live` → `grace` → `idle` after ffmpeg ends.
- [ ] **Step 2:** Run `cargo test -p rtmp-router --test ingest_null`. Expected: FAIL.
- [ ] **Step 3: Implement** the files above.
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5: Manual check.** Run `RTMP_ROUTER_INGEST_KEY=test cargo run -- --config config.example.toml` (with the other destinations disabled in a local copy). Point ffmpeg at `rtmp://127.0.0.1:1935/live/test`, then `curl -s localhost:8080/api/status | jq` shows test `publishing`.
- [ ] **Step 6:** Commit: `feat(router): ingest server, null destination and status API`

### Task 12: Recorded captures as core regression tests

**Files:**
- Create: `crates/rtmp-core/testdata/ffmpeg-h264-aac.bin`, `crates/rtmp-core/testdata/ffmpeg-hevc-ertmp.bin`, `crates/rtmp-core/testdata/README.md`
- Create: `crates/rtmp-core/tests/captures.rs`

**Interfaces:**
- Consumes: the `--capture-ingest` flag (Task 11), `ServerSession` (Task 6)

- [ ] **Step 1: Record captures.** Run the router with `--capture-ingest /tmp/claude-cap`, then publish 3s with ffmpeg using libx264 and again with libx265. Copy the files into `testdata/`, keeping each under 2 MB (use 320x180). `README.md` records the exact commands and the ffmpeg version (9.1). An OBS capture is added later from the manual smoke test as `obs-*.bin`, and the tests pick up any `*.bin` file.
- [ ] **Step 2: Write tests:**
  - `replay_h264_capture`: feed the file to `ServerSession` in 1460-byte pieces, accept the publish, and count events. There must be at least 1 Metadata, a video seq header, and at least 80 video frames, with timestamps non-decreasing per kind.
  - `replay_hevc_capture`: `parse_video_tag` on the first video payload gives `Hevc` with `is_ex_header`.
  - `replay_random_split_sizes`: the same event sequence appears regardless of split size (1, 7, 4096).
- [ ] **Step 3:** Run `cargo test -p rtmp-core --test captures`. Expected: PASS. These pin current behavior; if any fail, fix the core.
- [ ] **Step 4:** Commit: `test(core): replay recorded ffmpeg ingest captures`

## Phase 3: real outputs

### Task 13: RTMP/RTMPS output task

**Files:**
- Create: `src/output/rtmp.rs`, `src/backoff.rs`, `src/tls.rs`
- Create: `tests/common/sinks.rs`, `tests/outputs.rs`

**Interfaces:**
- Consumes: `ClientSession` (Task 7), `RtmpTarget` (Task 5), `SharedQueue`/`HubState` (Task 10), `StatusBoard`/`DestState` (Task 11), `Destination`/`OutputLimits` (Task 8)
- Produces:
  - `pub fn spawn_rtmp(dest: &Destination, hub: Arc<Mutex<Hub>>, hub_rx: watch::Receiver<HubState>, status: StatusBoard) -> OutputTask`, the same shape as `spawn_null`
  - `output::spawn(dest, …) -> OutputTask`, dispatching on `DestinationKind`
  - `Backoff::new(initial_ms, max_ms)` with `next() -> Duration` (full jitter: random in 0..=min(max, initial·2^n)) and `reset()`
  - `tls::connector() -> tokio_rustls::TlsConnector`, using the ring provider and webpki-roots
- Behavior:
  - The output connects only when `hub_rx` shows Phase Live or Grace and `ready`.
  - Connect: TCP connect to `host:port` (10s timeout), wrapped in TLS when `tls`. Then `ClientSession` with `fourcc_list = Some(vec![fourcc])` only if `info.ex_video` (`hvc1`/`av01`/`avc1`).
  - Split the socket into reader and writer tasks. The reader always feeds `ClientSession` for the connection's whole life. The writer pops from `SharedQueue` on `notify` and calls `send_*`. It writes `drain_output()` with `write_vectored` (loop until all are written) for plain TCP, or `write_all` for each segment for TLS.
  - On `PublishStarted`:
    - set `accepting = true`
    - push the `startup_burst` into the session first
    - state goes to Publishing
    - reset backoff and the failure count
  - Before publish and while reconnecting, `accepting = false` and the queue is cleared.
  - Stall: if the writer's last completed write is more than `stall_reconnect_ms` ago while the queue isn't empty, tear down and go to Reconnecting.
  - Publish failure: the handshake completed but no `PublishStarted` arrived within 10s, or `PublishRejected`, or a close before start. Each counts. Once the count reaches `max_publish_failures`, go to Failed, with `last_error` set to the rejection code or "closed before publish start". DNS, connect and TLS errors don't count.
  - When the generation changes, unpublish and reconnect. On Phase Idle, unpublish, close and go to Idle.
  - Retries continue in Live and Grace. Errors are logged with `destination = name` and never include the key or the stream URL plus key.
  - On cancel, unpublish cleanly and close.
- Test sinks (`tests/common/sinks.rs`):
  - `start_router(...)` with a null destination and ingest key K acts as a counting **self-as-sink**. The outer router's destination is `preset = "custom", url = "rtmp://127.0.0.1:<sink ingest port>/live"`, with key K.
  - `ffmpeg_listen_sink(port) -> Child` runs `ffmpeg -listen 1 -i rtmp://127.0.0.1:<port>/app/key -c copy -f flv <tmpfile>` (the **independent sink**). Check the file afterwards with `ffprobe -show_packets` for increasing DTS per stream.
  - `StallingSink::start() -> (SocketAddr, handle)` uses `rtmp-core::ServerSession`. It accepts a publish, then stops reading the socket after 64 KiB.
  - `ClosingSink::start()` completes the handshake and connect, then closes on publish, counting attempts.
  - `RejectingSink` sends BadName.

- [ ] **Step 1: Write failing tests** in `tests/outputs.rs`:
  - `fans_out_to_two_self_sinks`: both sinks' null destinations reach publishing, with fps 25..35 and frame counts within 5% of each other.
  - `independent_ffmpeg_sink_receives_valid_stream`: ffprobe shows h264 + aac with non-decreasing DTS.
  - `stalled_sink_does_not_affect_others`: StallingSink plus a self-sink. The self-sink's dropped frames stay at 0 and its fps stays 25..35. The stalled destination's dropped count is > 0, and within `stall_reconnect_ms` (set to 2000) plus 3s its reconnect count is ≥ 1.
  - `unreachable_destination_does_not_affect_others`: a destination at `rtmp://127.0.0.1:1/live` (refused) and one at `rtmp://nonexistent.invalid/live` alongside a self-sink. The self-sink publishes within 3s of ingest start, and the bad ones are `reconnecting`, never `failed`.
  - `closing_sink_fails_after_five`: backoff 50/200 ms. State goes to `failed` after exactly 5 attempts (sink counter == 5), and `last_error` is set.
  - `rejecting_sink_fails_with_badname_code`
  - `disabled_destination_never_connects`: `enabled = false`, and the sink attempt counter is 0.
  - `backoff_full_jitter_bounds` (unit test in `backoff.rs`): 1000 samples of `next()` at n=3 all lie in 0..=8000 ms, and every value stays ≤ max.
  - `keys_never_logged`: capture `tracing` output with a test subscriber writing to a buffer, run `closing_sink_fails_after_five` with key `SUPERSECRETKEY123`, and assert the buffer doesn't contain it.
- [ ] **Step 2:** Run `cargo test -p rtmp-router --test outputs`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS. Also run `cargo tree -i openssl` and `cargo tree -i aws-lc-rs`, and check that both print nothing.
- [ ] **Step 5:** Commit: `feat(router): RTMP/RTMPS outputs with isolation, reconnect and failure handling`

## Phase 4: verdicts, grace, takeover

### Task 14: Codec verdicts

**Files:** Create `src/verdict.rs`. Modify `src/output/rtmp.rs` and `src/output/null.rs` to apply verdicts. Modify `src/status.rs` so verdicts are filled in.

**Interfaces:**
- Consumes: `StreamInfo` (Task 10), `CodecRules`/`network_presets()` (Task 8)
- Produces:
  - `pub enum Verdict { Ok, Warn(Vec<String>), Refused(String) }`
  - `pub fn evaluate(info: &StreamInfo, rules: &CodecRules, dest_name: &str) -> Verdict`
- Exact strings:
  - `codec {codec} not accepted by {dest_name}`
  - `video bitrate {n} kbps over {dest_name} limit {max}`
  - same for audio
  - `keyframe interval {x:.1}s, {dest_name} expects {y:.1}s`
  - Additionally, if any enabled destination uses the twitch preset, each other destination's status messages include `stream capped by twitch at 6000 kbps (no transcoding)` when the stream's video bitrate is over 6000.
- Behavior:
  - An RTMP output re-evaluates on every `ready` or generation change before connecting. Refused gives state Refused and no connection. The verdict is shown in `DestStatus.verdict`.
  - Null outputs fill `preset_verdicts` by evaluating against every network preset, using preset names, for example `[("soop", ok), ("twitch", warn …)]`.

- [ ] **Step 1: Write failing tests:**
  - Unit tests:
    - `h264_ok_for_soop`
    - `hevc_refused_for_soop`: exactly `codec hevc not accepted by soop`.
    - `bitrate_over_warns`: 9000 > 8000.
    - `keyint_within_tolerance_ok`: 2.4 vs 2.0.
    - `keyint_outside_warns`: 3.0.
    - `unknown_info_is_ok`: no metadata, so no warnings.
    - `null_rules_accept_anything`
  - Integration (`tests/outputs.rs`):
    - `hevc_refused_for_soop_destination`: ffmpeg libx265 publishes to a router with a `soop`-ruled destination whose url points at a ClosingSink. The destination goes `refused` and the sink's attempt counter stays 0. This skips if `ffmpeg -encoders` lacks libx265.
    - `null_shows_preset_verdicts`
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.** For tests, a `soop`-ruled destination with a custom URL means `preset = "custom"` with the rule fields set explicitly (`video_codecs = ["h264"]`).
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): codec and bitrate verdicts per destination`

### Task 15: Takeover, idle timeout, grace resume end to end

**Files:** Modify `src/ingest.rs`. Create `tests/ingest_lifecycle.rs`.

**Interfaces:**
- Consumes: `Hub::publish_start/publish_end/grace_expired`, `HubState.generation` (Task 10)
- Behavior:
  - A new connection whose publish passes the key and app check while a session is live cancels the old session's task, so the old socket closes, with log `ingest takeover from {old_remote} by {new_remote}`. The hub then goes `publish_end()` and immediately `publish_start()`, which takes the grace-resume path.
  - Idle timeout: no audio or video message for `idle_timeout_ms` while publishing closes the session and starts grace.
  - Outputs stay connected through grace (Task 13 already keeps retries going).

- [ ] **Step 1: Write failing tests:**
  - `takeover_replaces_stale_publisher`: a raw TCP client completes the publish with the correct key and then goes silent, without closing. ffmpeg then publishes. The self-sink keeps publishing, and the ingest `remote` changes.
  - `idle_timeout_starts_grace`: the same silent client with `idle_timeout_ms = 1000` gives ingest `grace` within 2s.
  - `grace_resume_keeps_upstream_and_timestamps_increase`: an independent ffmpeg sink, `grace_ms = 10000`. Publish 3s, kill ffmpeg, wait 2s, publish 3s more with identical settings. The sink's ffmpeg process received one continuous stream: ffprobe DTS is non-decreasing across the whole file, and the sink's attempt count is 1.
  - `grace_resume_changed_codec_restarts_upstream`: resume with a different resolution (so the seq header changes). The self-sink's reconnect count increases by 1.
  - `grace_zero_ends_upstream_immediately`
- [ ] **Step 2:** Run `cargo test -p rtmp-router --test ingest_lifecycle`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): ingest takeover, idle timeout and seamless grace resume`

## Phase 5: control surface

### Task 16: Status page, toggles, reload

**Files:**
- Create: `crates/rtmp-router/assets/index.html`, `src/reload.rs`
- Modify: `src/api.rs`, `src/app.rs`
- Create: `tests/api.rs`

**Interfaces:**
- Consumes: `Config::load` and `Destination: PartialEq` (Task 8), `output::spawn`/`OutputTask` (Tasks 11, 13), `StatusBoard`
- Produces:
  - `POST /api/destinations/{name}/enable` and `/disable` return 204, or 404 for an unknown name.
  - `POST /api/reload` returns 200 JSON `{ "added": [..], "removed": [..], "changed": [..], "retried": [..], "unchanged": [..], "restart_required": [..] }`, or 400 `{ "error": "<config error>" }` with the running config kept.
  - `GET /` serves `include_str!("../assets/index.html")`.
  - `pub fn diff(old: &[Destination], new: &[Destination]) -> ReloadPlan` is in `reload.rs` and is pure.
- Behavior:
  - Disable cancels the task, which unpublishes cleanly, and sets the state to Disabled. Enable spawns a fresh task, which also clears a Failed state.
  - Runtime toggles are kept in a `HashMap<String, bool>` override.
  - Reload, as in the spec:
    - Compare each destination with its `enabled` field excluded. Unequal means changed, and the task is restarted.
    - Every Failed destination is respawned (listed under `retried`).
    - The runtime override for a destination is dropped only if its file `enabled` changed.
    - Ingest or API differences are listed in `restart_required`, and the rest still applies.
  - Page:
    - one HTML file with inline CSS and JS, no external assets
    - polls `/api/status` every 1000 ms
    - shows an ingest panel and one row per destination: state badge, kbps, fps, queue ms, dropped, reconnects, last error, verdict messages and an enable/disable button
    - the null row shows the preset verdict list
    - a "Reload config" button

- [ ] **Step 1: Write failing tests.**
  - Unit tests for `diff`:
    - `unchanged_untouched`
    - `key_change_is_change`
    - `failed_is_retried_even_if_unchanged`
    - `enabled_only_change_drops_override`
    - `ingest_change_restart_required`
  - Integration tests:
    - `disable_then_enable_reconnects`: the self-sink sees the reconnect.
    - `enable_clears_failed`
    - `reload_adds_destination_without_touching_existing`: the existing self-sink's reconnect count is unchanged.
    - `reload_bad_config_keeps_running`: 400, and status is unchanged.
    - `status_page_served`: `GET /` is 200 and the body contains `<title>rtmp-router</title>`.
    - `unknown_destination_404`
- [ ] **Step 2:** Run the tests. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): status page, runtime toggles and config reload`

## Phase 6: metrics, packaging, CI

### Task 17: Prometheus metrics

**Files:** Create `src/metrics.rs`. Modify `src/api.rs`, `src/status.rs` and the output tasks.

**Interfaces:**
- Produces `GET /metrics` in the OpenMetrics text format, with these metrics:
  - `rtmp_router_ingest_state{state}`: gauge, 1 for the current state
  - `rtmp_router_ingest_bytes_total`
  - `rtmp_router_output_bytes_total{destination}`
  - `rtmp_router_output_dropped_frames_total{destination}`
  - `rtmp_router_output_reconnects_total{destination}`
  - `rtmp_router_output_queue_ms{destination}`
  - `rtmp_router_output_state{destination,state}`: 1 for the current state
- Counters are updated wherever `StatusBoard` updates the matching field. Add one `metrics.record(...)` call next to each existing update.

- [ ] **Step 1: Write a failing test**, `metrics_exposed_during_stream`: after 3s of publishing to a null destination, the body contains `rtmp_router_output_bytes_total{destination="test"}` with a value > 0, and `rtmp_router_ingest_state{state="live"} 1`.
- [ ] **Step 2:** Run it. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4:** Run `cargo test -p rtmp-router`. Expected: PASS.
- [ ] **Step 5:** Commit: `feat(router): Prometheus metrics`

### Task 18: Docker, compose, docs, CI

**Files:** Create `Dockerfile`, `.dockerignore`, `compose.yaml`, `.env.example`, `README.md` and `.github/workflows/ci.yml`. Modify `.gitignore`, which already covers `/target/`, `.env` and `*.flv`.

- [ ] **Step 1: Dockerfile.**
  - Builder: `rust:1.101`, with `rustup target add x86_64-unknown-linux-musl` and `apt-get install -y musl-tools`. Build `cargo build --release --locked --target x86_64-unknown-linux-musl -p rtmp-router`.
  - Final image: `gcr.io/distroless/static:nonroot`, with the binary copied to `/rtmp-router`.
  - `EXPOSE 1935 8080`, `USER nonroot`, `ENTRYPOINT ["/rtmp-router"]`.
- [ ] **Step 2: compose.yaml** (spec "Packaging and CI"):
  - service `rtmp-router`, built from `.`
  - ports `1935:1935` and `8080:8080`
  - volume `./config.toml:/etc/rtmp-router/config.toml:ro`
  - `env_file: .env`, `restart: unless-stopped`
  - `healthcheck: test: ["CMD", "/rtmp-router", "healthcheck"]`, interval 30s
  - a commented-out `./recordings:/recordings` volume for `record_path`
- [ ] **Step 3: `.env.example`** lists `RTMP_ROUTER_INGEST_KEY`, `SOOP_STREAM_KEY`, `TWITCH_STREAM_KEY` and `YOUTUBE_STREAM_KEY`, all with empty values.
- [ ] **Step 4: README.md** covers:
  - what it is
  - quick start (`cp config.example.toml config.toml`, `cp .env.example .env`, `docker compose up -d --build`)
  - **OBS setup**: service Custom, server `rtmp://tranquility:1935/live`, stream key = ingest key, Enhanced Broadcasting **off**, keyframe interval 2s, H.264, and video bitrate ≤ 6000 kbps if Twitch is a destination
  - **Smoke test checklist** (spec "Manual smoke test"): first the null destination only, checking every preset verdict on `http://tranquility:8080/`; then real services one at a time
  - the config reference, pointing at the spec's field table
  - Unverified items from the spec's Open items
- [ ] **Step 5: CI workflow.** It runs on push and pull_request. Jobs:
  - `check`: `ubuntu-latest`, `dtolnay/rust-toolchain@1.101` with rustfmt and clippy, `apt-get install -y ffmpeg`, `cargo fmt --check`, `cargo clippy --all-targets -- -D warnings`, `cargo test --locked`, and the `cargo tree -i openssl` / `cargo tree -i aws-lc-rs` empty checks
  - `docker`: `docker build .` (no push)
  If the Ubuntu ffmpeg lacks libx265 or Enhanced RTMP output, the HEVC tests skip themselves. That's acceptable; they still run locally on ffmpeg 9.1.
- [ ] **Step 6: Verify locally.**
  - Run `docker compose build`. Expected: success.
  - Run `docker images` and check the image is under 25 MB.
  - Run `docker compose up -d` with a test `.env` and null-only config. Expected: `docker compose ps` shows `healthy` within 60s.
  - Run ffmpeg against `rtmp://127.0.0.1:1935/live/<key>`. Expected: `curl localhost:8080/api/status` shows `publishing`.
  - Run `docker compose down`.
- [ ] **Step 7:** Commit: `build: Dockerfile, compose, README and CI`
