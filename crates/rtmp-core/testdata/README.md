# Ingest captures

Each `*.bin` file is the bytes one publisher sent to the router, handshake
included. `tests/captures.rs` replays every one of them.

A capture holds the stream key, so record only with a throwaway key.

## Recording

ffmpeg 9.1 (Lavf 63.16.100). `capture.toml`:

```toml
[ingest]
listen = "127.0.0.1:19350"
key_env = "INGEST"

[api]
listen = "127.0.0.1:18080"

[[destination]]
name = "test"
preset = "null"
```

Run the router, then publish once per codec:

```sh
INGEST=test-ingest-key cargo run -p rtmp-router -- --config capture.toml --capture-ingest captures

ffmpeg -nostdin -loglevel error -re -f lavfi -i testsrc2=size=320x180:rate=30 \
  -f lavfi -i sine -c:v libx264 -g 60 -c:a aac -t 3 -f flv \
  rtmp://127.0.0.1:19350/live/test-ingest-key

ffmpeg -nostdin -loglevel error -re -f lavfi -i testsrc2=size=320x180:rate=30 \
  -f lavfi -i sine -c:v libx265 -g 60 -c:a aac -t 3 -f flv \
  rtmp://127.0.0.1:19350/live/test-ingest-key
```

Each publish writes `captures/ingest-<unix_ms>.bin`:

| File | Codec |
|---|---|
| `ffmpeg-h264-aac.bin` | libx264 (legacy FLV tags), AAC |
| `ffmpeg-hevc-ertmp.bin` | libx265 (Enhanced RTMP), AAC |

An OBS capture from the manual smoke test goes here as `obs-*.bin`.
