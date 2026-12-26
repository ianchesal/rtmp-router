//! Replays recorded ingest connections (`testdata/*.bin`) through `ServerSession`.

use std::fs;
use std::path::PathBuf;

use rtmp_core::VideoCodec;
use rtmp_core::flv::{parse_audio_tag, parse_video_tag};
use rtmp_core::session::{ServerEvent, ServerSession};

const H264: &str = "ffmpeg-h264-aac.bin";
const HEVC: &str = "ffmpeg-hevc-ertmp.bin";

/// Every capture, by file name. A new `*.bin` is picked up without a code change.
fn captures() -> Vec<(String, Vec<u8>)> {
    let dir = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("testdata");
    let mut captures: Vec<_> = fs::read_dir(dir)
        .expect("testdata exists")
        .map(|entry| entry.expect("testdata is readable").path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "bin"))
        .map(|path| {
            let name = path.file_name().unwrap().to_string_lossy().into_owned();
            (name, fs::read(&path).expect("capture is readable"))
        })
        .collect();
    captures.sort();
    for required in [H264, HEVC] {
        assert!(
            captures.iter().any(|(name, _)| name == required),
            "{required} is missing"
        );
    }
    captures
}

/// Feeds the capture in `split`-byte pieces, accepting the publish.
fn replay(bytes: &[u8], split: usize) -> Vec<ServerEvent> {
    let mut session = ServerSession::new(4096);
    let mut events = Vec::new();
    for piece in bytes.chunks(split) {
        let mut batch = session.feed(piece).expect("capture replays cleanly");
        loop {
            let mut requested = false;
            for event in batch {
                if matches!(event, ServerEvent::PublishRequested { .. }) {
                    session.accept_publish();
                    requested = true;
                }
                events.push(event);
            }
            if !requested {
                break;
            }
            // What was read along with the request is still buffered.
            batch = session.feed(&[]).expect("capture replays cleanly");
        }
        session.drain_output();
    }
    events
}

fn video_codec(events: &[ServerEvent]) -> Option<VideoCodec> {
    events.iter().find_map(|event| match event {
        ServerEvent::Video { payload, .. } => Some(parse_video_tag(payload).unwrap().codec),
        _ => None,
    })
}

/// Checks what any publish must hold, whatever its codec.
fn assert_complete_publish(name: &str, events: &[ServerEvent]) {
    let (mut metadata, mut video_headers, mut video_frames) = (0, 0, 0);
    let (mut audio_headers, mut audio_frames) = (0, 0);
    let (mut last_video, mut last_audio) = (0, 0);
    for event in events {
        match event {
            ServerEvent::Metadata { .. } => metadata += 1,
            ServerEvent::Video { timestamp, payload } => {
                assert!(*timestamp >= last_video, "{name}: video went backwards");
                last_video = *timestamp;
                if parse_video_tag(payload).unwrap().is_sequence_header {
                    video_headers += 1;
                } else {
                    video_frames += 1;
                }
            }
            ServerEvent::Audio { timestamp, payload } => {
                assert!(*timestamp >= last_audio, "{name}: audio went backwards");
                last_audio = *timestamp;
                if parse_audio_tag(payload).unwrap().is_sequence_header {
                    audio_headers += 1;
                } else {
                    audio_frames += 1;
                }
            }
            ServerEvent::PublishRequested { .. } | ServerEvent::Unpublished => {}
        }
    }
    assert!(metadata >= 1, "{name}: no metadata");
    assert!(video_headers >= 1, "{name}: no video sequence header");
    assert!(video_frames >= 80, "{name}: {video_frames} video frames");
    assert!(audio_headers >= 1, "{name}: no audio sequence header");
    assert!(audio_frames > 0, "{name}: no audio frames");
}

#[test]
fn replay_h264_capture() {
    for (name, bytes) in captures() {
        let events = replay(&bytes, 1460);
        if name == H264 {
            assert_eq!(video_codec(&events), Some(VideoCodec::H264));
        }
        if video_codec(&events) == Some(VideoCodec::H264) {
            assert_complete_publish(&name, &events);
        }
    }
}

#[test]
fn replay_hevc_capture() {
    for (name, bytes) in captures() {
        let events = replay(&bytes, 1460);
        if name == HEVC {
            assert_eq!(video_codec(&events), Some(VideoCodec::Hevc));
        }
        if video_codec(&events) != Some(VideoCodec::Hevc) {
            continue;
        }
        let first = events.iter().find_map(|event| match event {
            ServerEvent::Video { payload, .. } => Some(parse_video_tag(payload).unwrap()),
            _ => None,
        });
        assert!(first.unwrap().is_ex_header, "{name}: not Enhanced RTMP");
        assert_complete_publish(&name, &events);
    }
}

#[test]
fn replay_random_split_sizes() {
    for (name, bytes) in captures() {
        let expected = replay(&bytes, 1460);
        for split in [1, 7, 4096] {
            let events = replay(&bytes, split);
            // Not `assert_eq!`: its failure message would print the whole capture.
            assert_eq!(events.len(), expected.len(), "{name}: split {split}");
            assert!(events == expected, "{name}: split {split} changed events");
        }
    }
}
