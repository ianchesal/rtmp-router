//! FLV tag header parsing, legacy and Enhanced RTMP.

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum VideoCodec {
    H264,
    Hevc,
    Av1,
    /// The legacy codec id, or the FourCC of an Enhanced RTMP codec.
    Other(u32),
}

impl VideoCodec {
    pub fn name(&self) -> &'static str {
        match self {
            Self::H264 => "h264",
            Self::Hevc => "hevc",
            Self::Av1 => "av1",
            Self::Other(_) => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum AudioCodec {
    Aac,
    /// The legacy FLV sound format.
    Other(u8),
}

impl AudioCodec {
    pub fn name(&self) -> &'static str {
        match self {
            Self::Aac => "aac",
            Self::Other(_) => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct VideoTagInfo {
    pub codec: VideoCodec,
    pub is_keyframe: bool,
    pub is_sequence_header: bool,
    pub is_sequence_end: bool,
    pub is_metadata: bool,
    pub is_ex_header: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AudioTagInfo {
    pub codec: AudioCodec,
    pub is_sequence_header: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FlvError {
    #[error("FLV tag is empty")]
    Empty,
    #[error("FLV tag header is truncated")]
    Truncated,
    #[error("Enhanced RTMP multitrack is not supported")]
    Multitrack,
}

const FRAME_KEY: u8 = 1;
const PACKET_SEQUENCE_START: u8 = 0;
const PACKET_SEQUENCE_END: u8 = 2;
const PACKET_METADATA: u8 = 4;
const PACKET_MULTITRACK: u8 = 6;
const LEGACY_AVC: u8 = 7;
const SOUND_AAC: u8 = 10;
/// AVC and AAC packet type of a sequence header.
const SEQUENCE_HEADER: u8 = 0;
/// Legacy AVC packet type of an end of sequence.
const LEGACY_SEQUENCE_END: u8 = 2;

/// Reads the header of an FLV video tag body.
pub fn parse_video_tag(p: &[u8]) -> Result<VideoTagInfo, FlvError> {
    let &first = p.first().ok_or(FlvError::Empty)?;
    let is_ex_header = first & 0x80 != 0;
    let (codec, is_keyframe, is_sequence_header, is_sequence_end, is_metadata) = if is_ex_header {
        let packet_type = first & 0x0f;
        // A multitrack header has no single FourCC at this position.
        if packet_type == PACKET_MULTITRACK {
            return Err(FlvError::Multitrack);
        }
        let fourcc = p.get(1..5).ok_or(FlvError::Truncated)?;
        let codec = match fourcc {
            b"avc1" => VideoCodec::H264,
            b"hvc1" => VideoCodec::Hevc,
            b"av01" => VideoCodec::Av1,
            _ => VideoCodec::Other(fourcc.iter().fold(0, |n, &b| n << 8 | u32::from(b))),
        };
        (
            codec,
            (first >> 4) & 0x07 == FRAME_KEY,
            packet_type == PACKET_SEQUENCE_START,
            packet_type == PACKET_SEQUENCE_END,
            packet_type == PACKET_METADATA,
        )
    } else {
        let is_keyframe = first >> 4 == FRAME_KEY;
        match first & 0x0f {
            LEGACY_AVC => {
                let &packet_type = p.get(1).ok_or(FlvError::Truncated)?;
                (
                    VideoCodec::H264,
                    is_keyframe,
                    packet_type == SEQUENCE_HEADER,
                    packet_type == LEGACY_SEQUENCE_END,
                    false,
                )
            }
            id => (
                VideoCodec::Other(id.into()),
                is_keyframe,
                false,
                false,
                false,
            ),
        }
    };
    Ok(VideoTagInfo {
        codec,
        is_keyframe,
        is_sequence_header,
        is_sequence_end,
        is_metadata,
        is_ex_header,
    })
}

/// Reads the header of an FLV audio tag body.
pub fn parse_audio_tag(p: &[u8]) -> Result<AudioTagInfo, FlvError> {
    let &first = p.first().ok_or(FlvError::Empty)?;
    let (codec, is_sequence_header) = match first >> 4 {
        SOUND_AAC => {
            let &packet_type = p.get(1).ok_or(FlvError::Truncated)?;
            (AudioCodec::Aac, packet_type == SEQUENCE_HEADER)
        }
        format => (AudioCodec::Other(format), false),
    };
    Ok(AudioTagInfo {
        codec,
        is_sequence_header,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn video(codec: VideoCodec, key: bool, seq: bool, ex: bool) -> VideoTagInfo {
        VideoTagInfo {
            codec,
            is_keyframe: key,
            is_sequence_header: seq,
            is_sequence_end: false,
            is_metadata: false,
            is_ex_header: ex,
        }
    }

    fn ex(frame_type: u8, packet_type: u8, fourcc: &[u8; 4]) -> Vec<u8> {
        let mut p = vec![0x80 | (frame_type << 4) | packet_type];
        p.extend_from_slice(fourcc);
        p
    }

    #[test]
    fn legacy_avc_keyframe_seq_header() {
        assert_eq!(
            parse_video_tag(&[0x17, 0x00, 0, 0, 0]),
            Ok(video(VideoCodec::H264, true, true, false))
        );
    }

    #[test]
    fn legacy_avc_inter_frame() {
        assert_eq!(
            parse_video_tag(&[0x27, 0x01, 0, 0, 0]),
            Ok(video(VideoCodec::H264, false, false, false))
        );
    }

    #[test]
    fn legacy_other_codec() {
        assert_eq!(
            parse_video_tag(&[0x12]),
            Ok(video(VideoCodec::Other(2), true, false, false))
        );
    }

    #[test]
    fn ex_header_hevc_sequence_start() {
        assert_eq!(
            parse_video_tag(&ex(1, 0, b"hvc1")),
            Ok(video(VideoCodec::Hevc, true, true, true))
        );
    }

    #[test]
    fn ex_header_av1_coded_frames() {
        assert_eq!(
            parse_video_tag(&ex(2, 1, b"av01")),
            Ok(video(VideoCodec::Av1, false, false, true))
        );
    }

    #[test]
    fn legacy_avc_sequence_end() {
        let info = parse_video_tag(&[0x17, 0x02, 0, 0, 0]).unwrap();
        assert_eq!(info.codec, VideoCodec::H264);
        assert!(info.is_sequence_end);
        assert!(!info.is_sequence_header);
        assert!(!info.is_metadata);
    }

    #[test]
    fn ex_header_sequence_end_and_metadata() {
        let end = parse_video_tag(&ex(1, 2, b"hvc1")).unwrap();
        assert_eq!(end.codec, VideoCodec::Hevc);
        assert!(end.is_sequence_end);
        assert!(!end.is_metadata);

        let meta = parse_video_tag(&ex(1, 4, b"hvc1")).unwrap();
        assert_eq!(meta.codec, VideoCodec::Hevc);
        assert!(meta.is_metadata);
        assert!(!meta.is_sequence_end);
    }

    #[test]
    fn ex_header_coded_frames_x_not_seq() {
        assert_eq!(
            parse_video_tag(&ex(1, 3, b"avc1")),
            Ok(video(VideoCodec::H264, true, false, true))
        );
    }

    #[test]
    fn ex_header_unknown_fourcc() {
        assert_eq!(
            parse_video_tag(&ex(1, 1, b"vp09")),
            Ok(video(VideoCodec::Other(0x7670_3039), true, false, true))
        );
    }

    #[test]
    fn ex_header_multitrack_rejected() {
        assert_eq!(
            parse_video_tag(&ex(1, 6, b"hvc1")),
            Err(FlvError::Multitrack)
        );
    }

    #[test]
    fn aac_sequence_header() {
        assert_eq!(
            parse_audio_tag(&[0xaf, 0x00, 0x12, 0x10]),
            Ok(AudioTagInfo {
                codec: AudioCodec::Aac,
                is_sequence_header: true
            })
        );
    }

    #[test]
    fn aac_raw() {
        assert_eq!(
            parse_audio_tag(&[0xaf, 0x01, 0x21]),
            Ok(AudioTagInfo {
                codec: AudioCodec::Aac,
                is_sequence_header: false
            })
        );
    }

    #[test]
    fn other_audio_codec() {
        assert_eq!(
            parse_audio_tag(&[0x2f]),
            Ok(AudioTagInfo {
                codec: AudioCodec::Other(2),
                is_sequence_header: false
            })
        );
    }

    #[test]
    fn empty_payload_errors() {
        assert_eq!(parse_video_tag(&[]), Err(FlvError::Empty));
        assert_eq!(parse_audio_tag(&[]), Err(FlvError::Empty));
    }

    #[test]
    fn short_headers_are_truncated() {
        assert_eq!(parse_video_tag(&[0x17]), Err(FlvError::Truncated));
        assert_eq!(
            parse_video_tag(&[0x90, b'h', b'v', b'c']),
            Err(FlvError::Truncated)
        );
        assert_eq!(parse_audio_tag(&[0xaf]), Err(FlvError::Truncated));
    }

    #[test]
    fn codec_names() {
        assert_eq!(VideoCodec::H264.name(), "h264");
        assert_eq!(VideoCodec::Hevc.name(), "hevc");
        assert_eq!(VideoCodec::Av1.name(), "av1");
        assert_eq!(AudioCodec::Aac.name(), "aac");
    }
}
