//! Typed RTMP messages on top of [`RawMessage`].

use bytes::{Buf, BufMut, Bytes, BytesMut};

use crate::amf0::{self, Amf0Error, Amf0Value};
use crate::chunk::RawMessage;

const SET_CHUNK_SIZE: u8 = 1;
const ABORT: u8 = 2;
const ACK: u8 = 3;
const USER_CONTROL: u8 = 4;
const WINDOW_ACK_SIZE: u8 = 5;
const SET_PEER_BANDWIDTH: u8 = 6;
const AUDIO: u8 = 8;
const VIDEO: u8 = 9;
const COMMAND_AMF3: u8 = 17;
const DATA: u8 = 18;
const COMMAND: u8 = 20;

const CONTROL_CSID: u32 = 2;
const COMMAND_CSID: u32 = 3;
const AUDIO_CSID: u32 = 4;
const DATA_CSID: u32 = 5;
const VIDEO_CSID: u32 = 6;

const STREAM_BEGIN: u16 = 0;
const STREAM_EOF: u16 = 1;
const PING_REQUEST: u16 = 6;
const PING_RESPONSE: u16 = 7;

#[derive(Debug, Clone, PartialEq)]
pub struct Command {
    pub name: String,
    pub transaction_id: f64,
    pub command_object: Amf0Value,
    pub args: Vec<Amf0Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum UserControl {
    StreamBegin(u32),
    StreamEof(u32),
    PingRequest(u32),
    PingResponse(u32),
    /// Any other event type, with its undecoded data.
    Other(u16, Bytes),
}

#[derive(Debug, Clone, PartialEq)]
pub enum Message {
    SetChunkSize(u32),
    Abort(u32),
    Ack(u32),
    WindowAckSize(u32),
    /// Window size and limit type.
    SetPeerBandwidth(u32, u8),
    UserControl(UserControl),
    Command {
        stream_id: u32,
        cmd: Command,
    },
    Data {
        stream_id: u32,
        timestamp: u32,
        /// AMF0 body, undecoded.
        payload: Bytes,
    },
    Audio {
        stream_id: u32,
        timestamp: u32,
        payload: Bytes,
    },
    Video {
        stream_id: u32,
        timestamp: u32,
        payload: Bytes,
    },
    Unknown(RawMessage),
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum MessageError {
    #[error("RTMP message payload is truncated")]
    Truncated,
    #[error("invalid AMF0 in command: {0}")]
    Amf0(#[from] Amf0Error),
    #[error("command has no name, or a bad transaction id")]
    MalformedCommand,
}

impl Message {
    pub fn decode(raw: RawMessage) -> Result<Self, MessageError> {
        let RawMessage {
            timestamp,
            stream_id,
            ..
        } = raw;
        let mut body = &raw.payload[..];
        Ok(match raw.type_id {
            SET_CHUNK_SIZE => Self::SetChunkSize(get_u32(&mut body)?),
            ABORT => Self::Abort(get_u32(&mut body)?),
            ACK => Self::Ack(get_u32(&mut body)?),
            WINDOW_ACK_SIZE => Self::WindowAckSize(get_u32(&mut body)?),
            SET_PEER_BANDWIDTH => {
                let size = get_u32(&mut body)?;
                let limit = body.try_get_u8().map_err(|_| MessageError::Truncated)?;
                Self::SetPeerBandwidth(size, limit)
            }
            USER_CONTROL => Self::UserControl(decode_user_control(raw.payload)?),
            COMMAND => Self::Command {
                stream_id,
                cmd: decode_command(body)?,
            },
            // AMF3 commands from real peers are AMF0 behind a zero byte.
            COMMAND_AMF3 if body.first() == Some(&0) => Self::Command {
                stream_id,
                cmd: decode_command(&body[1..])?,
            },
            DATA => Self::Data {
                stream_id,
                timestamp,
                payload: raw.payload,
            },
            AUDIO => Self::Audio {
                stream_id,
                timestamp,
                payload: raw.payload,
            },
            VIDEO => Self::Video {
                stream_id,
                timestamp,
                payload: raw.payload,
            },
            _ => Self::Unknown(raw),
        })
    }

    /// Protocol control and command messages are sent with timestamp 0.
    pub fn into_raw(self) -> RawMessage {
        match self {
            Self::SetChunkSize(n) => control(SET_CHUNK_SIZE, u32_body(n)),
            Self::Abort(csid) => control(ABORT, u32_body(csid)),
            Self::Ack(n) => control(ACK, u32_body(n)),
            Self::WindowAckSize(n) => control(WINDOW_ACK_SIZE, u32_body(n)),
            Self::SetPeerBandwidth(size, limit) => {
                let mut body = BytesMut::with_capacity(5);
                body.put_u32(size);
                body.put_u8(limit);
                control(SET_PEER_BANDWIDTH, body.freeze())
            }
            Self::UserControl(event) => control(USER_CONTROL, encode_user_control(event)),
            Self::Command { stream_id, cmd } => RawMessage {
                csid: COMMAND_CSID,
                timestamp: 0,
                type_id: COMMAND,
                stream_id,
                payload: encode_command(cmd),
            },
            Self::Data {
                stream_id,
                timestamp,
                payload,
            } => RawMessage {
                csid: DATA_CSID,
                timestamp,
                type_id: DATA,
                stream_id,
                payload,
            },
            Self::Audio {
                stream_id,
                timestamp,
                payload,
            } => RawMessage {
                csid: AUDIO_CSID,
                timestamp,
                type_id: AUDIO,
                stream_id,
                payload,
            },
            Self::Video {
                stream_id,
                timestamp,
                payload,
            } => RawMessage {
                csid: VIDEO_CSID,
                timestamp,
                type_id: VIDEO,
                stream_id,
                payload,
            },
            Self::Unknown(raw) => raw,
        }
    }
}

fn control(type_id: u8, payload: Bytes) -> RawMessage {
    RawMessage {
        csid: CONTROL_CSID,
        timestamp: 0,
        type_id,
        stream_id: 0,
        payload,
    }
}

fn u32_body(n: u32) -> Bytes {
    Bytes::copy_from_slice(&n.to_be_bytes())
}

fn get_u32(body: &mut &[u8]) -> Result<u32, MessageError> {
    body.try_get_u32().map_err(|_| MessageError::Truncated)
}

fn decode_user_control(mut body: Bytes) -> Result<UserControl, MessageError> {
    let event = body.try_get_u16().map_err(|_| MessageError::Truncated)?;
    let known = match event {
        STREAM_BEGIN => UserControl::StreamBegin,
        STREAM_EOF => UserControl::StreamEof,
        PING_REQUEST => UserControl::PingRequest,
        PING_RESPONSE => UserControl::PingResponse,
        _ => return Ok(UserControl::Other(event, body)),
    };
    body.try_get_u32()
        .map(known)
        .map_err(|_| MessageError::Truncated)
}

fn encode_user_control(event: UserControl) -> Bytes {
    let (event, value) = match event {
        UserControl::StreamBegin(n) => (STREAM_BEGIN, n),
        UserControl::StreamEof(n) => (STREAM_EOF, n),
        UserControl::PingRequest(n) => (PING_REQUEST, n),
        UserControl::PingResponse(n) => (PING_RESPONSE, n),
        UserControl::Other(event, data) => {
            let mut body = BytesMut::with_capacity(2 + data.len());
            body.put_u16(event);
            body.put_slice(&data);
            return body.freeze();
        }
    };
    let mut body = BytesMut::with_capacity(6);
    body.put_u16(event);
    body.put_u32(value);
    body.freeze()
}

/// A missing transaction id decodes as zero, which asks for no reply, and a
/// missing command object as `Null`.
fn decode_command(body: &[u8]) -> Result<Command, MessageError> {
    let mut values = amf0::decode_all(body)?.into_iter();
    let Some(Amf0Value::String(name)) = values.next() else {
        return Err(MessageError::MalformedCommand);
    };
    let transaction_id = match values.next() {
        Some(Amf0Value::Number(id)) => id,
        None => 0.0,
        Some(_) => return Err(MessageError::MalformedCommand),
    };
    Ok(Command {
        name,
        transaction_id,
        command_object: values.next().unwrap_or(Amf0Value::Null),
        args: values.collect(),
    })
}

fn encode_command(cmd: Command) -> Bytes {
    let mut body = BytesMut::new();
    amf0::encode_into(
        &[
            Amf0Value::String(cmd.name),
            Amf0Value::Number(cmd.transaction_id),
            cmd.command_object,
        ],
        &mut body,
    );
    amf0::encode_into(&cmd.args, &mut body);
    body.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn raw(type_id: u8, payload: &[u8]) -> RawMessage {
        RawMessage {
            csid: 3,
            timestamp: 7,
            type_id,
            stream_id: 1,
            payload: Bytes::copy_from_slice(payload),
        }
    }

    fn publish() -> Command {
        Command {
            name: "publish".to_owned(),
            transaction_id: 5.0,
            command_object: Amf0Value::Null,
            args: vec![
                Amf0Value::String("key".to_owned()),
                Amf0Value::String("live".to_owned()),
            ],
        }
    }

    #[test]
    fn command_roundtrip() {
        let msg = Message::Command {
            stream_id: 1,
            cmd: publish(),
        };
        let raw = msg.clone().into_raw();
        assert_eq!((raw.csid, raw.type_id, raw.stream_id), (3, 20, 1));
        assert_eq!(Message::decode(raw), Ok(msg));
    }

    /// ffmpeg's server sends `onFCPublish` like this.
    #[test]
    fn command_of_only_a_name_decoded() {
        let raw = RawMessage {
            csid: 3,
            timestamp: 0,
            type_id: 20,
            stream_id: 0,
            payload: amf0::encode(&[Amf0Value::String("onFCPublish".into())]),
        };
        let cmd = Command {
            name: "onFCPublish".into(),
            transaction_id: 0.0,
            command_object: Amf0Value::Null,
            args: vec![],
        };
        let expected = Message::Command { stream_id: 0, cmd };
        assert_eq!(Message::decode(raw), Ok(expected));
    }

    #[test]
    fn amf3_command_type17_decoded() {
        let mut payload = vec![0x00];
        let cmd = Message::Command {
            stream_id: 1,
            cmd: publish(),
        };
        payload.extend_from_slice(&cmd.clone().into_raw().payload);
        assert_eq!(Message::decode(raw(17, &payload)), Ok(cmd));
    }

    #[test]
    fn amf3_command_without_amf0_prefix_is_unknown() {
        let r = raw(17, &[0x06, 0x01]);
        assert_eq!(Message::decode(r.clone()), Ok(Message::Unknown(r)));
    }

    #[test]
    fn user_control_ping() {
        let got = Message::decode(raw(4, &[0, 6, 0, 0, 0, 0x2a]));
        assert_eq!(got, Ok(Message::UserControl(UserControl::PingRequest(42))));
    }

    #[test]
    fn peer_bandwidth_roundtrip() {
        let msg = Message::SetPeerBandwidth(2_500_000, 2);
        let raw = msg.clone().into_raw();
        assert_eq!((raw.csid, raw.type_id, raw.stream_id), (2, 6, 0));
        assert_eq!(raw.payload[..], [0x00, 0x26, 0x25, 0xa0, 2]);
        assert_eq!(Message::decode(raw), Ok(msg));
    }

    #[test]
    fn every_variant_roundtrips_with_its_csid_and_type_id() {
        let media = Bytes::from_static(&[1, 2, 3]);
        let control = |u| Message::UserControl(u);
        let cases = [
            (Message::SetChunkSize(4096), 2, 1),
            (Message::Abort(6), 2, 2),
            (Message::Ack(1000), 2, 3),
            (control(UserControl::StreamBegin(1)), 2, 4),
            (control(UserControl::StreamEof(1)), 2, 4),
            (control(UserControl::PingRequest(9)), 2, 4),
            (control(UserControl::PingResponse(9)), 2, 4),
            (control(UserControl::Other(3, media.clone())), 2, 4),
            (Message::WindowAckSize(5000), 2, 5),
            (
                Message::Audio {
                    stream_id: 1,
                    timestamp: 10,
                    payload: media.clone(),
                },
                4,
                8,
            ),
            (
                Message::Video {
                    stream_id: 1,
                    timestamp: 20,
                    payload: media.clone(),
                },
                6,
                9,
            ),
            (
                Message::Data {
                    stream_id: 1,
                    timestamp: 30,
                    payload: media.clone(),
                },
                5,
                18,
            ),
        ];
        for (msg, csid, type_id) in cases {
            let raw = msg.clone().into_raw();
            assert_eq!((raw.csid, raw.type_id), (csid, type_id), "{msg:?}");
            assert_eq!(Message::decode(raw), Ok(msg));
        }
    }

    #[test]
    fn unknown_type_passes_through() {
        let r = raw(22, &[1, 2]);
        let msg = Message::decode(r.clone()).unwrap();
        assert_eq!(msg, Message::Unknown(r.clone()));
        assert_eq!(msg.into_raw(), r);
    }

    #[test]
    fn malformed_payloads_error() {
        for (type_id, payload) in [
            (1, &[0, 0, 0][..]),
            (6, &[0, 0, 0, 1]),
            (4, &[0]),
            (4, &[0, 6, 0]),
        ] {
            assert_eq!(
                Message::decode(raw(type_id, payload)),
                Err(MessageError::Truncated),
                "{type_id} {payload:?}"
            );
        }
        assert_eq!(
            Message::decode(raw(20, &[0x02])),
            Err(MessageError::Amf0(Amf0Error::Truncated))
        );
        // A command needs a string name and a numeric transaction id.
        assert_eq!(
            Message::decode(raw(20, &[0x05])),
            Err(MessageError::MalformedCommand)
        );
    }
}
