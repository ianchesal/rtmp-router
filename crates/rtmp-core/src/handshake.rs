//! Sans-IO simple RTMP handshake.
//!
//! Both sides are fed raw socket bytes and answer with the bytes to write back.

const VERSION: u8 = 3;
const PACKET_LEN: usize = 1536;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HandshakeStep {
    /// Bytes to write to the peer.
    pub send: Vec<u8>,
    pub done: bool,
    /// Bytes received past the end of the handshake. These are chunk data and
    /// must be passed to the chunk decoder.
    pub leftover: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum HandshakeError {
    #[error("unsupported RTMP version {0}")]
    UnsupportedVersion(u8),
}

/// Server side: C0+C1 in, S0+S1+S2 out, then C2 in.
#[derive(Debug, Default)]
pub struct ServerHandshake {
    buf: Vec<u8>,
    state: ServerState,
}

#[derive(Debug, Default, Clone, Copy)]
enum ServerState {
    #[default]
    AwaitC0C1,
    AwaitC2,
    Done,
}

impl ServerHandshake {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn feed(&mut self, input: &[u8]) -> Result<HandshakeStep, HandshakeError> {
        self.buf.extend_from_slice(input);
        let mut send = Vec::new();
        if let ServerState::AwaitC0C1 = self.state {
            check_version(&mut self.buf)?;
            if self.buf.len() > PACKET_LEN {
                send.push(VERSION);
                send.extend_from_slice(&packet());
                // S2 echoes C1.
                send.extend(self.buf.drain(..1 + PACKET_LEN).skip(1));
                self.state = ServerState::AwaitC2;
            }
        }
        if let ServerState::AwaitC2 = self.state
            && self.buf.len() >= PACKET_LEN
        {
            // C2's contents are not checked.
            self.buf.drain(..PACKET_LEN);
            self.state = ServerState::Done;
        }
        let done = matches!(self.state, ServerState::Done);
        Ok(step(send, done, &mut self.buf))
    }
}

/// Client side: C0+C1 out, S0+S1 in, C2 out, then S2 in.
#[derive(Debug)]
pub struct ClientHandshake {
    buf: Vec<u8>,
    state: ClientState,
}

#[derive(Debug, Clone, Copy)]
enum ClientState {
    AwaitS0S1,
    AwaitS2,
    Done,
}

impl ClientHandshake {
    /// Returns the handshake and the C0+C1 bytes to send first.
    pub fn start() -> (Self, Vec<u8>) {
        let mut c0c1 = vec![VERSION];
        c0c1.extend_from_slice(&packet());
        let handshake = Self {
            buf: Vec::new(),
            state: ClientState::AwaitS0S1,
        };
        (handshake, c0c1)
    }

    pub fn feed(&mut self, input: &[u8]) -> Result<HandshakeStep, HandshakeError> {
        self.buf.extend_from_slice(input);
        let mut send = Vec::new();
        if let ClientState::AwaitS0S1 = self.state {
            check_version(&mut self.buf)?;
            if self.buf.len() > PACKET_LEN {
                // C2 echoes S1.
                send.extend(self.buf.drain(..1 + PACKET_LEN).skip(1));
                self.state = ClientState::AwaitS2;
            }
        }
        if let ClientState::AwaitS2 = self.state
            && self.buf.len() >= PACKET_LEN
        {
            // S2's contents are not checked: some servers (SOOP) send a time
            // field that differs from C1's.
            self.buf.drain(..PACKET_LEN);
            self.state = ClientState::Done;
        }
        let done = matches!(self.state, ClientState::Done);
        Ok(step(send, done, &mut self.buf))
    }
}

/// Checks C0/S0 as soon as it arrives. A rejected peer's input is dropped,
/// keeping only the version byte so that later calls fail the same way.
fn check_version(buf: &mut Vec<u8>) -> Result<(), HandshakeError> {
    match buf.first() {
        Some(&v) if v != VERSION => {
            buf.truncate(1);
            buf.shrink_to_fit();
            Err(HandshakeError::UnsupportedVersion(v))
        }
        _ => Ok(()),
    }
}

/// Builds C1/S1: 4-byte time and 4 zero bytes, then random bytes.
fn packet() -> [u8; PACKET_LEN] {
    let mut packet = [0; PACKET_LEN];
    rand::fill(&mut packet[8..]);
    packet
}

/// Once done, everything still buffered belongs to the chunk stream.
fn step(send: Vec<u8>, done: bool, buf: &mut Vec<u8>) -> HandshakeStep {
    let leftover = if done {
        std::mem::take(buf)
    } else {
        Vec::new()
    };
    HandshakeStep {
        send,
        done,
        leftover,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn c0c1(version: u8, field: [u8; 4]) -> Vec<u8> {
        let mut out = vec![version];
        out.extend_from_slice(&[0; 4]);
        out.extend_from_slice(&field);
        out.extend((0..1528).map(|i| (i % 251) as u8));
        out
    }

    /// Runs both sides against each other, delivering at most `chunk` bytes per feed.
    fn run(chunk: usize) {
        let mut server = ServerHandshake::new();
        let (mut client, mut to_server) = ClientHandshake::start();
        let mut to_client = Vec::new();
        let (mut server_done, mut client_done) = (false, false);
        while !to_server.is_empty() || !to_client.is_empty() {
            for piece in std::mem::take(&mut to_server).chunks(chunk) {
                let step = server.feed(piece).unwrap();
                to_client.extend(step.send);
                server_done |= step.done;
                assert!(step.leftover.is_empty());
            }
            for piece in std::mem::take(&mut to_client).chunks(chunk) {
                let step = client.feed(piece).unwrap();
                to_server.extend(step.send);
                client_done |= step.done;
                assert!(step.leftover.is_empty());
            }
        }
        assert!(server_done && client_done);
    }

    #[test]
    fn client_server_roundtrip() {
        run(usize::MAX);
    }

    #[test]
    fn byte_at_a_time_feed() {
        run(1);
    }

    #[test]
    fn server_s2_echoes_c1_random() {
        let c = c0c1(3, [0; 4]);
        let step = ServerHandshake::new().feed(&c).unwrap();
        assert_eq!(step.send.len(), 1 + 2 * 1536);
        let s2 = &step.send[1 + 1536..];
        assert_eq!(s2[8..1536], c[1..][8..1536]);
        assert!(!step.done);
    }

    #[test]
    fn server_accepts_digest_format_c1() {
        let c = c0c1(3, [0x80, 0x00, 0x07, 0x02]);
        let step = ServerHandshake::new().feed(&c).unwrap();
        assert_eq!(step.send.len(), 1 + 2 * 1536);
        assert_eq!(step.send[0], 3);
        assert_eq!(step.send[5..9], [0; 4], "S1 is a simple handshake");
        assert_eq!(step.send[1 + 1536..], c[1..]);
    }

    #[test]
    fn leftover_after_c2_preserved() {
        let mut server = ServerHandshake::new();
        let step = server.feed(&c0c1(3, [0; 4])).unwrap();
        let mut c2 = step.send[1..1 + 1536].to_vec();
        c2.extend(1..=10u8);
        let step = server.feed(&c2).unwrap();
        assert!(step.done);
        assert_eq!(step.leftover.len(), 10);
        assert_eq!(step.leftover, (1..=10).collect::<Vec<u8>>());
    }

    #[test]
    fn client_leftover_after_s2_preserved() {
        let (mut client, c) = ClientHandshake::start();
        let mut s = ServerHandshake::new().feed(&c).unwrap().send;
        s.extend([7, 8, 9]);
        let step = client.feed(&s).unwrap();
        assert!(step.done);
        assert_eq!(step.send, s[1..1 + 1536], "C2 echoes S1");
        assert_eq!(step.leftover, [7, 8, 9]);
    }

    #[test]
    fn client_accepts_s2_that_differs_from_c1() {
        let (mut client, c) = ClientHandshake::start();
        let mut s = ServerHandshake::new().feed(&c).unwrap().send;
        let s2 = &mut s[1 + 1536..];
        for i in (0..8).chain([100, 700, 1535]) {
            s2[i] ^= 0xff;
        }
        let step = client.feed(&s).unwrap();
        assert!(step.done);
        assert!(step.leftover.is_empty());
    }

    #[test]
    fn rejected_handshake_stops_buffering() {
        let mut server = ServerHandshake::new();
        let (mut client, _) = ClientHandshake::start();
        let expected = HandshakeError::UnsupportedVersion(6);
        for input in [[6; 4096], [3; 4096]] {
            assert_eq!(server.feed(&input).unwrap_err(), expected);
            assert_eq!(client.feed(&input).unwrap_err(), expected);
            assert_eq!(server.buf.len(), 1);
            assert_eq!(client.buf.len(), 1);
        }
    }

    #[test]
    fn rejects_version_6() {
        let err = ServerHandshake::new().feed(&[6]).unwrap_err();
        assert_eq!(err, HandshakeError::UnsupportedVersion(6));
        let err = ClientHandshake::start().0.feed(&[6]).unwrap_err();
        assert_eq!(err, HandshakeError::UnsupportedVersion(6));
    }
}
