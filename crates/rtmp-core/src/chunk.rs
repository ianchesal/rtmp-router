//! Sans-IO RTMP chunk stream decoder and encoder.

use std::collections::HashMap;

use bytes::{Buf, BufMut, Bytes, BytesMut};

const DEFAULT_CHUNK_SIZE: u32 = 128;
const MAX_CHUNK_SIZE: u32 = 0x7fff_ffff;
/// Every message is shorter than this: its length has 24 bits.
pub const MAX_MESSAGE_LEN: u32 = 16 * 1024 * 1024;
/// Most payload held for messages which are not complete, over all chunk streams.
const MAX_PARTIAL_BYTES: usize = 32 * 1024 * 1024;
/// Timestamp field value meaning "the real value follows in 4 more bytes".
const EXTENDED: u32 = 0x00ff_ffff;
const MAX_CSID: u32 = 65599;

#[derive(Clone, Debug, PartialEq)]
pub struct RawMessage {
    pub csid: u32,
    /// Absolute timestamp in milliseconds.
    pub timestamp: u32,
    pub type_id: u8,
    pub stream_id: u32,
    pub payload: Bytes,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChunkError {
    #[error("invalid chunk size {0}")]
    InvalidChunkSize(u32),
    /// A compressed header (fmt 1, 2 or 3) on a chunk stream with no earlier fmt 0 header.
    #[error("compressed chunk header on chunk stream {0} with no previous header")]
    Fmt3WithoutPrevious(u32),
    #[error("message of {0} bytes is too large")]
    MessageTooLarge(u32),
    #[error("more than {MAX_PARTIAL_BYTES} bytes of unfinished messages")]
    TooManyPartials,
}

/// What compressed headers on a chunk stream refer back to.
#[derive(Debug, Default)]
struct StreamState {
    timestamp: u32,
    delta: u32,
    length: u32,
    type_id: u8,
    stream_id: u32,
    extended: bool,
    /// Payload of the message being assembled; empty between messages.
    partial: BytesMut,
}

/// Reassembles messages from chunk stream bytes.
///
/// Set Chunk Size and Abort messages are not acted on here; the caller applies
/// them with [`set_chunk_size`](Self::set_chunk_size) and [`abort`](Self::abort).
#[derive(Debug)]
pub struct ChunkDecoder {
    buf: BytesMut,
    streams: HashMap<u32, StreamState>,
    /// Total length of every `partial` in `streams`.
    partial_bytes: usize,
    chunk_size: u32,
    max_message_len: u32,
    received: u64,
}

impl Default for ChunkDecoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkDecoder {
    pub fn new() -> Self {
        Self {
            buf: BytesMut::new(),
            streams: HashMap::new(),
            partial_bytes: 0,
            chunk_size: DEFAULT_CHUNK_SIZE,
            max_message_len: MAX_MESSAGE_LEN,
            received: 0,
        }
    }

    pub fn push(&mut self, data: &[u8]) {
        self.received += data.len() as u64;
        self.buf.extend_from_slice(data);
    }

    /// Returns the next complete message, or `None` if more bytes are needed.
    pub fn next_message(&mut self) -> Result<Option<RawMessage>, ChunkError> {
        if !(1..=MAX_CHUNK_SIZE).contains(&self.chunk_size) {
            return Err(ChunkError::InvalidChunkSize(self.chunk_size));
        }
        loop {
            match self.next_chunk()? {
                None => return Ok(None),
                Some(Some(msg)) => return Ok(Some(msg)),
                Some(None) => {}
            }
        }
    }

    pub fn set_chunk_size(&mut self, n: u32) {
        self.chunk_size = n;
    }

    /// Sets the longest message to accept, at first `MAX_MESSAGE_LEN`.
    pub fn set_max_message_len(&mut self, n: u32) {
        self.max_message_len = n;
    }

    /// Discards the partially received message on `csid`.
    pub fn abort(&mut self, csid: u32) {
        if let Some(state) = self.streams.get_mut(&csid) {
            self.partial_bytes -= state.partial.len();
            state.partial = BytesMut::new();
        }
    }

    pub fn bytes_received(&self) -> u64 {
        self.received
    }

    /// Consumes one chunk. The outer `None` means the chunk is not all here yet,
    /// in which case nothing is consumed or changed.
    fn next_chunk(&mut self) -> Result<Option<Option<RawMessage>>, ChunkError> {
        let mut r = &self.buf[..];
        let Some((fmt, csid)) = read_basic_header(&mut r) else {
            return Ok(None);
        };
        let prev = self.streams.get(&csid);
        if fmt != 0 && prev.is_none() {
            return Err(ChunkError::Fmt3WithoutPrevious(csid));
        }

        let header_len = [11, 7, 3, 0][usize::from(fmt)];
        if r.len() < header_len {
            return Ok(None);
        }
        let mut field = 0;
        let mut length = prev.map_or(0, |p| p.length);
        let mut type_id = prev.map_or(0, |p| p.type_id);
        let mut stream_id = prev.map_or(0, |p| p.stream_id);
        if fmt <= 2 {
            field = r.get_uint(3) as u32;
        }
        if fmt <= 1 {
            length = r.get_uint(3) as u32;
            type_id = r.get_u8();
        }
        if fmt == 0 {
            stream_id = r.get_u32_le();
        }
        if length > self.max_message_len {
            return Err(ChunkError::MessageTooLarge(length));
        }

        let extended = if fmt == 3 {
            prev.is_some_and(|p| p.extended)
        } else {
            field == EXTENDED
        };
        if extended {
            if r.len() < 4 {
                return Ok(None);
            }
            // On fmt 3 this only repeats the value already stored.
            let value = r.get_u32();
            if fmt != 3 {
                field = value;
            }
        }

        // Any header other than fmt 3 starts a new message.
        let partial = prev.map_or(0, |p| p.partial.len());
        let (have, replaced) = if fmt == 3 { (partial, 0) } else { (0, partial) };
        let take = (length as usize - have).min(self.chunk_size as usize);
        // Checked before the chunk is all here, as what is here takes up space.
        let partial_bytes = self.partial_bytes - replaced + take;
        if partial_bytes > MAX_PARTIAL_BYTES {
            return Err(ChunkError::TooManyPartials);
        }
        if r.len() < take {
            return Ok(None);
        }
        let header_end = self.buf.len() - r.len();

        let state = self.streams.entry(csid).or_default();
        if have == 0 {
            // Not merely cleared, which would keep its memory.
            state.partial = BytesMut::new();
            match fmt {
                0 => (state.timestamp, state.delta) = (field, field),
                1 | 2 => {
                    state.delta = field;
                    state.timestamp = state.timestamp.wrapping_add(field);
                }
                _ => state.timestamp = state.timestamp.wrapping_add(state.delta),
            }
        }
        state.length = length;
        state.type_id = type_id;
        state.stream_id = stream_id;
        state.extended = extended;

        self.buf.advance(header_end);
        state.partial.extend_from_slice(&self.buf[..take]);
        self.buf.advance(take);
        self.partial_bytes = partial_bytes;

        if state.partial.len() < length as usize {
            return Ok(Some(None));
        }
        self.partial_bytes -= state.partial.len();
        Ok(Some(Some(RawMessage {
            csid,
            timestamp: state.timestamp,
            type_id,
            stream_id,
            payload: std::mem::take(&mut state.partial).freeze(),
        })))
    }
}

/// Returns `(fmt, csid)`, or `None` if the header is incomplete.
fn read_basic_header(r: &mut &[u8]) -> Option<(u8, u32)> {
    let first = r.try_get_u8().ok()?;
    let csid = match first & 0x3f {
        0 => 64 + u32::from(r.try_get_u8().ok()?),
        1 => 64 + u32::from(r.try_get_u16_le().ok()?),
        n => u32::from(n),
    };
    Some((first >> 6, csid))
}

fn put_basic_header(out: &mut BytesMut, fmt: u8, csid: u32) {
    let fmt = fmt << 6;
    match csid {
        2..=63 => out.put_u8(fmt | csid as u8),
        64..=319 => out.put_slice(&[fmt, (csid - 64) as u8]),
        _ => {
            out.put_u8(fmt | 1);
            out.put_u16_le((csid - 64) as u16);
        }
    }
}

/// The last message header sent on a chunk stream.
#[derive(Debug)]
struct SentHeader {
    timestamp: u32,
    length: u32,
    type_id: u8,
    stream_id: u32,
}

/// Splits messages into chunks without copying their payloads.
#[derive(Debug)]
pub struct ChunkEncoder {
    streams: HashMap<u32, SentHeader>,
    chunk_size: u32,
}

impl Default for ChunkEncoder {
    fn default() -> Self {
        Self::new()
    }
}

impl ChunkEncoder {
    pub fn new() -> Self {
        Self {
            streams: HashMap::new(),
            chunk_size: DEFAULT_CHUNK_SIZE,
        }
    }

    /// Sets the outbound chunk size, clamped to the protocol's range. The caller
    /// must tell the peer with a Set Chunk Size message.
    pub fn set_chunk_size(&mut self, n: u32) {
        self.chunk_size = n.clamp(1, MAX_CHUNK_SIZE);
    }

    /// Returns the wire bytes of `msg` as segments to be written in order:
    /// chunk headers alternating with slices of the payload.
    ///
    /// # Panics
    ///
    /// If `msg.csid` is outside `2..=65599` or the payload does not fit the
    /// 24-bit length field. Neither can happen for a decoded message.
    pub fn encode(&mut self, msg: &RawMessage) -> Vec<Bytes> {
        assert!(
            (2..=MAX_CSID).contains(&msg.csid),
            "chunk stream id {} out of range",
            msg.csid
        );
        let length = u32::try_from(msg.payload.len())
            .ok()
            .filter(|&n| n < MAX_MESSAGE_LEN)
            .expect("message payload too large");

        // (fmt, timestamp field): absolute for fmt 0, a delta otherwise.
        let (fmt, time) = match self.streams.get(&msg.csid) {
            Some(prev) if prev.stream_id == msg.stream_id => {
                let delta = msg.timestamp.wrapping_sub(prev.timestamp);
                if delta > u32::MAX / 2 {
                    (0, msg.timestamp) // went backwards
                } else if prev.length != length || prev.type_id != msg.type_id {
                    (1, delta)
                } else {
                    (2, delta)
                }
            }
            _ => (0, msg.timestamp),
        };
        self.streams.insert(
            msg.csid,
            SentHeader {
                timestamp: msg.timestamp,
                length,
                type_id: msg.type_id,
                stream_id: msg.stream_id,
            },
        );

        let extended = time >= EXTENDED;
        let mut header = BytesMut::with_capacity(18);
        put_basic_header(&mut header, fmt, msg.csid);
        header.put_uint(u64::from(time.min(EXTENDED)), 3);
        if fmt <= 1 {
            header.put_uint(u64::from(length), 3);
            header.put_u8(msg.type_id);
        }
        if fmt == 0 {
            header.put_u32_le(msg.stream_id);
        }
        if extended {
            header.put_u32(time);
        }

        let size = self.chunk_size as usize;
        let chunks = msg.payload.len().div_ceil(size).max(1);
        let mut segments = Vec::with_capacity(chunks * 2);
        segments.push(header.freeze());
        for start in (0..msg.payload.len()).step_by(size) {
            if start > 0 {
                let mut next = BytesMut::with_capacity(7);
                put_basic_header(&mut next, 3, msg.csid);
                if extended {
                    next.put_u32(time);
                }
                segments.push(next.freeze());
            }
            let end = msg.payload.len().min(start + size);
            segments.push(msg.payload.slice(start..end));
        }
        segments
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn msg(csid: u32, timestamp: u32, len: usize) -> RawMessage {
        RawMessage {
            csid,
            timestamp,
            type_id: 9,
            stream_id: 1,
            payload: (0..len).map(|i| (i % 251) as u8).collect::<Vec<_>>().into(),
        }
    }

    fn feed(dec: &mut ChunkDecoder, segs: &[Bytes]) {
        for s in segs {
            dec.push(s);
        }
    }

    fn next(dec: &mut ChunkDecoder) -> RawMessage {
        dec.next_message().unwrap().expect("a whole message")
    }

    #[test]
    fn decodes_fmt0_single_chunk() {
        let mut dec = ChunkDecoder::new();
        let wire = [3, 0, 0x03, 0xe8, 0, 0, 2, 20, 1, 0, 0, 0, 0xaa, 0xbb];
        dec.push(&wire[..5]);
        assert_eq!(dec.next_message(), Ok(None));
        dec.push(&wire[5..]);
        assert_eq!(
            next(&mut dec),
            RawMessage {
                csid: 3,
                timestamp: 1000,
                type_id: 20,
                stream_id: 1,
                payload: Bytes::from_static(&[0xaa, 0xbb]),
            }
        );
        assert_eq!(dec.next_message(), Ok(None));
        assert_eq!(dec.bytes_received(), wire.len() as u64);
    }

    #[test]
    fn decodes_fmt1_fmt2_fmt3_deltas() {
        let mut dec = ChunkDecoder::new();
        // fmt0 ts=1000
        dec.push(&[4, 0, 0x03, 0xe8, 0, 0, 1, 8, 1, 0, 0, 0, 1]);
        // fmt1 delta=20, len=2, type=9
        dec.push(&[0x44, 0, 0, 20, 0, 0, 2, 9, 2, 2]);
        // fmt2 delta=30
        dec.push(&[0x84, 0, 0, 30, 3, 3]);
        // fmt3 reuses delta 30
        dec.push(&[0xc4, 4, 4]);
        let got: Vec<_> = (0..4).map(|_| next(&mut dec)).collect();
        let ts: Vec<_> = got.iter().map(|m| m.timestamp).collect();
        assert_eq!(ts, [1000, 1020, 1050, 1080]);
        assert!(got[1..].iter().all(|m| m.type_id == 9 && m.stream_id == 1));
        assert_eq!(got[3].payload, Bytes::from_static(&[4, 4]));
    }

    #[test]
    fn decodes_extended_timestamp() {
        let mut dec = ChunkDecoder::new();
        let mut wire = vec![4, 0xff, 0xff, 0xff, 0, 0, 200, 9, 1, 0, 0, 0, 1, 0, 0, 0];
        wire.extend([7; 128]);
        wire.extend([0xc4, 1, 0, 0, 0]);
        wire.extend([7; 72]);
        dec.push(&wire);
        let got = next(&mut dec);
        assert_eq!(got.timestamp, 0x0100_0000);
        assert_eq!(got.payload, Bytes::from(vec![7; 200]));
        assert_eq!(dec.next_message(), Ok(None));

        // The encoder produces exactly the same bytes.
        let out = ChunkEncoder::new().encode(&got).concat();
        assert_eq!(out, wire);
    }

    #[test]
    fn chunk_size_change_midstream() {
        let mut enc = ChunkEncoder::new();
        let mut dec = ChunkDecoder::new();
        let first = msg(4, 0, 300);
        feed(&mut dec, &enc.encode(&first));
        assert_eq!(next(&mut dec), first);

        enc.set_chunk_size(4096);
        dec.set_chunk_size(4096);
        let second = msg(4, 33, 10_000);
        let segs = enc.encode(&second);
        assert_eq!(segs.len(), 6);
        assert_eq!(segs[1].len(), 4096);
        feed(&mut dec, &segs);
        assert_eq!(next(&mut dec), second);
    }

    #[test]
    fn interleaved_csids() {
        let mut enc = ChunkEncoder::new();
        let mut dec = ChunkDecoder::new();
        let a = msg(4, 10, 300);
        let b = msg(6, 20, 300);
        let (sa, sb) = (enc.encode(&a), enc.encode(&b));
        for (ca, cb) in sa.chunks(2).zip(sb.chunks(2)) {
            feed(&mut dec, ca);
            feed(&mut dec, cb);
        }
        assert_eq!(next(&mut dec), a);
        assert_eq!(next(&mut dec), b);
    }

    #[test]
    fn csid_2_byte_and_3_byte_forms() {
        for (csid, basic) in [
            (64, &[0u8, 0][..]),
            (319, &[0, 255]),
            (320, &[1, 0, 1]),
            (65599, &[1, 255, 255]),
        ] {
            let m = msg(csid, 5, 200);
            let segs = ChunkEncoder::new().encode(&m);
            assert_eq!(&segs[0][..basic.len()], basic, "csid {csid}");
            let mut dec = ChunkDecoder::new();
            feed(&mut dec, &segs);
            assert_eq!(next(&mut dec), m);
        }
    }

    #[test]
    fn encoder_payload_is_zero_copy() {
        let mut enc = ChunkEncoder::new();
        enc.set_chunk_size(4096);
        let m = msg(6, 0, 10_000);
        let range = m.payload.as_ptr_range();
        let segs = enc.encode(&m);
        // Segments alternate header, payload.
        assert_eq!(segs.len(), 6);
        for seg in segs.iter().skip(1).step_by(2) {
            assert!(range.contains(&seg.as_ptr()));
        }
    }

    #[test]
    fn encoder_handles_backwards_timestamp() {
        let mut enc = ChunkEncoder::new();
        let mut dec = ChunkDecoder::new();
        for ts in [1000, 990] {
            let m = msg(4, ts, 10);
            feed(&mut dec, &enc.encode(&m));
            assert_eq!(next(&mut dec), m);
        }
    }

    #[test]
    fn encoder_picks_smallest_header() {
        let mut enc = ChunkEncoder::new();
        let mut fmt = |m: RawMessage| enc.encode(&m)[0][0] >> 6;
        assert_eq!(fmt(msg(4, 0, 10)), 0);
        assert_eq!(fmt(msg(4, 10, 11)), 1);
        assert_eq!(fmt(msg(4, 20, 11)), 2);
        assert_eq!(
            fmt(RawMessage {
                stream_id: 2,
                ..msg(4, 30, 11)
            }),
            0
        );
    }

    #[test]
    fn rejects_bad_input() {
        let mut dec = ChunkDecoder::new();
        dec.push(&[0xc5]);
        assert_eq!(dec.next_message(), Err(ChunkError::Fmt3WithoutPrevious(5)));

        for bad in [0, 0x8000_0000] {
            let mut dec = ChunkDecoder::new();
            dec.set_chunk_size(bad);
            assert_eq!(dec.next_message(), Err(ChunkError::InvalidChunkSize(bad)));
        }
    }

    #[test]
    fn abort_discards_partial_message() {
        let mut dec = ChunkDecoder::new();
        let m = msg(4, 0, 300);
        feed(&mut dec, &ChunkEncoder::new().encode(&m)[..2]);
        assert_eq!(dec.next_message(), Ok(None));
        dec.abort(4);
        // Only fmt 3 chunks show the difference: any other header restarts the
        // message anyway.
        for part in m.payload.chunks(128) {
            dec.push(&[0xc4]);
            dec.push(part);
        }
        assert_eq!(next(&mut dec), m);
    }

    /// The first MiB of a 2 MiB message.
    fn partial(csid: u32) -> Vec<u8> {
        let mut enc = ChunkEncoder::new();
        enc.set_chunk_size(1 << 20);
        enc.encode(&msg(csid, 0, 2 << 20))[..2].concat()
    }

    #[test]
    fn unfinished_messages_are_limited_in_total() {
        let mut dec = ChunkDecoder::new();
        dec.set_chunk_size(1 << 20);
        for csid in 3..35 {
            dec.push(&partial(csid));
            assert_eq!(dec.next_message(), Ok(None), "{csid}");
        }
        // Neither of these leaves more buffered than before.
        dec.push(&partial(3));
        assert_eq!(dec.next_message(), Ok(None));
        dec.abort(4);
        dec.push(&partial(35));
        assert_eq!(dec.next_message(), Ok(None));
        // One more is too many, even before its payload arrives.
        dec.push(&partial(36)[..20]);
        assert_eq!(dec.next_message(), Err(ChunkError::TooManyPartials));
    }

    #[test]
    fn finished_messages_do_not_count_as_partial() {
        let mut enc = ChunkEncoder::new();
        let mut dec = ChunkDecoder::new();
        enc.set_chunk_size(1 << 20);
        dec.set_chunk_size(1 << 20);
        for i in 0..20 {
            let m = msg(4, i, 2 << 20);
            feed(&mut dec, &enc.encode(&m));
            assert_eq!(next(&mut dec), m);
        }
    }

    /// Else each chunk stream could keep a large buffer and count for little.
    #[test]
    fn a_restarted_message_gives_up_its_buffer() {
        let mut dec = ChunkDecoder::new();
        dec.set_chunk_size(1 << 20);
        dec.push(&partial(3));
        assert_eq!(dec.next_message(), Ok(None));
        dec.set_chunk_size(1);
        dec.push(&partial(3)[..13]);
        assert_eq!(dec.next_message(), Ok(None));
        let kept = dec.streams[&3].partial.capacity();
        assert!(kept < 1024, "{kept}");
    }

    #[test]
    fn message_length_limit_can_be_changed() {
        let m = msg(4, 0, 1001);
        let wire = ChunkEncoder::new().encode(&m).concat();
        let mut dec = ChunkDecoder::new();
        dec.set_max_message_len(1000);
        dec.push(&wire);
        assert_eq!(dec.next_message(), Err(ChunkError::MessageTooLarge(1001)));
        dec.set_max_message_len(1001);
        assert_eq!(next(&mut dec), m);
    }

    fn arb_msg() -> impl Strategy<Value = RawMessage> {
        let ts = prop_oneof![0u32..2000, 0x00ff_fff0u32..0x0100_0010, any::<u32>()];
        let len = prop_oneof![Just(100usize), 0usize..20_000];
        (3u32..10, ts, len, 8u8..10, 0u32..2).prop_map(|(csid, ts, len, type_id, stream_id)| {
            RawMessage {
                type_id,
                stream_id,
                ..msg(csid, ts, len)
            }
        })
    }

    proptest! {
        #[test]
        fn proptest_encode_decode_roundtrip(
            msgs in prop::collection::vec(arb_msg(), 1..12),
            chunk_size in 128u32..=65536,
            read_size in 1000usize..8000,
        ) {
            let mut enc = ChunkEncoder::new();
            let mut dec = ChunkDecoder::new();
            enc.set_chunk_size(chunk_size);
            dec.set_chunk_size(chunk_size);
            let wire: Vec<u8> = msgs.iter().flat_map(|m| enc.encode(m).concat()).collect();
            let mut got = Vec::new();
            for read in wire.chunks(read_size) {
                dec.push(read);
                while let Some(m) = dec.next_message().unwrap() {
                    got.push(m);
                }
            }
            prop_assert_eq!(got, msgs);
        }
    }
}
