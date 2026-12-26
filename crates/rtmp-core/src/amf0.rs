//! AMF0 codec for RTMP command and data messages.

use bytes::{BufMut, Bytes, BytesMut};

const NUMBER: u8 = 0x00;
const BOOLEAN: u8 = 0x01;
const STRING: u8 = 0x02;
const OBJECT: u8 = 0x03;
const NULL: u8 = 0x05;
const UNDEFINED: u8 = 0x06;
const ECMA_ARRAY: u8 = 0x08;
const OBJECT_END: u8 = 0x09;
const STRICT_ARRAY: u8 = 0x0A;
const LONG_STRING: u8 = 0x0C;

/// Containers nested deeper than this are rejected, so that a hostile peer
/// cannot overflow the stack.
const MAX_DEPTH: usize = 32;

#[derive(Debug, Clone, PartialEq)]
pub enum Amf0Value {
    Number(f64),
    Boolean(bool),
    String(String),
    Object(Vec<(String, Amf0Value)>),
    Null,
    Undefined,
    EcmaArray(Vec<(String, Amf0Value)>),
    StrictArray(Vec<Amf0Value>),
}

impl Amf0Value {
    /// Looks up a property of an `Object` or `EcmaArray`.
    pub fn get(&self, key: &str) -> Option<&Amf0Value> {
        match self {
            Self::Object(props) | Self::EcmaArray(props) => {
                props.iter().find(|(k, _)| k == key).map(|(_, v)| v)
            }
            _ => None,
        }
    }

    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Number(n) => Some(*n),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum Amf0Error {
    #[error("AMF0 data is truncated")]
    Truncated,
    #[error("unsupported AMF0 marker 0x{0:02x}")]
    UnsupportedMarker(u8),
    #[error("AMF0 string is not valid UTF-8")]
    InvalidUtf8,
    #[error("AMF0 data is nested too deeply")]
    TooDeep,
}

/// Appends the encoding of `values` to `out`.
///
/// # Panics
///
/// If a property name is longer than 65535 bytes, or a string or array is too
/// large for a 32-bit length. Decoded values never have such property names.
pub fn encode_into(values: &[Amf0Value], out: &mut BytesMut) {
    for value in values {
        encode_value(value, out);
    }
}

pub fn encode(values: &[Amf0Value]) -> Bytes {
    let mut out = BytesMut::new();
    encode_into(values, &mut out);
    out.freeze()
}

/// Decodes every value in `buf`.
pub fn decode_all(mut buf: &[u8]) -> Result<Vec<Amf0Value>, Amf0Error> {
    let mut values = Vec::new();
    while !buf.is_empty() {
        values.push(decode_value(&mut buf, 0)?);
    }
    Ok(values)
}

fn encode_value(value: &Amf0Value, out: &mut BytesMut) {
    match value {
        Amf0Value::Number(n) => {
            out.put_u8(NUMBER);
            out.put_f64(*n);
        }
        Amf0Value::Boolean(b) => {
            out.put_u8(BOOLEAN);
            out.put_u8(u8::from(*b));
        }
        Amf0Value::String(s) => match u16::try_from(s.len()) {
            Ok(len) => {
                out.put_u8(STRING);
                out.put_u16(len);
                out.put_slice(s.as_bytes());
            }
            Err(_) => {
                out.put_u8(LONG_STRING);
                out.put_u32(len_u32(s.len()));
                out.put_slice(s.as_bytes());
            }
        },
        Amf0Value::Object(props) => {
            out.put_u8(OBJECT);
            encode_properties(props, out);
        }
        Amf0Value::Null => out.put_u8(NULL),
        Amf0Value::Undefined => out.put_u8(UNDEFINED),
        Amf0Value::EcmaArray(props) => {
            out.put_u8(ECMA_ARRAY);
            out.put_u32(len_u32(props.len()));
            encode_properties(props, out);
        }
        Amf0Value::StrictArray(items) => {
            out.put_u8(STRICT_ARRAY);
            out.put_u32(len_u32(items.len()));
            encode_into(items, out);
        }
    }
}

fn encode_properties(props: &[(String, Amf0Value)], out: &mut BytesMut) {
    for (key, value) in props {
        out.put_u16(u16::try_from(key.len()).expect("AMF0 property name over 65535 bytes"));
        out.put_slice(key.as_bytes());
        encode_value(value, out);
    }
    out.put_u16(0);
    out.put_u8(OBJECT_END);
}

fn len_u32(len: usize) -> u32 {
    u32::try_from(len).expect("AMF0 length over 32 bits")
}

fn decode_value(buf: &mut &[u8], depth: usize) -> Result<Amf0Value, Amf0Error> {
    let [marker] = take_array(buf)?;
    if matches!(marker, OBJECT | ECMA_ARRAY | STRICT_ARRAY) && depth >= MAX_DEPTH {
        return Err(Amf0Error::TooDeep);
    }
    Ok(match marker {
        NUMBER => Amf0Value::Number(f64::from_be_bytes(take_array(buf)?)),
        BOOLEAN => Amf0Value::Boolean(take_array::<1>(buf)? != [0]),
        STRING => {
            let len = u16::from_be_bytes(take_array(buf)?);
            Amf0Value::String(take_string(buf, usize::from(len))?)
        }
        OBJECT => Amf0Value::Object(decode_properties(buf, depth + 1)?),
        NULL => Amf0Value::Null,
        UNDEFINED => Amf0Value::Undefined,
        ECMA_ARRAY => {
            // The count is only a hint; the end marker terminates the array.
            take_array::<4>(buf)?;
            Amf0Value::EcmaArray(decode_properties(buf, depth + 1)?)
        }
        STRICT_ARRAY => {
            // No preallocation: the count comes from the peer.
            let count = u32::from_be_bytes(take_array(buf)?);
            let mut items = Vec::new();
            for _ in 0..count {
                items.push(decode_value(buf, depth + 1)?);
            }
            Amf0Value::StrictArray(items)
        }
        LONG_STRING => {
            let len = u32::from_be_bytes(take_array(buf)?);
            let len = usize::try_from(len).map_err(|_| Amf0Error::Truncated)?;
            Amf0Value::String(take_string(buf, len)?)
        }
        other => return Err(Amf0Error::UnsupportedMarker(other)),
    })
}

fn decode_properties(buf: &mut &[u8], depth: usize) -> Result<Vec<(String, Amf0Value)>, Amf0Error> {
    let mut props = Vec::new();
    loop {
        let len = u16::from_be_bytes(take_array(buf)?);
        // 0x09 is not a value marker, so an empty name followed by it can only
        // be the end of the object.
        if len == 0 && buf.first() == Some(&OBJECT_END) {
            *buf = &buf[1..];
            return Ok(props);
        }
        let key = take_string(buf, usize::from(len))?;
        props.push((key, decode_value(buf, depth)?));
    }
}

fn take_array<const N: usize>(buf: &mut &[u8]) -> Result<[u8; N], Amf0Error> {
    let (head, tail) = buf.split_first_chunk::<N>().ok_or(Amf0Error::Truncated)?;
    *buf = tail;
    Ok(*head)
}

fn take_string(buf: &mut &[u8], len: usize) -> Result<String, Amf0Error> {
    let (head, tail) = buf.split_at_checked(len).ok_or(Amf0Error::Truncated)?;
    *buf = tail;
    String::from_utf8(head.to_vec()).map_err(|_| Amf0Error::InvalidUtf8)
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn s(v: &str) -> Amf0Value {
        Amf0Value::String(v.to_owned())
    }

    #[test]
    fn roundtrip_connect_command() {
        let values = vec![
            s("connect"),
            Amf0Value::Number(1.0),
            Amf0Value::Object(vec![
                ("app".to_owned(), s("live")),
                ("tcUrl".to_owned(), s("rtmp://h/live")),
            ]),
        ];
        assert_eq!(decode_all(&encode(&values)).unwrap(), values);
    }

    #[test]
    fn decodes_ecma_array_metadata() {
        let mut buf = vec![0x08, 0, 0, 0, 2];
        for (key, value) in [("width", 1920.0f64), ("framerate", 30.0)] {
            buf.extend_from_slice(&(key.len() as u16).to_be_bytes());
            buf.extend_from_slice(key.as_bytes());
            buf.push(0x00);
            buf.extend_from_slice(&value.to_be_bytes());
        }
        buf.extend_from_slice(&[0, 0, 9]);
        let values = decode_all(&buf).unwrap();
        assert_eq!(values[0].get("framerate").unwrap().as_f64(), Some(30.0));
    }

    #[test]
    fn truncated_input_errors() {
        assert!(matches!(
            decode_all(&[0x00, 0x40]),
            Err(Amf0Error::Truncated)
        ));
    }

    #[test]
    fn unterminated_containers_are_truncated() {
        for buf in [
            &[0x03][..],
            &[0x08, 0, 0, 0, 1],
            &[0x0A, 0xFF, 0xFF, 0xFF, 0xFF],
            &[0x0C, 0xFF, 0xFF, 0xFF, 0xFF],
        ] {
            assert!(
                matches!(decode_all(buf), Err(Amf0Error::Truncated)),
                "{buf:?}"
            );
        }
    }

    #[test]
    fn unsupported_marker_errors() {
        assert!(matches!(
            decode_all(&[0x11]),
            Err(Amf0Error::UnsupportedMarker(0x11))
        ));
    }

    #[test]
    fn invalid_utf8_errors() {
        assert!(matches!(
            decode_all(&[0x02, 0, 1, 0xFF]),
            Err(Amf0Error::InvalidUtf8)
        ));
    }

    #[test]
    fn long_string_marker_decodes() {
        let buf = [0x0C, 0, 0, 0, 3, b'a', b'b', b'c'];
        assert_eq!(decode_all(&buf).unwrap(), vec![s("abc")]);
    }

    #[test]
    fn encodes_long_string_only_above_u16_max() {
        let short = encode(&[s(&"a".repeat(65535))]);
        assert_eq!(short[0], 0x02);
        let long_value = [s(&"a".repeat(65536))];
        let long = encode(&long_value);
        assert_eq!(long[0], 0x0C);
        assert_eq!(decode_all(&long).unwrap(), long_value);
    }

    #[test]
    fn deep_nesting_is_rejected_without_overflowing_the_stack() {
        // Each repetition is a strict array holding one element.
        let buf = [0x0A, 0, 0, 0, 1].repeat(100_000);
        assert!(matches!(decode_all(&buf), Err(Amf0Error::TooDeep)));
    }

    fn arb_value() -> impl Strategy<Value = Amf0Value> {
        let leaf = prop_oneof![
            any::<f64>().prop_map(Amf0Value::Number),
            any::<bool>().prop_map(Amf0Value::Boolean),
            any::<String>().prop_map(Amf0Value::String),
            Just(Amf0Value::Null),
            Just(Amf0Value::Undefined),
        ];
        leaf.prop_recursive(3, 32, 4, |inner| {
            let props = prop::collection::vec((any::<String>(), inner.clone()), 0..4);
            prop_oneof![
                props.clone().prop_map(Amf0Value::Object),
                props.prop_map(Amf0Value::EcmaArray),
                prop::collection::vec(inner, 0..4).prop_map(Amf0Value::StrictArray),
            ]
        })
    }

    fn has_nan(value: &Amf0Value) -> bool {
        match value {
            Amf0Value::Number(n) => n.is_nan(),
            Amf0Value::Object(props) | Amf0Value::EcmaArray(props) => {
                props.iter().any(|(_, v)| has_nan(v))
            }
            Amf0Value::StrictArray(items) => items.iter().any(has_nan),
            _ => false,
        }
    }

    proptest! {
        #[test]
        fn proptest_roundtrip(values in prop::collection::vec(arb_value(), 0..4)) {
            prop_assume!(!values.iter().any(has_nan));
            prop_assert_eq!(decode_all(&encode(&values)).unwrap(), values);
        }

        #[test]
        fn proptest_arbitrary_bytes_never_panic(buf in prop::collection::vec(any::<u8>(), 0..256)) {
            let _ = decode_all(&buf);
        }
    }
}
