//! Hand-rolled protobuf wire format.
//!
//! The Gemini web app's WebChannel transport (`v1/processSession`) carries raw
//! protobuf inside a url-encoded form field, and answers with base64 protobuf
//! chunks. Pulling `prost` in for a dozen messages would add a build dependency
//! and a codegen step for no gain: the wire format is two primitives (varint and
//! length-delimited), so this module implements exactly those.
//!
//! Nothing here knows about the Gemini protocol; field numbers live at the call
//! sites in [`super::wc`].

use base64::Engine as _;

/// Minimal protobuf writer.
#[derive(Debug, Default, Clone)]
pub struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    pub fn new() -> Self {
        Self::default()
    }

    fn key(&mut self, field: u32, wire_type: u64) {
        self.varint_raw((u64::from(field) << 3) | wire_type);
    }

    fn varint_raw(&mut self, mut value: u64) {
        while value >= 0x80 {
            self.buf.push((value as u8 & 0x7f) | 0x80);
            value >>= 7;
        }
        self.buf.push(value as u8);
    }

    /// `field: value` with wire type 0.
    pub fn varint(&mut self, field: u32, value: u64) -> &mut Self {
        self.key(field, 0);
        self.varint_raw(value);
        self
    }

    /// `field: <raw bytes>` with wire type 2 (length-delimited).
    pub fn bytes(&mut self, field: u32, value: &[u8]) -> &mut Self {
        self.key(field, 2);
        self.varint_raw(value.len() as u64);
        self.buf.extend_from_slice(value);
        self
    }

    /// `field: <utf-8 string>` with wire type 2.
    pub fn string(&mut self, field: u32, value: &str) -> &mut Self {
        self.bytes(field, value.as_bytes())
    }

    /// `field: <nested message>` with wire type 2.
    pub fn message(&mut self, field: u32, body: &Writer) -> &mut Self {
        self.bytes(field, &body.buf)
    }

    /// `field: <packed varints>` with wire type 2.
    pub fn packed_varints(&mut self, field: u32, values: &[u64]) -> &mut Self {
        let mut packed = Writer::new();
        for value in values {
            packed.varint_raw(*value);
        }
        self.bytes(field, &packed.buf)
    }

    pub fn into_vec(self) -> Vec<u8> {
        self.buf
    }

    pub fn as_slice(&self) -> &[u8] {
        &self.buf
    }

    /// Standard base64 with padding — what the form field expects (`%3D`, `%2F`).
    pub fn to_base64(&self) -> String {
        base64::engine::general_purpose::STANDARD.encode(&self.buf)
    }
}

/// One decoded protobuf field value.
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    Varint(u64),
    Bytes(Vec<u8>),
    Fixed32(u32),
    Fixed64(u64),
}

impl Value {
    pub fn as_str(&self) -> Option<String> {
        match self {
            Self::Bytes(b) => String::from_utf8(b.clone()).ok(),
            _ => None,
        }
    }

    pub fn as_bytes(&self) -> Option<&[u8]> {
        match self {
            Self::Bytes(b) => Some(b),
            _ => None,
        }
    }

    pub fn as_u64(&self) -> Option<u64> {
        match self {
            Self::Varint(v) => Some(*v),
            _ => None,
        }
    }
}

fn read_varint(buf: &[u8], at: &mut usize) -> Option<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *buf.get(*at)?;
        *at += 1;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
        shift += 7;
        if shift > 63 {
            return None;
        }
    }
}

/// Decode a message into `(field number, value)` pairs in wire order.
/// `None` when the buffer is not valid protobuf.
pub fn parse(buf: &[u8]) -> Option<Vec<(u32, Value)>> {
    let mut out = Vec::new();
    let mut at = 0usize;
    while at < buf.len() {
        let key = read_varint(buf, &mut at)?;
        let field = u32::try_from(key >> 3).ok()?;
        if field == 0 {
            return None;
        }
        match key & 7 {
            0 => out.push((field, Value::Varint(read_varint(buf, &mut at)?))),
            2 => {
                let len = usize::try_from(read_varint(buf, &mut at)?).ok()?;
                let end = at.checked_add(len)?;
                let slice = buf.get(at..end)?;
                out.push((field, Value::Bytes(slice.to_vec())));
                at = end;
            }
            5 => {
                let slice = buf.get(at..at + 4)?;
                out.push((
                    field,
                    Value::Fixed32(u32::from_le_bytes(slice.try_into().ok()?)),
                ));
                at += 4;
            }
            1 => {
                let slice = buf.get(at..at + 8)?;
                out.push((
                    field,
                    Value::Fixed64(u64::from_le_bytes(slice.try_into().ok()?)),
                ));
                at += 8;
            }
            _ => return None,
        }
    }
    Some(out)
}

/// Walk `path` of field numbers, e.g. `[2, 7, 1]` for `msg.2.7.1`.
/// Nested messages are re-parsed per step, so the value is owned.
fn walk_owned(fields: &[(u32, Value)], path: &[u32]) -> Option<Value> {
    let (first, rest) = path.split_first()?;
    let value = fields
        .iter()
        .find(|(f, _)| f == first)
        .map(|(_, v)| v)?
        .clone();
    if rest.is_empty() {
        return Some(value);
    }
    let nested = parse(value.as_bytes()?)?;
    walk_owned(&nested, rest)
}

/// String at a field path, e.g. `["2","7","1"]`.
pub fn at_string(fields: &[(u32, Value)], path: &[u32]) -> Option<String> {
    walk_owned(fields, path)?.as_str().filter(|s| !s.is_empty())
}

/// Varint at a field path.
pub fn at_u64(fields: &[(u32, Value)], path: &[u32]) -> Option<u64> {
    walk_owned(fields, path)?.as_u64()
}

/// Every length-delimited child that decodes as UTF-8, depth-first, bounded.
pub fn strings(fields: &[(u32, Value)], depth: u32, out: &mut Vec<String>) {
    if depth > 8 {
        return;
    }
    for (_, value) in fields {
        let Some(bytes) = value.as_bytes() else {
            continue;
        };
        if let Ok(text) = std::str::from_utf8(bytes) {
            // Printable text is a leaf; anything else may be a nested message.
            if !text.is_empty()
                && text
                    .chars()
                    .all(|c| !c.is_control() || c == '\n' || c == '\t')
            {
                out.push(text.to_owned());
                continue;
            }
        }
        if let Some(nested) = parse(bytes) {
            strings(&nested, depth + 1, out);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn varint_roundtrip() {
        let mut w = Writer::new();
        w.varint(1, 1).varint(80, 3).varint(81, 1);
        assert_eq!(
            w.as_slice(),
            &[0x08, 0x01, 0x80, 0x05, 0x03, 0x88, 0x05, 0x01]
        );
        let fields = parse(w.as_slice()).unwrap();
        assert_eq!(at_u64(&fields, &[1]), Some(1));
        assert_eq!(at_u64(&fields, &[80]), Some(3));
        assert_eq!(at_u64(&fields, &[81]), Some(1));
    }

    #[test]
    fn nested_string_path() {
        let mut inner = Writer::new();
        inner.string(1, "hello");
        let mut mid = Writer::new();
        mid.message(9, &inner);
        let mut root = Writer::new();
        root.message(2, &mid);
        let fields = parse(root.as_slice()).unwrap();
        assert_eq!(at_string(&fields, &[2, 9, 1]).as_deref(), Some("hello"));
        assert_eq!(at_string(&fields, &[2, 9, 2]), None);
    }

    #[test]
    fn packed_varints_decode() {
        let mut w = Writer::new();
        w.packed_varints(31, &[4, 27, 28, 16, 19, 12]);
        let fields = parse(w.as_slice()).unwrap();
        let payload = fields[0].1.as_bytes().unwrap();
        let mut at = 0usize;
        let mut values = Vec::new();
        while at < payload.len() {
            values.push(read_varint(payload, &mut at).unwrap());
        }
        assert_eq!(values, vec![4, 27, 28, 16, 19, 12]);
    }

    #[test]
    fn rejects_truncated() {
        assert!(parse(&[0x0a, 0x05, 0x01]).is_none());
        assert!(parse(&[0x00]).is_none());
    }
}
