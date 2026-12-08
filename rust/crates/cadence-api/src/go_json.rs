//! Error text for tokens read by Go's encoding/json.

use serde::de::{MapAccess, Visitor};
use serde::{Deserialize, Deserializer};
use serde_json::value::RawValue;

pub fn kind(value: &RawValue) -> &'static str {
    match value.get().as_bytes().first() {
        Some(b'n') => "null",
        Some(b't' | b'f') => "bool",
        Some(b'"') => "string",
        Some(b'[') => "array",
        Some(b'{') => "object",
        _ => "number",
    }
}

struct Fields<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Fields<'de> {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct OrderedFields;
        impl<'de> Visitor<'de> for OrderedFields {
            type Value = Fields<'de>;

            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("a JSON object")
            }

            fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
                let mut fields = Vec::new();
                while let Some(field) = map.next_entry()? {
                    fields.push(field);
                }
                Ok(Fields(fields))
            }
        }
        de.deserialize_map(OrderedFields)
    }
}

/// Go processes duplicate and case-insensitive field names in input order.
/// Keep raw values so Time and integer fields see the original JSON spelling.
pub fn token_fields<'a>(
    bytes: &'a [u8],
    go_type: &str,
    stream: bool,
) -> Result<Vec<(String, &'a RawValue)>, String> {
    let end = token_end(bytes, stream)?;
    let value =
        serde_json::from_slice::<&RawValue>(&bytes[..end]).map_err(|error| error.to_string())?;
    match kind(value) {
        "null" => Ok(Vec::new()),
        "object" => serde_json::from_str::<Fields<'a>>(value.get())
            .map(|fields| fields.0)
            .map_err(|error| error.to_string()),
        other => Err(format!(
            "json: cannot unmarshal {other} into Go value of type {go_type}"
        )),
    }
}

pub fn field_type_error(value: &RawValue, field: &str, ty: &str) -> String {
    let kind = kind(value);
    if kind == "number" && ty == "int" {
        format!(
            "json: cannot unmarshal number {} into Go struct field {field} of type {ty}",
            value.get()
        )
    } else {
        format!("json: cannot unmarshal {kind} into Go struct field {field} of type {ty}")
    }
}

/// The encoding/json scanner checks syntax before struct decoding. Scan
/// separately to retain Go's byte-level error text and first-value semantics.
fn token_end(bytes: &[u8], stream: bool) -> Result<usize, String> {
    let mut scan = Scanner {
        bytes,
        pos: 0,
        stream,
    };
    scan.space();
    if stream && scan.peek().is_none() {
        return Err("EOF".into());
    }
    let mut stack = Vec::new();
    stack.extend(scan.value()?);
    while !stack.is_empty() {
        if stack.len() > 10_000 {
            let opener = bytes[scan.pos - 1];
            return Err(invalid_character(opener, "exceeded max depth"));
        }
        let frame = stack.last_mut().expect("stack is nonempty");
        scan.space();
        match frame {
            Frame::ObjectFirst | Frame::ObjectKey => {
                if matches!(frame, Frame::ObjectFirst) && scan.take(b'}') {
                    stack.pop();
                    continue;
                }
                if !scan.take(b'"') {
                    return Err(scan.error("looking for beginning of object key string"));
                }
                scan.string()?;
                scan.space();
                if !scan.take(b':') {
                    return Err(scan.error("after object key"));
                }
                *frame = Frame::ObjectEnd;
            }
            Frame::ArrayFirst if scan.take(b']') => {
                stack.pop();
                continue;
            }
            Frame::ArrayFirst => *frame = Frame::ArrayEnd,
            Frame::ObjectEnd => {
                if scan.take(b'}') {
                    stack.pop();
                } else if scan.take(b',') {
                    *frame = Frame::ObjectKey;
                } else {
                    return Err(scan.error("after object key:value pair"));
                }
                continue;
            }
            Frame::ArrayEnd => {
                if scan.take(b']') {
                    stack.pop();
                    continue;
                }
                if !scan.take(b',') {
                    return Err(scan.error("after array element"));
                }
            }
        }
        scan.space();
        stack.extend(scan.value()?);
    }
    let end = scan.pos;
    if !stream {
        scan.space();
        if scan.peek().is_some() {
            return Err(scan.error("after top-level value"));
        }
    }
    Ok(end)
}

enum Frame {
    ObjectFirst,
    ObjectKey,
    ObjectEnd,
    ArrayFirst,
    ArrayEnd,
}

struct Scanner<'a> {
    bytes: &'a [u8],
    pos: usize,
    stream: bool,
}

impl Scanner<'_> {
    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn take(&mut self, expected: u8) -> bool {
        if self.peek() != Some(expected) {
            return false;
        }
        self.pos += 1;
        true
    }

    fn space(&mut self) {
        while matches!(self.peek(), Some(b' ' | b'\t' | b'\r' | b'\n')) {
            self.pos += 1;
        }
    }

    fn error(&self, context: &str) -> String {
        match self.peek() {
            Some(byte) => invalid_character(byte, context),
            None if self.stream => "unexpected EOF".into(),
            None => "unexpected end of JSON input".into(),
        }
    }

    fn value(&mut self) -> Result<Option<Frame>, String> {
        let literal: &str = match self.peek() {
            Some(b'{') => {
                self.pos += 1;
                return Ok(Some(Frame::ObjectFirst));
            }
            Some(b'[') => {
                self.pos += 1;
                return Ok(Some(Frame::ArrayFirst));
            }
            Some(b'"') => {
                self.pos += 1;
                self.string()?;
                return Ok(None);
            }
            Some(b'-' | b'0'..=b'9') => {
                self.number()?;
                return Ok(None);
            }
            Some(b'n') => "null",
            Some(b't') => "true",
            Some(b'f') => "false",
            _ => return Err(self.error("looking for beginning of value")),
        };
        for expected in literal.bytes() {
            if !self.take(expected) {
                return Err(self.error(&format!(
                    "in literal {literal} (expecting '{}')",
                    char::from(expected),
                )));
            }
        }
        Ok(None)
    }

    fn string(&mut self) -> Result<(), String> {
        while let Some(byte) = self.peek() {
            match byte {
                b'"' => {
                    self.pos += 1;
                    return Ok(());
                }
                b'\\' => {
                    self.pos += 1;
                    match self.peek() {
                        Some(b'b' | b'f' | b'n' | b'r' | b't' | b'\\' | b'/' | b'"') => {}
                        Some(b'u') => {
                            self.pos += 1;
                            for _ in 0..4 {
                                if !self.peek().is_some_and(|b| b.is_ascii_hexdigit()) {
                                    return Err(self.error("in \\u hexadecimal character escape"));
                                }
                                self.pos += 1;
                            }
                            continue;
                        }
                        _ => return Err(self.error("in string escape code")),
                    }
                }
                0..=31 => return Err(self.error("in string literal")),
                _ => {}
            }
            self.pos += 1;
        }
        Err(self.error("in string literal"))
    }

    fn digits(&mut self, context: &str) -> Result<(), String> {
        let start = self.pos;
        while self.peek().is_some_and(|byte| byte.is_ascii_digit()) {
            self.pos += 1;
        }
        if self.pos == start {
            return Err(self.error(context));
        }
        Ok(())
    }

    fn number(&mut self) -> Result<(), String> {
        self.take(b'-');
        if !self.take(b'0') {
            self.digits("in numeric literal")?;
        }
        if self.take(b'.') {
            self.digits("after decimal point in numeric literal")?;
        }
        if self.take(b'e') || self.take(b'E') {
            if !self.take(b'+') {
                self.take(b'-');
            }
            self.digits("in exponent of numeric literal")?;
        }
        Ok(())
    }
}

fn invalid_character(byte: u8, context: &str) -> String {
    let quote = match byte {
        b'\'' => "'\\''".into(),
        b'"' => "'\"'".into(),
        b'\\' => "'\\\\'".into(),
        b'\n' => "'\\n'".into(),
        b'\r' => "'\\r'".into(),
        b'\t' => "'\\t'".into(),
        7 => "'\\a'".into(),
        8 => "'\\b'".into(),
        11 => "'\\v'".into(),
        12 => "'\\f'".into(),
        32..=126 | 0xa1..=0xac | 0xae..=0xff => format!("'{}'", char::from(byte)),
        0..=31 | 127 => format!("'\\x{byte:02x}'"),
        _ => format!("'\\u{byte:04x}'"),
    };
    format!("invalid character {quote} {context}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_reader_reports_go_syntax_errors() {
        for (token, stream, expected) in [
            (
                &b"{x"[..],
                false,
                "invalid character 'x' looking for beginning of object key string",
            ),
            (&b"{\"Time\":"[..], false, "unexpected end of JSON input"),
            (
                &b"{}x"[..],
                false,
                "invalid character 'x' after top-level value",
            ),
            (
                &b"nope"[..],
                false,
                "invalid character 'o' in literal null (expecting 'u')",
            ),
            (&b"{"[..], true, "unexpected EOF"),
            (&b" "[..], true, "EOF"),
        ] {
            assert_eq!(token_fields(token, "Token", stream).unwrap_err(), expected);
        }
    }
}
