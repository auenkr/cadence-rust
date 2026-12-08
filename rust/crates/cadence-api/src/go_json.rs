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
    let value = if stream {
        serde_json::Deserializer::from_slice(bytes)
            .into_iter::<&RawValue>()
            .next()
            .ok_or("EOF")?
    } else {
        serde_json::from_slice::<&RawValue>(bytes)
    }
    .map_err(|error| syntax_error(bytes, &error, stream))?;
    match kind(value) {
        "null" => Ok(Vec::new()),
        "object" => serde_json::from_str::<Fields<'a>>(value.get())
            .map(|fields| fields.0)
            .map_err(|error| syntax_error(value.get().as_bytes(), &error, stream)),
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

/// Translate a serde JSON syntax failure at the same byte position used by
/// encoding/json's scanner. Decoder.Decode distinguishes an empty stream
/// (EOF) from a truncated value (unexpected EOF).
pub fn syntax_error(bytes: &[u8], error: &serde_json::Error, stream: bool) -> String {
    if error.is_eof() {
        return if stream {
            "unexpected EOF"
        } else {
            "unexpected end of JSON input"
        }
        .into();
    }
    let message = error.to_string();
    let line_start = bytes
        .split_inclusive(|b| *b == b'\n')
        .take(error.line().saturating_sub(1))
        .map(<[u8]>::len)
        .sum::<usize>();
    let offset = line_start + error.column().saturating_sub(1);
    let Some(&byte) = bytes.get(offset) else {
        return message;
    };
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
        32..=126 => format!("'{}'", char::from(byte)),
        _ => format!("'\\x{byte:02x}'"),
    };
    let context = if message.starts_with("key must be a string") {
        "looking for beginning of object key string"
    } else if message.starts_with("expected `:`") {
        "after object key"
    } else if message.starts_with("expected `,` or `}`") {
        "after object key:value pair"
    } else if message.starts_with("expected `,` or `]`") {
        "after array element"
    } else if message.starts_with("trailing comma") {
        if byte == b'}' {
            "looking for beginning of object key string"
        } else {
            "looking for beginning of value"
        }
    } else if message.starts_with("trailing characters") {
        "after top-level value"
    } else if message.starts_with("invalid escape") {
        if bytes[..offset].iter().rev().position(|b| *b == b'\\').is_some_and(|distance| {
            distance <= 4 && bytes.get(offset - distance + 1) == Some(&b'u')
        }) {
            "in \\u hexadecimal character escape"
        } else {
            "in string escape code"
        }
    } else if message.starts_with("control character") {
        "in string literal"
    } else if message.starts_with("expected ident") {
        let prefix = &bytes[..offset];
        for literal in ["true", "false", "null"] {
            for consumed in (1..literal.len()).rev() {
                if prefix.ends_with(&literal.as_bytes()[..consumed]) {
                    return format!(
                        "invalid character {quote} in literal {literal} (expecting '{}')",
                        char::from(literal.as_bytes()[consumed])
                    );
                }
            }
        }
        "looking for beginning of value"
    } else {
        "looking for beginning of value"
    };
    format!("invalid character {quote} {context}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn token_reader_reports_go_syntax_errors() {
        for (token, stream, expected) in [
            (&b"{x"[..], false, "invalid character 'x' looking for beginning of object key string"),
            (&b"{\"Time\":"[..], false, "unexpected end of JSON input"),
            (&b"{}x"[..], false, "invalid character 'x' after top-level value"),
            (&b"nope"[..], false, "invalid character 'o' in literal null (expecting 'u')"),
            (&b"{"[..], true, "unexpected EOF"),
            (&b" "[..], true, "EOF"),
        ] {
            assert_eq!(token_fields(token, "Token", stream).unwrap_err(), expected);
        }
    }
}
