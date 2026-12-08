//! Error text for tokens read by Go's encoding/json.

use serde_json::Value;

pub fn kind(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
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
        "in string escape code"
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
