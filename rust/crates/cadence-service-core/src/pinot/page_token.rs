//! Go `common/pinot/page_token.go`.

use serde_json::Value;

use super::PinotError;

/// Go `PinotVisibilityPageToken`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct PinotVisibilityPageToken {
    pub from: i64,
}

fn deser_err(e: impl std::fmt::Display) -> PinotError {
    PinotError::BadRequest(format!("unable to deserialize page token. err: {e}"))
}

/// Go `DeserializePageToken` (`json.Decoder` with `UseNumber`: first JSON
/// value only, case-insensitive field match, `From` must be an integer).
pub fn deserialize_page_token(data: &[u8]) -> Result<PinotVisibilityPageToken, PinotError> {
    let mut stream = serde_json::Deserializer::from_slice(data).into_iter::<Value>();
    let value = match stream.next() {
        Some(Ok(v)) => v,
        Some(Err(e)) => return Err(deser_err(e)),
        None => return Err(deser_err("EOF")),
    };
    let mut token = PinotVisibilityPageToken::default();
    match value {
        Value::Null => {}
        Value::Object(m) => {
            let field = m.get("From").or_else(|| {
                m.iter()
                    .find(|(k, _)| k.eq_ignore_ascii_case("from"))
                    .map(|(_, v)| v)
            });
            match field {
                None | Some(Value::Null) => {}
                Some(Value::Number(n)) => {
                    token.from = n.as_i64().ok_or_else(|| {
                        deser_err(format!(
                            "json: cannot unmarshal number {n} into Go struct field PinotVisibilityPageToken.From of type int"
                        ))
                    })?;
                }
                Some(other) => {
                    return Err(deser_err(format!(
                        "json: cannot unmarshal {} into Go struct field PinotVisibilityPageToken.From of type int",
                        json_kind(other)
                    )))
                }
            }
        }
        other => {
            return Err(deser_err(format!(
                "json: cannot unmarshal {} into Go value of type pinot.PinotVisibilityPageToken",
                json_kind(&other)
            )))
        }
    }
    Ok(token)
}

fn json_kind(v: &Value) -> &'static str {
    match v {
        Value::Null => "null",
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

/// Go `SerializePageToken`.
pub fn serialize_page_token(token: &PinotVisibilityPageToken) -> Vec<u8> {
    format!("{{\"From\":{}}}", token.from).into_bytes()
}

/// Go `GetNextPageToken`.
pub fn get_next_page_token(token: &[u8]) -> Result<PinotVisibilityPageToken, PinotError> {
    if token.is_empty() {
        Ok(PinotVisibilityPageToken::default())
    } else {
        deserialize_page_token(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go page_token_test.go
    #[test]
    fn deserialize_page_token_cases() {
        assert_eq!(deserialize_page_token(br#"{"From":10}"#).unwrap().from, 10);
        assert!(matches!(
            deserialize_page_token(b"invalid"),
            Err(PinotError::BadRequest(_))
        ));
        assert_eq!(deserialize_page_token(br#"{"from":3}"#).unwrap().from, 3);
        assert_eq!(deserialize_page_token(b"null").unwrap().from, 0);
    }

    #[test]
    fn serialize_round_trip() {
        let t = PinotVisibilityPageToken { from: 10 };
        let data = serialize_page_token(&t);
        assert_eq!(data, br#"{"From":10}"#);
        assert_eq!(deserialize_page_token(&data).unwrap(), t);
    }

    #[test]
    fn next_page_token_empty_is_default() {
        assert_eq!(get_next_page_token(&[]).unwrap().from, 0);
        assert_eq!(get_next_page_token(br#"{"From":5}"#).unwrap().from, 5);
    }
}
