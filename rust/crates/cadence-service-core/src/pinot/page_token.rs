//! Go `common/pinot/page_token.go`.

use cadence_api::go_json;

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
    let fields =
        go_json::token_fields(data, "pinot.PinotVisibilityPageToken", true).map_err(deser_err)?;
    let mut token = PinotVisibilityPageToken::default();
    for (field, value) in fields {
        if field.eq_ignore_ascii_case("From") && go_json::kind(value) != "null" {
            token.from = value.get().parse().map_err(|_| {
                deser_err(go_json::field_type_error(
                    value,
                    "PinotVisibilityPageToken.From",
                    "int",
                ))
            })?;
        }
    }
    Ok(token)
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
        assert_eq!(
            deserialize_page_token(b"invalid"),
            Err(PinotError::BadRequest(
                "unable to deserialize page token. err: invalid character 'i' looking for beginning of value".into()
            ))
        );
        assert_eq!(
            deserialize_page_token(br#"{"From":1,"from":2,"From":null}"#)
                .unwrap()
                .from,
            2,
        );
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
