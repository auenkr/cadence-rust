//! Domain deprecation workflow parameters from Go `domaindeprecation/entities.go`.

use serde::{Deserialize, Serialize};

use crate::sdk::converter::null_as_default;

/// Go `DomainDeprecationParams`. Its JSON keys are the snake_case tags below,
/// and missing keys decode to zero values as they do in Go.
#[derive(Clone, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct DomainDeprecationParams {
    #[serde(deserialize_with = "null_as_default")]
    pub domain_name: String,
    #[serde(deserialize_with = "null_as_default")]
    pub security_token: String,
    #[serde(deserialize_with = "null_as_default")]
    pub force: bool,
}

pub(super) fn decode_params(input: &[u8]) -> Result<DomainDeprecationParams, serde_json::Error> {
    crate::sdk::converter::decode::<Option<_>>(input).map(Option::unwrap_or_default)
}

#[cfg(test)]
mod tests {
    use super::DomainDeprecationParams;

    #[test]
    fn encodes_go_snake_case_keys_in_declaration_order() {
        let params = DomainDeprecationParams {
            domain_name: "orders".into(),
            security_token: "token".into(),
            force: true,
        };
        assert_eq!(
            serde_json::to_string(&params).unwrap(),
            r#"{"domain_name":"orders","security_token":"token","force":true}"#
        );
    }

    #[test]
    fn missing_keys_decode_to_zero_values() {
        let params: DomainDeprecationParams =
            serde_json::from_str(r#"{"domain_name":"x"}"#).unwrap();
        assert_eq!(params.domain_name, "x");
        assert_eq!(params.security_token, "");
        assert!(!params.force);
    }

    #[test]
    fn null_input_and_fields_decode_to_go_zero_values() {
        for input in [
            b"null".as_slice(),
            br#"{"domain_name":null,"security_token":null,"force":null}"#,
        ] {
            assert_eq!(
                super::decode_params(input).unwrap(),
                DomainDeprecationParams::default()
            );
        }
    }
}
