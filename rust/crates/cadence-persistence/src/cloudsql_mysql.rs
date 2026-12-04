//! Port of Go `common/persistence/sql/sqlplugin/cloudsql-mysql/plugin.go`
//! configuration logic: connector options (`iamAuthN`, `ipType`), DSN
//! attributes and the DSN user/service-account resolution.
//!
//! The Go plugin dials through `cloud.google.com/go/cloudsqlconn`; once
//! connected it behaves exactly like the MySQL plugin.

use std::collections::{BTreeMap, HashMap};

/// Go `PluginName`.
pub const PLUGIN_NAME: &str = "cloudsql-mysql";
const ISOLATION_LEVEL_ATTR_NAME: &str = "transaction_isolation";
const ISOLATION_LEVEL_ATTR_NAME_LEGACY: &str = "tx_isolation";
const DEFAULT_ISOLATION_LEVEL: &str = "'READ-COMMITTED'";

const EXCLUDED_DSN_ATTRS: [&str; 2] = ["iamAuthN", "ipType"];
const DSN_ATTR_OVERRIDES: [(&str, &str); 3] = [
    ("parseTime", "true"),
    ("clientFoundRows", "true"),
    ("multiStatements", "true"),
];

/// Go `getOptions`: `cloudsqlconn.WithIAMAuthN()` or empty options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthOption {
    IamAuthN,
    None,
}

/// Go `getDialOptions`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IpType {
    Private,
    Public,
    Psc,
}

pub fn get_options(connect_attributes: &HashMap<String, String>) -> Result<AuthOption, String> {
    match connect_attributes.get("iamAuthN").map(String::as_str) {
        None | Some("") | Some("true") => Ok(AuthOption::IamAuthN),
        Some("false") => Ok(AuthOption::None),
        Some(_) => Err("invalid iamAuthN value".into()),
    }
}

pub fn get_dial_options(connect_attributes: &HashMap<String, String>) -> Result<IpType, String> {
    match connect_attributes.get("ipType").map(String::as_str) {
        None => Ok(IpType::Psc),
        Some("private") => Ok(IpType::Private),
        Some("public") => Ok(IpType::Public),
        Some("psc") => Ok(IpType::Psc),
        Some(_) => Err("invalid ipType".into()),
    }
}

/// Go `sanitizeAttr`.
fn sanitize_attr(inkey: &str, invalue: &str) -> (String, String) {
    let key = inkey.trim().to_lowercase();
    let mut value = invalue.trim().to_lowercase();
    match key.as_str() {
        ISOLATION_LEVEL_ATTR_NAME | ISOLATION_LEVEL_ATTR_NAME_LEGACY => {
            // Go indexes value[0] (panics on empty); keep the quote rule.
            if !value.starts_with('\'') {
                value = format!("'{value}'");
            }
            (key, value)
        }
        _ => (inkey.to_string(), invalue.to_string()),
    }
}

/// Go `buildDSNAttrs`. Go iterates a map (random order); a sorted order is
/// used here, which is one of the orders Go may produce.
pub fn build_dsn_attrs(connect_attributes: &HashMap<String, String>) -> String {
    let mut attrs: BTreeMap<String, String> = BTreeMap::new();
    for (k, v) in connect_attributes {
        if EXCLUDED_DSN_ATTRS.contains(&k.as_str()) {
            continue;
        }
        let (k1, v1) = sanitize_attr(k, v);
        attrs.insert(k1, v1);
    }
    if !attrs.contains_key(ISOLATION_LEVEL_ATTR_NAME)
        && !attrs.contains_key(ISOLATION_LEVEL_ATTR_NAME_LEGACY)
    {
        attrs.insert(
            ISOLATION_LEVEL_ATTR_NAME.into(),
            DEFAULT_ISOLATION_LEVEL.into(),
        );
    }
    for (k, v) in DSN_ATTR_OVERRIDES {
        attrs.insert(k.into(), v.into());
    }
    let joined = attrs
        .iter()
        .map(|(k, v)| format!("{k}={v}"))
        .collect::<Vec<_>>()
        .join("&");
    path_escape(&joined)
}

/// Go `url.PathEscape`.
fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        let keep = b.is_ascii_alphanumeric()
            || matches!(
                b,
                b'-' | b'_'
                    | b'.'
                    | b'~'
                    | b'$'
                    | b'&'
                    | b'+'
                    | b','
                    | b'/'
                    | b':'
                    | b';'
                    | b'='
                    | b'@'
            );
        if keep {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}

/// Go `getServiceAccountUsername`, with the GCE probe injected.
pub fn service_account_username(
    on_gce: bool,
    metadata_email: impl FnOnce() -> Result<String, String>,
) -> Result<String, String> {
    if !on_gce {
        return Err("missing User".into());
    }
    let email = metadata_email()?;
    let username = email.split_once('@').map_or(email.as_str(), |(u, _)| u);
    if username.is_empty() {
        return Err("missing User".into());
    }
    Ok(username.to_string())
}

/// Go `buildDSN`: `%s@%v(%v)/%s[?attrs]`.
pub fn build_dsn(
    user: &str,
    password: &str,
    driver_name: &str,
    connect_addr: &str,
    database_name: &str,
    connect_attributes: &HashMap<String, String>,
    service_account: impl FnOnce() -> Result<String, String>,
) -> Result<String, String> {
    let attrs = build_dsn_attrs(connect_attributes);
    let mut user_and_password = if user.is_empty() {
        service_account()?
    } else {
        user.to_string()
    };
    if !password.is_empty() {
        user_and_password.push(':');
        user_and_password.push_str(password);
    }
    let mut dsn = format!("{user_and_password}@{driver_name}({connect_addr})/{database_name}");
    if !attrs.is_empty() {
        dsn.push('?');
        dsn.push_str(&attrs);
    }
    Ok(dsn)
}

/// Validates a `cloudsql-mysql` SQL config the way Go's `createDB` does
/// before dialing (`registerDriver` then `buildDSN`).
pub fn validate(
    user: &str,
    connect_attributes: &HashMap<String, String>,
) -> Result<(AuthOption, IpType), String> {
    let ip = get_dial_options(connect_attributes)?;
    let auth = get_options(connect_attributes)?;
    if user.is_empty() {
        service_account_username(false, || Err(String::new()))?;
    }
    Ok((auth, ip))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn attrs(pairs: &[(&str, &str)]) -> HashMap<String, String> {
        pairs
            .iter()
            .map(|(k, v)| (k.to_string(), v.to_string()))
            .collect()
    }

    #[test]
    fn options_match_go() {
        assert_eq!(get_options(&attrs(&[])), Ok(AuthOption::IamAuthN));
        assert_eq!(
            get_options(&attrs(&[("iamAuthN", "")])),
            Ok(AuthOption::IamAuthN)
        );
        assert_eq!(
            get_options(&attrs(&[("iamAuthN", "false")])),
            Ok(AuthOption::None)
        );
        assert_eq!(
            get_options(&attrs(&[("iamAuthN", "x")])),
            Err("invalid iamAuthN value".into())
        );
        assert_eq!(get_dial_options(&attrs(&[])), Ok(IpType::Psc));
        assert_eq!(
            get_dial_options(&attrs(&[("ipType", "public")])),
            Ok(IpType::Public)
        );
        assert_eq!(
            get_dial_options(&attrs(&[("ipType", "private")])),
            Ok(IpType::Private)
        );
        assert_eq!(
            get_dial_options(&attrs(&[("ipType", "")])),
            Err("invalid ipType".into())
        );
    }

    #[test]
    fn dsn_matches_go() {
        let a = attrs(&[
            ("iamAuthN", "true"),
            ("ipType", "psc"),
            ("tx_isolation", "read-committed"),
        ]);
        let dsn = build_dsn(
            "u",
            "p",
            "cloudsql-mysql-1",
            "proj:reg:inst",
            "db",
            &a,
            || unreachable!(),
        )
        .unwrap();
        assert_eq!(
            dsn,
            "u:p@cloudsql-mysql-1(proj:reg:inst)/db?clientFoundRows=true&multiStatements=true&parseTime=true&tx_isolation=%27read-committed%27"
        );
        let dsn = build_dsn("", "", "d", "a", "db", &attrs(&[]), || Ok("svc".into())).unwrap();
        assert!(dsn.starts_with("svc@d(a)/db?"));
        assert!(dsn.contains("transaction_isolation=%27READ-COMMITTED%27"));
    }

    #[test]
    fn service_account_matches_go() {
        assert_eq!(
            service_account_username(false, || unreachable!()),
            Err("missing User".into())
        );
        assert_eq!(
            service_account_username(true, || Ok("me@x.iam".into())),
            Ok("me".into())
        );
        assert_eq!(
            service_account_username(true, || Ok("@x".into())),
            Err("missing User".into())
        );
    }
}
