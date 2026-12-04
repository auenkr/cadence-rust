//! Port of Go `common/pinot` (client, page token, query validator, response
//! parsing) and `common/persistence/pinot` (pinot visibility store: query
//! builder, Kafka `PinotMessage` payloads, read operations).
//!
//! Pinot ingests visibility records directly from Kafka; Cadence writes JSON
//! payloads to the `pinot-visibility` producer topic and reads through the
//! Pinot broker SQL endpoint.

pub mod client;
pub mod go_json;
pub mod message;
pub mod page_token;
pub mod query;
pub mod response;
pub mod store;
pub mod validator;

/// Go `constants.PinotVisibilityStoreName`.
pub const PINOT_VISIBILITY_STORE_NAME: &str = "pinot-visibility";
/// Go `constants.PinotVisibilityAppName` (Kafka producer application).
pub const PINOT_VISIBILITY_APP_NAME: &str = "pinot-visibility";
/// Go `constants.VisibilityModePinot`.
pub const VISIBILITY_MODE_PINOT: &str = "pinot";
/// Go `constants.PinotPersistenceName`.
pub const PINOT_PERSISTENCE_NAME: &str = "pinot";

/// Error classes mirroring the Go error types (`types.BadRequestError`,
/// `types.InternalServiceError`, plain `error`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PinotError {
    BadRequest(String),
    Internal(String),
    /// A plain Go `error` (surfaced by the frontend as an internal error).
    Other(String),
}

impl std::fmt::Display for PinotError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            PinotError::BadRequest(m) | PinotError::Internal(m) | PinotError::Other(m) => {
                f.write_str(m)
            }
        }
    }
}

impl std::error::Error for PinotError {}
