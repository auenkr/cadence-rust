//! Go `common/reconciliation/invariant` types and invariant manager.
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use super::entity::AnyEntity;

pub type BoxFut<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

pub const CHECK_RESULT_TYPE_FAILED: &str = "failed";
pub const CHECK_RESULT_TYPE_CORRUPTED: &str = "corrupted";
pub const CHECK_RESULT_TYPE_HEALTHY: &str = "healthy";
pub const FIX_RESULT_TYPE_SKIPPED: &str = "skipped";
pub const FIX_RESULT_TYPE_FIXED: &str = "fixed";
pub const FIX_RESULT_TYPE_FAILED: &str = "failed";

pub const HISTORY_EXISTS: &str = "history_exists";
pub const INACTIVE_DOMAIN_EXISTS: &str = "inactive_domain_exists";
pub const OPEN_CURRENT_EXECUTION: &str = "open_current_execution";
pub const CONCRETE_EXECUTION_EXISTS: &str = "concrete_execution_exists";
pub const STALE_WORKFLOW: &str = "stale_workflow";
pub const TIMER_INVALID: &str = "TimerInvalid";
pub const HISTORY_INVALID: &str = "history_invalid";
pub const MISMATCHED_RECORDS: &str = "mismatched_records";

/// Go `invariant.CheckResultType` (string enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CheckResultType {
    #[serde(rename = "failed")]
    Failed,
    #[serde(rename = "corrupted")]
    Corrupted,
    #[serde(rename = "healthy", alias = "")]
    Healthy,
}

/// Go `invariant.FixResultType` (string enum).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum FixResultType {
    #[serde(rename = "skipped")]
    Skipped,
    #[serde(rename = "fixed")]
    Fixed,
    #[serde(rename = "failed")]
    Failed,
}

/// Go `invariant.Collection` (int, enumer names `CollectionMutableState`..).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(from = "i32", into = "i32")]
pub enum Collection {
    MutableState,
    History,
    Domain,
    Stale,
    Unknown(i32),
}

impl From<i32> for Collection {
    fn from(v: i32) -> Self {
        match v {
            0 => Collection::MutableState,
            1 => Collection::History,
            2 => Collection::Domain,
            3 => Collection::Stale,
            o => Collection::Unknown(o),
        }
    }
}

impl From<Collection> for i32 {
    fn from(c: Collection) -> i32 {
        match c {
            Collection::MutableState => 0,
            Collection::History => 1,
            Collection::Domain => 2,
            Collection::Stale => 3,
            Collection::Unknown(o) => o,
        }
    }
}

impl Collection {
    /// Go `CollectionString` (case-insensitive, enumer generated).
    pub fn parse(s: &str) -> Result<Self, String> {
        match s.to_ascii_lowercase().as_str() {
            "collectionmutablestate" => Ok(Collection::MutableState),
            "collectionhistory" => Ok(Collection::History),
            "collectiondomain" => Ok(Collection::Domain),
            "collectionstale" => Ok(Collection::Stale),
            _ => Err(format!("{s} does not belong to Collection values")),
        }
    }
    pub fn name(&self) -> String {
        match self {
            Collection::MutableState => "CollectionMutableState".into(),
            Collection::History => "CollectionHistory".into(),
            Collection::Domain => "CollectionDomain".into(),
            Collection::Stale => "CollectionStale".into(),
            Collection::Unknown(o) => format!("Collection({o})"),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CheckResult {
    #[serde(rename = "CheckResultType")]
    pub check_result_type: CheckResultType,
    #[serde(rename = "InvariantName")]
    pub invariant_name: String,
    #[serde(rename = "Info")]
    pub info: String,
    #[serde(rename = "InfoDetails")]
    pub info_details: String,
}

impl Default for CheckResult {
    fn default() -> Self {
        Self::new(CheckResultType::Healthy, "", "", "")
    }
}

impl CheckResult {
    pub fn new(
        t: CheckResultType,
        name: &str,
        info: impl Into<String>,
        details: impl Into<String>,
    ) -> Self {
        Self {
            check_result_type: t,
            invariant_name: name.into(),
            info: info.into(),
            info_details: details.into(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct FixResult {
    #[serde(rename = "FixResultType")]
    pub fix_result_type: FixResultType,
    #[serde(rename = "InvariantName")]
    pub invariant_name: String,
    #[serde(rename = "CheckResult", serialize_with = "serialize_fix_check_result")]
    pub check_result: CheckResult,
    #[serde(rename = "Info")]
    pub info: String,
    #[serde(rename = "InfoDetails")]
    pub info_details: String,
}

impl FixResult {
    pub fn new(
        t: FixResultType,
        name: &str,
        info: impl Into<String>,
        details: impl Into<String>,
    ) -> Self {
        Self {
            fix_result_type: t,
            invariant_name: name.into(),
            check_result: CheckResult::default(),
            info: info.into(),
            info_details: details.into(),
        }
    }
}

fn serialize_fix_check_result<S: serde::Serializer>(
    check: &CheckResult,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    use serde::ser::SerializeStruct;

    if *check != CheckResult::default() {
        return check.serialize(serializer);
    }
    // Go FixResult embeds a zero-valued CheckResult when no check was attached.
    let mut fields = serializer.serialize_struct("CheckResult", 4)?;
    fields.serialize_field("CheckResultType", "")?;
    fields.serialize_field("InvariantName", "")?;
    fields.serialize_field("Info", "")?;
    fields.serialize_field("InfoDetails", "")?;
    fields.end()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagerCheckResult {
    #[serde(rename = "CheckResultType")]
    pub check_result_type: CheckResultType,
    #[serde(rename = "DeterminingInvariantType")]
    pub determining_invariant_type: Option<String>,
    #[serde(rename = "CheckResults")]
    pub check_results: Option<Vec<CheckResult>>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ManagerFixResult {
    #[serde(rename = "FixResultType")]
    pub fix_result_type: FixResultType,
    #[serde(rename = "DeterminingInvariantName")]
    pub determining_invariant_name: Option<String>,
    #[serde(rename = "FixResults")]
    pub fix_results: Option<Vec<FixResult>>,
}

/// Go `invariant.Invariant`.
pub trait Invariant: Send + Sync {
    fn check<'a>(&'a self, execution: &'a AnyEntity) -> BoxFut<'a, CheckResult>;
    fn fix<'a>(&'a self, execution: &'a AnyEntity) -> BoxFut<'a, FixResult>;
    fn name(&self) -> &'static str;
}

/// Go `invariant.Manager` (`invariantManager`).
#[derive(Clone)]
pub struct Manager {
    invariants: Vec<Arc<dyn Invariant>>,
}

impl Manager {
    pub fn new(invariants: Vec<Arc<dyn Invariant>>) -> Self {
        Self { invariants }
    }

    pub async fn run_checks(&self, execution: &AnyEntity) -> ManagerCheckResult {
        let mut result = ManagerCheckResult {
            check_result_type: CheckResultType::Healthy,
            determining_invariant_type: None,
            check_results: None,
        };
        for iv in &self.invariants {
            let r = iv.check(execution).await;
            let (t, updated) =
                next_check_result_type(result.check_result_type, r.check_result_type);
            result.check_result_type = t;
            if updated {
                result.determining_invariant_type = Some(r.invariant_name.clone());
            }
            result.check_results.get_or_insert_with(Vec::new).push(r);
        }
        result
    }

    pub async fn run_fixes(&self, execution: &AnyEntity) -> ManagerFixResult {
        let mut result = ManagerFixResult {
            fix_result_type: FixResultType::Skipped,
            determining_invariant_name: None,
            fix_results: None,
        };
        for iv in &self.invariants {
            let r = iv.fix(execution).await;
            let (t, updated) = next_fix_result_type(result.fix_result_type, r.fix_result_type);
            result.fix_result_type = t;
            if updated {
                result.determining_invariant_name = Some(r.invariant_name.clone());
            }
            result.fix_results.get_or_insert_with(Vec::new).push(r);
        }
        result
    }
}

fn next_fix_result_type(current: FixResultType, event: FixResultType) -> (FixResultType, bool) {
    match current {
        FixResultType::Skipped => (event, event != FixResultType::Skipped),
        FixResultType::Fixed if event == FixResultType::Failed => (event, true),
        FixResultType::Fixed | FixResultType::Failed => (current, false),
    }
}

fn next_check_result_type(
    current: CheckResultType,
    event: CheckResultType,
) -> (CheckResultType, bool) {
    match current {
        CheckResultType::Healthy => (event, event != CheckResultType::Healthy),
        CheckResultType::Corrupted if event == CheckResultType::Failed => (event, true),
        CheckResultType::Corrupted | CheckResultType::Failed => (current, false),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct Fixed(CheckResultType, FixResultType, &'static str);
    impl Invariant for Fixed {
        fn check<'a>(&'a self, _: &'a AnyEntity) -> BoxFut<'a, CheckResult> {
            Box::pin(async move { CheckResult::new(self.0, self.2, "", "") })
        }
        fn fix<'a>(&'a self, _: &'a AnyEntity) -> BoxFut<'a, FixResult> {
            Box::pin(async move { FixResult::new(self.1, self.2, "", "") })
        }
        fn name(&self) -> &'static str {
            self.2
        }
    }

    #[tokio::test]
    async fn manager_state_machine() {
        use CheckResultType as C;
        use FixResultType as F;
        let m = Manager::new(vec![
            Arc::new(Fixed(C::Healthy, F::Skipped, "a")),
            Arc::new(Fixed(C::Corrupted, F::Fixed, "b")),
            Arc::new(Fixed(C::Corrupted, F::Fixed, "c")),
            Arc::new(Fixed(C::Failed, F::Failed, "d")),
            Arc::new(Fixed(C::Corrupted, F::Fixed, "e")),
        ]);
        let e = AnyEntity::Timer(Default::default());
        let c = m.run_checks(&e).await;
        assert_eq!(c.check_result_type, C::Failed);
        assert_eq!(c.determining_invariant_type.as_deref(), Some("d"));
        assert_eq!(c.check_results.unwrap().len(), 5);
        let f = m.run_fixes(&e).await;
        assert_eq!(f.fix_result_type, F::Failed);
        assert_eq!(f.determining_invariant_name.as_deref(), Some("d"));
        let empty = Manager::new(vec![]).run_checks(&e).await;
        assert_eq!(
            serde_json::to_string(&empty).unwrap(),
            r#"{"CheckResultType":"healthy","DeterminingInvariantType":null,"CheckResults":null}"#
        );
        assert_eq!(
            Collection::parse("collectionHISTORY").unwrap(),
            Collection::History
        );
    }
}
