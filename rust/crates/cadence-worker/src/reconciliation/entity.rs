//! Go `common/reconciliation/entity/types.go`. JSON field names follow the Go
//! structs (embedded `Execution` is flattened, `[]byte` is base64).
use serde::{Deserialize, Serialize};

use crate::sdk::converter::null_as_default;

/// Go persistence workflow states (`WorkflowStateCreated`..`WorkflowStateCorrupted`).
pub const WORKFLOW_STATE_CREATED: i32 = 0;
pub const WORKFLOW_STATE_RUNNING: i32 = 1;
pub const WORKFLOW_STATE_COMPLETED: i32 = 2;
pub const WORKFLOW_STATE_ZOMBIE: i32 = 3;
pub const WORKFLOW_STATE_VOID: i32 = 4;
pub const WORKFLOW_STATE_CORRUPTED: i32 = 5;
pub const WORKFLOW_STATE_PREPARING: i32 = 6;

pub(crate) mod b64 {
    use base64::Engine;
    use serde::{Deserialize, Deserializer, Serializer};
    pub fn serialize<S: Serializer>(v: &[u8], s: S) -> Result<S::Ok, S::Error> {
        if v.is_empty() {
            s.serialize_none()
        } else {
            s.serialize_str(&base64::engine::general_purpose::STANDARD.encode(v))
        }
    }
    pub fn deserialize<'de, D: Deserializer<'de>>(d: D) -> Result<Vec<u8>, D::Error> {
        let o: Option<String> = Option::deserialize(d)?;
        match o {
            None => Ok(Vec::new()),
            Some(s) => base64::engine::general_purpose::STANDARD
                .decode(s)
                .map_err(serde::de::Error::custom),
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Execution {
    #[serde(rename = "ShardID", deserialize_with = "null_as_default")]
    pub shard_id: i32,
    #[serde(rename = "DomainID", deserialize_with = "null_as_default")]
    pub domain_id: String,
    #[serde(rename = "WorkflowID", deserialize_with = "null_as_default")]
    pub workflow_id: String,
    #[serde(rename = "RunID", deserialize_with = "null_as_default")]
    pub run_id: String,
    #[serde(rename = "State", deserialize_with = "null_as_default")]
    pub state: i32,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct ConcreteExecution {
    #[serde(rename = "BranchToken", with = "b64", default)]
    pub branch_token: Vec<u8>,
    #[serde(rename = "TreeID", deserialize_with = "null_as_default")]
    pub tree_id: String,
    #[serde(rename = "BranchID", deserialize_with = "null_as_default")]
    pub branch_id: String,
    #[serde(flatten)]
    pub execution: Execution,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct CurrentExecution {
    #[serde(rename = "CurrentRunID", deserialize_with = "null_as_default")]
    pub current_run_id: String,
    #[serde(flatten)]
    pub execution: Execution,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct Timer {
    #[serde(rename = "ShardID", deserialize_with = "null_as_default")]
    pub shard_id: i32,
    #[serde(rename = "WorkflowID", deserialize_with = "null_as_default")]
    pub workflow_id: String,
    #[serde(rename = "DomainID", deserialize_with = "null_as_default")]
    pub domain_id: String,
    #[serde(rename = "RunID", deserialize_with = "null_as_default")]
    pub run_id: String,
    #[serde(rename = "VisibilityTimestamp", deserialize_with = "timer_timestamp")]
    pub visibility_timestamp: chrono::DateTime<chrono::Utc>,
    #[serde(rename = "TaskID", deserialize_with = "null_as_default")]
    pub task_id: i64,
    #[serde(rename = "TaskType", deserialize_with = "null_as_default")]
    pub task_type: i32,
    #[serde(rename = "TimeoutType", deserialize_with = "null_as_default")]
    pub timeout_type: i32,
    #[serde(rename = "EventID", deserialize_with = "null_as_default")]
    pub event_id: i64,
    #[serde(rename = "ScheduleAttempt", deserialize_with = "null_as_default")]
    pub schedule_attempt: i64,
    #[serde(rename = "Version", deserialize_with = "null_as_default")]
    pub version: i64,
}

fn timer_timestamp<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<chrono::DateTime<chrono::Utc>, D::Error> {
    Ok(Option::deserialize(deserializer)?.unwrap_or_else(zero_timer_timestamp))
}

fn zero_timer_timestamp() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::from_timestamp(-62_135_596_800, 0).expect("Go zero time is representable")
}

impl Default for Timer {
    fn default() -> Self {
        Self {
            shard_id: 0,
            workflow_id: String::new(),
            domain_id: String::new(),
            run_id: String::new(),
            visibility_timestamp: zero_timer_timestamp(),
            task_id: 0,
            task_type: 0,
            timeout_type: 0,
            event_id: 0,
            schedule_attempt: 0,
            version: 0,
        }
    }
}

/// Go `entity.Entity`.
pub trait Entity: Serialize + serde::de::DeserializeOwned + Clone + Send + Sync + 'static {
    fn validate(&self) -> Result<(), String>;
    fn shard_id(&self) -> i32;
    fn domain_id(&self) -> &str;
    fn into_any(self) -> AnyEntity;
}

/// The Go `interface{}` execution passed to invariants.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AnyEntity {
    Concrete(ConcreteExecution),
    Current(CurrentExecution),
    Timer(Timer),
}

impl Serialize for AnyEntity {
    fn serialize<S: serde::Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            AnyEntity::Concrete(e) => e.serialize(s),
            AnyEntity::Current(e) => e.serialize(s),
            AnyEntity::Timer(e) => e.serialize(s),
        }
    }
}

fn validate_execution(e: &Execution) -> Result<(), String> {
    if e.shard_id < 0 {
        return Err(format!("invalid ShardID: {}", e.shard_id));
    }
    if e.domain_id.is_empty() {
        return Err("empty DomainID".into());
    }
    if e.workflow_id.is_empty() {
        return Err("empty WorkflowID".into());
    }
    if e.run_id.is_empty() {
        return Err("empty RunID".into());
    }
    if !(WORKFLOW_STATE_CREATED..=WORKFLOW_STATE_PREPARING).contains(&e.state) {
        return Err(format!("unknown workflow state: {}", e.state));
    }
    Ok(())
}

impl Entity for ConcreteExecution {
    fn validate(&self) -> Result<(), String> {
        validate_execution(&self.execution)?;
        if self.branch_token.is_empty() {
            return Err("empty BranchToken".into());
        }
        if self.tree_id.is_empty() {
            return Err("empty TreeID".into());
        }
        if self.branch_id.is_empty() {
            return Err("empty BranchID".into());
        }
        Ok(())
    }
    fn shard_id(&self) -> i32 {
        self.execution.shard_id
    }
    fn domain_id(&self) -> &str {
        &self.execution.domain_id
    }
    fn into_any(self) -> AnyEntity {
        AnyEntity::Concrete(self)
    }
}

impl Entity for CurrentExecution {
    fn validate(&self) -> Result<(), String> {
        validate_execution(&self.execution)?;
        if self.current_run_id.is_empty() {
            return Err("empty CurrentRunID".into());
        }
        Ok(())
    }
    fn shard_id(&self) -> i32 {
        self.execution.shard_id
    }
    fn domain_id(&self) -> &str {
        &self.execution.domain_id
    }
    fn into_any(self) -> AnyEntity {
        AnyEntity::Current(self)
    }
}

impl Entity for Timer {
    fn validate(&self) -> Result<(), String> {
        if self.shard_id < 0 {
            return Err(format!("invalid ShardID: {}", self.shard_id));
        }
        if self.domain_id.is_empty() {
            return Err("empty DomainID".into());
        }
        if self.workflow_id.is_empty() {
            return Err("empty WorkflowID".into());
        }
        if self.run_id.is_empty() {
            return Err("empty RunID".into());
        }
        Ok(())
    }
    fn shard_id(&self) -> i32 {
        self.shard_id
    }
    fn domain_id(&self) -> &str {
        &self.domain_id
    }
    fn into_any(self) -> AnyEntity {
        AnyEntity::Timer(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn missing_or_null_entity_fields_use_go_zero_values() {
        let execution: Execution = serde_json::from_str(
            r#"{"DomainID":"domain","WorkflowID":"workflow","RunID":"run","State":null}"#,
        )
        .unwrap();
        assert_eq!(execution.state, WORKFLOW_STATE_CREATED);
        assert_eq!(execution.shard_id, 0);
        assert!(validate_execution(&execution).is_ok());

        let timer: Timer = serde_json::from_str(
            r#"{"DomainID":"domain","WorkflowID":"workflow","RunID":"run","Version":null}"#,
        )
        .unwrap();
        assert!(timer.validate().is_ok());
        assert_eq!(timer.task_id, 0);
        assert_eq!(timer.version, 0);
    }

    #[test]
    fn legacy_current_scan_record_can_omit_the_target_run_id() {
        let data = r#"{"ShardID":7,"DomainID":"d","WorkflowID":"w","RunID":"r","State":1}"#;
        let execution: CurrentExecution = serde_json::from_str(data).unwrap();
        assert!(execution.current_run_id.is_empty());
        assert_eq!(execution.execution.run_id, "r");
    }

    #[test]
    fn concrete_json_matches_go_shape() {
        let c = ConcreteExecution {
            branch_token: vec![1, 2],
            tree_id: "t".into(),
            branch_id: "b".into(),
            execution: Execution {
                shard_id: 3,
                domain_id: "d".into(),
                workflow_id: "w".into(),
                run_id: "r".into(),
                state: 1,
            },
        };
        let v = serde_json::to_value(&c).unwrap();
        assert_eq!(v["BranchToken"], "AQI=");
        assert_eq!(v["ShardID"], 3);
        assert_eq!(serde_json::from_value::<ConcreteExecution>(v).unwrap(), c);
        assert!(c.validate().is_ok());
        assert!(ConcreteExecution::default().validate().is_err());
    }

    #[test]
    fn preparing_execution_is_valid_and_open_for_reconciliation() {
        let execution = CurrentExecution {
            execution: Execution {
                shard_id: 1,
                domain_id: "d".into(),
                workflow_id: "w".into(),
                run_id: "r".into(),
                state: WORKFLOW_STATE_PREPARING,
            },
            current_run_id: "r".into(),
        };
        execution.validate().unwrap();
        assert!(super::super::invariants::execution_open(
            &execution.into_any()
        ));
    }
}
