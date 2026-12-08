//! Pinot read binding of the production `WorkflowBackend` (Go
//! `pinotVisibilityStore` behind `visibilityManagerImpl`, selected by
//! `system.readVisibilityStoreName = pinot`).
#![allow(clippy::result_large_err)]

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use cadence_api::enums::{IndexedValueType, WorkflowExecutionCloseStatus, WorkflowExecutionStatus};
use cadence_api::errors::CadenceError;
use cadence_api::service_types as st;
use cadence_api::types as ty;
use cadence_service_core::pinot::client::{ListResponse, PinotClient};
use cadence_service_core::pinot::query::{ListFilter, ListRequest};
use cadence_service_core::pinot::response::VisibilityInfo;
use cadence_service_core::pinot::store::PinotVisibilityStore;
use cadence_service_core::pinot::validator::VisibilityQueryValidator;
use cadence_service_core::pinot::PinotError;

use crate::workflow_backend::{bad_request, internal, to_json};

/// Go `time.Time{}.UnixNano()` (zero `ScheduledExecutionTime`).
const ZERO_TIME_UNIX_NANO: i64 = -6795364578871345152;

/// Pinot visibility read binding.
#[derive(Clone)]
pub struct PinotBinding {
    pub limiter: Option<Arc<cadence_persistence::rate_limited::PersistenceLimiter>>,
    pub client: PinotClient,
    pub attrs: Arc<dyn Fn() -> HashMap<String, IndexedValueType> + Send + Sync>,
    /// Go `frontend.pinotOptimizedQueryColumns` (map keys).
    pub optimized_columns: Arc<dyn Fn() -> HashSet<String> + Send + Sync>,
    /// Go `system.readVisibilityStoreName` (per domain name).
    pub read_store: Arc<dyn Fn(&str) -> String + Send + Sync>,
}

/// Go `chooseVisibilityManagerForRead`: true when the first configured
/// read store is pinot.
pub fn read_store_selects_pinot(configured: &str) -> bool {
    configured
        .split(',')
        .next()
        .unwrap_or_default()
        .trim()
        .eq_ignore_ascii_case("pinot")
}

fn map_err(e: PinotError) -> CadenceError {
    match e {
        PinotError::BadRequest(m) => bad_request(m),
        PinotError::Internal(m) => internal(m),
        PinotError::Other(m) => CadenceError::Unknown(m),
    }
}

fn str_field(v: &serde_json::Value, k: &str) -> Option<String> {
    v.get(k)
        .and_then(serde_json::Value::as_str)
        .map(str::to_string)
}

fn token_bytes(request: &serde_json::Value) -> Result<Vec<u8>, CadenceError> {
    match request.get("nextPageToken") {
        Some(v @ serde_json::Value::String(s)) if !s.is_empty() => {
            cadence_api::b64::deserialize_bytes(v.clone())
                .map_err(|e| bad_request(format!("invalid token: {e}")))
        }
        _ => Ok(Vec::new()),
    }
}

/// Go `convertVisibilityWorkflowExecutionInfo` for a Pinot record.
pub fn info_to_execution(info: &VisibilityInfo) -> st::WorkflowExecutionInfo {
    let execution_ns = if info.execution_time_ns == 0 {
        info.start_time_ns
    } else {
        info.execution_time_ns
    };
    // Go logs and continues on memo decode failure; a nil blob yields an empty memo.
    let memo = match &info.memo {
        Some(b) => cadence_persistence::visibility_reader::decode_memo(&b.data, &b.encoding)
            .ok()
            .flatten(),
        None => None,
    }
    .or_else(|| Some(ty::Memo::default()));
    let indexed: HashMap<String, Vec<u8>> = info.indexed_fields().into_iter().collect();
    let mut out = st::WorkflowExecutionInfo {
        execution: Some(ty::WorkflowExecution {
            workflow_id: info.workflow_id.clone(),
            run_id: info.run_id.clone(),
        }),
        workflow_type: Some(ty::WorkflowType {
            name: info.type_name.clone(),
        }),
        start_time: Some(info.start_time_ns),
        execution_time: Some(execution_ns),
        memo,
        search_attributes: Some(ty::SearchAttributes {
            indexed_fields: Some(indexed),
        }),
        task_list: Some(ty::TaskList {
            name: info.task_list.clone(),
            ..Default::default()
        }),
        is_cron: info.is_cron,
        cron_schedule: Some(String::new()),
        execution_status: Some(WorkflowExecutionStatus::Pending),
        scheduled_execution_time: Some(ZERO_TIME_UNIX_NANO),
        ..Default::default()
    };
    if let Some(status) = info.status {
        out.close_time = Some(info.close_time_ns);
        out.close_status = serde_json::from_value(serde_json::Value::from(status)).ok();
        out.history_length = info.history_length;
    }
    out
}

impl PinotBinding {
    pub fn selected_for(&self, domain: &str) -> bool {
        read_store_selects_pinot(&(self.read_store)(domain))
    }

    fn store(&self) -> PinotVisibilityStore {
        let cols = (self.optimized_columns)();
        PinotVisibilityStore::new(
            self.client.clone(),
            VisibilityQueryValidator::new((self.attrs)(), Some(cols)),
        )
    }

    fn list_json(resp: ListResponse) -> Result<serde_json::Value, CadenceError> {
        to_json(&st::ListWorkflowExecutionsResponse {
            executions: resp.executions.iter().map(info_to_execution).collect(),
            next_page_token: resp.next_page_token,
        })
    }

    /// `ListWorkflowExecutions` / `ScanWorkflowExecutions` / `CountWorkflowExecutions`.
    pub async fn query_op(
        &self,
        request: &serde_json::Value,
        count: bool,
    ) -> Result<serde_json::Value, CadenceError> {
        crate::workflow_visibility::admit_advanced_query(self.limiter.as_deref())?;
        let store = self.store();
        let domain_id = str_field(request, "domainUUID").unwrap_or_default();
        let query = str_field(request, "query").unwrap_or_default();
        let page_size = request
            .get("pageSize")
            .and_then(serde_json::Value::as_i64)
            .unwrap_or(0) as i32;
        let token = token_bytes(request)?;
        tokio::task::spawn_blocking(move || {
            if count {
                let count = store.count(&domain_id, &query).map_err(map_err)?;
                to_json(&st::CountWorkflowExecutionsResponse { count })
            } else {
                Self::list_json(
                    store
                        .list_by_query(&domain_id, &query, page_size, &token)
                        .map_err(map_err)?,
                )
            }
        })
        .await
        .map_err(|e| internal(e.to_string()))?
    }

    /// `ListOpen/ListClosed(+ByWorkflowID/ByType/ByStatus)`.
    pub async fn open_closed(
        &self,
        request: &serde_json::Value,
        closed: bool,
    ) -> Result<serde_json::Value, CadenceError> {
        crate::workflow_visibility::admit_advanced_query(self.limiter.as_deref())?;
        let store = self.store();
        let req = ListRequest {
            domain_uuid: str_field(request, "domainUUID").unwrap_or_default(),
            domain: str_field(request, "domain").unwrap_or_default(),
            earliest_ns: request
                .get("earliestTime")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0),
            latest_ns: request
                .get("latestTime")
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(i64::MAX),
            page_size: request
                .get("pageSize")
                .or_else(|| request.get("maximumPageSize"))
                .and_then(serde_json::Value::as_i64)
                .unwrap_or(0) as i32,
            next_page_token: token_bytes(request)?,
        };
        let status = match request.get("status").filter(|v| !v.is_null()) {
            Some(v) if closed => Some(
                serde_json::from_value::<WorkflowExecutionCloseStatus>(v.clone())
                    .map_err(|e| bad_request(format!("invalid close status: {e}")))?
                    as i32,
            ),
            _ => None,
        };
        let filter = if let Some(t) = str_field(request, "workflowTypeName") {
            ListFilter::Type(t)
        } else if let Some(w) = str_field(request, "workflowId") {
            ListFilter::WorkflowId(w)
        } else {
            ListFilter::All
        };
        let resp = tokio::task::spawn_blocking(move || match status {
            Some(s) => store.list_closed_by_status(&req, s),
            None => store.list(&req, &filter, closed),
        })
        .await
        .map_err(|e| internal(e.to_string()))?
        .map_err(map_err)?;
        to_json(&st::ListOpenWorkflowExecutionsResponse {
            executions: resp.executions.iter().map(info_to_execution).collect(),
            next_page_token: resp.next_page_token,
        })
    }

    /// Go `GetClosedWorkflowExecution`.
    pub async fn get_closed(
        &self,
        domain_id: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<st::WorkflowExecutionInfo, CadenceError> {
        let store = self.store();
        let (d, w, r) = (
            domain_id.to_string(),
            workflow_id.to_string(),
            run_id.to_string(),
        );
        let info = tokio::task::spawn_blocking(move || store.get_closed_execution(&d, &w, &r))
            .await
            .map_err(|e| internal(e.to_string()))?
            .map_err(map_err)?;
        Ok(info_to_execution(&info))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn read_store_selection() {
        assert!(read_store_selects_pinot("pinot"));
        assert!(read_store_selects_pinot(" Pinot ,es"));
        assert!(!read_store_selects_pinot("es,pinot"));
        assert!(!read_store_selects_pinot("db"));
    }

    #[test]
    fn converts_like_go() {
        let info = VisibilityInfo {
            workflow_id: "w".into(),
            run_id: "r".into(),
            type_name: "t".into(),
            start_time_ns: 5_000_000,
            task_list: "tl".into(),
            status: Some(1),
            close_time_ns: 9_000_000,
            history_length: 3,
            search_attributes: serde_json::json!({"CustomIntField": 1.0})
                .as_object()
                .unwrap()
                .clone(),
            ..Default::default()
        };
        let out = info_to_execution(&info);
        assert_eq!(out.execution_time, Some(5_000_000));
        assert_eq!(out.close_time, Some(9_000_000));
        assert_eq!(out.history_length, 3);
        assert_eq!(out.memo, Some(ty::Memo::default()));
        assert_eq!(out.scheduled_execution_time, Some(ZERO_TIME_UNIX_NANO));
        assert_eq!(
            out.search_attributes.unwrap().indexed_fields.unwrap()["CustomIntField"],
            b"1".to_vec()
        );
        assert_eq!(out.close_status, Some(WorkflowExecutionCloseStatus::Failed));
    }
}
