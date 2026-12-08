//! Read side of Go `pinotVisibilityStore` (writes go through Kafka; see
//! `message.rs`).

use super::client::{ListResponse, PinotClient, SearchRequest};
use super::query::{
    check_page_size, get_closed_execution_query, get_count_query, get_list_by_query_query,
    get_list_by_status_query, get_list_query, ListFilter, ListRequest,
};
use super::response::VisibilityInfo;
use super::validator::VisibilityQueryValidator;
use super::PinotError;

/// Go `pinotVisibilityStore` (read operations).
#[derive(Clone)]
pub struct PinotVisibilityStore {
    pub client: PinotClient,
    pub validator: VisibilityQueryValidator,
}

impl PinotVisibilityStore {
    pub fn new(client: PinotClient, validator: VisibilityQueryValidator) -> Self {
        Self { client, validator }
    }

    fn search(
        &self,
        query: String,
        token: &[u8],
        page_size: i32,
        filter: Option<&dyn Fn(&VisibilityInfo) -> bool>,
    ) -> Result<ListResponse, PinotError> {
        self.client.search(&SearchRequest {
            query,
            next_page_token: token,
            page_size,
            filter,
        })
    }

    /// Go `ListOpenWorkflowExecutions[ByType|ByWorkflowID]` and the closed
    /// variants. The in-memory filter keeps `earliest <= t <= latest` on
    /// start time (open) or close time (closed).
    pub fn list(
        &self,
        req: &ListRequest,
        filter: &ListFilter,
        is_closed: bool,
    ) -> Result<ListResponse, PinotError> {
        let query = get_list_query(self.client.table_name(), req, filter, is_closed)?;
        let (lo, hi) = (req.earliest_ns, req.latest_ns);
        let valid = move |r: &VisibilityInfo| {
            let t = if is_closed {
                r.close_time_ns
            } else {
                r.start_time_ns
            };
            lo <= t && t <= hi
        };
        self.search(query, &req.next_page_token, req.page_size, Some(&valid))
    }

    /// Go `ListClosedWorkflowExecutionsByStatus` (status as its int value).
    pub fn list_closed_by_status(
        &self,
        req: &ListRequest,
        status: i32,
    ) -> Result<ListResponse, PinotError> {
        let query = get_list_by_status_query(self.client.table_name(), req, status)?;
        let (lo, hi) = (req.earliest_ns, req.latest_ns);
        let valid = move |r: &VisibilityInfo| lo <= r.close_time_ns && r.close_time_ns <= hi;
        self.search(query, &req.next_page_token, req.page_size, Some(&valid))
    }

    /// Go `GetClosedWorkflowExecution`. Go indexes `Executions[0]` (panics on
    /// an empty result); an empty result is reported as an internal error.
    pub fn get_closed_execution(
        &self,
        domain_uuid: &str,
        workflow_id: &str,
        run_id: &str,
    ) -> Result<VisibilityInfo, PinotError> {
        let query =
            get_closed_execution_query(self.client.table_name(), domain_uuid, workflow_id, run_id);
        let resp = self.search(query, &[], 1, None).map_err(|e| {
            PinotError::Internal(format!("Pinot GetClosedWorkflowExecution failed, {e}"))
        })?;
        resp.executions.into_iter().next().ok_or_else(|| {
            PinotError::Internal("Pinot GetClosedWorkflowExecution failed, no result".into())
        })
    }

    /// Go `ListWorkflowExecutions` / `ScanWorkflowExecutions` (identical in Go).
    pub fn list_by_query(
        &self,
        domain_uuid: &str,
        query: &str,
        page_size: i32,
        token: &[u8],
    ) -> Result<ListResponse, PinotError> {
        let page_size = check_page_size(page_size);
        let q = get_list_by_query_query(
            &self.validator,
            self.client.table_name(),
            domain_uuid,
            query,
            page_size,
            token,
        )?;
        self.search(q, token, page_size, None)
    }

    /// Go `CountWorkflowExecutions`.
    pub fn count(&self, domain_uuid: &str, query: &str) -> Result<i64, PinotError> {
        let q = get_count_query(
            &self.validator,
            self.client.table_name(),
            domain_uuid,
            query,
        )?;
        self.client
            .count_by_query(&q)
            .map_err(|e| PinotError::Internal(format!("CountClosedWorkflowExecutions failed, {e}")))
    }

    /// Count half of Go `DeleteUninitializedWorkflowExecution`: true when the
    /// uninitialized record exists and a delete message must be published.
    pub fn uninitialized_exists(
        &self,
        domain_uuid: &str,
        run_id: &str,
    ) -> Result<bool, PinotError> {
        let q =
            format!("StartTime = missing and DomainID = '{domain_uuid}' and RunID = '{run_id}'");
        Ok(self.count(domain_uuid, &q)? > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pinot::client::tests::mock;
    use crate::pinot::client::{BrokerResponse, ResultTable};
    use serde_json::json;

    #[test]
    fn list_filters_out_of_range_and_counts() {
        let rt = ResultTable {
            column_names: vec!["WorkflowID".into(), "StartTime".into()],
            rows: vec![vec![json!("a"), json!(5)], vec![json!("b"), json!(50)]],
        };
        let (m, c) = mock(Ok(BrokerResponse {
            result_table: Some(rt),
        }));
        let s = PinotVisibilityStore::new(
            c,
            VisibilityQueryValidator::new(
                cadence_api::search_attributes::default_indexed_keys(),
                None,
            ),
        );
        let req = ListRequest {
            domain_uuid: "d".into(),
            earliest_ns: 0,
            latest_ns: 10_000_000,
            page_size: 2,
            ..Default::default()
        };
        let r = s.list(&req, &ListFilter::All, false).unwrap();
        assert_eq!(r.executions.len(), 1);
        assert_eq!(r.next_page_token, br#"{"From":2}"#);
        assert!(m.queries.lock().unwrap()[0].contains("StartTime BETWEEN -1000 AND 1010"));
        assert!(s.uninitialized_exists("d", "r").is_err());
        assert!(m.queries.lock().unwrap()[1]
            .contains("AND StartTime = -1 and DomainID = 'd' and RunID = 'r'"));
    }
}
