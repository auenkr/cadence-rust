//! Go `common/pinot/pinot_client.go` plus the pinot-client-go broker HTTP
//! call (`Connection.ExecuteSQL` with a static broker list).

use std::sync::{Arc, OnceLock};

use serde_json::Value;

use super::page_token::{get_next_page_token, serialize_page_token, PinotVisibilityPageToken};
use super::response::{convert_search_result_to_visibility_record, VisibilityInfo};
use super::PinotError;

/// pinot-client-go `ResultTable`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ResultTable {
    pub column_names: Vec<String>,
    pub rows: Vec<Vec<Value>>,
}

/// pinot-client-go `BrokerResponse` (the part Cadence reads).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct BrokerResponse {
    pub result_table: Option<ResultTable>,
}

impl BrokerResponse {
    /// Decode a broker JSON body.
    pub fn from_json(body: &[u8]) -> Result<Self, String> {
        let v: Value = serde_json::from_slice(body).map_err(|e| e.to_string())?;
        let Some(rt) = v.get("resultTable").filter(|x| !x.is_null()) else {
            return Ok(Self::default());
        };
        let column_names = rt
            .pointer("/dataSchema/columnNames")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|c| c.as_str().unwrap_or_default().to_string())
                    .collect()
            })
            .unwrap_or_default();
        let rows = rt
            .get("rows")
            .and_then(Value::as_array)
            .map(|a| {
                a.iter()
                    .map(|r| r.as_array().cloned().unwrap_or_default())
                    .collect()
            })
            .unwrap_or_default();
        Ok(Self {
            result_table: Some(ResultTable { column_names, rows }),
        })
    }
}

/// Seam for the broker call so tests can mock Pinot.
pub trait PinotTransport: Send + Sync {
    fn execute_sql(&self, table: &str, query: &str) -> Result<BrokerResponse, String>;
}

/// pinot-client-go `jsonAsyncHTTPClientTransport` against one broker.
pub struct HttpTransport {
    broker: String,
    http: OnceLock<reqwest::blocking::Client>,
}

impl HttpTransport {
    pub fn new(broker: &str) -> Self {
        Self {
            broker: broker.to_string(),
            http: OnceLock::new(),
        }
    }

    fn url(&self) -> String {
        if self.broker.starts_with("http://") || self.broker.starts_with("https://") {
            format!("{}/query/sql", self.broker)
        } else {
            format!("http://{}/query/sql", self.broker)
        }
    }
}

impl PinotTransport for HttpTransport {
    fn execute_sql(&self, _table: &str, query: &str) -> Result<BrokerResponse, String> {
        let body = serde_json::json!({
            "sql": query,
            "queryOptions": "groupByMode=sql;responseFormat=sql",
        });
        let resp = self
            .http
            // Service startup runs on Tokio. Only the blocking query path may build the client.
            .get_or_init(reqwest::blocking::Client::new)
            .post(self.url())
            .header("Content-Type", "application/json; charset=utf-8")
            .body(body.to_string())
            .send()
            .map_err(|e| format!("Got exceptions during sending request. {e}"))?;
        let status = resp.status();
        let bytes = resp
            .bytes()
            .map_err(|e| format!("Got exceptions during reading response. {e}"))?;
        if status != reqwest::StatusCode::OK {
            return Err(format!(
                "caught http exception when querying Pinot: {} {}",
                status,
                String::from_utf8_lossy(&bytes)
            ));
        }
        BrokerResponse::from_json(&bytes)
    }
}

/// Go `SearchRequest` (the parts the client consumes).
pub struct SearchRequest<'a> {
    pub query: String,
    pub next_page_token: &'a [u8],
    pub page_size: i32,
    pub filter: Option<&'a dyn Fn(&VisibilityInfo) -> bool>,
}

/// Go `InternalListWorkflowExecutionsResponse`.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct ListResponse {
    pub executions: Vec<VisibilityInfo>,
    pub next_page_token: Vec<u8>,
}

/// Go `PinotClient` (`GenericClient`).
#[derive(Clone)]
pub struct PinotClient {
    transport: Arc<dyn PinotTransport>,
    table_name: String,
    service_name: String,
}

impl PinotClient {
    pub fn new(transport: Arc<dyn PinotTransport>, table: &str, service_name: &str) -> Self {
        Self {
            transport,
            table_name: table.into(),
            service_name: service_name.into(),
        }
    }

    /// Go `setupPinotClient` + `NewPinotClient` from the datastore config.
    pub fn from_config(broker: &str, table: &str, service_name: &str) -> Self {
        Self::new(Arc::new(HttpTransport::new(broker)), table, service_name)
    }

    pub fn table_name(&self) -> &str {
        &self.table_name
    }

    pub fn service_name(&self) -> &str {
        &self.service_name
    }

    /// Go `Search`.
    pub fn search(&self, req: &SearchRequest<'_>) -> Result<ListResponse, PinotError> {
        let resp = self
            .transport
            .execute_sql(&self.table_name, &req.query)
            .map_err(|e| PinotError::Internal(format!("Pinot Search failed, {e}")))?;
        let token = get_next_page_token(req.next_page_token)
            .map_err(|e| PinotError::Internal(format!("Get NextPage token failed, {e}")))?;
        get_internal_list_response(&resp, req.filter, token, req.page_size)
    }

    /// Go `SearchAggr`.
    pub fn search_aggr(&self, query: &str) -> Result<Vec<Vec<Value>>, PinotError> {
        let resp = self
            .transport
            .execute_sql(&self.table_name, query)
            .map_err(|e| PinotError::Internal(format!("Pinot SearchAggr failed, {e}")))?;
        Ok(resp.result_table.map(|t| t.rows).unwrap_or_default())
    }

    /// Go `CountByQuery`.
    pub fn count_by_query(&self, query: &str) -> Result<i64, PinotError> {
        let resp = self
            .transport
            .execute_sql(&self.table_name, query)
            .map_err(|e| {
                PinotError::Internal(format!("CountWorkflowExecutions ExecuteSQL failed, {e}"))
            })?;
        // Go indexes Rows[0][0] directly (panics when empty); report an error instead.
        let cell = resp
            .result_table
            .as_ref()
            .and_then(|t| t.rows.first())
            .and_then(|r| r.first())
            .cloned()
            .unwrap_or(Value::Null);
        if let Some(n) = cell.as_i64() {
            return Ok(n);
        }
        Err(PinotError::Internal(format!(
            "can't convert result to integer!, query = {query}, query result = {cell}, err = strconv.ParseInt: parsing {:?}: invalid syntax",
            cell.to_string()
        )))
    }
}

/// Go `getInternalListWorkflowExecutionsResponse`.
fn get_internal_list_response(
    resp: &BrokerResponse,
    filter: Option<&dyn Fn(&VisibilityInfo) -> bool>,
    token: PinotVisibilityPageToken,
    page_size: i32,
) -> Result<ListResponse, PinotError> {
    let mut out = ListResponse::default();
    let Some(rt) = resp.result_table.as_ref().filter(|t| !t.rows.is_empty()) else {
        return Ok(out);
    };
    for hit in &rt.rows {
        let info = convert_search_result_to_visibility_record(hit, &rt.column_names)
            .map_err(PinotError::Other)?;
        if filter.is_none_or(|f| f(&info)) {
            out.executions.push(info);
        }
    }
    let hits = rt.rows.len() as i64;
    if hits == page_size as i64 {
        out.next_page_token = serialize_page_token(&PinotVisibilityPageToken {
            from: token.from + hits,
        });
    }
    Ok(out)
}

#[cfg(test)]
pub mod tests {
    use super::*;
    use std::sync::Mutex;

    /// Recording mock transport returning a fixed response.
    pub struct Mock {
        pub queries: Mutex<Vec<String>>,
        pub resp: Result<BrokerResponse, String>,
    }

    impl PinotTransport for Mock {
        fn execute_sql(&self, _t: &str, q: &str) -> Result<BrokerResponse, String> {
            self.queries.lock().unwrap().push(q.to_string());
            self.resp.clone()
        }
    }

    pub fn mock(resp: Result<BrokerResponse, String>) -> (Arc<Mock>, PinotClient) {
        let m = Arc::new(Mock {
            queries: Mutex::new(vec![]),
            resp,
        });
        (m.clone(), PinotClient::new(m, "tbl", "svc"))
    }

    #[tokio::test]
    async fn can_construct_pinot_client_during_async_service_startup() {
        let client = PinotClient::from_config("127.0.0.1:8099", "visibility", "cadence");
        assert_eq!(client.table_name(), "visibility");
    }

    #[test]
    fn broker_response_decoding() {
        let r = BrokerResponse::from_json(br#"{"resultTable":{"dataSchema":{"columnNames":["c"],"columnDataTypes":["LONG"]},"rows":[[7]]}}"#).unwrap();
        assert_eq!(
            r.result_table.unwrap().rows,
            vec![vec![serde_json::json!(7)]]
        );
        assert_eq!(BrokerResponse::from_json(b"{}").unwrap().result_table, None);
    }

    // Go pinot_client_test.go TestSearch / CountByQuery
    #[test]
    fn search_paginates_and_counts() {
        let rt = ResultTable {
            column_names: vec!["WorkflowID".into(), "CloseTime".into()],
            rows: vec![
                vec![serde_json::json!("a"), serde_json::json!(-1)],
                vec![serde_json::json!("b"), serde_json::json!(-1)],
            ],
        };
        let (_m, c) = mock(Ok(BrokerResponse {
            result_table: Some(rt),
        }));
        let r = c
            .search(&SearchRequest {
                query: "q".into(),
                next_page_token: br#"{"From":4}"#,
                page_size: 2,
                filter: None,
            })
            .unwrap();
        assert_eq!(r.executions.len(), 2);
        assert_eq!(r.next_page_token, br#"{"From":6}"#);
        let r = c
            .search(&SearchRequest {
                query: "q".into(),
                next_page_token: &[],
                page_size: 3,
                filter: None,
            })
            .unwrap();
        assert!(r.next_page_token.is_empty());
        assert!(c.count_by_query("q").is_err());

        let (_m, c) = mock(Ok(BrokerResponse {
            result_table: Some(ResultTable {
                column_names: vec!["count".into()],
                rows: vec![vec![serde_json::json!(5)]],
            }),
        }));
        assert_eq!(c.count_by_query("q").unwrap(), 5);
        let (_m, c) = mock(Err("boom".into()));
        assert_eq!(
            c.count_by_query("q").unwrap_err(),
            PinotError::Internal("CountWorkflowExecutions ExecuteSQL failed, boom".into())
        );
    }
}
