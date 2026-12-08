//! Go `createVisibilityMessage` / `createDeleteVisibilityMessage` /
//! `isTimeStruct`: the JSON payload of `indexer.PinotMessage`. Pinot ingests
//! the payload bytes directly (key = workflow ID).

use serde_json::{Map, Value};

use super::go_json;

/// Fields of a Pinot visibility record (Go `createVisibilityMessage` args).
#[derive(Debug, Clone, Default)]
pub struct VisibilityMessage<'a> {
    pub domain_id: &'a str,
    pub workflow_id: &'a str,
    pub run_id: &'a str,
    pub workflow_type_name: &'a str,
    pub task_list: &'a str,
    pub start_time_ms: i64,
    pub execution_time_ms: i64,
    pub is_cron: bool,
    pub num_clusters: i16,
    pub close_time_ms: i64,
    pub close_status: i64,
    pub history_length: i64,
    pub update_time_ms: i64,
    pub shard_id: i64,
    /// Raw search attributes (JSON-encoded values).
    pub search_attributes: Vec<(String, Vec<u8>)>,
    pub is_deleted: bool,
    /// `(encoding, data)` of the memo blob.
    pub memo: Option<(&'a str, &'a [u8])>,
}

/// Go `isTimeStruct`: a JSON string that parses as `time.Time` (RFC 3339,
/// or JSON `null` = zero time) is replaced by its Unix milliseconds.
pub fn is_time_struct(value: &[u8]) -> Vec<u8> {
    match serde_json::from_slice::<Value>(value) {
        Ok(Value::Null) => b"-62135596800000".to_vec(),
        Ok(Value::String(s)) => match chrono::DateTime::parse_from_rfc3339(&s) {
            // Go's time.RFC3339 parser requires the 'T' separator.
            Ok(t) if s.as_bytes().get(10) == Some(&b'T') => {
                t.timestamp_millis().to_string().into_bytes()
            }
            _ => value.to_vec(),
        },
        _ => value.to_vec(),
    }
}

/// Go `createVisibilityMessage`; returns the payload bytes.
pub fn create_visibility_message(m: &VisibilityMessage<'_>) -> Result<Vec<u8>, String> {
    let mut map = Map::new();
    map.insert("DomainID".into(), m.domain_id.into());
    map.insert("WorkflowID".into(), m.workflow_id.into());
    map.insert("RunID".into(), m.run_id.into());
    map.insert("WorkflowType".into(), m.workflow_type_name.into());
    map.insert("TaskList".into(), m.task_list.into());
    map.insert("StartTime".into(), m.start_time_ms.into());
    map.insert("ExecutionTime".into(), m.execution_time_ms.into());
    map.insert("IsCron".into(), m.is_cron.into());
    map.insert("NumClusters".into(), m.num_clusters.into());
    map.insert("CloseTime".into(), m.close_time_ms.into());
    map.insert("CloseStatus".into(), m.close_status.into());
    map.insert("HistoryLength".into(), m.history_length.into());
    map.insert("UpdateTime".into(), m.update_time_ms.into());
    map.insert("ShardID".into(), m.shard_id.into());
    map.insert("IsDeleted".into(), m.is_deleted.into());
    map.insert("EventTimeMs".into(), m.update_time_ms.into());

    let mut attrs = Map::new();
    for (k, raw) in &m.search_attributes {
        let value = is_time_struct(raw);
        let v: Value = serde_json::from_slice(&value).map_err(|e| e.to_string())?;
        attrs.insert(k.clone(), go_json::numbers_to_f64(v));
    }
    if let Some((enc, data)) = m.memo.filter(|(_, d)| !d.is_empty()) {
        use base64::Engine;
        let mut blob = String::from("{\"Encoding\":");
        go_json::write_string(&mut blob, enc);
        blob.push_str(",\"Data\":\"");
        blob.push_str(&base64::engine::general_purpose::STANDARD.encode(data));
        blob.push_str("\"}");
        attrs.insert("Memo".into(), Value::String(blob));
    }
    map.insert("Attr".into(), Value::Object(attrs));
    Ok(go_json::marshal(&Value::Object(map)).into_bytes())
}

/// Go `createDeleteVisibilityMessage`.
pub fn create_delete_visibility_message(
    domain_id: &str,
    wid: &str,
    rid: &str,
    is_deleted: bool,
    now_ms: i64,
) -> Vec<u8> {
    let mut map = Map::new();
    map.insert("DomainID".into(), domain_id.into());
    map.insert("WorkflowID".into(), wid.into());
    map.insert("RunID".into(), rid.into());
    map.insert("IsDeleted".into(), is_deleted.into());
    map.insert("EventTimeMs".into(), now_ms.into());
    go_json::marshal(&Value::Object(map)).into_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    // Go TestCreateVisibilityMessage / TestIsTimeStruct
    #[test]
    fn visibility_message_matches_go_json() {
        let msg = VisibilityMessage {
            domain_id: "d",
            workflow_id: "w",
            run_id: "r",
            workflow_type_name: "t",
            task_list: "tl",
            start_time_ms: 1,
            execution_time_ms: 2,
            num_clusters: 1,
            close_time_ms: -1,
            close_status: -1,
            update_time_ms: 3,
            shard_id: 4,
            search_attributes: vec![
                ("CustomIntField".into(), b"12".to_vec()),
                ("CustomStringField".into(), b"\"a<b\"".to_vec()),
                (
                    "CustomDatetimeField".into(),
                    b"\"2024-02-07T15:32:30Z\"".to_vec(),
                ),
            ],
            memo: Some(("thriftrw", b"Y")),
            ..Default::default()
        };
        let out = String::from_utf8(create_visibility_message(&msg).unwrap()).unwrap();
        assert_eq!(
            out,
            r#"{"Attr":{"CustomDatetimeField":1707319950000,"CustomIntField":12,"CustomStringField":"a\u003cb","Memo":"{\"Encoding\":\"thriftrw\",\"Data\":\"WQ==\"}"},"CloseStatus":-1,"CloseTime":-1,"DomainID":"d","EventTimeMs":3,"ExecutionTime":2,"HistoryLength":0,"IsCron":false,"IsDeleted":false,"NumClusters":1,"RunID":"r","ShardID":4,"StartTime":1,"TaskList":"tl","UpdateTime":3,"WorkflowID":"w","WorkflowType":"t"}"#
        );
        assert_eq!(
            String::from_utf8(create_delete_visibility_message("d", "w", "r", true, 9)).unwrap(),
            r#"{"DomainID":"d","EventTimeMs":9,"IsDeleted":true,"RunID":"r","WorkflowID":"w"}"#
        );
    }

    #[test]
    fn time_struct() {
        assert_eq!(is_time_struct(b"null"), b"-62135596800000");
        assert_eq!(is_time_struct(b"\"x\""), b"\"x\"");
        assert_eq!(is_time_struct(b"5"), b"5");
    }
}
