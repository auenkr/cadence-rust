//! Go `common/pinot/response_utility.go`.

use serde_json::{Map, Value};

use super::go_json;

pub const MEMO: &str = "Memo";
pub const ATTR: &str = "Attr";

/// Go `persistence.DataBlob` as stored in `Attr.Memo`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DataBlob {
    pub encoding: String,
    pub data: Vec<u8>,
}

/// Go `persistence.InternalVisibilityWorkflowExecutionInfo` (fields Pinot fills).
#[derive(Debug, Clone, Default, PartialEq)]
pub struct VisibilityInfo {
    pub domain_id: String,
    pub workflow_type: String,
    pub workflow_id: String,
    pub run_id: String,
    pub type_name: String,
    /// Unix nanoseconds (Go `time.UnixMilli(ms)`).
    pub start_time_ns: i64,
    pub execution_time_ns: i64,
    /// 0 = Go zero time (not set).
    pub close_time_ns: i64,
    pub update_time_ns: i64,
    pub status: Option<i32>,
    pub history_length: i64,
    pub task_list: String,
    pub is_cron: bool,
    pub num_clusters: i16,
    pub cluster_attribute_scope: String,
    pub cluster_attribute_name: String,
    pub shard_id: i16,
    /// Search attributes as Go decodes them (numbers are float64).
    pub search_attributes: Map<String, Value>,
    pub memo: Option<DataBlob>,
}

impl VisibilityInfo {
    /// Search attributes as indexed fields: key -> Go `json.Marshal(value)`.
    pub fn indexed_fields(&self) -> Vec<(String, Vec<u8>)> {
        self.search_attributes
            .iter()
            .map(|(k, v)| (k.clone(), go_json::marshal(v).into_bytes()))
            .collect()
    }
}

fn field<'a>(m: &'a Map<String, Value>, name: &str) -> Option<&'a Value> {
    m.get(name)
        .or_else(|| {
            m.iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v)
        })
        .filter(|v| !v.is_null())
}

fn type_err(v: &Value, f: &str, ty: &str) -> String {
    let kind = match v {
        Value::Bool(_) => "bool",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
        Value::Null => "null",
    };
    format!("unable to Unmarshal systemKeyMap: json: cannot unmarshal {kind} into Go struct field VisibilityRecord.{f} of type {ty}")
}

fn get_str(m: &Map<String, Value>, f: &str) -> Result<String, String> {
    match field(m, f) {
        None => Ok(String::new()),
        Some(Value::String(s)) => Ok(s.clone()),
        Some(v) => Err(type_err(v, f, "string")),
    }
}

fn get_int(m: &Map<String, Value>, f: &str, ty: &str) -> Result<i64, String> {
    match field(m, f) {
        None => Ok(0),
        Some(Value::Number(n)) => n
            .as_i64()
            .ok_or_else(|| format!("unable to Unmarshal systemKeyMap: json: cannot unmarshal number {n} into Go struct field VisibilityRecord.{f} of type {ty}")),
        Some(v) => Err(type_err(v, f, ty)),
    }
}

fn get_bool(m: &Map<String, Value>, f: &str) -> Result<bool, String> {
    match field(m, f) {
        None => Ok(false),
        Some(Value::Bool(b)) => Ok(*b),
        Some(v) => Err(type_err(v, f, "bool")),
    }
}

fn ms_to_ns(ms: i64) -> i64 {
    ms.wrapping_mul(1_000_000)
}

/// Go `ConvertSearchResultToVisibilityRecord`.
pub fn convert_search_result_to_visibility_record(
    hit: &[Value],
    column_names: &[String],
) -> Result<VisibilityInfo, String> {
    if hit.len() != column_names.len() {
        return Err(format!(
            "length of hit ({}) is not equal with length of columnNames({})",
            hit.len(),
            column_names.len()
        ));
    }
    let mut sys = Map::new();
    for (k, v) in column_names.iter().zip(hit) {
        sys.insert(k.clone(), v.clone());
    }

    let mut attrs = Map::new();
    let mut memo = None;
    if let Some(a) = sys.get(ATTR).filter(|v| !v.is_null()) {
        let Value::String(s) = a else {
            return Err(format!(
                "assertion error. Can't convert systemKeyMap[Attr] to string. Found {}",
                go_type(a)
            ));
        };
        let parsed: Value = serde_json::from_str(s)
            .map_err(|e| format!("unable to Unmarshal searchAttribute map: {e}"))?;
        match go_json::numbers_to_f64(parsed) {
            Value::Object(m) => attrs = m,
            Value::Null => {}
            _ => {
                return Err(
                    "unable to Unmarshal searchAttribute map: json: cannot unmarshal into map"
                        .into(),
                )
            }
        }
        if let Some(m) = attrs.get(MEMO).filter(|v| !v.is_null()) {
            memo = Some(convert_memo(m).map_err(|e| format!("unable to convert memo: {e}"))?);
        }
        attrs.remove(MEMO);
    }
    if memo.as_ref().is_some_and(|m: &DataBlob| m.data.is_empty()) {
        memo = None;
    }

    let workflow_type = get_str(&sys, "WorkflowType")?;
    let mut rec = VisibilityInfo {
        domain_id: get_str(&sys, "DomainID")?,
        type_name: workflow_type.clone(),
        workflow_type,
        workflow_id: get_str(&sys, "WorkflowID")?,
        run_id: get_str(&sys, "RunID")?,
        start_time_ns: ms_to_ns(get_int(&sys, "StartTime", "int64")?),
        execution_time_ns: ms_to_ns(get_int(&sys, "ExecutionTime", "int64")?),
        task_list: get_str(&sys, "TaskList")?,
        is_cron: get_bool(&sys, "IsCron")?,
        num_clusters: get_int(&sys, "NumClusters", "int16")? as i16,
        cluster_attribute_scope: get_str(&sys, "ClusterAttributeScope")?,
        cluster_attribute_name: get_str(&sys, "ClusterAttributeName")?,
        shard_id: get_int(&sys, "ShardID", "int16")? as i16,
        search_attributes: attrs,
        memo,
        ..Default::default()
    };
    let update = get_int(&sys, "UpdateTime", "int64")?;
    if update > 0 {
        rec.update_time_ns = ms_to_ns(update);
    }
    let close = get_int(&sys, "CloseTime", "int64")?;
    if close > 0 {
        rec.close_time_ns = ms_to_ns(close);
        let status = get_int(&sys, "CloseStatus", "int")?;
        rec.status = (status >= 0).then_some(status as i32);
        rec.history_length = get_int(&sys, "HistoryLength", "int64")?;
    }
    Ok(rec)
}

fn go_type(v: &Value) -> &'static str {
    match v {
        Value::Bool(_) => "bool",
        Value::Number(_) => "json.Number",
        Value::Array(_) => "[]interface {}",
        Value::Object(_) => "map[string]interface {}",
        Value::String(_) => "string",
        Value::Null => "<nil>",
    }
}

/// Go `convertMemo`: the memo is a JSON-encoded `DataBlob`
/// (`{"Encoding":"thriftrw","Data":"<base64>"}`).
fn convert_memo(raw: &Value) -> Result<DataBlob, String> {
    use base64::Engine;
    let Value::String(s) = raw else {
        return Err(format!(
            "memoRaw is not a String: {}",
            go_type(raw).replace("json.Number", "float64")
        ));
    };
    let v: Value =
        serde_json::from_str(s).map_err(|e| format!("unable to unmarshal memoRawStr: {e}"))?;
    let mut db = DataBlob::default();
    if let Value::Object(m) = v {
        if let Some(e) = field(&m, "Encoding") {
            db.encoding = e
                .as_str()
                .ok_or("unable to unmarshal memoRawStr: Encoding is not a string")?
                .to_string();
        }
        if let Some(d) = field(&m, "Data") {
            let d = d
                .as_str()
                .ok_or("unable to unmarshal memoRawStr: Data is not a string")?;
            db.data = base64::engine::general_purpose::STANDARD
                .decode(d)
                .map_err(|e| format!("unable to unmarshal memoRawStr: {e}"))?;
        }
    }
    Ok(db)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn cols() -> Vec<String> {
        [
            "WorkflowID",
            "RunID",
            "WorkflowType",
            "DomainID",
            "StartTime",
            "ExecutionTime",
            "CloseTime",
            "CloseStatus",
            "HistoryLength",
            "TaskList",
            "IsCron",
            "NumClusters",
            "UpdateTime",
            "Attr",
        ]
        .iter()
        .map(|s| s.to_string())
        .collect()
    }

    // Go response_utility_test.go TestConvertSearchResultToVisibilityRecord
    #[test]
    fn convert_closed_record() {
        let hit = vec![
            json!("wfid"),
            json!("rid"),
            json!("wftype"),
            json!("domainid"),
            json!(10),
            json!(11),
            json!(12),
            json!(1),
            json!(5),
            json!("tsklst"),
            json!(true),
            json!(1),
            json!(13),
            json!(
                r#"{"CustomStringField":"customA","CustomIntField":1,"Memo":"{\"Encoding\":\"thriftrw\",\"Data\":\"WQ==\"}"}"#
            ),
        ];
        let r = convert_search_result_to_visibility_record(&hit, &cols()).unwrap();
        assert_eq!(r.workflow_id, "wfid");
        assert_eq!(r.type_name, "wftype");
        assert_eq!(r.start_time_ns, 10_000_000);
        assert_eq!(r.close_time_ns, 12_000_000);
        assert_eq!(r.update_time_ns, 13_000_000);
        assert_eq!(r.status, Some(1));
        assert_eq!(r.history_length, 5);
        assert!(r.is_cron);
        assert_eq!(
            r.memo,
            Some(DataBlob {
                encoding: "thriftrw".into(),
                data: b"Y".to_vec()
            })
        );
        assert!(!r.search_attributes.contains_key("Memo"));
        let mut f = r.indexed_fields();
        f.sort();
        assert_eq!(
            f,
            vec![
                ("CustomIntField".into(), b"1".to_vec()),
                ("CustomStringField".into(), b"\"customA\"".to_vec())
            ]
        );
    }

    #[test]
    fn convert_open_record_and_errors() {
        let mut hit = vec![
            json!("wfid"),
            json!("rid"),
            json!("wftype"),
            json!("domainid"),
            json!(10),
            json!(11),
            json!(-1),
            json!(-1),
            json!(-1),
            json!("tsklst"),
            json!(false),
            json!(1),
            json!(-1),
            Value::Null,
        ];
        let r = convert_search_result_to_visibility_record(&hit, &cols()).unwrap();
        assert_eq!(r.close_time_ns, 0);
        assert_eq!(r.status, None);
        assert_eq!(r.update_time_ns, 0);
        assert!(r.memo.is_none());
        hit.pop();
        assert!(convert_search_result_to_visibility_record(&hit, &cols())
            .unwrap_err()
            .starts_with("length of hit (13)"));
        hit.push(json!(1));
        assert!(convert_search_result_to_visibility_record(&hit, &cols())
            .unwrap_err()
            .starts_with("assertion error."));
    }
}
