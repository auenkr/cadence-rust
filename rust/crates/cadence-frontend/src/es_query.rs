//! Advanced-visibility query layer: port of Go `common/elasticsearch/validator`,
//! the cch123/elasticsql SQL->DSL conversion and Cadence's
//! `es_visibility_store.go` post-processing (page tokens, sort, search_after,
//! time/close-status value conversion, ListOpen/ListClosed bodies).
//!
//! Pure logic (no I/O) so it is unit-testable; the HTTP client lives in
//! `es_visibility.rs`.

use cadence_api::go_json;
use cadence_persistence::visibility_reader::parse_rfc3339;
use serde::{Deserialize, Serialize};
use serde_json::{json, Map, Value};
use std::collections::HashMap;

/// Error classification mirroring the Go error types the callers map to.
#[derive(Debug, Clone, PartialEq)]
pub enum QueryError {
    BadRequest(String),
    Internal(String),
}

fn bad(m: impl Into<String>) -> QueryError {
    QueryError::BadRequest(m.into())
}

use cadence_service_core::sql_clause::*;

// ---------------------------------------------------------------- validator

fn is_system_key(k: &str) -> bool {
    cadence_api::search_attributes::is_system_indexed_key(k)
}

fn is_union_select(clause: &str) -> bool {
    let Ok(t) = tokenize(clause) else {
        return false;
    };
    let Some(u) = t.iter().position(|x| kw(x, "union")) else {
        return false;
    };
    let mut j = u + 1;
    if t.get(j).is_some_and(|x| kw(x, "all") || kw(x, "distinct")) {
        j += 1;
    }
    t.get(j).is_some_and(|x| kw(x, "select")) && parse_clause_prefix_ok(&t[..u])
}

fn parse_clause_prefix_ok(t: &[Tok]) -> bool {
    let mut p = P {
        t: t.to_vec(),
        i: 0,
    };
    p.expr().is_ok() && p.peek().is_none()
}

/// Port of `VisibilityQueryValidator.ValidateQuery`.
pub fn validate_query<V>(
    clause: &str,
    valid_attrs: &HashMap<String, V>,
    enable_validation: bool,
) -> Result<String, QueryError> {
    if clause.is_empty() {
        return Ok(String::new());
    }
    let clause = clause.trim();
    if clause.is_empty() {
        return Err(bad("Invalid query."));
    }
    let mut parsed = parse_clause(clause).map_err(|_| {
        // Go's parser accepts `<where> UNION SELECT ...` as a Union statement,
        // which the validator reports as "Invalid select query.".
        if is_union_select(clause) {
            bad("Invalid select query.")
        } else {
            bad("Invalid query.")
        }
    })?;
    let valid = |k: &str| !enable_validation || valid_attrs.contains_key(k);
    let mut buf = String::new();
    if let Some(w) = parsed.where_.as_mut() {
        validate_where(w, &valid)?;
        buf.push_str(&fmt_expr(w));
    }
    if !parsed.order.is_empty() {
        let mut parts = Vec::new();
        for (o, dir) in parsed.order.iter() {
            let name = match o {
                Operand::Col(n, _) => n,
                _ => return Err(bad("invalid order by expression")),
            };
            if !valid(name) {
                return Err(bad("invalid order by attribute"));
            }
            let full = if is_system_key(name) {
                name.clone()
            } else {
                format!("Attr.{name}")
            };
            parts.push(format!("{} {}", fmt_col(&full, false), dir));
        }
        buf.push_str(" order by ");
        buf.push_str(&parts.join(", "));
    }
    Ok(buf)
}

fn validate_where(e: &mut Expr, valid: &dyn Fn(&str) -> bool) -> Result<(), QueryError> {
    match e {
        Expr::And(l, r) | Expr::Or(l, r) => {
            validate_where(l, valid)?;
            validate_where(r, valid)
        }
        Expr::Paren(x) => validate_where(x, valid),
        Expr::Cmp(l, _, _) => prefix_col(l, valid, "invalid comparison expression"),
        Expr::Range(l, _, _, _) => prefix_col(l, valid, "invalid range expression"),
        Expr::Not(_) | Expr::Is => Err(bad("invalid where clause")),
    }
}

fn prefix_col(l: &mut Operand, valid: &dyn Fn(&str) -> bool, msg: &str) -> Result<(), QueryError> {
    let name = match l {
        // Go's ColName splits `qualifier.name`; validation uses the name only.
        Operand::Col(n, _) => n.rsplit('.').next().unwrap_or(n).to_owned(),
        _ => return Err(bad(msg)),
    };
    if !valid(&name) {
        return Err(bad(format!("invalid search attribute {name:?}")));
    }
    if !is_system_key(&name) {
        *l = Operand::Col(format!("Attr.{name}"), false);
    }
    Ok(())
}

// ---------------------------------------------------- elasticsql conversion

fn col_name(o: &Operand) -> Result<String, QueryError> {
    match o {
        Operand::Col(n, _) => Ok(n.clone()),
        _ => Err(bad(
            "elasticsql: invalid comparison expression, the left must be a column name",
        )),
    }
}

/// Column text as elasticsql emits it (backtick-wrapped if the validator
/// quoted it, because `fmt_col` quotes names containing '.').
fn es_col(o: &Operand) -> Result<String, QueryError> {
    match o {
        Operand::Col(n, _) => Ok(if n.contains('.') {
            format!("`{n}`")
        } else {
            n.clone()
        }),
        _ => col_name(o),
    }
}

fn val_text(o: &Operand) -> String {
    match o {
        Operand::Val(v, _) => v.clone(),
        Operand::Other(s) => s.clone(),
        Operand::Col(n, _) => n.clone(),
        Operand::Tuple(_) => String::new(),
    }
}

fn convert_expr(e: &Expr, parent: Option<&str>) -> Result<Value, QueryError> {
    match e {
        Expr::Paren(x) => convert_expr(x, parent),
        Expr::Not(_) => Err(bad("elasticsql: not expression currently not supported")),
        Expr::Is => Err(bad("elasticsql: is expression currently not supported")),
        Expr::And(l, r) | Expr::Or(l, r) => {
            let (key, me) = if matches!(e, Expr::And(..)) {
                ("must", "and")
            } else {
                ("should", "or")
            };
            let lv = convert_expr(l, Some(me))?;
            let rv = convert_expr(r, Some(me))?;
            let mut items = Vec::new();
            for v in [lv, rv] {
                // merge children of the same operator flat
                match flatten_bool(&v, key) {
                    Some(inner) => items.extend(inner),
                    None => items.push(v),
                }
            }
            let _ = parent;
            Ok(json!({"bool": { key: items }}))
        }
        Expr::Cmp(l, op, r) => {
            let c = col_name(l)?.replace('`', "");
            let missing = matches!(r, Operand::Col(n, false) if n == "missing");
            if matches!(r, Operand::Col(..)) && !missing {
                return Err(bad(
                    "elasticsql: column name on the right side of compare operator is not supported",
                ));
            }
            let v = val_text(r);
            let mp = |c: &str, v: &str| json!({"match_phrase": { c: {"query": v}}});
            let rng = |c: &str, k: &str, v: &str| json!({"range": { c: { k: v }}});
            let node = match op.as_str() {
                "=" => {
                    if missing {
                        json!({"missing": {"field": c}})
                    } else {
                        mp(&c, &v)
                    }
                }
                "!=" if missing => json!({"bool": {"must_not": [{"missing": {"field": c}}]}}),
                "!=" => json!({"bool": {"must_not": [mp(&c, &v)]}}),
                ">=" => rng(&c, "from", &v),
                "<=" => rng(&c, "to", &v),
                ">" => rng(&c, "gt", &v),
                "<" => rng(&c, "lt", &v),
                "in" | "not in" => {
                    let items: Vec<Value> = match r {
                        Operand::Tuple(t) => t
                            .iter()
                            .map(|(x, quoted)| {
                                if *quoted {
                                    Value::String(x.clone())
                                } else {
                                    serde_json::from_str(x)
                                        .unwrap_or_else(|_| Value::String(x.clone()))
                                }
                            })
                            .collect(),
                        _ => vec![],
                    };
                    let terms = json!({"terms": { c: items }});
                    if op == "in" {
                        terms
                    } else {
                        json!({"bool": {"must_not": terms}})
                    }
                }
                "wildcard" => {
                    let pat = format!("{}*", v.replace('%', "*").replace('_', "?"));
                    if v.trim().is_empty() {
                        json!({"match_all": {}})
                    } else {
                        json!({"wildcard": { c: {"value": pat, "case_insensitive": true}}})
                    }
                }
                "like" => mp(&c, &v.replace('%', "")),
                "not like" => json!({"bool": {"must_not": mp(&c, &v.replace('%', ""))}}),
                _ => return Err(bad(format!("elasticsql: {op} is not supported"))),
            };
            Ok(wrap_top(node, parent))
        }
        Expr::Range(l, _neg, a, b) => {
            let c = es_col(l)?;
            let node = json!({"range": { c: {"from": val_text(a), "to": val_text(b)}}});
            Ok(wrap_top(node, parent))
        }
    }
}

fn wrap_top(node: Value, parent: Option<&str>) -> Value {
    if parent.is_none() {
        json!({"bool": {"must": [node]}})
    } else {
        node
    }
}

fn flatten_bool(v: &Value, key: &str) -> Option<Vec<Value>> {
    let b = v.get("bool")?.as_object()?;
    if b.len() != 1 {
        return None;
    }
    b.get(key)?.as_array().cloned()
}

/// Output of the SQL->DSL step (before Cadence post-processing).
fn sql_to_dsl(clause: &str, page_size: i64) -> Result<Value, QueryError> {
    let parsed = parse_clause(clause).map_err(|_| bad("elasticsql: syntax error"))?;
    let query = match &parsed.where_ {
        None => json!({"bool": {"must": [{"match_all": {}}]}}),
        Some(e) => convert_expr(&preprocess_like(e), None)?,
    };
    let (from, size) = parsed.limit.unwrap_or((0, page_size));
    let mut dsl = Map::new();
    dsl.insert("query".into(), query);
    dsl.insert("from".into(), json!(from));
    dsl.insert("size".into(), json!(size));
    if !parsed.order.is_empty() {
        let mut s = Vec::new();
        for (o, d) in &parsed.order {
            s.push(json!({ es_col(o)?: d }));
        }
        dsl.insert("sort".into(), Value::Array(s));
    }
    Ok(Value::Object(dsl))
}

/// Port of `extractLikeClauses`/`replaceDummyWithWildcard`: `col LIKE 'pat'`
/// on an unquoted column becomes a case-insensitive wildcard query.
fn preprocess_like(e: &Expr) -> Expr {
    match e {
        Expr::And(l, r) => Expr::And(Box::new(preprocess_like(l)), Box::new(preprocess_like(r))),
        Expr::Or(l, r) => Expr::Or(Box::new(preprocess_like(l)), Box::new(preprocess_like(r))),
        Expr::Paren(x) => Expr::Paren(Box::new(preprocess_like(x))),
        Expr::Cmp(Operand::Col(n, false), op, Operand::Val(v, true))
            if op == "like" && !n.contains('.') && !v.is_empty() && !v.contains('\'') =>
        {
            // marker: wildcard comparison, resolved in convert via op "wildcard"
            Expr::Cmp(
                Operand::Col(n.clone(), false),
                "wildcard".into(),
                Operand::Val(v.clone(), true),
            )
        }
        o => o.clone(),
    }
}

// ----------------------------------------------------------- post-processing

const TIME_KEYS: [&str; 4] = ["StartTime", "CloseTime", "ExecutionTime", "UpdateTime"];
const RANGE_KEYS: [&str; 5] = ["from", "to", "gt", "lt", "query"];

fn close_status_from_str(s: &str) -> Result<i64, QueryError> {
    let upper = s.to_ascii_uppercase();
    Ok(match upper.as_str() {
        "COMPLETED" => 0,
        "FAILED" => 1,
        "CANCELED" => 2,
        "TERMINATED" => 3,
        "CONTINUED_AS_NEW" => 4,
        "TIMED_OUT" => 5,
        other => i64::from(other.parse::<i32>().map_err(|error| {
            use std::num::IntErrorKind;
            let reason = match error.kind() {
                IntErrorKind::PosOverflow | IntErrorKind::NegOverflow => "value out of range",
                _ => "invalid syntax",
            };
            bad(format!("unknown enum value {upper:?} for \"WorkflowExecutionCloseStatus\": strconv.ParseInt: parsing {upper:?}: {reason}"))
        })?),
    })
}

fn process_values(v: &mut Value) -> Result<(), QueryError> {
    match v {
        Value::Object(m) => {
            let keys: Vec<String> = m.keys().cloned().collect();
            for k in keys {
                let is_time = TIME_KEYS.contains(&k.as_str());
                let is_status = k == "CloseStatus";
                if (is_time || is_status) && m[&k].is_object() {
                    let inner = m.get_mut(&k).and_then(|x| x.as_object_mut()).unwrap();
                    for rk in RANGE_KEYS {
                        if let Some(Value::String(s)) = inner.get(rk).cloned() {
                            if s.parse::<i64>().is_ok() {
                                continue;
                            }
                            let n = if is_time {
                                let (sec, nano) = parse_rfc3339(&s).map_err(bad)?;
                                sec.wrapping_mul(1_000_000_000).wrapping_add(nano)
                            } else {
                                close_status_from_str(&s)?
                            };
                            inner.insert(rk.to_string(), Value::String(n.to_string()));
                        }
                    }
                } else if let Some(x) = m.get_mut(&k) {
                    process_values(x)?;
                }
            }
            Ok(())
        }
        Value::Array(a) => {
            for x in a {
                process_values(x)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

fn replace_node(v: &mut Value, target: &Value, with: &Value) {
    if v == target {
        *v = with.clone();
        return;
    }
    match v {
        Value::Object(m) => m.values_mut().for_each(|x| replace_node(x, target, with)),
        Value::Array(a) => a.iter_mut().for_each(|x| replace_node(x, target, with)),
        _ => {}
    }
}

fn add_must(dsl: &mut Value, extra: Value) {
    let old = dsl["query"]["bool"].take();
    dsl["query"]["bool"] = json!({"must": [extra, {"bool": old}]});
}

fn standard_processing(dsl: &mut Value, domain_id: &str) -> Result<(), QueryError> {
    for f in ["StartTime", "CloseTime"] {
        let missing = json!({"missing": {"field": f}});
        let with = json!({"bool": {"must_not": {"exists": {"field": f}}}});
        replace_node(&mut dsl["query"], &missing, &with);
    }
    let compact = serde_json::to_string(&dsl["query"]).unwrap_or_default();
    if compact.contains("{\"range\":{\"ExecutionTime\":") {
        add_must(dsl, json!({"range": {"ExecutionTime": {"gt": "0"}}}));
    }
    if !domain_id.is_empty() {
        add_must(
            dsl,
            json!({"match_phrase": {"DomainID": {"query": domain_id}}}),
        );
    }
    process_values(dsl)
}

// ----------------------------------------------------------------- tokens

/// Port of `ElasticVisibilityPageToken` (no omitempty, same field names).
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct PageToken {
    #[serde(rename = "From")]
    pub from: i64,
    #[serde(rename = "SortValue")]
    pub sort_value: Value,
    #[serde(rename = "TieBreaker")]
    pub tie_breaker: String,
    #[serde(rename = "ScrollID")]
    pub scroll_id: String,
}

impl PageToken {
    pub fn decode(data: &[u8]) -> Result<PageToken, QueryError> {
        if data.is_empty() {
            return Ok(PageToken::default());
        }
        let derr = |e: String| bad(format!("unable to deserialize page token. err: {e}"));
        let fields = go_json::token_fields(data, "elasticsearch.ElasticVisibilityPageToken", true)
            .map_err(derr)?;
        let mut token = PageToken::default();
        for (field, value) in fields {
            let bad_field = |name: &str, ty: &str| {
                derr(go_json::field_type_error(
                    value,
                    &format!("ElasticVisibilityPageToken.{name}"),
                    ty,
                ))
            };
            if field.eq_ignore_ascii_case("SortValue") {
                token.sort_value =
                    serde_json::from_str(value.get()).map_err(|error| derr(error.to_string()))?;
            } else if go_json::kind(value) != "null" {
                if field.eq_ignore_ascii_case("From") {
                    token.from = value.get().parse().map_err(|_| bad_field("From", "int"))?;
                } else if field.eq_ignore_ascii_case("TieBreaker") {
                    token.tie_breaker = serde_json::from_str(value.get())
                        .map_err(|_| bad_field("TieBreaker", "string"))?;
                } else if field.eq_ignore_ascii_case("ScrollID") {
                    token.scroll_id = serde_json::from_str(value.get())
                        .map_err(|_| bad_field("ScrollID", "string"))?;
                }
            }
        }
        Ok(token)
    }
    pub fn encode(&self) -> Vec<u8> {
        serde_json::to_vec(self).unwrap_or_default()
    }
    pub fn should_search_after(&self) -> bool {
        !self.tie_breaker.is_empty()
    }
}

fn clean_dsl(s: &str) -> String {
    // strip backticks wrapped around `Attr.xxx`
    let mut out = String::with_capacity(s.len());
    let c: Vec<char> = s.chars().collect();
    let mut i = 0;
    while i < c.len() {
        if c[i] == '`' {
            if let Some(j) = c[i + 1..].iter().position(|x| *x == '`') {
                let inner: String = c[i + 1..i + 1 + j].iter().collect();
                if inner.starts_with("Attr.")
                    && inner[5..].chars().all(|x| x.is_alphanumeric() || x == '_')
                {
                    out.push_str(&inner);
                    i += j + 2;
                    continue;
                }
            }
        }
        out.push(c[i]);
        i += 1;
    }
    out
}

fn process_sort(
    dsl: &mut Value,
    token: &PageToken,
    attr_types: &dyn Fn(&str) -> Option<i32>,
) -> Result<(), QueryError> {
    let sort = dsl.get("sort").and_then(|s| s.as_array()).cloned();
    let (field, mut arr) = match sort {
        None => (
            "StartTime".to_string(),
            vec![json!({"StartTime": "desc"}), json!({"RunID": "desc"})],
        ),
        Some(a) if a.is_empty() => (
            "StartTime".to_string(),
            vec![json!({"StartTime": "desc"}), json!({"RunID": "desc"})],
        ),
        Some(a) => {
            if a.len() > 1 {
                return Err(bad("only one field can be used to sort"));
            }
            let f = a[0]
                .as_object()
                .and_then(|m| m.keys().next().cloned())
                .unwrap_or_default();
            let bare = f.trim_matches('`');
            let name = bare.strip_prefix("Attr.").unwrap_or(bare);
            if attr_types(name) == Some(0) {
                return Err(bad(
                    "not able to sort by IndexedValueTypeString field, use IndexedValueTypeKeyword field",
                ));
            }
            let mut a = a;
            a.insert(1, json!({"RunID": "desc"}));
            (f, a)
        }
    };
    let _ = &mut arr;
    dsl["sort"] = Value::Array(arr);
    if token.should_search_after() {
        let sort_value = search_after_value(
            &token.sort_value,
            attr_types(
                field
                    .trim_matches('`')
                    .strip_prefix("Attr.")
                    .unwrap_or(field.trim_matches('`')),
            ),
        );
        dsl["search_after"] = json!([sort_value, token.tie_breaker]);
        dsl.as_object_mut().map(|m| m.remove("from"));
    } else {
        dsl["from"] = json!(token.from);
    }
    Ok(())
}

/// Go `getValueOfSearchAfterInJSON`: Int/Datetime/Bool sort values are
/// integers; a missing field makes ES return +-9.223372036854776E18, which Go
/// clamps to MinInt64/MaxInt64 by sign.
fn search_after_value(value: &Value, field_type: Option<i32>) -> Value {
    if matches!(field_type, Some(2) | Some(4) | Some(5)) {
        if let Value::Number(n) = value {
            if let Some(i) = n.as_i64() {
                return json!(i);
            }
            return if n.to_string().starts_with('-') {
                json!(i64::MIN)
            } else {
                json!(i64::MAX)
            };
        }
    }
    value.clone()
}

/// `getESQueryDSL` (ListWorkflowExecutions): returns the serialised body.
pub fn dsl_for_list(
    query: &str,
    domain_id: &str,
    page_size: i64,
    token: &PageToken,
    attr_types: &dyn Fn(&str) -> Option<i32>,
) -> Result<String, QueryError> {
    let mut dsl = sql_to_dsl_checked(query, page_size)?;
    standard_processing(&mut dsl, domain_id).map_err(query_parse_error)?;
    process_sort(&mut dsl, token, attr_types)?;
    Ok(clean_dsl(&serde_json::to_string(&dsl).unwrap_or_default()))
}

/// `getESQueryDSLForScan`: no sort, scroll based.
pub fn dsl_for_scan(query: &str, domain_id: &str, page_size: i64) -> Result<String, QueryError> {
    let mut dsl = sql_to_dsl_checked(query, page_size)?;
    standard_processing(&mut dsl, domain_id).map_err(query_parse_error)?;
    if let Some(m) = dsl.as_object_mut() {
        m.remove("sort");
    }
    Ok(serde_json::to_string(&dsl).unwrap_or_default())
}

/// `getESQueryDSLForCount`: only the query part.
pub fn dsl_for_count(query: &str, domain_id: &str) -> Result<String, QueryError> {
    // Go's count store always appends a nonempty query after WHERE.
    let trimmed = query.trim_start();
    if trimmed.to_ascii_lowercase().starts_with("order by") {
        let position = "select * from dummy where order ".len() + query.len() - trimmed.len();
        return Err(bad(format!(
            "Error when parse query: syntax error at position {position} near 'order'"
        )));
    }
    let mut dsl = sql_to_dsl_checked(query, 1)?;
    standard_processing(&mut dsl, domain_id).map_err(query_parse_error)?;
    if let Some(m) = dsl.as_object_mut() {
        m.remove("from");
        m.remove("size");
        m.remove("sort");
    }
    Ok(serde_json::to_string(&dsl).unwrap_or_default())
}

fn sql_to_dsl_checked(query: &str, page_size: i64) -> Result<Value, QueryError> {
    sql_to_dsl(query.trim(), page_size).map_err(query_parse_error)
}

fn query_parse_error(error: QueryError) -> QueryError {
    match error {
        QueryError::BadRequest(message) => bad(format!("Error when parse query: {message}")),
        other => other,
    }
}

/// Body of `ListOpenWorkflowExecutions` / `ListClosed…` (`getSearchResult`).
#[allow(clippy::too_many_arguments)]
pub fn open_closed_body(
    domain_id: &str,
    is_open: bool,
    earliest_nanos: i64,
    latest_nanos: i64,
    page_size: i64,
    token: &PageToken,
    match_query: Option<(String, Value)>,
) -> String {
    let field = if is_open { "StartTime" } else { "CloseTime" };
    // Go: earliest-1µs .. latest+1µs, stringified, clamped on overflow.
    let lo = earliest_nanos.saturating_sub(1000);
    let hi = latest_nanos.saturating_add(1000);
    let mut must = vec![json!({"match": {"DomainID": {"query": domain_id}}})];
    if let Some((k, v)) = match_query {
        must.push(json!({"match": { k: {"query": v}}}));
    }
    let mut b = Map::new();
    let exists = json!({"exists": {"field": "CloseStatus"}});
    if is_open {
        b.insert("must_not".into(), exists);
    } else {
        must.push(exists);
    }
    b.insert(
        "must".into(),
        if must.len() == 1 {
            must.remove(0)
        } else {
            Value::Array(must)
        },
    );
    b.insert(
        "filter".into(),
        json!({"range": { field: {
            "from": lo.to_string(), "to": hi.to_string(),
            "include_lower": true, "include_upper": true}}}),
    );
    let mut dsl = Map::new();
    dsl.insert("query".into(), json!({"bool": Value::Object(b)}));
    dsl.insert("size".into(), json!(page_size));
    dsl.insert(
        "sort".into(),
        json!([{ field: {"order": "desc"}}, {"RunID": {"order": "desc"}}]),
    );
    if token.should_search_after() {
        dsl.insert(
            "search_after".into(),
            json!([token.sort_value, token.tie_breaker]),
        );
    } else {
        dsl.insert("from".into(), json!(token.from));
    }
    serde_json::to_string(&Value::Object(dsl)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    #[test]
    fn page_token_decode_matches_go_json_rules() {
        assert_eq!(PageToken::decode(b"null").unwrap(), PageToken::default());
        let t = PageToken::decode(br#"{"scrollid":"abc","FROM":3} {"x":1}"#).unwrap();
        assert_eq!((t.scroll_id.as_str(), t.from), ("abc", 3));
        assert!(PageToken::decode(b"[1]").is_err());
        assert_eq!(PageToken::decode(br#"{"From":"x"}"#),
            Err(bad("unable to deserialize page token. err: json: cannot unmarshal string into Go struct field ElasticVisibilityPageToken.From of type int")));
        assert_eq!(
            PageToken::decode(br#"{"ScrollID":"a","scrollid":"b","ScrollID":null}"#)
                .unwrap()
                .scroll_id,
            "b"
        );
    }

    use super::*;

    fn attrs() -> HashMap<String, i32> {
        let mut m = HashMap::new();
        m.insert("CustomKeywordField".to_string(), 1);
        m.insert("WorkflowID".to_string(), 0);
        m.insert("StartTime".to_string(), 4);
        m
    }

    #[test]
    fn validate_prefixes_custom_keys() {
        let a = attrs();
        let q = validate_query(
            "WorkflowID = 'a' and CustomKeywordField = 'b' order by StartTime",
            &a,
            true,
        )
        .unwrap();
        assert_eq!(
            q,
            "WorkflowID = 'a' and `Attr.CustomKeywordField` = 'b' order by StartTime asc"
        );
    }

    #[test]
    fn validate_errors() {
        let a = attrs();
        assert_eq!(validate_query("a = ", &a, true), Err(bad("Invalid query.")));
        assert_eq!(
            validate_query("Nope = 'x'", &a, true),
            Err(bad("invalid search attribute \"Nope\""))
        );
        assert_eq!(
            validate_query("not WorkflowID = 'x'", &a, true),
            Err(bad("invalid where clause"))
        );
        assert_eq!(
            validate_query("order by Nope", &a, true),
            Err(bad("invalid order by attribute"))
        );
        assert_eq!(validate_query("", &a, true), Ok(String::new()));
        assert_eq!(validate_query(" ", &a, true), Err(bad("Invalid query.")));
        // validation disabled accepts unknown keys
        assert!(validate_query("Nope = 'x'", &a, false).is_ok());
    }

    #[test]
    fn dsl_simple_equality() {
        let a = attrs();
        let q = validate_query("WorkflowID = 'wf1'", &a, true).unwrap();
        let s = dsl_for_list(&q, "dom", 10, &PageToken::default(), &|_| None).unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["size"], json!(10));
        assert_eq!(v["from"], json!(0));
        assert_eq!(
            v["query"]["bool"]["must"][0],
            json!({"match_phrase": {"DomainID": {"query": "dom"}}})
        );
        assert_eq!(
            v["query"]["bool"]["must"][1]["bool"]["must"][0],
            json!({"match_phrase": {"WorkflowID": {"query": "wf1"}}})
        );
        assert_eq!(v["sort"], json!([{"StartTime": "desc"}, {"RunID": "desc"}]));
    }

    #[test]
    fn dsl_custom_attr_strips_backticks_and_time_converts() {
        let a = attrs();
        let q = validate_query(
            "CustomKeywordField = 'x' and StartTime > '2021-01-01T00:00:00Z'",
            &a,
            true,
        )
        .unwrap();
        let s = dsl_for_count(&q, "d").unwrap();
        assert!(s.contains("\"Attr.CustomKeywordField\""), "{s}");
        assert!(!s.contains('`'));
        assert!(s.contains("\"gt\":\"1609459200000000000\""), "{s}");
        let v: Value = serde_json::from_str(&s).unwrap();
        assert!(v.get("size").is_none() && v.get("from").is_none());
    }

    #[test]
    fn order_only_query_is_accepted_by_scan_and_rejected_by_count() {
        let query = " order by StartTime desc";
        let scan: Value = serde_json::from_str(&dsl_for_scan(query, "d", 3).unwrap()).unwrap();
        assert_eq!(scan["size"], 3);
        assert!(scan.get("sort").is_none());
        assert_eq!(
            dsl_for_count(query, "d"),
            Err(bad(
                "Error when parse query: syntax error at position 33 near 'order'"
            ))
        );
    }

    #[test]
    fn scan_and_count_keep_go_custom_between_field() {
        let q = validate_query("CustomKeywordField between 'a' and 'z'", &attrs(), true).unwrap();
        for dsl in [dsl_for_scan(&q, "d", 3), dsl_for_count(&q, "d")] {
            assert!(dsl.unwrap().contains("\"`Attr.CustomKeywordField`\""));
        }
    }

    #[test]
    fn scan_and_count_forward_rfc3339_conversion_error() {
        let query = "StartTime > 'bad'";
        let expected = bad(
            r#"Error when parse query: parsing time "bad" as "2006-01-02T15:04:05Z07:00": cannot parse "bad" as "2006""#,
        );
        assert_eq!(dsl_for_scan(query, "d", 3), Err(expected.clone()));
        assert_eq!(dsl_for_count(query, "d"), Err(expected));
    }

    #[test]
    fn dsl_close_status_and_missing() {
        let s = dsl_for_count("CloseStatus > 'FAILED' and CloseTime = missing", "d").unwrap();
        assert!(s.contains("\"CloseStatus\":{\"gt\":\"1\"}"), "{s}");
        assert!(
            s.contains("\"must_not\":{\"exists\":{\"field\":\"CloseTime\"}}"),
            "{s}"
        );
    }

    #[test]
    fn dsl_in_between_or() {
        let s = dsl_for_count(
            "WorkflowType in ('a', 'b') or HistoryLength between 1 and 5",
            "d",
        )
        .unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        let inner = &v["query"]["bool"]["must"][1]["bool"]["should"];
        assert_eq!(inner[0], json!({"terms": {"WorkflowType": ["a", "b"]}}));
        assert_eq!(
            inner[1],
            json!({"range": {"HistoryLength": {"from": "1", "to": "5"}}})
        );
    }

    #[test]
    fn like_becomes_wildcard() {
        let s = dsl_for_count("WorkflowType like 'ab_c%'", "d").unwrap();
        assert!(s.contains("\"wildcard\""), "{s}");
    }

    #[test]
    fn execution_time_adds_gt_zero() {
        let s = dsl_for_count("ExecutionTime > 5", "d").unwrap();
        assert!(
            s.contains("{\"range\":{\"ExecutionTime\":{\"gt\":\"0\"}}}"),
            "{s}"
        );
    }

    #[test]
    fn search_after_converts_by_field_type() {
        let ty = |f: &str| match f {
            "CloseTime" => Some(5),
            "WorkflowID" => Some(0),
            _ => None,
        };
        let tok = |v: Value| PageToken {
            from: 0,
            sort_value: v,
            tie_breaker: "run".into(),
            scroll_id: String::new(),
        };
        let neg: Value = serde_json::from_str("-9.223372036854776E18").unwrap();
        let s = dsl_for_list("order by CloseTime desc", "d", 5, &tok(neg), &ty).unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["search_after"], json!([i64::MIN, "run"]));
        let pos: Value = serde_json::from_str("9.223372036854776E18").unwrap();
        let s = dsl_for_list("order by CloseTime asc", "d", 5, &tok(pos), &ty).unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["search_after"], json!([i64::MAX, "run"]));
        assert_eq!(search_after_value(&json!(7), Some(2)), json!(7));
        assert_eq!(
            search_after_value(&json!("Infinity"), Some(3)),
            json!("Infinity")
        );
        assert_eq!(search_after_value(&Value::Null, Some(1)), Value::Null);
    }

    #[test]
    fn sort_string_error_is_lowercase_and_empty_domain_skipped() {
        let e = dsl_for_list(
            "order by WorkflowID desc",
            "d",
            5,
            &PageToken::default(),
            &|f| if f == "WorkflowID" { Some(0) } else { None },
        )
        .unwrap_err();
        assert!(matches!(e, QueryError::BadRequest(m) if m.starts_with("not able to sort")));
        let s = dsl_for_list("", "", 5, &PageToken::default(), &|_| None).unwrap();
        assert!(!s.contains("DomainID"));
        let s = dsl_for_list("", "d", 5, &PageToken::default(), &|_| None).unwrap();
        assert!(s.contains("DomainID"));
    }

    #[test]
    fn parse_error_message() {
        let e = dsl_for_count("WorkflowID = = 'x'", "d").unwrap_err();
        assert!(matches!(e, QueryError::BadRequest(m) if m.starts_with("Error when parse query")));
    }

    #[test]
    fn sort_user_field_and_search_after() {
        let tok = PageToken {
            from: 0,
            sort_value: json!(123),
            tie_breaker: "run".into(),
            scroll_id: String::new(),
        };
        let s = dsl_for_list("order by CloseTime desc", "d", 5, &tok, &|_| None).unwrap();
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(v["sort"], json!([{"CloseTime": "desc"}, {"RunID": "desc"}]));
        assert_eq!(v["search_after"], json!([123, "run"]));
        assert!(v.get("from").is_none());
        let e = dsl_for_list(
            "order by CloseTime desc, StartTime desc",
            "d",
            5,
            &PageToken::default(),
            &|_| None,
        );
        assert_eq!(e, Err(bad("only one field can be used to sort")));
    }

    #[test]
    fn sort_by_string_rejected() {
        let e = dsl_for_list(
            "order by Attr.S desc",
            "d",
            5,
            &PageToken::default(),
            &|n| {
                if n == "S" {
                    Some(0)
                } else {
                    None
                }
            },
        );
        assert!(
            matches!(e, Err(QueryError::BadRequest(m)) if m.contains("IndexedValueTypeString"))
        );
    }

    #[test]
    fn page_token_roundtrip_and_errors() {
        let t = PageToken {
            from: 7,
            ..Default::default()
        };
        assert_eq!(PageToken::decode(&t.encode()).unwrap(), t);
        assert!(
            matches!(PageToken::decode(b"{bad"), Err(QueryError::BadRequest(m)) if m.starts_with("unable to deserialize page token"))
        );
        assert_eq!(PageToken::decode(b"").unwrap(), PageToken::default());
    }

    #[test]
    fn open_closed_shapes() {
        let s = open_closed_body(
            "d",
            true,
            1_000_000,
            2_000_000,
            10,
            &PageToken::default(),
            None,
        );
        let v: Value = serde_json::from_str(&s).unwrap();
        assert_eq!(
            v["query"]["bool"]["must"],
            json!({"match": {"DomainID": {"query": "d"}}})
        );
        assert_eq!(
            v["query"]["bool"]["must_not"],
            json!({"exists": {"field": "CloseStatus"}})
        );
        assert_eq!(
            v["query"]["bool"]["filter"]["range"]["StartTime"]["from"],
            json!("999000")
        );
        assert_eq!(
            v["query"]["bool"]["filter"]["range"]["StartTime"]["to"],
            json!("2001000")
        );
        let c = open_closed_body(
            "d",
            false,
            0,
            0,
            10,
            &PageToken::default(),
            Some(("WorkflowType".into(), json!("t"))),
        );
        let v: Value = serde_json::from_str(&c).unwrap();
        assert_eq!(v["query"]["bool"]["must"].as_array().unwrap().len(), 3);
        assert_eq!(v["sort"][0], json!({"CloseTime": {"order": "desc"}}));
    }

    /// Mirrors go/common/elasticsearch/validator TestValidateQuery.
    #[test]
    #[rustfmt::skip]
    fn go_validate_query_table() {
        let mut a: HashMap<String, i32> = cadence_api::search_attributes::default_indexed_keys()
            .into_keys()
            .map(|k| (k, 0))
            .collect();
        for k in ["Custom_Field", "Custom_0", "Custom.Field", "Custom-Field"] {
            a.insert(k.to_string(), 0);
        }
        let cases: &[(&str, Result<&str, &str>)] = &[
            ("", Ok("")),
            ("WorkflowID = 'wid'", Ok("WorkflowID = 'wid'")),
            ("CustomStringField = 'custom'", Ok("`Attr.CustomStringField` = 'custom'")),
            ("Invalid SQL", Err("Invalid query.")),
            ("InvalidWhereExpr", Err("invalid where clause")),
            ("WorkflowID = 'wid' and 1 < 2", Err("invalid comparison expression")),
            ("1 between 1 and 2 or WorkflowID = 'wid'", Err("invalid range expression")),
            ("Invalid = 'a' and 1 < 2", Err("invalid search attribute \"Invalid\"")),
            ("Invalid between 1 and 2 or WorkflowID = 'wid'", Err("invalid search attribute \"Invalid\"")),
            ("order by InvalidField desc", Err("invalid order by attribute")),
            ("order by 123", Err("invalid order by expression")),
            ("WorkflowID = 'wid'; SELECT * FROM important_table;", Err("Invalid query.")),
            ("WorkflowID = 'wid' and (RunID = 'rid' or 1 = 1)", Err("invalid comparison expression")),
            ("WorkflowID = 'wid' union select * from dummy", Err("Invalid select query.")),
            ("Custom_Field = 'value'", Ok("`Attr.Custom_Field` = 'value'")),
            ("Custom_0 = 'value'", Ok("`Attr.Custom_0` = 'value'")),
            ("Custom.Field = 'value'", Err("invalid search attribute \"Field\"")),
            ("Custom-Field = 'value'", Err("invalid comparison expression")),
            ("CustomStringField not like 'value'", Ok("`Attr.CustomStringField` not like 'value'")),
        ];
        for (q, want) in cases {
            let got = validate_query(q, &a, true);
            match want {
                Ok(v) => assert_eq!(got, Ok(v.to_string()), "{q}"),
                Err(m) => assert_eq!(got, Err(bad(*m)), "{q}"),
            }
        }
    }
}
