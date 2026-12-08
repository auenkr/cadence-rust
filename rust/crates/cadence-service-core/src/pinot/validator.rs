//! Go `common/pinot/pinotQueryValidator.go`, on top of the shared
//! `sql_clause` AST (port of the xwb1989/sqlparser subset Cadence uses).

use std::collections::{HashMap, HashSet};

use cadence_api::enums::IndexedValueType;

use crate::sql_clause::{fmt_col, fmt_expr, fmt_operand, parse_clause, Expr, Operand};

use super::PinotError;

const TIME_SYSTEM_KEYS: [&str; 4] = ["StartTime", "CloseTime", "ExecutionTime", "UpdateTime"];

fn is_time_key(k: &str) -> bool {
    TIME_SYSTEM_KEYS.contains(&k)
}

/// Go `definition.IsSystemBoolKey`.
fn is_system_bool_key(k: &str) -> bool {
    k == "IsCron"
}

/// Go `VisibilityQueryValidator`.
#[derive(Debug, Clone, Default)]
pub struct VisibilityQueryValidator {
    pub valid_search_attributes: HashMap<String, IndexedValueType>,
    /// `None` mirrors a nil map from dynamic config.
    pub pinot_optimized_query_columns: Option<HashSet<String>>,
}

/// Go `common.IsJustOrderByClause`.
pub fn is_just_order_by_clause(clause: &str) -> bool {
    let w = clause.trim().to_ascii_lowercase();
    w.starts_with("order by")
}

/// Column name as Go `colName.Name.String()` (qualifier dropped).
fn col_name(o: &Operand) -> Option<String> {
    match o {
        Operand::Col(n, _) => Some(n.rsplit('.').next().unwrap_or(n).to_string()),
        _ => None,
    }
}

fn sql_val(o: &Operand) -> Option<&str> {
    match o {
        Operand::Val(v, _) => Some(v.as_str()),
        _ => None,
    }
}

fn err(s: impl Into<String>) -> String {
    s.into()
}

impl VisibilityQueryValidator {
    pub fn new(
        valid_search_attributes: HashMap<String, IndexedValueType>,
        pinot_optimized_query_columns: Option<HashSet<String>>,
    ) -> Self {
        Self {
            valid_search_attributes,
            pinot_optimized_query_columns,
        }
    }

    /// Go `ValidateQuery`.
    pub fn validate_query(&self, where_clause: &str) -> Result<String, PinotError> {
        if where_clause.is_empty() {
            return Ok(String::new());
        }
        let wc = where_clause.trim();
        let parsed = parse_clause(wc)
            .map_err(|_| PinotError::BadRequest(format!("Invalid query: syntax error in: {wc}")))?;
        let mut res = String::new();
        if let Some(w) = &parsed.where_ {
            res = self
                .validate_where_expr(w)
                .map_err(PinotError::BadRequest)?;
        }
        if !parsed.order.is_empty() {
            let items: Vec<String> = parsed
                .order
                .iter()
                .map(|(o, d)| match o {
                    Operand::Col(n, b) => format!("{} {}", fmt_col(n, *b), d),
                    o => format!("{} {}", fmt_operand(o), d),
                })
                .collect();
            res.push_str(" order by ");
            res.push_str(&items.join(", "));
        }
        Ok(res)
    }

    fn validate_where_expr(&self, e: &Expr) -> Result<String, String> {
        match e {
            Expr::And(l, r) => {
                let l = self.validate_where_expr(l)?;
                let r = self.validate_where_expr(r)?;
                Ok(format!("{l} and {r}"))
            }
            Expr::Or(l, r) => {
                let l = self.validate_where_expr(l)?;
                let r = self.validate_where_expr(r)?;
                Ok(format!("({l} or {r})"))
            }
            Expr::Cmp(l, op, r) => self.validate_comparison_expr(l, op, r),
            Expr::Range(l, n, a, b) => self.validate_range_expr(l, *n, a, b),
            Expr::Paren(x) => self.validate_where_expr(x),
            _ => Err(err("invalid where clause")),
        }
    }

    fn validate_range_expr(
        &self,
        l: &Operand,
        not: bool,
        from: &Operand,
        to: &Operand,
    ) -> Result<String, String> {
        let col =
            col_name(l).ok_or_else(|| err("invalid range expression: fail to get colname"))?;
        if !self.is_valid_search_attributes(&col) {
            return Err(format!("invalid search attribute {col:?}"));
        }
        if cadence_api::search_attributes::is_system_indexed_key(&col) {
            let mut from = from.clone();
            let mut to = to.clone();
            if is_time_key(&col) {
                if let Some(v) = sql_val(&from) {
                    from = trim_time(v)
                        .map_err(|e| format!("trim time field {col} got error: {e}"))?;
                }
                if let Some(v) = sql_val(&to) {
                    to = trim_time(v)
                        .map_err(|e| format!("trim time field {col} got error: {e}"))?;
                }
            }
            return Ok(fmt_expr(&Expr::Range(l.clone(), not, from, to)));
        }
        let lo =
            sql_val(from).ok_or_else(|| err("invalid range expression: fail to get lowerbound"))?;
        let hi =
            sql_val(to).ok_or_else(|| err("invalid range expression: fail to get upperbound"))?;
        Ok(format!(
            "(JSON_MATCH(Attr, '\"$.{col}\" is not null') AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.{col}') AS INT) >= {lo} AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.{col}') AS INT) <= {hi})"
        ))
    }

    fn validate_comparison_expr(
        &self,
        l: &Operand,
        op: &str,
        r: &Operand,
    ) -> Result<String, String> {
        let col = col_name(l).ok_or_else(|| err("invalid comparison expression, left"))?;
        if !self.is_valid_search_attributes(&col) {
            return Err(format!("invalid search attribute {col:?}"));
        }
        if cadence_api::search_attributes::is_system_indexed_key(&col) {
            return self.process_system_key(l, &col, op, r);
        }
        self.process_custom_key(&col, op, r)
    }

    /// Go `IsValidSearchAttributes`.
    pub fn is_valid_search_attributes(&self, key: &str) -> bool {
        self.valid_search_attributes.contains_key(key)
    }

    /// Go `IsOptimizedQueryColumn`.
    pub fn is_optimized_query_column(&self, col: &str) -> bool {
        self.pinot_optimized_query_columns
            .as_ref()
            .is_some_and(|m| m.contains(col))
    }

    fn process_system_bool_key(&self, col: &str, r: &Operand) -> Result<String, String> {
        match r {
            Operand::Other(b) if b == "true" || b == "false" => Ok(format!("{col} = {b}")),
            Operand::Val(v, _) => {
                let lv = v.to_lowercase();
                if lv != "false" && lv != "true" {
                    return Err(format!("invalid bool value in pinot_query_validator: {v}"));
                }
                Ok(format!("{col} = {v}"))
            }
            o => Err(format!(
                "failed to process a bool key to SQLVal: {}",
                fmt_operand(o)
            )),
        }
    }

    fn process_system_key(
        &self,
        l: &Operand,
        col: &str,
        op: &str,
        r: &Operand,
    ) -> Result<String, String> {
        if is_system_bool_key(col) {
            return self.process_system_bool_key(col, r);
        }
        if op == "like" {
            let v = sql_val(r)
                .ok_or_else(|| format!("right comparison is invalid: {}", fmt_operand(r)))?;
            return Ok(format!("TEXT_MATCH({col}, '/.*{v}.*/')"));
        }
        let mut right = r.clone();
        if op != "=" && op != "!=" {
            if is_time_key(col) {
                let v = sql_val(r)
                    .ok_or_else(|| format!("right comparison is invalid: {}", fmt_operand(r)))?;
                right =
                    trim_time(v).map_err(|e| format!("trim time field {col} got error: {e}"))?;
            }
            return Ok(fmt_expr(&Expr::Cmp(l.clone(), op.to_string(), right)));
        }
        match r {
            Operand::Val(v, _) => {
                if is_time_key(col) {
                    right = trim_time(v)
                        .map_err(|e| format!("trim time field {col} got error: {e}"))?;
                } else if col == "CloseStatus" {
                    right = parse_close_status(v)
                        .map_err(|e| format!("parse CloseStatus field got error: {e}"))?;
                }
            }
            Operand::Col(n, _) => {
                let v = n.rsplit('.').next().unwrap_or(n);
                if v != "missing" {
                    return Err(format!("right comparison is invalid string value: {v}"));
                }
                let nv = if col.to_lowercase() == "historylength" {
                    "0"
                } else {
                    "-1"
                };
                right = Operand::Val(nv.into(), false);
            }
            o => return Err(format!("right comparison is invalid: {}", fmt_operand(o))),
        }
        Ok(fmt_expr(&Expr::Cmp(l.clone(), op.to_string(), right)))
    }

    fn process_in_clause(&self, col: &str, r: &Operand) -> Result<String, String> {
        let Operand::Tuple(items) = r else {
            return Err(err("invalid IN expression, right"));
        };
        let values: Vec<String> = items.iter().map(|(v, _)| format!("''{v}''")).collect();
        let joined = values.join(",");
        Ok(format!(
            "JSON_MATCH(Attr, '\"$.{col}\" IN ({joined})') or JSON_MATCH(Attr, '\"$.{col}[*]\" IN ({joined})')"
        ))
    }

    fn process_custom_key(&self, col: &str, op: &str, r: &Operand) -> Result<String, String> {
        let val_type = self
            .valid_search_attributes
            .get(col)
            .cloned()
            .ok_or_else(|| err("invalid search attribute"))?;
        let optimized = self.is_optimized_query_column(col);
        let operator = op.to_lowercase();
        if operator == "in" {
            return self.process_in_clause(col, r);
        }
        let v = sql_val(r).ok_or_else(|| err("invalid comparison expression, right"))?;
        Ok(match val_type {
            IndexedValueType::String => process_custom_string(&operator, col, v, optimized),
            IndexedValueType::Keyword => process_custom_keyword(&operator, col, v, optimized),
            IndexedValueType::Datetime => {
                let t =
                    trim_time(v).map_err(|e| format!("trim time field {col} got error: {e}"))?;
                let tv = sql_val(&t).unwrap_or_default().to_string();
                process_custom_num(&operator, col, &tv, "BIGINT")
            }
            IndexedValueType::Double => process_custom_num(&operator, col, v, "DOUBLE"),
            IndexedValueType::Int => process_custom_num(&operator, col, v, "INT"),
            _ => process_equal(col, v),
        })
    }
}

fn process_custom_num(op: &str, col: &str, v: &str, ty: &str) -> String {
    if op == "=" {
        return process_equal(col, v);
    }
    format!("(JSON_MATCH(Attr, '\"$.{col}\" is not null') AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.{col}') AS {ty}) {op} {v})")
}

fn process_equal(col: &str, v: &str) -> String {
    format!("JSON_MATCH(Attr, '\"$.{col}\"=''{v}''')")
}

fn process_custom_keyword(op: &str, col: &str, v: &str, optimized: bool) -> String {
    if optimized {
        return format!("{col} {op} '{}'", v.replace('-', ""));
    }
    if v.is_empty() {
        return process_custom_string(op, col, v, optimized);
    }
    let connector = if op == "!=" { "and" } else { "or" };
    format!("(JSON_MATCH(Attr, '\"$.{col}\"{op}''{v}''') {connector} JSON_MATCH(Attr, '\"$.{col}[*]\"{op}''{v}'''))")
}

fn process_custom_string(op: &str, col: &str, v: &str, optimized: bool) -> String {
    if optimized {
        return format!("{col} {op} '{}'", v.replace('-', ""));
    }
    let not = if op == "!=" { "NOT " } else { "" };
    if v.is_empty() {
        return format!("JSON_MATCH(Attr, '\"$.{col}\" is not null') AND {not}JSON_MATCH(Attr, 'REGEXP_LIKE(\"$.{col}\", ''^$'')')");
    }
    format!("JSON_MATCH(Attr, '\"$.{col}\" is not null') AND {not}JSON_MATCH(Attr, 'REGEXP_LIKE(\"$.{col}\", ''.*{v}.*'')')")
}

fn trim_time(v: &str) -> Result<Operand, String> {
    parse_time(v)
        .map(|n| Operand::Val(n.to_string(), false))
        .map_err(|_| format!("error: failed to parse int from SQLVal {v}"))
}

/// Go `parseTime`.
pub fn parse_time(s: &str) -> Result<i64, String> {
    if s.is_empty() {
        return Err("invalid time string".into());
    }
    if let Ok(t) = chrono::DateTime::parse_from_rfc3339(s) {
        return Ok(t.timestamp_millis());
    }
    if let Ok(i) = s.parse::<i64>() {
        return Ok(if i < 0 {
            i
        } else if s.len() > 13 {
            i / 1_000_000
        } else {
            i
        });
    }
    Err("invalid time string".into())
}

/// Go `parseCloseStatus`.
fn parse_close_status(s: &str) -> Result<Operand, String> {
    if let Ok(i) = s.parse::<i64>() {
        return Ok(Operand::Val(i.to_string(), false));
    }
    let v = match s.to_uppercase().as_str() {
        "COMPLETED" => 0,
        "FAILED" => 1,
        "CANCELED" => 2,
        "TERMINATED" => 3,
        "CONTINUED_AS_NEW" => 4,
        "TIMED_OUT" => 5,
        _ => {
            return Err(format!(
                "unknown enum value {s:?} for \"WorkflowExecutionCloseStatus\": strconv.ParseInt: parsing {s:?}: invalid syntax"
            ))
        }
    };
    Ok(Operand::Val(v.to_string(), false))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn validator() -> VisibilityQueryValidator {
        let mut m = cadence_api::search_attributes::default_indexed_keys();
        m.insert("CustomStringField".into(), IndexedValueType::String);
        m.insert("CustomKeywordField".into(), IndexedValueType::Keyword);
        m.insert("CustomIntField".into(), IndexedValueType::Int);
        m.insert("CustomDoubleField".into(), IndexedValueType::Double);
        m.insert("CustomDatetimeField".into(), IndexedValueType::Datetime);
        m.insert("IsDeleted".into(), IndexedValueType::Bool);
        VisibilityQueryValidator::new(m, None)
    }

    fn ok(q: &str) -> String {
        validator().validate_query(q).unwrap()
    }

    // Cases from Go pinotQueryValidator_test.go
    #[test]
    fn go_validate_query_cases() {
        assert_eq!(ok(""), "");
        assert_eq!(ok("WorkflowID = 'wid'"), "WorkflowID = 'wid'");
        assert_eq!(
            ok("WorkflowID = 'wid' order by StartTime desc"),
            "WorkflowID = 'wid' order by StartTime desc"
        );
        assert_eq!(
            ok("WorkflowID = 'wid' and (RunID = 'rid' or WorkflowType = 'type')"),
            "WorkflowID = 'wid' and (RunID = 'rid' or WorkflowType = 'type')"
        );
        assert_eq!(
            ok("WorkflowID = 'wid' or RunID = 'rid'"),
            "(WorkflowID = 'wid' or RunID = 'rid')"
        );
        assert_eq!(ok("WorkflowID = 'wid' and CustomStringField = 'custom'"), "WorkflowID = 'wid' and JSON_MATCH(Attr, '\"$.CustomStringField\" is not null') AND JSON_MATCH(Attr, 'REGEXP_LIKE(\"$.CustomStringField\", ''.*custom.*'')')");
        assert_eq!(ok("CustomKeywordField = 'keyword'"), "(JSON_MATCH(Attr, '\"$.CustomKeywordField\"=''keyword''') or JSON_MATCH(Attr, '\"$.CustomKeywordField[*]\"=''keyword'''))");
        assert_eq!(ok("CustomKeywordField != 'keyword'"), "(JSON_MATCH(Attr, '\"$.CustomKeywordField\"!=''keyword''') and JSON_MATCH(Attr, '\"$.CustomKeywordField[*]\"!=''keyword'''))");
        assert_eq!(
            ok("CustomIntField = 1"),
            "JSON_MATCH(Attr, '\"$.CustomIntField\"=''1''')"
        );
        assert_eq!(ok("CustomIntField > 1"), "(JSON_MATCH(Attr, '\"$.CustomIntField\" is not null') AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.CustomIntField') AS INT) > 1)");
        assert_eq!(ok("CustomIntField BETWEEN 1 AND 2"), "(JSON_MATCH(Attr, '\"$.CustomIntField\" is not null') AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.CustomIntField') AS INT) >= 1 AND CAST(JSON_EXTRACT_SCALAR(Attr, '$.CustomIntField') AS INT) <= 2)");
        assert_eq!(ok("CloseTime = missing"), "CloseTime = -1");
        assert_eq!(ok("HistoryLength = missing"), "HistoryLength = 0");
        assert_eq!(ok("CloseStatus = 'COMPLETED'"), "CloseStatus = 0");
        assert_eq!(ok("CloseStatus = 'completed'"), "CloseStatus = 0");
        assert_eq!(ok("CloseStatus = '1'"), "CloseStatus = 1");
        assert_eq!(
            ok("StartTime > 1707319950934000000"),
            "StartTime > 1707319950934"
        );
        assert_eq!(
            ok("StartTime = '2024-02-07T15:32:30Z'"),
            "StartTime = 1707319950000"
        );
        assert_eq!(ok("IsCron = true"), "IsCron = true");
        assert_eq!(ok("IsCron = 'false'"), "IsCron = false");
        assert_eq!(
            ok("WorkflowID like 'wid'"),
            "TEXT_MATCH(WorkflowID, '/.*wid.*/')"
        );
        assert_eq!(ok("CustomKeywordField in ('a', 'b')"), "JSON_MATCH(Attr, '\"$.CustomKeywordField\" IN (''a'',''b'')') or JSON_MATCH(Attr, '\"$.CustomKeywordField[*]\" IN (''a'',''b'')')");
        assert_eq!(ok("CustomStringField = ''"), "JSON_MATCH(Attr, '\"$.CustomStringField\" is not null') AND JSON_MATCH(Attr, 'REGEXP_LIKE(\"$.CustomStringField\", ''^$'')')");
        assert_eq!(ok("order by CloseTime desc"), " order by CloseTime desc");
    }

    #[test]
    fn go_validate_query_errors() {
        let v = validator();
        assert!(
            matches!(v.validate_query("Invalid = 'x'"), Err(PinotError::BadRequest(m)) if m == "invalid search attribute \"Invalid\"")
        );
        assert!(
            matches!(v.validate_query("IsCron = 'x'"), Err(PinotError::BadRequest(m)) if m == "invalid bool value in pinot_query_validator: x")
        );
        assert!(
            matches!(v.validate_query("CloseTime = abc"), Err(PinotError::BadRequest(m)) if m == "right comparison is invalid string value: abc")
        );
        assert!(
            matches!(v.validate_query("StartTime > 'bad'"), Err(PinotError::BadRequest(m)) if m.starts_with("trim time field StartTime got error"))
        );
        assert!(
            matches!(v.validate_query("WorkflowID = "), Err(PinotError::BadRequest(m)) if m.starts_with("Invalid query: "))
        );
    }

    #[test]
    fn optimized_columns() {
        let mut v = validator();
        v.pinot_optimized_query_columns =
            Some(["CustomStringField".to_string()].into_iter().collect());
        assert_eq!(
            v.validate_query("CustomStringField = 'a-b'").unwrap(),
            "CustomStringField = 'ab'"
        );
    }

    #[test]
    fn parse_time_cases() {
        assert_eq!(parse_time("-1").unwrap(), -1);
        assert_eq!(parse_time("1707319950934").unwrap(), 1707319950934);
        assert!(parse_time("").is_err());
    }
}
