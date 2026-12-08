//! Request translator of Go `common/persistence/pinot/pinot_visibility_store.go`
//! (`PinotQuery`, filters, `filterPrefix`, `parseOrderBy`, query getters).

use super::page_token::get_next_page_token;
use super::validator::{is_just_order_by_clause, VisibilityQueryValidator};
use super::PinotError;

pub const DESCENDING_ORDER: &str = "DESC";
pub const DOMAIN_ID: &str = "DomainID";
pub const WORKFLOW_ID: &str = "WorkflowID";
pub const RUN_ID: &str = "RunID";
pub const WORKFLOW_TYPE: &str = "WorkflowType";
pub const CLOSE_STATUS: &str = "CloseStatus";
pub const START_TIME: &str = "StartTime";
pub const CLOSE_TIME: &str = "CloseTime";
pub const ATTR: &str = "Attr";
/// Go `oneMicroSecondInNano` (subtracted from/added to millisecond bounds).
pub const ONE_MICRO_SECOND_IN_NANO: i64 = 1000;

/// Go `PinotQuery`.
#[derive(Debug, Clone, Default)]
pub struct PinotQuery {
    query: String,
    filters: String,
    sorters: String,
    limits: String,
}

impl PinotQuery {
    pub fn new(table: &str) -> Self {
        Self {
            query: format!("SELECT *\nFROM {table}\n"),
            ..Default::default()
        }
    }

    pub fn new_count(table: &str) -> Self {
        Self {
            query: format!("SELECT COUNT(*)\nFROM {table}\n"),
            ..Default::default()
        }
    }

    pub fn concat_sorter(&mut self, s: &str) {
        self.sorters.push_str(s);
        self.sorters.push('\n');
    }

    pub fn add_pinot_sorter(&mut self, order_by: &str, order: &str) {
        if self.sorters.is_empty() {
            self.sorters = "Order BY ".into();
        } else {
            self.sorters.push_str(", ");
        }
        self.sorters.push_str(&format!("{order_by} {order}\n"));
    }

    pub fn add_offset_and_limits(&mut self, offset: i64, limit: i64) {
        self.limits.push_str(&format!("LIMIT {offset}, {limit}\n"));
    }

    fn check_first_filter(&mut self) {
        if self.filters.is_empty() {
            self.filters = "WHERE ".into();
        } else {
            self.filters.push_str("AND ");
        }
    }

    pub fn add_equal_str(&mut self, obj: &str, val: &str) {
        self.check_first_filter();
        self.filters
            .push_str(&format!("{obj} = '{}'\n", escape_pinot_string_literal(val)));
    }

    pub fn add_equal_int(&mut self, obj: &str, val: i64) {
        self.check_first_filter();
        self.filters.push_str(&format!("{obj} = {val}\n"));
    }

    pub fn add_query(&mut self, q: &str) {
        self.check_first_filter();
        self.filters.push_str(&format!("{q}\n"));
    }

    pub fn add_gte(&mut self, obj: &str, val: i64) {
        self.check_first_filter();
        self.filters.push_str(&format!("{obj} >= {val}\n"));
    }

    pub fn add_time_range(&mut self, obj: &str, earliest: i64, latest: i64) {
        self.check_first_filter();
        self.filters
            .push_str(&format!("{obj} BETWEEN {earliest} AND {latest}\n"));
    }
}

impl std::fmt::Display for PinotQuery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}{}{}{}",
            self.query, self.filters, self.sorters, self.limits
        )
    }
}

pub fn escape_pinot_string_literal(v: &str) -> String {
    v.replace('\'', "''")
}

/// Go `filterPrefix`.
pub fn filter_prefix(q: &str) -> String {
    q.replace("`Attr.", "").replace('`', "")
}

/// Go `parseOrderBy`.
pub fn parse_order_by(element: &str) -> (String, String) {
    if is_just_order_by_clause(element) {
        return (String::new(), element.to_string());
    }
    if element.ends_with('\'') || element.ends_with('"') {
        return (element.to_string(), String::new());
    }
    if !element.to_lowercase().contains("order by") {
        return (element.to_string(), String::new());
    }
    let arr: Vec<&str> = element.split(' ').collect();
    let idx = find_last_order_by(&arr);
    if idx == 0 {
        return (element.to_string(), String::new());
    }
    (arr[..idx].join(" "), arr[idx..].join(" "))
}

/// Go `findLastOrderBy`.
pub fn find_last_order_by(list: &[&str]) -> usize {
    if list.len() < 2 {
        return 0;
    }
    let mut i = list.len() - 2;
    loop {
        if list[i].contains('"') || list[i].contains('\'') {
            return 0;
        }
        if list[i].to_lowercase() == "order" && list[i + 1].to_lowercase() == "by" {
            return i;
        }
        if i == 0 {
            return 0;
        }
        i -= 1;
    }
}

fn token_from(token: &[u8]) -> Result<i64, PinotError> {
    get_next_page_token(token)
        .map(|t| t.from)
        .map_err(|e| PinotError::Other(format!("next page token: {e}")))
}

fn bad(e: &PinotError, q: &str) -> PinotError {
    PinotError::BadRequest(format!("pinot query validator error: {e}, query: {q}"))
}

/// Shared inputs of the Go list requests (`InternalListWorkflowExecutionsRequest`).
#[derive(Debug, Clone, Default)]
pub struct ListRequest {
    pub domain_uuid: String,
    pub domain: String,
    /// Unix nanoseconds.
    pub earliest_ns: i64,
    pub latest_ns: i64,
    pub page_size: i32,
    pub next_page_token: Vec<u8>,
}

/// Extra filter of the typed list variants.
#[derive(Debug, Clone)]
pub enum ListFilter {
    All,
    Type(String),
    WorkflowId(String),
}

/// Go `getListWorkflowExecutionsQuery` / `...ByTypeQuery` / `...ByWorkflowIDQuery`.
pub fn get_list_query(
    table: &str,
    req: &ListRequest,
    filter: &ListFilter,
    is_closed: bool,
) -> Result<String, PinotError> {
    let from = if matches!(filter, ListFilter::All) {
        Some(token_from(&req.next_page_token)?)
    } else {
        None
    };
    let mut q = PinotQuery::new(table);
    q.add_equal_str(DOMAIN_ID, &req.domain_uuid);
    match filter {
        ListFilter::All => {}
        ListFilter::Type(t) => q.add_equal_str(WORKFLOW_TYPE, t),
        ListFilter::WorkflowId(w) => q.add_equal_str(WORKFLOW_ID, w),
    }
    let earliest = unix_milli(req.earliest_ns) - ONE_MICRO_SECOND_IN_NANO;
    let latest = unix_milli(req.latest_ns) + ONE_MICRO_SECOND_IN_NANO;
    if is_closed {
        q.add_time_range(CLOSE_TIME, earliest, latest);
        q.add_gte(CLOSE_STATUS, 0);
    } else {
        q.add_time_range(START_TIME, earliest, latest);
        q.add_equal_int(CLOSE_STATUS, -1);
        q.add_equal_int(CLOSE_TIME, -1);
    }
    q.add_pinot_sorter(START_TIME, DESCENDING_ORDER);
    let from = match from {
        Some(f) => f,
        None => token_from(&req.next_page_token)?,
    };
    q.add_offset_and_limits(from, req.page_size as i64);
    Ok(q.to_string())
}

/// Go `time.Time.UnixMilli` for Unix nanoseconds.
pub fn unix_milli(ns: i64) -> i64 {
    ns.div_euclid(1_000_000)
}

/// Go `getListWorkflowExecutionsByStatusQuery` (status already as its int value).
pub fn get_list_by_status_query(
    table: &str,
    req: &ListRequest,
    status: i32,
) -> Result<String, PinotError> {
    let mut q = PinotQuery::new(table);
    q.add_equal_str(DOMAIN_ID, &req.domain_uuid);
    q.add_equal_int(CLOSE_STATUS, status as i64);
    q.add_time_range(
        CLOSE_TIME,
        unix_milli(req.earliest_ns),
        unix_milli(req.latest_ns),
    );
    q.add_pinot_sorter(START_TIME, DESCENDING_ORDER);
    let from = token_from(&req.next_page_token)?;
    q.add_offset_and_limits(from, req.page_size as i64);
    Ok(q.to_string())
}

/// Go `getGetClosedWorkflowExecutionQuery`.
pub fn get_closed_execution_query(
    table: &str,
    domain_uuid: &str,
    workflow_id: &str,
    run_id: &str,
) -> String {
    let mut q = PinotQuery::new(table);
    q.add_equal_str(DOMAIN_ID, domain_uuid);
    q.add_gte(CLOSE_STATUS, 0);
    q.add_equal_str(WORKFLOW_ID, workflow_id);
    if !run_id.is_empty() {
        q.add_equal_str(RUN_ID, run_id);
    }
    q.to_string()
}

/// Go `getListWorkflowExecutionsByQueryQuery`.
pub fn get_list_by_query_query(
    v: &VisibilityQueryValidator,
    table: &str,
    domain_uuid: &str,
    query: &str,
    page_size: i32,
    next_page_token: &[u8],
) -> Result<String, PinotError> {
    let from = token_from(next_page_token)?;
    let mut q = PinotQuery::new(table);
    q.add_equal_str(DOMAIN_ID, domain_uuid);
    let rq = query.trim();
    if rq.is_empty() {
        q.add_offset_and_limits(from, page_size as i64);
        return Ok(q.to_string());
    }
    let rq = filter_prefix(rq);
    if is_just_order_by_clause(&rq) {
        q.concat_sorter(&rq);
        q.add_offset_and_limits(from, page_size as i64);
        return Ok(q.to_string());
    }
    let (cmp, order_by) = parse_order_by(&rq);
    let cmp = v.validate_query(&cmp).map_err(|e| bad(&e, query))?;
    let cmp = filter_prefix(&cmp);
    if !cmp.is_empty() {
        q.add_query(&cmp);
    }
    if !order_by.is_empty() {
        q.concat_sorter(&order_by);
    }
    if q.sorters.is_empty() {
        q.add_pinot_sorter(START_TIME, "DESC");
    }
    q.add_offset_and_limits(from, page_size as i64);
    Ok(q.to_string())
}

/// Go `getCountWorkflowExecutionsQuery`.
pub fn get_count_query(
    v: &VisibilityQueryValidator,
    table: &str,
    domain_uuid: &str,
    query: &str,
) -> Result<String, PinotError> {
    let mut q = PinotQuery::new_count(table);
    q.add_equal_str(DOMAIN_ID, domain_uuid);
    let rq = query.trim();
    if rq.is_empty() {
        return Ok(q.to_string());
    }
    let rq = filter_prefix(rq);
    let (cmp, _) = parse_order_by(&rq);
    let cmp = v.validate_query(&cmp).map_err(|e| bad(&e, query))?;
    let cmp = filter_prefix(&cmp);
    if !cmp.is_empty() {
        q.add_query(&cmp);
    }
    Ok(q.to_string())
}

/// Go `checkPageSize`.
pub fn check_page_size(page_size: i32) -> i32 {
    if page_size == 0 {
        1000
    } else {
        page_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cadence_api::enums::IndexedValueType;

    fn validator() -> VisibilityQueryValidator {
        let mut m = cadence_api::search_attributes::default_indexed_keys();
        m.insert("CustomStringField".into(), IndexedValueType::String);
        m.insert("CustomKeywordField".into(), IndexedValueType::Keyword);
        m.insert("CustomIntField".into(), IndexedValueType::Int);
        VisibilityQueryValidator::new(m, None)
    }

    // Go TestGetListWorkflowExecutionQuery
    #[test]
    fn list_by_query() {
        let v = validator();
        let tok = br#"{"From":11}"#;
        assert_eq!(
            get_list_by_query_query(&v, "tbl", "bfd5c907-f899-4baf-a7b2-2ab85e623ebd", "`Attr.CustomKeywordField` = 'keywordCustomized'", 10, tok).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'bfd5c907-f899-4baf-a7b2-2ab85e623ebd'\nAND (JSON_MATCH(Attr, '\"$.CustomKeywordField\"=''keywordCustomized''') or JSON_MATCH(Attr, '\"$.CustomKeywordField[*]\"=''keywordCustomized'''))\nOrder BY StartTime DESC\nLIMIT 11, 10\n"
        );
        assert_eq!(
            get_list_by_query_query(&v, "tbl", "d", "", 10, &[]).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nLIMIT 0, 10\n"
        );
        assert_eq!(
            get_list_by_query_query(&v, "tbl", "d", "order by CloseTime desc", 10, &[]).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\norder by CloseTime desc\nLIMIT 0, 10\n"
        );
        assert_eq!(
            get_list_by_query_query(&v, "tbl", "d", "CustomIntField = 1 Order by StartTime ASC", 10, &[]).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nAND JSON_MATCH(Attr, '\"$.CustomIntField\"=''1''')\nOrder by StartTime ASC\nLIMIT 0, 10\n"
        );
        assert!(
            matches!(get_list_by_query_query(&v, "tbl", "d", "Bad = 1", 10, &[]), Err(PinotError::BadRequest(m)) if m == "pinot query validator error: invalid search attribute \"Bad\", query: Bad = 1")
        );
        assert!(
            matches!(get_list_by_query_query(&v, "tbl", "d", "", 10, b"x"), Err(PinotError::Other(m)) if m.starts_with("next page token: "))
        );
    }

    #[test]
    fn count_and_list_queries() {
        let v = validator();
        assert_eq!(
            get_count_query(&v, "tbl", "d", "WorkflowID = 'w' order by StartTime").unwrap(),
            "SELECT COUNT(*)\nFROM tbl\nWHERE DomainID = 'd'\nAND WorkflowID = 'w'\n"
        );
        let req = ListRequest {
            domain_uuid: "d".into(),
            earliest_ns: 10_000_000,
            latest_ns: 20_000_000,
            page_size: 5,
            ..Default::default()
        };
        assert_eq!(
            get_list_query("tbl", &req, &ListFilter::All, false).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nAND StartTime BETWEEN -990 AND 1020\nAND CloseStatus = -1\nAND CloseTime = -1\nOrder BY StartTime DESC\nLIMIT 0, 5\n"
        );
        assert_eq!(
            get_list_query("tbl", &req, &ListFilter::Type("t'x".into()), true).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nAND WorkflowType = 't''x'\nAND CloseTime BETWEEN -990 AND 1020\nAND CloseStatus >= 0\nOrder BY StartTime DESC\nLIMIT 0, 5\n"
        );
        assert_eq!(
            get_list_by_status_query("tbl", &req, 1).unwrap(),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nAND CloseStatus = 1\nAND CloseTime BETWEEN 10 AND 20\nOrder BY StartTime DESC\nLIMIT 0, 5\n"
        );
        assert_eq!(
            get_closed_execution_query("tbl", "d", "w", ""),
            "SELECT *\nFROM tbl\nWHERE DomainID = 'd'\nAND CloseStatus >= 0\nAND WorkflowID = 'w'\n"
        );
        assert_eq!(check_page_size(0), 1000);
    }

    // Go TestParseOrderBy / TestFilterPrefix
    #[test]
    fn parse_order_by_cases() {
        assert_eq!(
            parse_order_by("a = 'order by x'"),
            ("a = 'order by x'".into(), "".into())
        );
        assert_eq!(parse_order_by("a = 1"), ("a = 1".into(), "".into()));
        assert_eq!(
            parse_order_by("a = 1 order by b desc"),
            ("a = 1".into(), "order by b desc".into())
        );
        assert_eq!(
            parse_order_by("order by b"),
            ("".into(), "order by b".into())
        );
        assert_eq!(filter_prefix("`Attr.a` = 1 and `b` = 2"), "a = 1 and b = 2");
    }
}
