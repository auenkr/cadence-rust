//! Domain audit snapshots and the existing Go time/event cursor.
use uuid::Uuid;

use crate::{
    domain_audit::{
        audit_page_next_token, audit_page_window, now_unix_nanos, DomainAuditLog,
        DomainAuditLogPage,
    },
    matching_domain_metadata::GoDomainBlob,
};

use super::{
    binary, get_i64, get_str, key, number, ordered_i64, sdk_error, string, take_bytes, DynamoError,
    DynamoTable, Item,
};

pub(super) async fn create(
    table: &DynamoTable,
    log: &DomainAuditLog,
    ttl_seconds: i32,
) -> Result<(), String> {
    let domain = canonical(&log.domain_id)?;
    let event = canonical(&log.event_id)?;
    let mut row = key(
        &partition(&domain, log.operation_type),
        &sort_key(log.created_time_nanos, &event),
    );
    for (name, value) in [
        ("created_at", log.created_time_nanos),
        ("updated_at", log.last_updated_time_nanos),
    ] {
        row.insert(name.into(), number(value));
    }
    for (name, value) in [
        ("event_id", &event),
        ("identity", &log.identity),
        ("identity_type", &log.identity_type),
        ("comment", &log.comment),
        ("before_encoding", &log.state_before.encoding),
        ("after_encoding", &log.state_after.encoding),
    ] {
        row.insert(name.into(), string(value));
    }
    row.insert("before".into(), binary(log.state_before.data.clone()));
    row.insert("after".into(), binary(log.state_after.data.clone()));
    if ttl_seconds > 0 {
        row.insert(
            "expires_at".into(),
            number(now_unix_nanos() / 1_000_000_000 + i64::from(ttl_seconds)),
        );
    }
    table
        .client
        .put_item()
        .table_name(&table.name)
        .set_item(Some(row))
        .send()
        .await
        .map_err(sdk_error)
        .map_err(text)?;
    Ok(())
}

pub(super) async fn get_page(
    table: &DynamoTable,
    domain: &str,
    operation: i32,
    page_size: usize,
    token: Option<&[u8]>,
) -> Result<DomainAuditLogPage, String> {
    if page_size == 0 {
        return Err("invalid domain audit page size".into());
    }
    let domain = canonical(domain)?;
    let (time, event) = audit_page_window(token, now_unix_nanos())?;
    if time < 0 {
        return Ok(DomainAuditLogPage::default());
    }
    let partition = partition(&domain, operation);
    let lower = sort_key(time, &event);
    let upper = sort_key(0, "~");
    let mut cursor = Some(key(&partition, &lower));
    let mut logs = Vec::new();
    loop {
        let output = table
            .query(&partition)
            .key_condition_expression("pk = :pk AND sk BETWEEN :lower AND :upper")
            .expression_attribute_values(":lower", string(&lower))
            .expression_attribute_values(":upper", string(&upper))
            .filter_expression("attribute_not_exists(expires_at) OR expires_at > :now")
            .expression_attribute_values(":now", number(now_unix_nanos() / 1_000_000_000))
            .limit(i32::try_from(page_size - logs.len()).unwrap_or(i32::MAX))
            .set_exclusive_start_key(cursor)
            .send()
            .await
            .map_err(sdk_error)
            .map_err(text)?;
        for item in output.items.unwrap_or_default() {
            logs.push(decode(item, &domain, operation).map_err(text)?);
        }
        cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
        if logs.len() == page_size || cursor.is_none() {
            return Ok(DomainAuditLogPage {
                next_page_token: audit_page_next_token(&logs, page_size),
                logs,
            });
        }
    }
}

fn decode(mut row: Item, domain: &str, operation: i32) -> Result<DomainAuditLog, DynamoError> {
    let before = take_bytes(&mut row, "before")?;
    let after = take_bytes(&mut row, "after")?;
    let value = |field| get_str(&row, field).map(str::to_owned);
    Ok(DomainAuditLog {
        domain_id: domain.to_owned(),
        event_id: value("event_id")?,
        operation_type: operation,
        created_time_nanos: get_i64(&row, "created_at")?,
        last_updated_time_nanos: get_i64(&row, "updated_at")?,
        identity: value("identity")?,
        identity_type: value("identity_type")?,
        comment: value("comment")?,
        state_before: GoDomainBlob {
            data: before,
            encoding: value("before_encoding")?,
        },
        state_after: GoDomainBlob {
            data: after,
            encoding: value("after_encoding")?,
        },
    })
}

fn partition(domain: &str, operation: i32) -> String {
    format!("domain-audit#{domain}#{operation}")
}

fn sort_key(time: i64, event: &str) -> String {
    format!("{:016x}#{event}", !ordered_i64(time))
}

fn canonical(id: &str) -> Result<String, String> {
    Uuid::parse_str(id).map(|id| id.to_string()).map_err(text)
}

fn text(error: impl std::fmt::Display) -> String {
    error.to_string()
}
