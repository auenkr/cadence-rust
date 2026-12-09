//! Domain audit snapshots with stable Go-compatible time/event cursors.

use mongodb::{
    bson::{doc, Binary, DateTime, Document},
    options::IndexOptions,
    sync::Collection,
    IndexModel,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

use super::{binary, MongoDb};
use crate::{
    domain_audit::{
        audit_page_next_token, audit_page_window, now_unix_nanos, DomainAuditLog,
        DomainAuditLogPage,
    },
    matching_domain_metadata::GoDomainBlob,
    matching_postgres::outside_runtime,
};

#[derive(Clone, Serialize, Deserialize)]
struct AuditBlob {
    data: Binary,
    encoding: String,
}

impl From<&GoDomainBlob> for AuditBlob {
    fn from(blob: &GoDomainBlob) -> Self {
        Self {
            data: binary(blob.data.clone()),
            encoding: blob.encoding.clone(),
        }
    }
}

impl From<AuditBlob> for GoDomainBlob {
    fn from(blob: AuditBlob) -> Self {
        Self {
            data: blob.data.bytes,
            encoding: blob.encoding,
        }
    }
}

#[derive(Clone, Serialize, Deserialize)]
struct AuditRow {
    #[serde(rename = "_id")]
    id: Document,
    domain_id: String,
    event_id: String,
    operation_type: i32,
    created_time_nanos: i64,
    last_updated_time_nanos: i64,
    identity: String,
    identity_type: String,
    comment: String,
    state_before: AuditBlob,
    state_after: AuditBlob,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<DateTime>,
}

impl AuditRow {
    fn new(log: &DomainAuditLog, ttl_seconds: i32) -> Result<Self, String> {
        let domain_id = canonical_id(&log.domain_id)?;
        let event_id = canonical_id(&log.event_id)?;
        let expires_at = (ttl_seconds > 0).then(|| {
            DateTime::from_millis(
                DateTime::now().timestamp_millis() + i64::from(ttl_seconds) * 1000,
            )
        });
        Ok(Self {
            id: doc! { "domain_id": &domain_id, "event_id": &event_id },
            domain_id,
            event_id,
            operation_type: log.operation_type,
            created_time_nanos: log.created_time_nanos,
            last_updated_time_nanos: log.last_updated_time_nanos,
            identity: log.identity.clone(),
            identity_type: log.identity_type.clone(),
            comment: log.comment.clone(),
            state_before: (&log.state_before).into(),
            state_after: (&log.state_after).into(),
            expires_at,
        })
    }

    fn into_log(self) -> DomainAuditLog {
        DomainAuditLog {
            event_id: self.event_id,
            domain_id: self.domain_id,
            operation_type: self.operation_type,
            created_time_nanos: self.created_time_nanos,
            last_updated_time_nanos: self.last_updated_time_nanos,
            identity: self.identity,
            identity_type: self.identity_type,
            comment: self.comment,
            state_before: self.state_before.into(),
            state_after: self.state_after.into(),
        }
    }
}

#[derive(Clone)]
pub(super) struct MongoDomainAuditStore {
    rows: Collection<AuditRow>,
}

impl MongoDomainAuditStore {
    pub(super) fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let rows = db.database.collection("domain_audit_log");
        outside_runtime(|| {
            rows.create_indexes([
            IndexModel::builder()
                .keys(doc! { "domain_id": 1, "operation_type": 1, "created_time_nanos": -1, "event_id": 1 })
                .options(IndexOptions::builder().name("domain_audit_page".to_owned()).build())
                .build(),
            IndexModel::builder()
                .keys(doc! { "expires_at": 1 })
                .options(IndexOptions::builder().name("domain_audit_expiry".to_owned())
                    .expire_after(Duration::ZERO).build())
                .build(),
        ]).run()
        })?;
        Ok(Self { rows })
    }

    pub(super) fn create(&self, log: &DomainAuditLog, ttl_seconds: i32) -> Result<(), String> {
        let row = AuditRow::new(log, ttl_seconds)?;
        outside_runtime(|| {
            self.rows
                .replace_one(doc! { "_id": &row.id }, &row)
                .upsert(true)
                .run()
                .map(|_| ())
                .map_err(|error| error.to_string())
        })
    }

    pub(super) fn get_page(
        &self,
        domain_id: &str,
        operation_type: i32,
        page_size: usize,
        page_token: Option<&[u8]>,
    ) -> Result<DomainAuditLogPage, String> {
        if page_size == 0 {
            return Err("invalid domain audit page size".into());
        }
        let limit = i64::try_from(page_size).map_err(|error| error.to_string())?;
        let (time, event) = audit_page_window(page_token, now_unix_nanos())?;
        let query = doc! {
            "domain_id": canonical_id(domain_id)?,
            "operation_type": operation_type,
            "created_time_nanos": { "$gte": 0_i64 },
            "$and": [
                { "$or": [
                    { "created_time_nanos": { "$lt": time } },
                    { "created_time_nanos": time, "event_id": { "$gt": event } },
                ] },
                { "$or": [
                    { "expires_at": { "$exists": false } },
                    { "expires_at": { "$gt": DateTime::now() } },
                ] },
            ],
        };
        let logs = outside_runtime(|| {
            self.rows
                .find(query)
                .sort(doc! { "created_time_nanos": -1, "event_id": 1 })
                .limit(limit)
                .run()?
                .map(|row| row.map(AuditRow::into_log))
                .collect::<mongodb::error::Result<Vec<_>>>()
        })
        .map_err(|error| error.to_string())?;
        let next_page_token = audit_page_next_token(&logs, page_size);
        Ok(DomainAuditLogPage {
            logs,
            next_page_token,
        })
    }
}

fn canonical_id(id: &str) -> Result<String, String> {
    Uuid::parse_str(id)
        .map(|id| id.to_string())
        .map_err(|error| error.to_string())
}
