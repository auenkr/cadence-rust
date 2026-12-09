//! Basic visibility for MongoDB. One record per domain and run makes the
//! open-to-closed transition atomic and keeps a delayed start from reopening it.

use mongodb::{
    bson::{doc, Binary, DateTime, Document},
    options::IndexOptions,
    sync::Collection,
    IndexModel,
};
use serde::{Deserialize, Serialize};
use std::time::Duration;
use uuid::Uuid;

use super::{binary, history_driver_error, is_duplicate_key, MongoDb};
use crate::{
    history_contract::PersistenceError,
    matching_postgres::outside_runtime,
    visibility_reader::{VisibilityError as E, VisibilityFilter, VisibilityRow, VisibilityStore},
};

#[derive(Clone, Serialize, Deserialize)]
struct Closed {
    time_us: i64,
    status: i32,
    history_length: i64,
}

#[derive(Clone, Serialize, Deserialize)]
struct VisibilityDocument {
    #[serde(rename = "_id")]
    id: Document,
    domain_id: String,
    run_id: String,
    workflow_id: String,
    start_time_us: i64,
    execution_time_us: i64,
    workflow_type_name: String,
    memo: Binary,
    encoding: String,
    is_cron: bool,
    update_time_us: i64,
    shard_id: i32,
    closed: bool,
    closure: Option<Closed>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expires_at: Option<DateTime>,
}

impl VisibilityDocument {
    fn new(domain: &str, row: VisibilityRow, ttl: Option<Duration>) -> Result<Self, E> {
        let domain_id = canonical_id(domain)?;
        let run_id = canonical_id(&row.run_id)?;
        let closure = match (row.close_time_us, row.close_status, row.history_length) {
            (None, None, None) => None,
            (Some(time_us), Some(status), Some(history_length)) => Some(Closed {
                time_us,
                status,
                history_length,
            }),
            _ => {
                return Err(E::BadRequest(
                    "missing one of {closeStatus, closeTime, historyLength} params".into(),
                ))
            }
        };
        let expires_at = ttl.map(|ttl| {
            let millis = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
            DateTime::from_millis(DateTime::now().timestamp_millis().saturating_add(millis))
        });
        Ok(Self {
            id: doc! { "domain_id": &domain_id, "run_id": &run_id },
            domain_id,
            run_id,
            workflow_id: row.workflow_id,
            start_time_us: row.start_time_us,
            execution_time_us: row.execution_time_us,
            workflow_type_name: row.workflow_type_name,
            memo: binary(row.memo),
            encoding: row.encoding,
            is_cron: row.is_cron,
            update_time_us: row.update_time_us,
            shard_id: row.shard_id,
            closed: closure.is_some(),
            closure,
            expires_at,
        })
    }

    fn into_row(self) -> VisibilityRow {
        VisibilityRow {
            workflow_id: self.workflow_id,
            run_id: self.run_id,
            start_time_us: self.start_time_us,
            execution_time_us: self.execution_time_us,
            workflow_type_name: self.workflow_type_name,
            memo: self.memo.bytes,
            encoding: self.encoding,
            is_cron: self.is_cron,
            update_time_us: self.update_time_us,
            shard_id: self.shard_id,
            close_time_us: self.closure.as_ref().map(|item| item.time_us),
            close_status: self.closure.as_ref().map(|item| item.status),
            history_length: self.closure.map(|item| item.history_length),
        }
    }
}

#[derive(Clone)]
pub struct MongoVisibilityStore {
    rows: Collection<VisibilityDocument>,
}

impl std::fmt::Debug for MongoVisibilityStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoVisibilityStore")
            .finish_non_exhaustive()
    }
}

impl MongoVisibilityStore {
    pub fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let rows = db.database.collection("workflow_visibility");
        outside_runtime(|| -> anyhow::Result<()> {
            rows.create_indexes([
                IndexModel::builder()
                    .keys(doc! { "domain_id": 1, "closed": 1, "start_time_us": -1, "run_id": 1 })
                    .options(
                        IndexOptions::builder()
                            .name("visibility_page".to_owned())
                            .build(),
                    )
                    .build(),
                IndexModel::builder()
                    .keys(doc! { "expires_at": 1 })
                    .options(
                        IndexOptions::builder()
                            .name("visibility_expiry".to_owned())
                            .expire_after(Duration::ZERO)
                            .build(),
                    )
                    .build(),
            ])
            .run()?;
            Ok(())
        })?;
        Ok(Self { rows })
    }

    pub fn record_started(
        &self,
        domain: &str,
        row: VisibilityRow,
        ttl: Option<Duration>,
    ) -> Result<(), E> {
        let row = VisibilityDocument::new(domain, row, ttl)?;
        if row.closed {
            return Err(E::BadRequest(
                "record started requires open visibility".into(),
            ));
        }
        outside_runtime(|| match self.rows.insert_one(row).run() {
            Ok(_) => Ok(()),
            Err(error) if is_duplicate_key(&error) => Ok(()),
            Err(error) => Err(driver_error(error)),
        })
    }

    pub fn record_closed(
        &self,
        domain: &str,
        row: VisibilityRow,
        ttl: Option<Duration>,
    ) -> Result<(), E> {
        let row = VisibilityDocument::new(domain, row, ttl)?;
        if !row.closed {
            return Err(E::BadRequest(
                "record closed requires close status, close time and history length".into(),
            ));
        }
        outside_runtime(|| {
            self.rows
                .replace_one(doc! { "_id": &row.id }, &row)
                .upsert(true)
                .run()
                .map_err(driver_error)?;
            Ok(())
        })
    }
}

impl VisibilityStore for MongoVisibilityStore {
    fn admin_delete(&self, domain: &str, run: &str) -> Result<(), E> {
        let id = doc! { "domain_id": canonical_id(domain)?, "run_id": canonical_id(run)? };
        outside_runtime(|| {
            self.rows
                .delete_one(doc! { "_id": id })
                .run()
                .map_err(driver_error)?;
            Ok(())
        })
    }

    fn select(&self, filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>, E> {
        let domain = canonical_id(&filter.domain_id)?;
        if filter.page_size <= 0 {
            return Ok(Vec::new());
        }
        let run = if filter.run_id.is_empty() {
            String::new()
        } else {
            canonical_id(&filter.run_id)?
        };
        let mut query = doc! {
            "domain_id": domain,
            "closed": filter.closed,
            "start_time_us": { "$gte": filter.min_start_time_us, "$lte": filter.max_start_time_us },
            "$and": [
                { "$or": [
                    { "run_id": { "$gt": run } },
                    { "start_time_us": { "$lt": filter.max_start_time_us } },
                ] },
                alive(),
            ],
        };
        if let Some(workflow_id) = &filter.workflow_id {
            query.insert("workflow_id", workflow_id);
        }
        if let Some(workflow_type_name) = &filter.workflow_type_name {
            query.insert("workflow_type_name", workflow_type_name);
        }
        if let Some(status) = filter.close_status {
            query.insert("closure.status", status);
        }
        outside_runtime(|| {
            self.rows
                .find(query)
                .sort(doc! { "start_time_us": -1, "run_id": 1 })
                .limit(filter.page_size)
                .run()
                .map_err(driver_error)?
                .map(|row| row.map(VisibilityDocument::into_row).map_err(driver_error))
                .collect()
        })
    }

    fn get_closed(&self, domain: &str, run: &str) -> Result<Option<VisibilityRow>, E> {
        let id = doc! { "domain_id": canonical_id(domain)?, "run_id": canonical_id(run)? };
        let mut filter = doc! { "_id": id, "closed": true };
        filter.extend(alive());
        outside_runtime(|| {
            self.rows
                .find_one(filter)
                .run()
                .map(|row| row.map(VisibilityDocument::into_row))
                .map_err(driver_error)
        })
    }
}

fn alive() -> Document {
    doc! { "$or": [
        { "expires_at": { "$exists": false } },
        { "expires_at": { "$gt": DateTime::now() } },
    ] }
}

fn canonical_id(id: &str) -> Result<String, E> {
    Uuid::parse_str(id)
        .map(|id| id.to_string())
        .map_err(|e| E::BadRequest(e.to_string()))
}

fn driver_error(error: mongodb::error::Error) -> E {
    match history_driver_error(error) {
        PersistenceError::Timeout(message) => E::Timeout(message),
        PersistenceError::DbUnavailable(message) => E::DbUnavailable(message),
        error => E::Internal(error.to_string()),
    }
}
