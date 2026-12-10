//! Shard, history-node and visibility read stores over a SQLite
//! [`SqlBackend`]. They run the same MySQL statements as
//! `history_shard_sql::MySqlShardStore` and the `MySqlTaskStore` readers;
//! Go's sqlite plugin inherits those queries from its embedded `mysql.DB`.
use crate::{
    history_contract::PersistenceError,
    history_reader::{CurrentExecutionRow, HistoryNodeRow, HistoryNodeStore, HistoryReadError},
    history_sql::{HistoryPersistenceError as E, ShardRow, ShardStore},
    history_sql_backend::{Column, SqlBackend, Value},
    history_sql_queries::{Dialect, Statement},
    visibility_reader::{
        build_get_closed_query, build_list_query, is_closed_query, SqlDialect, SqlParam,
        VisibilityError, VisibilityFilter, VisibilityRow, VisibilityStore,
    },
};
use async_trait::async_trait;

/// History shard rows on SQLite (Go `sqlite.DB` shard methods).
#[derive(Clone)]
pub struct SqliteShardStore {
    backend: SqlBackend,
}

impl SqliteShardStore {
    pub fn new(backend: SqlBackend) -> Self {
        Self { backend }
    }
}

fn shard_error(error: PersistenceError) -> E {
    E::Internal(error.to_string())
}

#[async_trait]
impl ShardStore for SqliteShardStore {
    async fn create_shard(&self, row: ShardRow) -> Result<(), E> {
        self.backend
            .autocommit_once(|tx| {
                tx.execute(
                    Dialect::MySql.statement(Statement::CreateShard),
                    &[
                        Value::I32(row.shard_id),
                        Value::I64(row.range_id),
                        Value::Bytes(row.data.clone()),
                        Value::Text(row.data_encoding.clone()),
                    ],
                )
            })
            .map(|_| ())
            .map_err(shard_error)
    }

    async fn get_shard(&self, shard_id: i32) -> Result<ShardRow, E> {
        let rows = self
            .backend
            .autocommit(|tx| {
                tx.query(
                    Dialect::MySql.statement(Statement::GetShard),
                    &[Value::I32(shard_id)],
                    &[Column::I32, Column::I64, Column::Bytes, Column::Text],
                )
            })
            .map_err(shard_error)?;
        let row = rows
            .into_iter()
            .next()
            .ok_or_else(|| E::EntityNotExists(format!("shard {shard_id} does not exist")))?;
        Ok(ShardRow {
            shard_id: row[0].integer().map_err(shard_error)? as i32,
            range_id: row[1].integer().map_err(shard_error)?,
            data: row[2].bytes().map_err(shard_error)?,
            data_encoding: row[3].text().map_err(shard_error)?,
        })
    }

    async fn update_shard(&self, row: ShardRow, previous_range_id: i64) -> Result<(), E> {
        let mut outcome: Result<(), E> = Ok(());
        let result = self.backend.transaction(|tx| {
            let found = tx.query(
                Dialect::MySql.statement(Statement::LockShard),
                &[Value::I32(row.shard_id)],
                &[Column::I64],
            )?;
            let Some(found) = found.first() else {
                outcome = Err(E::Internal(format!(
                    "shard {} does not exist",
                    row.shard_id
                )));
                return Err(PersistenceError::Internal("rollback".into()));
            };
            let found = found[0].integer()?;
            if found != previous_range_id {
                outcome = Err(E::ShardOwnershipLost {
                    shard_id: row.shard_id,
                    previous_range_id,
                    current_range_id: found,
                });
                return Err(PersistenceError::Internal("rollback".into()));
            }
            let affected = tx.execute(
                Dialect::MySql.statement(Statement::UpdateShard),
                &[
                    Value::I64(row.range_id),
                    Value::Bytes(row.data.clone()),
                    Value::Text(row.data_encoding.clone()),
                    Value::I32(row.shard_id),
                ],
            )?;
            if affected != 1 {
                outcome = Err(E::Internal(format!(
                    "shard {} update affected an unexpected number of rows",
                    row.shard_id
                )));
                return Err(PersistenceError::Internal("rollback".into()));
            }
            Ok(())
        });
        outcome?;
        result.map_err(shard_error)
    }
}

/// Frontend history/visibility reads on SQLite.
#[derive(Clone)]
pub struct SqliteReadStore {
    backend: SqlBackend,
}

impl std::fmt::Debug for SqliteReadStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("SqliteReadStore")
    }
}

impl SqliteReadStore {
    pub fn new(backend: SqlBackend) -> Self {
        Self { backend }
    }
}

fn read_error(error: PersistenceError) -> HistoryReadError {
    match error {
        PersistenceError::Timeout(m) => HistoryReadError::Timeout(m),
        other => HistoryReadError::Internal(other.to_string()),
    }
}

fn uuid16(value: &Value, what: &str) -> Result<[u8; 16], HistoryReadError> {
    value
        .as_bytes()
        .map_err(read_error)?
        .try_into()
        .map_err(|_| HistoryReadError::DataInconsistency(format!("invalid {what} length")))
}

impl HistoryNodeStore for SqliteReadStore {
    fn select_nodes(
        &self,
        shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> Result<Vec<HistoryNodeRow>, HistoryReadError> {
        let rows = self
            .backend
            .autocommit(|tx| {
                tx.query(
                    "SELECT node_id, txn_id, data, data_encoding FROM history_node WHERE shard_id = ? AND tree_id = ? AND branch_id = ? AND node_id >= ? and node_id < ? ORDER BY shard_id, tree_id, branch_id, node_id, txn_id LIMIT ? ",
                    &[
                        Value::I32(shard_id),
                        Value::Bytes(tree_id.to_vec()),
                        Value::Bytes(branch_id.to_vec()),
                        Value::I64(min_node),
                        Value::I64(max_node),
                        Value::I64(limit),
                    ],
                    &[Column::I64, Column::I64, Column::Bytes, Column::Text],
                )
            })
            .map_err(read_error)?;
        rows.into_iter()
            .map(|row| {
                Ok(HistoryNodeRow {
                    node_id: row[0].integer().map_err(read_error)?,
                    // Go's SQL plugin stores txn_id multiplied by -1 and reverts it on read.
                    txn_id: -row[1].integer().map_err(read_error)?,
                    data: row[2].bytes().map_err(read_error)?,
                    encoding: row[3].text().map_err(read_error)?,
                })
            })
            .collect()
    }

    fn select_current_execution(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
    ) -> Result<Option<CurrentExecutionRow>, HistoryReadError> {
        let rows = self
            .backend
            .autocommit(|tx| {
                tx.query(
                    "SELECT run_id, state FROM current_executions WHERE shard_id = ? AND domain_id = ? AND workflow_id = ?",
                    &[
                        Value::I32(shard_id),
                        Value::Bytes(domain_id.to_vec()),
                        Value::Text(workflow_id.into()),
                    ],
                    &[Column::Bytes, Column::I32],
                )
            })
            .map_err(read_error)?;
        rows.first()
            .map(|row| {
                Ok(CurrentExecutionRow {
                    run_id: uuid16(&row[0], "current run_id")?,
                    state: row[1].integer().map_err(read_error)? as i32,
                })
            })
            .transpose()
    }

    fn select_active_cluster_policy(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
        run_id: [u8; 16],
    ) -> Result<Option<(Vec<u8>, String)>, HistoryReadError> {
        let rows = self
            .backend
            .autocommit(|tx| {
                tx.query(
                    "SELECT data, data_encoding FROM active_cluster_selection_policy WHERE shard_id = ? AND domain_id = ? AND workflow_id = ? AND run_id = ?",
                    &[
                        Value::I32(shard_id),
                        Value::Bytes(domain_id.to_vec()),
                        Value::Text(workflow_id.into()),
                        Value::Bytes(run_id.to_vec()),
                    ],
                    &[Column::Bytes, Column::Text],
                )
            })
            .map_err(read_error)?;
        rows.into_iter()
            .next()
            .map(|row| {
                Ok((
                    row[0].bytes().map_err(read_error)?,
                    row[1].text().map_err(read_error)?,
                ))
            })
            .transpose()
    }
}

fn vis_error(error: PersistenceError) -> VisibilityError {
    VisibilityError::Internal(error.to_string())
}

fn micros(value: &Value) -> Result<i64, VisibilityError> {
    let text = value.as_text().map_err(vis_error)?;
    if text.is_empty() {
        return Ok(0);
    }
    let time = crate::history_sql_sqlite::parse_datetime(text).map_err(vis_error)?;
    Ok(time.and_utc().timestamp_micros())
}

impl SqliteReadStore {
    fn visibility_query(
        &self,
        sql: &str,
        params: &[SqlParam],
        closed: bool,
    ) -> Result<Vec<VisibilityRow>, VisibilityError> {
        let values = params
            .iter()
            .map(|p| {
                Ok(match p {
                    SqlParam::Text(s) => Value::Text(s.clone()),
                    SqlParam::Int(i) => Value::I64(*i),
                    SqlParam::Int32(i) => Value::I32(*i),
                    SqlParam::TimeUs(us) => Value::Timestamp(
                        chrono::DateTime::from_timestamp_micros(*us)
                            .ok_or_else(|| {
                                VisibilityError::Internal("timestamp out of range".into())
                            })?
                            .naive_utc(),
                    ),
                })
            })
            .collect::<Result<Vec<_>, VisibilityError>>()?;
        let mut columns = vec![
            Column::Text,
            Column::Text,
            Column::Text,
            Column::Text,
            Column::Text,
            Column::Bytes,
            Column::Text,
            Column::I32,
            Column::Text,
            Column::I32,
        ];
        if closed {
            columns.extend([Column::Text, Column::I32, Column::I64]);
        }
        let rows = self
            .backend
            .autocommit(|tx| tx.query(sql, &values, &columns))
            .map_err(vis_error)?;
        rows.into_iter()
            .map(|row| {
                let mut out = VisibilityRow {
                    workflow_id: row[0].text().map_err(vis_error)?.trim().to_string(),
                    run_id: row[1].text().map_err(vis_error)?.trim().to_string(),
                    start_time_us: micros(&row[2])?,
                    execution_time_us: micros(&row[3])?,
                    workflow_type_name: row[4].text().map_err(vis_error)?,
                    memo: row[5].bytes().map_err(vis_error)?,
                    encoding: row[6].text().map_err(vis_error)?,
                    is_cron: row[7].integer().map_err(vis_error)? != 0,
                    update_time_us: micros(&row[8])?,
                    shard_id: row[9].integer().map_err(vis_error)? as i32,
                    ..Default::default()
                };
                if closed {
                    out.close_time_us = Some(micros(&row[10])?);
                    out.close_status = Some(row[11].integer().map_err(vis_error)? as i32);
                    out.history_length = Some(row[12].integer().map_err(vis_error)?);
                }
                Ok(out)
            })
            .collect()
    }
}

impl VisibilityStore for SqliteReadStore {
    fn admin_delete(&self, domain_id: &str, run_id: &str) -> Result<(), VisibilityError> {
        self.backend
            .delete_visibility(domain_id, run_id)
            .map_err(|error| VisibilityError::Internal(error.to_string()))
    }

    fn select(&self, filter: &VisibilityFilter) -> Result<Vec<VisibilityRow>, VisibilityError> {
        let (sql, params) = build_list_query(filter, SqlDialect::Sqlite);
        self.visibility_query(&sql, &params, is_closed_query(filter))
    }

    fn get_closed(
        &self,
        domain_id: &str,
        run_id: &str,
    ) -> Result<Option<VisibilityRow>, VisibilityError> {
        let (sql, params) = build_get_closed_query(domain_id, run_id, SqlDialect::Sqlite);
        Ok(self
            .visibility_query(&sql, &params, true)?
            .into_iter()
            .next())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::history_contract::*;
    use crate::history_sql_sqlite::SqlitePool;
    use std::sync::Arc;

    fn backend() -> SqlBackend {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!(
            "../../../../go/schema/sqlite/cadence/schema.sql"
        ))
        .unwrap();
        SqlBackend::sqlite(Arc::new(SqlitePool::from_connection(conn)))
    }

    #[tokio::test]
    async fn shard_conformance_on_go_sqlite_schema() {
        let store = SqliteShardStore::new(backend());
        let row = ShardRow {
            shard_id: 1,
            range_id: 1,
            data: vec![1, 2],
            data_encoding: "thriftrw".into(),
        };
        store.create_shard(row.clone()).await.unwrap();
        assert!(store.create_shard(row.clone()).await.is_err());
        assert_eq!(store.get_shard(1).await.unwrap().range_id, 1);
        let next = ShardRow {
            range_id: 2,
            ..row.clone()
        };
        store.update_shard(next.clone(), 1).await.unwrap();
        assert!(matches!(
            store.update_shard(next, 1).await,
            Err(E::ShardOwnershipLost {
                current_range_id: 2,
                ..
            })
        ));
        assert!(matches!(
            store.get_shard(9).await,
            Err(E::EntityNotExists(_))
        ));
    }

    const DOMAIN: &str = "3ec5a1a6-6b0e-4a43-9f4b-0f5f1b6f7a10";
    const RUN: &str = "5a1c9e0e-2d8e-4d0f-9b51-3c6a2b9a1e11";

    fn execution_store(backend: SqlBackend) -> crate::sql_workflow_store::SqlWorkflowStore {
        crate::sql_workflow_store::SqlWorkflowStore::new(
            backend,
            crate::sqlblobs::Encoding::ThriftRW,
            1,
            1,
        )
    }

    #[tokio::test]
    async fn sqlite_timer_pages_keep_timestamp_and_task_id_bounds() {
        let store = execution_store(backend());
        let timer = |timestamp, task_id| TimerTask {
            domain_id: DOMAIN.into(),
            run_id: RUN.into(),
            workflow_id: "timer-page".into(),
            visibility_timestamp_unix_nanos: timestamp,
            task_id,
            ..Default::default()
        };
        store
            .create_timer_tasks(
                1,
                vec![
                    timer(9, 90),
                    timer(10, i64::MIN),
                    timer(10, 30),
                    timer(11, 2),
                    timer(12, 3),
                ],
            )
            .await
            .unwrap();
        store
            .create_timer_tasks(2, vec![timer(10, 1)])
            .await
            .unwrap();

        let (first, cursor) = store
            .select_timer_tasks_page(1, 10, 12, 1, vec![])
            .await
            .unwrap();
        assert_eq!(first, vec![timer(10, i64::MIN)]);
        let (second, cursor) = store
            .select_timer_tasks_page(1, 10, 12, 1, cursor)
            .await
            .unwrap();
        assert_eq!(second, vec![timer(10, 30)]);
        let (last, cursor) = store
            .select_timer_tasks_page(1, 10, 12, 1, cursor)
            .await
            .unwrap();
        assert_eq!(last, vec![timer(11, 2)]);
        assert!(cursor.is_empty());
    }

    fn snapshot(run: &str) -> WorkflowSnapshot {
        WorkflowSnapshot {
            execution_info: WorkflowExecutionInfo {
                domain_id: DOMAIN.into(),
                workflow_id: "sqlite-wf".into(),
                run_id: run.into(),
                first_execution_run_id: run.into(),
                create_request_id: "req-1".into(),
                state: 1,
                next_event_id: 3,
                ..Default::default()
            },
            start_version: -24,
            last_write_version: -24,
            ..Default::default()
        }
    }

    fn create_request(range_id: i64, snap: WorkflowSnapshot) -> CreateWorkflowExecutionRequest {
        CreateWorkflowExecutionRequest {
            shard_id: 1,
            range_id,
            mode: CreateWorkflowMode::BrandNew,
            previous_run_id: String::new(),
            previous_last_write_version: 0,
            new_workflow_snapshot: snap,
            workflow_request_mode: WorkflowRequestMode::New,
            current_timestamp_unix_nanos: 0,
        }
    }

    fn update_request(
        range_id: i64,
        condition: i64,
        next_event_id: i64,
    ) -> UpdateWorkflowExecutionRequest {
        let snap = snapshot(RUN);
        UpdateWorkflowExecutionRequest {
            mutation_id: uuid::Uuid::new_v4(),
            shard_id: 1,
            range_id,
            mode: UpdateWorkflowMode::UpdateCurrent,
            update_workflow_mutation: WorkflowMutation {
                execution_info: WorkflowExecutionInfo {
                    next_event_id,
                    ..snap.execution_info
                },
                start_version: snap.start_version,
                last_write_version: snap.last_write_version,
                condition,
                ..Default::default()
            },
            new_workflow_snapshot: None,
            workflow_request_mode: WorkflowRequestMode::New,
            current_timestamp_unix_nanos: 0,
        }
    }

    /// Mirrors Go persistence-tests ExecutionManagerSuite create/get/update/
    /// condition/range cases on go/schema/sqlite.
    #[tokio::test]
    async fn execution_conformance_on_go_sqlite_schema() {
        let backend = backend();
        SqliteShardStore::new(backend.clone())
            .create_shard(ShardRow {
                shard_id: 1,
                range_id: 1,
                data: vec![],
                data_encoding: "thriftrw".into(),
            })
            .await
            .unwrap();
        let store = execution_store(backend);
        let created = store.create(&create_request(1, snapshot(RUN))).unwrap();
        assert_eq!(created.run_id, RUN);
        // TestCreateWorkflowExecutionBrandNew: second brand-new create is rejected.
        let other = "6b2d0f1f-3e9f-4e10-8c62-4d7b3caa2f22";
        assert!(matches!(
            store.create(&create_request(1, snapshot(other))),
            Err(PersistenceError::WorkflowAlreadyStarted { .. })
        ));
        // TestCreateWorkflowExecutionWithShardRangeMismatch.
        assert!(matches!(
            store.create(&create_request(9, snapshot(other))),
            Err(PersistenceError::ShardOwnershipLost { .. })
        ));
        let current = store.get_current(1, DOMAIN, "sqlite-wf").unwrap();
        assert_eq!((current.run_id.as_str(), current.state), (RUN, 1));
        assert_eq!(current.create_request_id, "req-1");
        let got = store.get(1, DOMAIN, "sqlite-wf", RUN).unwrap();
        assert_eq!(got.execution_info.next_event_id, 3);
        // TestUpdateWorkflow: wrong condition fails, right condition succeeds.
        assert!(matches!(
            store.update(&update_request(1, 99, 5)),
            Err(PersistenceError::ConditionFailed(_))
        ));
        store.update(&update_request(1, 3, 5)).unwrap();
        assert_eq!(
            store
                .get(1, DOMAIN, "sqlite-wf", RUN)
                .unwrap()
                .execution_info
                .next_event_id,
            5
        );
        // Range id mismatch on update.
        assert!(matches!(
            store.update(&update_request(2, 5, 6)),
            Err(PersistenceError::ShardOwnershipLost { .. })
        ));
        assert!(matches!(
            store.get_current(1, DOMAIN, "missing"),
            Err(PersistenceError::EntityNotExists(_))
        ));
    }
}
