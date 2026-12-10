use std::{collections::HashMap, time::Duration};

use rusqlite::{
    params, types::Type, Connection, OptionalExtension, Transaction, TransactionBehavior,
};

use super::{
    decode_sql_queue_ack_levels, sqlite_operation_error, MatchingDomainMetadataStore,
    SqliteOperationDeadline,
};
use crate::matching_domain_metadata::next_domain_replication_message_id;

pub(super) const OUTBOUND: i32 = 1;
pub(super) const DLQ: i32 = -OUTBOUND;

impl MatchingDomainMetadataStore {
    pub(super) fn with_queue<T>(
        &self,
        operation: impl FnOnce(&Connection) -> rusqlite::Result<T>,
    ) -> Result<T, String> {
        let (mut connection, deadline) = self
            .lock_connection(Duration::from_secs(3))
            .map_err(|err| err.to_string())?;
        let guard = SqliteOperationDeadline::new(&mut connection, deadline, self.busy_timeout)
            .map_err(|err| sqlite_operation_error(err, deadline).to_string())?;
        operation(guard.0).map_err(|err| sqlite_operation_error(err, deadline).to_string())
    }

    pub(super) fn enqueue_replication(&self, queue: i32, payload: Vec<u8>) -> Result<i64, String> {
        self.with_queue(|connection| {
            // SQLite takes a write reservation before allocating the ID.
            let tx = Transaction::new_unchecked(connection, TransactionBehavior::Immediate)?;
            let last_id = tx.query_row(
                "SELECT message_id FROM queue WHERE queue_type=? ORDER BY message_id DESC LIMIT 1",
                [queue],
                |row| row.get::<_, i64>(0),
            ).optional()?.unwrap_or(-1);
            let id = if queue == OUTBOUND {
                next_domain_replication_message_id(last_id, ack_levels(&tx, queue)?.into_values())
            } else {
                last_id.wrapping_add(1)
            };
            tx.execute(
                "INSERT INTO queue (queue_type, message_id, message_payload) VALUES (?, ?, ?)",
                params![queue, id, payload],
            )?;
            tx.commit()?;
            Ok(id)
        })
    }

    pub(super) fn read_replication<T>(
        &self,
        queue: i32,
        first_id: i64,
        last_id: i64,
        limit: usize,
        map_row: impl FnMut(&rusqlite::Row<'_>) -> rusqlite::Result<T>,
    ) -> Result<Vec<T>, String> {
        self.with_queue(|connection| {
            let mut stmt = connection.prepare(
                "SELECT message_id, message_payload FROM queue
                 WHERE queue_type=? AND message_id>? AND message_id<=?
                 ORDER BY message_id ASC LIMIT ?",
            )?;
            let limit = i64::try_from(limit).unwrap_or(i64::MAX);
            let rows = stmt.query_map(params![queue, first_id, last_id, limit], map_row)?;
            rows.collect()
        })
    }

    pub(super) fn replication_ack_levels(
        &self,
        queue: i32,
    ) -> Result<HashMap<String, i64>, String> {
        self.with_queue(|connection| ack_levels(connection, queue))
    }

    pub(super) fn update_replication_ack(
        &self,
        queue: i32,
        cluster: String,
        id: i64,
    ) -> Result<(), String> {
        self.with_queue(|connection| {
            let tx = Transaction::new_unchecked(connection, TransactionBehavior::Immediate)?;
            let mut levels = ack_levels(&tx, queue)?;
            if levels.get(&cluster).is_none_or(|&current| current < id) {
                levels.insert(cluster, id);
                let data = serde_json::to_vec(&levels)
                    .map_err(|err| rusqlite::Error::ToSqlConversionFailure(Box::new(err)))?;
                tx.execute(
                    "INSERT INTO queue_metadata (queue_type, data) VALUES (?, ?)
                     ON CONFLICT (queue_type) DO UPDATE SET data=excluded.data",
                    params![queue, data],
                )?;
            }
            tx.commit()
        })
    }
}

fn ack_levels(connection: &Connection, queue: i32) -> rusqlite::Result<HashMap<String, i64>> {
    connection
        .query_row(
            "SELECT data FROM queue_metadata WHERE queue_type=?",
            [queue],
            |row| {
                let data: Vec<u8> = row.get(0)?;
                decode_sql_queue_ack_levels(&data).map_err(|err| {
                    rusqlite::Error::FromSqlConversionFailure(0, Type::Blob, Box::new(err))
                })
            },
        )
        .optional()
        .map(Option::unwrap_or_default)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::matching_domain_metadata::DomainMetadataPersistence;

    #[test]
    fn go_sqlite_queue_preserves_outbound_boundary_and_dlq() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(
            "CREATE TABLE queue (
                queue_type INT NOT NULL, message_id BIGINT NOT NULL,
                message_payload MEDIUMBLOB NOT NULL, PRIMARY KEY (queue_type, message_id)
            );
            CREATE TABLE queue_metadata (
                queue_type INT NOT NULL PRIMARY KEY, data MEDIUMBLOB NOT NULL
            );
            INSERT INTO queue_metadata (queue_type, data) VALUES (1, X'6E756C6C');",
        )
        .unwrap();
        let store = MatchingDomainMetadataStore::from_connection(db, "local");

        assert!(store
            .get_domain_replication_ack_levels()
            .unwrap()
            .is_empty());
        for id in 0..3 {
            assert_eq!(
                store.enqueue_domain_replication_message(vec![1]).unwrap(),
                id
            );
            assert_eq!(
                store
                    .enqueue_domain_replication_dlq_message(vec![2])
                    .unwrap(),
                id
            );
        }
        store
            .update_domain_replication_ack_level("remote".to_owned(), 2)
            .unwrap();
        store
            .update_domain_replication_ack_level("remote".to_owned(), 0)
            .unwrap();
        store
            .update_domain_replication_dlq_ack_level("remote".to_owned(), 1)
            .unwrap();
        assert_eq!(
            store.get_domain_replication_ack_levels().unwrap()["remote"],
            2
        );
        assert_eq!(
            store.get_domain_replication_dlq_ack_levels().unwrap()["remote"],
            1
        );
        store.delete_domain_replication_messages_before(2).unwrap();
        let rows = store.read_domain_replication_messages(-1, 10).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!((rows[0].id, rows[0].payload.as_slice()), (2, &[1][..]));
        assert_eq!(store.domain_replication_dlq_size().unwrap(), 3);

        store.delete_domain_replication_messages_before(3).unwrap();
        assert_eq!(
            store.enqueue_domain_replication_message(vec![3]).unwrap(),
            3
        );
        let (rows, token) = store
            .read_domain_replication_dlq_page(-1, 2, 1, &[])
            .unwrap();
        assert_eq!((rows[0].id, rows[0].payload.as_slice()), (0, &[2][..]));
        let (rows, _) = store
            .read_domain_replication_dlq_page(-1, 2, 2, &token)
            .unwrap();
        assert_eq!(
            rows.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![1, 2]
        );
        store.delete_domain_replication_dlq_range(0, 2).unwrap();
        assert_eq!(store.domain_replication_dlq_size().unwrap(), 1);
    }
}
