//! Write half of Go `common/persistence/pinot/pinot_visibility_store.go`:
//! visibility records are published as JSON `indexer.PinotMessage` payloads
//! (key = workflow ID, value = payload bytes) to the `pinot-visibility`
//! Kafka producer, from which Pinot ingests them directly.
use std::sync::Arc;

use cadence_persistence::history_contract::PersistenceError;
use cadence_service_core::pinot::message::{
    create_delete_visibility_message, create_visibility_message, VisibilityMessage,
};
use cadence_service_core::pinot::store::PinotVisibilityStore;

use super::es_visibility::MessageProducer;
use super::visibility::{VisibilityWriteRow, VisibilityWriter};

/// Go `pinotVisibilityStore` write operations.
pub struct PinotVisibilityWriter {
    producer: Arc<dyn MessageProducer>,
    /// Read store used by `DeleteUninitializedWorkflowExecution` (count check).
    reader: Option<PinotVisibilityStore>,
}

fn unix_milli(ns: i64) -> i64 {
    ns.div_euclid(1_000_000)
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_millis() as i64)
        .unwrap_or(0)
}

fn internal(e: impl std::fmt::Display) -> PersistenceError {
    PersistenceError::Internal(e.to_string())
}

impl PinotVisibilityWriter {
    pub fn new(producer: Arc<dyn MessageProducer>, reader: Option<PinotVisibilityStore>) -> Self {
        Self { producer, reader }
    }

    fn message<'a>(row: &'a VisibilityWriteRow, closed: bool) -> VisibilityMessage<'a> {
        let (close_ms, status, history_length) = match (closed, row.closed) {
            (true, Some((c, s, h))) => (unix_milli(c), i64::from(s), h),
            (true, None) => (unix_milli(0), 0, 0),
            // -1: open workflow execution; history length updated on close.
            (false, _) => (-1, -1, 0),
        };
        VisibilityMessage {
            domain_id: &row.domain_id,
            workflow_id: &row.workflow_id,
            run_id: &row.run_id,
            workflow_type_name: &row.workflow_type_name,
            task_list: &row.task_list,
            start_time_ms: unix_milli(row.start_time),
            execution_time_ms: unix_milli(row.execution_time),
            is_cron: row.is_cron,
            num_clusters: row.num_clusters,
            close_time_ms: close_ms,
            close_status: status,
            history_length,
            update_time_ms: unix_milli(row.update_time),
            shard_id: row.shard_id,
            search_attributes: row
                .search_attributes
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect(),
            is_deleted: false,
            memo: Some((row.encoding.as_str(), row.memo.as_slice())),
        }
    }

    async fn publish(&self, key: &str, payload: Vec<u8>) -> Result<(), PersistenceError> {
        self.producer.publish(key, payload).await
    }

    async fn publish_row(
        &self,
        row: &VisibilityWriteRow,
        closed: bool,
    ) -> Result<(), PersistenceError> {
        let payload = create_visibility_message(&Self::message(row, closed)).map_err(internal)?;
        self.publish(&row.workflow_id, payload).await
    }
}

#[async_trait::async_trait]
impl VisibilityWriter for PinotVisibilityWriter {
    async fn record_started_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.publish_row(&row, false).await
    }
    async fn record_closed_async(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.publish_row(&row, true).await
    }
    fn record_uninitialized(&self) -> Result<(), PersistenceError> {
        Ok(())
    }
    fn upsert(&self) -> Result<(), PersistenceError> {
        Ok(())
    }
    async fn delete_async(
        &self,
        domain_id: String,
        run_id: String,
    ) -> Result<(), PersistenceError> {
        self.delete_row(domain_id, String::new(), run_id, 0).await
    }
    async fn record_uninitialized_row(
        &self,
        row: VisibilityWriteRow,
    ) -> Result<(), PersistenceError> {
        // Go RecordWorkflowExecutionUninitialized: only IDs, type, update time and shard.
        let msg = VisibilityMessage {
            domain_id: &row.domain_id,
            workflow_id: &row.workflow_id,
            run_id: &row.run_id,
            workflow_type_name: &row.workflow_type_name,
            task_list: "",
            start_time_ms: -1,
            execution_time_ms: -1,
            close_time_ms: -1,
            close_status: -1,
            update_time_ms: unix_milli(row.update_time),
            shard_id: row.shard_id,
            ..Default::default()
        };
        let payload = create_visibility_message(&msg).map_err(internal)?;
        self.publish(&row.workflow_id, payload).await
    }
    async fn upsert_row(&self, row: VisibilityWriteRow) -> Result<(), PersistenceError> {
        self.publish_row(&row, false).await
    }
    async fn delete_row(
        &self,
        domain_id: String,
        workflow_id: String,
        run_id: String,
        _task_id: i64,
    ) -> Result<(), PersistenceError> {
        if workflow_id.is_empty() {
            // Go DeleteUninitializedWorkflowExecution: count
            // "StartTime = missing and DomainID = .. and RunID = .." and
            // delete only when the uninitialized record exists.
            let Some(reader) = self.reader.clone() else {
                return Ok(());
            };
            let (d, r) = (domain_id.clone(), run_id.clone());
            let exists = tokio::task::spawn_blocking(move || reader.uninitialized_exists(&d, &r))
                .await
                .map_err(internal)?
                .map_err(internal)?;
            if !exists {
                return Ok(());
            }
        }
        let payload =
            create_delete_visibility_message(&domain_id, &workflow_id, &run_id, true, now_ms());
        self.publish(&workflow_id, payload).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex;

    #[derive(Default)]
    struct Rec(Mutex<Vec<(String, Vec<u8>)>>);
    #[async_trait::async_trait]
    impl MessageProducer for Rec {
        async fn publish(&self, key: &str, value: Vec<u8>) -> Result<(), PersistenceError> {
            self.0.lock().unwrap().push((key.to_string(), value));
            Ok(())
        }
    }

    #[tokio::test]
    async fn publishes_go_json_payloads() {
        let p = Arc::new(Rec::default());
        let w = PinotVisibilityWriter::new(p.clone(), None);
        let row = VisibilityWriteRow {
            domain_id: "d".into(),
            workflow_id: "w".into(),
            run_id: "r".into(),
            workflow_type_name: "t".into(),
            task_list: "tl".into(),
            start_time: 1_000_000,
            execution_time: 2_000_000,
            update_time: 3_000_000,
            shard_id: 4,
            num_clusters: 1,
            closed: Some((5_000_000, 1, 9)),
            ..Default::default()
        };
        w.record_closed_async(row.clone()).await.unwrap();
        w.record_uninitialized_row(row).await.unwrap();
        w.delete_async("d".into(), "r".into()).await.unwrap();
        let m = p.0.lock().unwrap();
        assert_eq!(m.len(), 2);
        assert_eq!(m[0].0, "w");
        assert_eq!(
            String::from_utf8(m[0].1.clone()).unwrap(),
            r#"{"Attr":{},"CloseStatus":1,"CloseTime":5,"DomainID":"d","EventTimeMs":3,"ExecutionTime":2,"HistoryLength":9,"IsCron":false,"IsDeleted":false,"NumClusters":1,"RunID":"r","ShardID":4,"StartTime":1,"TaskList":"tl","UpdateTime":3,"WorkflowID":"w","WorkflowType":"t"}"#
        );
        assert_eq!(
            String::from_utf8(m[1].1.clone()).unwrap(),
            r#"{"Attr":{},"CloseStatus":-1,"CloseTime":-1,"DomainID":"d","EventTimeMs":3,"ExecutionTime":-1,"HistoryLength":0,"IsCron":false,"IsDeleted":false,"NumClusters":0,"RunID":"r","ShardID":4,"StartTime":-1,"TaskList":"","UpdateTime":3,"WorkflowID":"w","WorkflowType":"t"}"#
        );
    }
}
