//! Raw MongoDB history reads for Frontend's history manager.

use mongodb::bson::doc;
use uuid::Uuid;

use super::{MongoHistoryV2Store, MongoWorkflowStore};
use crate::{
    history_contract::PersistenceError,
    history_reader::{
        CurrentExecutionRow, HistoryNodeRow, HistoryNodeStore, HistoryReadError as E,
    },
    history_sql::WorkflowKey,
    matching_postgres::outside_runtime,
};

pub struct MongoHistoryNodeStore {
    history: MongoHistoryV2Store,
    workflows: MongoWorkflowStore,
}

impl MongoHistoryNodeStore {
    pub fn new(history: MongoHistoryV2Store, workflows: MongoWorkflowStore) -> Self {
        Self { history, workflows }
    }
}

impl std::fmt::Debug for MongoHistoryNodeStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoHistoryNodeStore")
            .finish_non_exhaustive()
    }
}

impl HistoryNodeStore for MongoHistoryNodeStore {
    fn select_nodes(
        &self,
        shard_id: i32,
        tree_id: [u8; 16],
        branch_id: [u8; 16],
        min_node: i64,
        max_node: i64,
        limit: i64,
    ) -> Result<Vec<HistoryNodeRow>, E> {
        let filter = doc! {
            "shard_id": shard_id,
            "tree_id": Uuid::from_bytes(tree_id).to_string(),
            "branch_id": Uuid::from_bytes(branch_id).to_string(),
            "node_id": { "$gte": min_node, "$lt": max_node },
        };
        let rows =
            outside_runtime(|| self.history.read_nodes(filter, limit)).map_err(read_error)?;
        Ok(rows
            .into_iter()
            .map(|row| HistoryNodeRow {
                node_id: row.node_id,
                txn_id: row.transaction_id,
                data: row.data,
                encoding: row.data_encoding,
            })
            .collect())
    }

    fn select_current_execution(
        &self,
        shard_id: i32,
        domain_id: [u8; 16],
        workflow_id: &str,
    ) -> Result<Option<CurrentExecutionRow>, E> {
        let domain = Uuid::from_bytes(domain_id).to_string();
        outside_runtime(|| {
            self.workflows
                .select_current(shard_id, &domain, workflow_id)
        })
        .map_err(read_error)?
        .map(|row| {
            let run_id = Uuid::parse_str(&row.run_id)
                .map_err(|error| E::DataInconsistency(error.to_string()))?;
            Ok(CurrentExecutionRow {
                run_id: *run_id.as_bytes(),
                state: row.state,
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
    ) -> Result<Option<(Vec<u8>, String)>, E> {
        let key = WorkflowKey {
            shard_id,
            domain_id,
            workflow_id: workflow_id.into(),
            run_id,
        };
        outside_runtime(|| self.workflows.select_policy(key))
            .map(|blob| blob.map(|blob| (blob.data, blob.encoding)))
            .map_err(read_error)
    }
}

fn read_error(error: PersistenceError) -> E {
    match error {
        PersistenceError::Timeout(message) => E::Timeout(message),
        PersistenceError::DbUnavailable(message) => E::DbUnavailable(message),
        PersistenceError::InternalDataInconsistency(message) => E::DataInconsistency(message),
        error => E::Internal(error.to_string()),
    }
}
