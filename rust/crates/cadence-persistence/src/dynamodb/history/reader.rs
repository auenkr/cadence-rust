use uuid::Uuid;

use crate::history_contract::{GoExecutionStore, HistoryBranchRequest, PersistenceError};
use crate::history_reader::{
    CurrentExecutionRow, HistoryNodeRow, HistoryNodeStore, HistoryReadError,
};

use super::{get_str, history_error, node_position, DynamoHistoryEvents};
use crate::dynamodb::{BlockingDriver, DynamoExecutionStore, DynamoTable};
use crate::sqlblobs::Encoding;

type Result<T> = std::result::Result<T, HistoryReadError>;

/// The synchronous row store used by Frontend reads and History replay.
#[derive(Debug)]
pub struct DynamoHistoryReader {
    events: DynamoHistoryEvents,
    executions: DynamoExecutionStore,
    driver: BlockingDriver,
}

impl DynamoHistoryReader {
    pub fn new(table: DynamoTable, encoding: Encoding) -> std::io::Result<Self> {
        Ok(Self {
            events: DynamoHistoryEvents::new(table.clone(), encoding),
            executions: DynamoExecutionStore::new(table),
            driver: BlockingDriver::new()?,
        })
    }
}

impl HistoryNodeStore for DynamoHistoryReader {
    fn select_nodes(
        &self,
        shard: i32,
        tree: [u8; 16],
        branch: [u8; 16],
        min: i64,
        max: i64,
        limit: i64,
    ) -> Result<Vec<HistoryNodeRow>> {
        self.select_page(shard, tree, branch, min, max, limit, None)
            .map(|(rows, _)| rows)
    }

    fn select_page(
        &self,
        shard: i32,
        tree: [u8; 16],
        branch: [u8; 16],
        min: i64,
        max: i64,
        limit: i64,
        token: Option<&[u8]>,
    ) -> Result<(Vec<HistoryNodeRow>, Option<Vec<u8>>)> {
        let request = HistoryBranchRequest {
            shard_id: shard,
            tree_id: Uuid::from_bytes(tree).to_string(),
            branch_id: Uuid::from_bytes(branch).to_string(),
            min_node_id: min,
            max_node_id: max,
            page_size: i32::try_from(limit)
                .map_err(|err| HistoryReadError::InvalidRequest(err.to_string()))?,
            next_page_token: token.unwrap_or_default().to_vec(),
            ..Default::default()
        };
        self.driver.run(async {
            let (items, next) = self.events.node_page(&request).await.map_err(read_error)?;
            let mut rows = Vec::with_capacity(items.len());
            for item in items {
                let sk = get_str(&item, "sk")
                    .map_err(history_error)
                    .map_err(read_error)?;
                let (node_id, txn_id) = node_position(sk).map_err(read_error)?;
                let blob = self.events.node_data(item).await.map_err(read_error)?;
                rows.push(HistoryNodeRow {
                    node_id,
                    txn_id,
                    data: blob.data,
                    encoding: blob.encoding,
                });
            }
            Ok((rows, (!next.is_empty()).then_some(next)))
        })
    }

    fn select_current_execution(
        &self,
        shard: i32,
        domain: [u8; 16],
        workflow: &str,
    ) -> Result<Option<CurrentExecutionRow>> {
        let domain = Uuid::from_bytes(domain).to_string();
        match self.driver.run(
            self.executions
                .get_current_execution(shard, &domain, workflow),
        ) {
            Ok(row) => {
                let run_id = Uuid::parse_str(&row.run_id)
                    .map_err(|err| HistoryReadError::DataInconsistency(err.to_string()))?;
                Ok(Some(CurrentExecutionRow {
                    run_id: run_id.into_bytes(),
                    state: row.state,
                }))
            }
            Err(PersistenceError::EntityNotExists(_)) => Ok(None),
            Err(err) => Err(read_error(err)),
        }
    }

    fn select_active_cluster_policy(
        &self,
        shard: i32,
        domain: [u8; 16],
        workflow: &str,
        run: [u8; 16],
    ) -> Result<Option<(Vec<u8>, String)>> {
        let policy = self
            .driver
            .run(self.executions.get_active_cluster_selection_policy(
                shard,
                Uuid::from_bytes(domain).to_string(),
                workflow.to_owned(),
                Uuid::from_bytes(run).to_string(),
            ))
            .map_err(read_error)?;
        Ok(policy.map(|blob| (blob.data, blob.encoding)))
    }
}

fn read_error(err: PersistenceError) -> HistoryReadError {
    match err {
        PersistenceError::EntityNotExists(message) => HistoryReadError::EntityNotExists(message),
        PersistenceError::InternalDataInconsistency(message) => {
            HistoryReadError::DataInconsistency(message)
        }
        PersistenceError::InvalidArgument(message)
        | PersistenceError::InvalidPersistenceRequest(message) => {
            HistoryReadError::InvalidRequest(message)
        }
        PersistenceError::ServiceBusy(message) => HistoryReadError::ServiceBusy(message),
        PersistenceError::Timeout(message) => HistoryReadError::Timeout(message),
        PersistenceError::DbUnavailable(message) => HistoryReadError::DbUnavailable(message),
        err => HistoryReadError::Internal(err.to_string()),
    }
}
