//! History-v2 nodes and branch metadata, with the same blob and cursor
//! formats as the SQL history store.

use async_trait::async_trait;
use mongodb::{
    bson::{doc, Binary, Document},
    options::{ReadConcern, WriteConcern},
    sync::{Client, ClientSession, Collection},
    IndexModel,
};
use serde::{Deserialize, Serialize};

use super::{binary, blocking, is_duplicate_key, MongoDb};
use crate::{
    history_branch,
    history_contract::{
        GoHistoryV2Store, HistoryBranchPage, HistoryBranchRequest, HistoryTreeBranch,
        HistoryTreeInfo, HistoryTreePage, PersistenceError as E,
    },
    history_sql::{self, HistoryNode, HistoryPersistenceError},
    history_tree_token::{self, HistoryTreeCursor},
    matching_postgres::outside_runtime,
    sqlblobs::Encoding,
};

type DriverError = mongodb::error::Error;

#[derive(Serialize, Deserialize)]
struct Node {
    shard_id: i32,
    tree_id: String,
    branch_id: String,
    node_id: i64,
    transaction_id: i64,
    data: Binary,
    data_encoding: String,
}

#[derive(Serialize, Deserialize)]
struct Branch {
    shard_id: i32,
    tree_id: String,
    branch_id: String,
    data: Binary,
    data_encoding: String,
}

impl Branch {
    fn decode(self) -> Result<HistoryTreeBranch, E> {
        let info = history_sql::decode_history_tree_info(&self.data.bytes, &self.data_encoding)
            .map_err(internal)?;
        Ok(HistoryTreeBranch {
            shard_id: self.shard_id,
            tree_id: self.tree_id,
            branch_id: self.branch_id,
            fork_time_unix_nanos: info.created_time_unix_nanos,
            info: info.info,
            ancestors: info.ancestors,
        })
    }
}

#[derive(Clone)]
pub struct MongoHistoryV2Store {
    client: Client,
    nodes: Collection<Node>,
    branches: Collection<Branch>,
    tree_fences: Collection<Document>,
    encoding: Encoding,
}

impl MongoHistoryV2Store {
    /// Prepare the collections and indexes before a write transaction can use
    /// them. Production service factories must still validate all other roles.
    pub fn open(db: &MongoDb, encoding: Encoding) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            nodes: db.database.collection("history_nodes"),
            branches: db.database.collection("history_branches"),
            tree_fences: db.database.collection("history_tree_fences"),
            encoding,
        };
        outside_runtime(|| -> anyhow::Result<()> {
            let topology = db.database.run_command(doc! { "hello": 1 }).run()?;
            anyhow::ensure!(
                topology.get_str("setName").is_ok(),
                "MongoDB history persistence requires a replica set"
            );
            store
                .nodes
                .create_index(unique_index(
                    "history_node_key",
                    doc! {
                        "shard_id": 1, "tree_id": 1, "branch_id": 1, "node_id": 1, "transaction_id": -1,
                    },
                ))
                .run()?;
            store
                .branches
                .create_index(unique_index(
                    "history_branch_key",
                    doc! { "shard_id": 1, "tree_id": 1, "branch_id": 1 },
                ))
                .run()?;
            // The built-in _id uniqueness constraint is the only index needed here.
            match db.database.create_collection("history_tree_fences").run() {
                Ok(()) => Ok(()),
                Err(error) if matches!(error.kind.as_ref(), mongodb::error::ErrorKind::Command(command) if command.code == 48) => {
                    Ok(())
                }
                Err(error) => Err(error.into()),
            }
        })?;
        Ok(store)
    }

    fn branch(&self, request: &HistoryBranchRequest) -> Result<Branch, E> {
        let (data, data_encoding) = history_sql::encode_history_tree_info(
            &HistoryTreeInfo {
                created_time_unix_nanos: request.current_timestamp_unix_nanos,
                ancestors: request.ancestors.clone(),
                info: request.info.clone(),
            },
            self.encoding,
        )
        .map_err(internal)?;
        Ok(Branch {
            shard_id: request.shard_id,
            tree_id: canonical_uuid(&request.tree_id)?,
            branch_id: canonical_uuid(&request.branch_id)?,
            data: binary(data),
            data_encoding,
        })
    }

    /// All mutations of one tree acquire the same document write lock. This
    /// prevents a fork from committing new references between a deletion's
    /// ancestor scan and its node deletions.
    fn mutate<T>(
        &self,
        shard_id: i32,
        tree_id: &str,
        mut operation: impl FnMut(&mut ClientSession) -> Result<T, DriverError>,
    ) -> Result<T, E> {
        let key = doc! { "_id": { "shard_id": shard_id, "tree_id": tree_id } };
        match self
            .tree_fences
            .update_one(key.clone(), doc! { "$setOnInsert": { "version": 0_i64 } })
            .upsert(true)
            .run()
        {
            Ok(_) => (),
            // Two writers may try to initialize the same tree concurrently.
            Err(error) if is_duplicate_key(&error) => (),
            Err(error) => return Err(driver_error(error)),
        }
        self.client
            .start_session()
            .run()
            .and_then(|mut session| {
                session
                    .start_transaction()
                    .read_concern(ReadConcern::snapshot())
                    .write_concern(WriteConcern::majority())
                    .and_run(|session| {
                        self.tree_fences
                            .update_one(key.clone(), doc! { "$inc": { "version": 1_i64 } })
                            .session(&mut *session)
                            .run()?;
                        operation(session)
                    })
            })
            .map_err(driver_error)
    }
}

fn unique_index(name: &str, keys: Document) -> IndexModel {
    IndexModel::builder()
        .keys(keys)
        .options(
            mongodb::options::IndexOptions::builder()
                .name(name.to_owned())
                .unique(true)
                .build(),
        )
        .build()
}

fn canonical_uuid(id: &str) -> Result<String, E> {
    uuid::Uuid::parse_str(id)
        .map(|uuid| uuid.to_string())
        .map_err(|_| E::InvalidPersistenceRequest(format!("invalid UUID {id:?}")))
}

fn cursor_uuid(id: &[u8]) -> Result<String, E> {
    if id.is_empty() {
        return Ok(String::new());
    }
    uuid::Uuid::from_slice(id)
        .map(|uuid| uuid.to_string())
        .map_err(internal)
}

fn internal(error: impl std::fmt::Display) -> E {
    E::Internal(error.to_string())
}

fn driver_error(error: DriverError) -> E {
    use mongodb::error::ErrorKind;
    if let Some(error) = error.get_custom::<E>() {
        return error.clone();
    }
    match error.kind.as_ref() {
        ErrorKind::ServerSelection { .. } => E::DbUnavailable(error.to_string()),
        ErrorKind::Io(_) => E::Timeout(error.to_string()),
        ErrorKind::Command(command) if command.code == 50 => E::Timeout(error.to_string()),
        ErrorKind::Command(command) if matches!(command.code, 10334 | 257) => {
            E::TransactionSizeLimit(error.to_string())
        }
        _ if error.contains_label("UnknownTransactionCommitResult") => {
            E::Timeout(error.to_string())
        }
        _ => internal(error),
    }
}

#[async_trait]
impl GoHistoryV2Store for MongoHistoryV2Store {
    async fn append_history_nodes(&self, request: HistoryBranchRequest) -> Result<(), E> {
        if request.node_id
            < request
                .ancestors
                .last()
                .map_or(1, |range| range.end_node_id)
        {
            return Err(E::InvalidPersistenceRequest(
                "cannot append to ancestors' nodes".into(),
            ));
        }
        let branch = request
            .is_new_branch
            .then(|| self.branch(&request))
            .transpose()?;
        let store = self.clone();
        let node = Node {
            shard_id: request.shard_id,
            tree_id: canonical_uuid(&request.tree_id)?,
            branch_id: canonical_uuid(&request.branch_id)?,
            node_id: request.node_id,
            transaction_id: request.transaction_id,
            data: binary(request.data.data),
            data_encoding: request.data.encoding,
        };
        blocking(
            move || {
                store.mutate(node.shard_id, &node.tree_id, |session| {
                    store.nodes.insert_one(&node).session(&mut *session).run()?;
                    if let Some(branch) = &branch {
                        store.branches.insert_one(branch).session(session).run()?;
                    }
                    Ok(())
                })
            },
            internal,
        )
        .await
    }

    async fn read_history_branch(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<HistoryBranchPage, E> {
        if request.page_size <= 0 {
            return Ok(HistoryBranchPage::default());
        }
        let min = if request.next_page_token.is_empty() {
            request.min_node_id
        } else {
            history_sql::decode_history_node_page_token(&request.next_page_token)
                .map_err(internal)?
                .wrapping_add(1)
        };
        let nodes = self.nodes.clone();
        let filter = doc! {
            "shard_id": request.shard_id,
            "tree_id": canonical_uuid(&request.tree_id)?,
            "branch_id": canonical_uuid(&request.branch_id)?,
            "node_id": { "$gte": min, "$lt": request.max_node_id },
        };
        blocking(
            move || {
                let rows = nodes
                    .find(filter)
                    .sort(doc! { "node_id": 1, "transaction_id": -1 })
                    .limit(i64::from(request.page_size))
                    .run()
                    .map_err(driver_error)?
                    .map(|row| {
                        row.map(|row| HistoryNode {
                            node_id: row.node_id,
                            transaction_id: row.transaction_id,
                            data: row.data.bytes,
                            data_encoding: row.data_encoding,
                        })
                    })
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(driver_error)?;
                if rows.is_empty() {
                    return Ok(HistoryBranchPage::default());
                }
                history_sql::build_history_branch_page(
                    rows,
                    request.last_node_id,
                    request.last_transaction_id,
                    request.page_size,
                )
                .map_err(|error| match error {
                    HistoryPersistenceError::InternalDataInconsistency(message) => {
                        E::InternalDataInconsistency(message)
                    }
                    error => internal(error),
                })
            },
            internal,
        )
        .await
    }

    async fn fork_history_branch(
        &self,
        request: HistoryBranchRequest,
        fork_node_id: i64,
        new_branch_id: String,
    ) -> Result<HistoryBranchRequest, E> {
        let new = history_branch::fork_request(&request, fork_node_id, new_branch_id);
        let branch = self.branch(&new)?;
        let store = self.clone();
        blocking(
            move || {
                store.mutate(branch.shard_id, &branch.tree_id, |session| {
                    store.branches.insert_one(&branch).session(session).run()?;
                    Ok(())
                })?;
                Ok(new)
            },
            internal,
        )
        .await
    }

    async fn delete_history_branch(&self, request: HistoryBranchRequest) -> Result<(), E> {
        let tree = canonical_uuid(&request.tree_id)?;
        let branch = canonical_uuid(&request.branch_id)?;
        let shard_id = request.shard_id;
        let store = self.clone();
        blocking(
            move || {
                store.mutate(shard_id, &tree, |session| {
                    let mut cursor = store
                        .branches
                        .find(doc! { "shard_id": shard_id, "tree_id": &tree })
                        .session(&mut *session)
                        .run()?;
                    let branches = cursor
                        .iter(&mut *session)
                        .map(|row| row?.decode().map_err(DriverError::custom))
                        .collect::<Result<Vec<_>, _>>()?;
                    store
                        .branches
                        .delete_one(doc! {
                            "shard_id": shard_id, "tree_id": &tree, "branch_id": &branch,
                        })
                        .session(&mut *session)
                        .run()?;
                    let referred = history_branch::max_referred_node_ids(&branches);
                    for range in history_branch::deletion_ranges(&request) {
                        let shared = referred.get(&range.branch_id);
                        let min = shared.copied().unwrap_or(range.begin_node_id);
                        let branch =
                            canonical_uuid(&range.branch_id).map_err(DriverError::custom)?;
                        store
                            .nodes
                            .delete_many(doc! {
                                "shard_id": shard_id, "tree_id": &tree, "branch_id": branch,
                                "node_id": { "$gte": min },
                            })
                            .session(&mut *session)
                            .run()?;
                        if shared.is_some() {
                            break;
                        }
                    }
                    Ok(())
                })
            },
            internal,
        )
        .await
    }

    async fn get_history_tree(
        &self,
        request: HistoryBranchRequest,
    ) -> Result<Vec<HistoryTreeBranch>, E> {
        let branches = self.branches.clone();
        let filter =
            doc! { "shard_id": request.shard_id, "tree_id": canonical_uuid(&request.tree_id)? };
        blocking(
            move || {
                branches
                    .find(filter)
                    .sort(doc! { "branch_id": 1 })
                    .run()
                    .map_err(driver_error)?
                    .map(|row| row.map_err(driver_error)?.decode())
                    .collect()
            },
            internal,
        )
        .await
    }

    async fn get_all_history_tree_branches(
        &self,
        _shard_id: i32,
        page_size: i32,
        next_page_token: Vec<u8>,
    ) -> Result<HistoryTreePage, E> {
        let cursor = history_tree_token::decode(&next_page_token)?;
        if page_size <= 0 {
            return Ok(HistoryTreePage::default());
        }
        let tree = cursor_uuid(&cursor.tree_id)?;
        let branch = cursor_uuid(&cursor.branch_id)?;
        let filter = doc! { "$or": [
            { "shard_id": { "$gt": cursor.shard_id } },
            { "shard_id": cursor.shard_id, "tree_id": { "$gt": &tree } },
            { "shard_id": cursor.shard_id, "tree_id": tree, "branch_id": { "$gt": branch } },
        ] };
        let branches = self.branches.clone();
        blocking(
            move || {
                let branches = branches
                    .find(filter)
                    .sort(doc! { "shard_id": 1, "tree_id": 1, "branch_id": 1 })
                    .limit(i64::from(page_size))
                    .run()
                    .map_err(driver_error)?
                    .map(|row| row.map_err(driver_error)?.decode())
                    .collect::<Result<Vec<_>, _>>()?;
                let next_page_token = if branches.len() == page_size as usize {
                    let last = &branches[branches.len() - 1];
                    history_tree_token::encode(&HistoryTreeCursor {
                        shard_id: last.shard_id,
                        tree_id: uuid::Uuid::parse_str(&last.tree_id)
                            .map_err(internal)?
                            .as_bytes()
                            .to_vec(),
                        branch_id: uuid::Uuid::parse_str(&last.branch_id)
                            .map_err(internal)?
                            .as_bytes()
                            .to_vec(),
                    })
                } else {
                    Vec::new()
                };
                Ok(HistoryTreePage {
                    branches,
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }
}
