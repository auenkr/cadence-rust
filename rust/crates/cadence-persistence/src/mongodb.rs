//! Go's MongoDB NoSQL plugin. Only cluster configuration has a storage
//! implementation in the pinned Go plugin.
use std::{path::Path, sync::Arc};

use mongodb::{
    bson::{doc, spec::BinarySubtype, Binary, Document},
    error::{Error as DriverError, ErrorKind, WriteFailure},
    options::{ClientOptions, Credential, ReadConcern, ServerAddress, WriteConcern},
    sync::{Client, ClientSession, Database},
    IndexModel,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{
    config_store::{ConfigStoreBindings, ConfigStoreRow, ConfigWriteError},
    matching_postgres::outside_runtime,
};

mod audit;
mod cross_cluster;
mod dlq;
mod domain;
mod domain_queue;
mod execution;
mod history;
mod history_dlq;
mod history_reader;
mod history_tasks;
mod semaphore;
mod semaphore_tasks;
mod shard;
mod task;
mod visibility;
mod workflow;
use cross_cluster::MongoCrossClusterTaskStore;
pub use dlq::MongoReplicationDlqStore;
pub use domain::MongoDomainStore;
pub use execution::MongoExecutionStore;
pub use history::MongoHistoryV2Store;
pub use history_dlq::MongoHistoryTaskDlqStore;
pub use history_reader::MongoHistoryNodeStore;
pub use history_tasks::MongoHistoryTaskStore;
pub use semaphore::MongoSemaphoreStore;
pub use semaphore_tasks::MongoSemaphoreTaskStore;
pub use shard::MongoShardStore;
pub use task::MongoMatchingTaskStore;
pub use visibility::MongoVisibilityStore;
pub use workflow::MongoWorkflowStore;

pub const PLUGIN_NAME: &str = "mongodb";
pub const SCHEMA_VERSION: &str = "0.1";
const CLUSTER_CONFIG: &str = "cluster_config";
const VERSION_COLLISION: &str =
    "InsertConfig operation failed because of version collision operation condition failure";

#[derive(Debug, Error)]
pub enum MongoConfigError {
    #[error("mongo: no documents in result")]
    NoDocuments,
    #[error("{VERSION_COLLISION}")]
    ConditionFailure,
    #[error("invalid data blob encoding: {0:?}")]
    InvalidEncoding(String),
    #[error(transparent)]
    Driver(#[from] DriverError),
}

#[derive(Debug, Error)]
pub enum MongoTopologyError {
    #[error("MongoDB workflow persistence requires a replica set")]
    ReplicaSetRequired,
    #[error("could not determine MongoDB topology: {0}")]
    Driver(#[from] DriverError),
}

impl MongoConfigError {
    pub fn is_not_found(&self) -> bool {
        matches!(self, Self::NoDocuments)
    }

    pub fn is_timeout(&self) -> bool {
        let Self::Driver(error) = self else {
            return false;
        };
        error.contains_label("NetworkError")
            || error.contains_label("ExceededTimeLimitError")
            || error.contains_label("NetworkTimeoutError")
            || match error.kind.as_ref() {
                ErrorKind::Io(_) | ErrorKind::ServerSelection { .. } => true,
                ErrorKind::Command(error) => {
                    error.code == 50 || error.code_name == "MaxTimeMSExpired"
                }
                ErrorKind::Write(WriteFailure::WriteConcernError(error)) => error.code == 50,
                _ => false,
            }
    }

    pub fn is_throttling(&self) -> bool {
        false
    }

    pub fn is_db_unavailable(&self) -> bool {
        false
    }

    fn manager_error(&self, operation: &str) -> String {
        if self.is_timeout() {
            format!("{operation} timed out. Error: {self}")
        } else {
            format!("{operation} operation failed. Error: {self}")
        }
    }
}

fn is_duplicate_key(error: &DriverError) -> bool {
    let (code, message) = match error.kind.as_ref() {
        ErrorKind::Command(error) => (error.code, error.message.as_str()),
        ErrorKind::Write(WriteFailure::WriteError(error)) => (error.code, error.message.as_str()),
        ErrorKind::Write(WriteFailure::WriteConcernError(error)) => {
            (error.code, error.message.as_str())
        }
        _ => return false,
    };
    matches!(code, 11000 | 11001 | 12582) || (code == 16460 && message.contains(" E11000 "))
}

fn history_driver_error(error: DriverError) -> crate::history_contract::PersistenceError {
    use crate::history_contract::PersistenceError as E;

    if let Some(error) = error.get_custom::<E>() {
        return error.clone();
    }
    match error.kind.as_ref() {
        ErrorKind::ServerSelection { .. } => E::DbUnavailable(error.to_string()),
        ErrorKind::Io(_) => E::Timeout(error.to_string()),
        ErrorKind::Command(command) if command.code == 50 => E::Timeout(error.to_string()),
        ErrorKind::Command(command) if matches!(command.code, 10334 | 257 | 388) => {
            E::TransactionSizeLimit(error.to_string())
        }
        _ if error.contains_label("UnknownTransactionCommitResult") => {
            E::Timeout(error.to_string())
        }
        _ => E::Internal(error.to_string()),
    }
}

fn binary(bytes: Vec<u8>) -> Binary {
    Binary {
        subtype: BinarySubtype::Generic,
        bytes,
    }
}

async fn blocking<T: Send + 'static, E: Send + 'static>(
    operation: impl FnOnce() -> Result<T, E> + Send + 'static,
    join_error: impl FnOnce(tokio::task::JoinError) -> E,
) -> Result<T, E> {
    tokio::task::spawn_blocking(operation)
        .await
        .map_err(join_error)?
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

fn transaction<T>(
    client: &Client,
    operation: impl FnMut(&mut ClientSession) -> Result<T, DriverError>,
) -> Result<T, DriverError> {
    let mut session = client.start_session().run()?;
    session
        .start_transaction()
        .read_concern(ReadConcern::snapshot())
        .write_concern(WriteConcern::majority())
        .and_run(operation)
}

/// Go `InternalConfigStoreEntry`: MongoDB stores the timestamp at Unix-second precision.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MongoConfigEntry {
    pub row_type: i32,
    pub unix_timestamp_seconds: i64,
    pub row: ConfigStoreRow,
}

/// The Go model's JSON tags are ignored by the BSON encoder. The serialized
/// `id` field contains zero and MongoDB creates its own `_id`.
#[derive(Debug, Default, Serialize, Deserialize)]
#[serde(default)]
struct ClusterConfigDocument {
    id: i32,
    rowtype: i32,
    version: i64,
    data: Option<Binary>,
    dataencoding: String,
    unixtimestampseconds: i64,
}

impl From<&MongoConfigEntry> for ClusterConfigDocument {
    fn from(entry: &MongoConfigEntry) -> Self {
        Self {
            id: 0,
            rowtype: entry.row_type,
            version: entry.row.version,
            data: Some(binary(entry.row.data.clone())),
            dataencoding: entry.row.encoding.clone(),
            unixtimestampseconds: entry.unix_timestamp_seconds,
        }
    }
}

impl ClusterConfigDocument {
    fn into_entry(self, row_type: i32) -> Result<MongoConfigEntry, MongoConfigError> {
        let data = self.data.map_or_else(Vec::new, |binary| binary.bytes);
        let encoding = if data.is_empty() {
            String::new()
        } else {
            // Go persistence.NewDataBlob validates the ThriftRW preamble.
            if self.dataencoding != "thriftrw" && data.starts_with(b"Y") {
                return Err(MongoConfigError::InvalidEncoding(self.dataencoding));
            }
            self.dataencoding
        };
        Ok(MongoConfigEntry {
            row_type,
            unix_timestamp_seconds: self.unixtimestampseconds,
            row: ConfigStoreRow {
                version: self.version,
                data,
                encoding,
            },
        })
    }
}

/// Logical database connection returned by the Go plugin's `CreateDB`.
#[derive(Debug)]
pub struct MongoDb {
    client: Client,
    database: Database,
}

impl MongoDb {
    pub fn connect(
        hosts: &str,
        port: i32,
        user: &str,
        password: &str,
        database: &str,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(!database.is_empty(), "database name cannot be empty");
        let port = std::num::NonZeroU16::new(u16::try_from(port)?);
        let hosts = hosts
            .split(',')
            .map(str::trim)
            .map(ServerAddress::parse)
            .map(|address| {
                let mut address = address?;
                if let (
                    ServerAddress::Tcp {
                        port: seed_port, ..
                    },
                    Some(port),
                ) = (&mut address, port)
                {
                    seed_port.get_or_insert(port.get());
                }
                Ok(address)
            })
            .collect::<Result<Vec<_>, DriverError>>()?;
        let mut options = ClientOptions::builder()
            .hosts(hosts)
            .write_concern(WriteConcern::majority())
            .build();
        if !user.is_empty() {
            options.credential = Some(
                Credential::builder()
                    .username(user.to_owned())
                    .password(password.to_owned())
                    .build(),
            );
        }
        // Like Go mongo.Connect, constructing a client does not ping the server.
        let client = outside_runtime(|| Client::with_options(options))?;
        let database = client.database(database);
        Ok(Self { client, database })
    }

    fn require_replica_set(&self) -> Result<(), MongoTopologyError> {
        let topology = self.database.run_command(doc! { "hello": 1 }).run()?;
        if topology.get_str("setName").is_err() {
            return Err(MongoTopologyError::ReplicaSetRequired);
        }
        Ok(())
    }

    pub fn plugin_name(&self) -> &'static str {
        PLUGIN_NAME
    }

    pub fn close(self) {
        outside_runtime(|| self.client.shutdown().run());
    }

    pub fn insert_config(&self, entry: &MongoConfigEntry) -> Result<(), MongoConfigError> {
        let collection = self.database.collection(CLUSTER_CONFIG);
        match outside_runtime(|| {
            collection
                .insert_one(ClusterConfigDocument::from(entry))
                .run()
        }) {
            Ok(_) => Ok(()),
            Err(error) if is_duplicate_key(&error) => Err(MongoConfigError::ConditionFailure),
            Err(error) => Err(error.into()),
        }
    }

    pub fn select_latest_config(
        &self,
        row_type: i32,
    ) -> Result<MongoConfigEntry, MongoConfigError> {
        let collection = self
            .database
            .collection::<ClusterConfigDocument>(CLUSTER_CONFIG);
        let result = outside_runtime(|| {
            collection
                .find_one(doc! { "rowtype": row_type })
                .sort(doc! { "version": -1 })
                .run()
        })?;
        let document = result.ok_or(MongoConfigError::NoDocuments)?;
        document.into_entry(row_type)
    }

    pub fn fetch_latest_config(&self, row_type: i32) -> Result<Option<ConfigStoreRow>, String> {
        match self.select_latest_config(row_type) {
            Ok(entry) => Ok(Some(entry.row)),
            Err(error) if error.is_not_found() => Ok(None),
            Err(error) => Err(error.manager_error("FetchConfig")),
        }
    }

    pub fn update_config(
        &self,
        row_type: i32,
        row: &ConfigStoreRow,
    ) -> Result<(), ConfigWriteError> {
        let now = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now());
        let entry = MongoConfigEntry {
            row_type,
            unix_timestamp_seconds: now.timestamp(),
            row: row.clone(),
        };
        match self.insert_config(&entry) {
            Ok(()) => Ok(()),
            Err(MongoConfigError::ConditionFailure) => Err(ConfigWriteError::ConditionFailed(
                format!("Version {} already exists. Condition Failed", row.version),
            )),
            Err(error) => Err(ConfigWriteError::Other(error.manager_error("UpdateConfig"))),
        }
    }

    /// Ensure version uniqueness before handing the config store to runtime callers.
    /// MongoDB creates the collection if it is absent and verifies an existing
    /// index with the same name has compatible keys and options.
    pub fn config_bindings(self) -> anyhow::Result<ConfigStoreBindings> {
        let commands: Vec<Document> =
            serde_json::from_str(include_str!("../schema/mongodb/schema.json"))?;
        outside_runtime(|| self.database.run_command(commands[1].clone()).run())?;
        let fetch_db = Arc::new(self);
        let write_db = fetch_db.clone();
        Ok((
            Arc::new(move |row_type| fetch_db.fetch_latest_config(row_type)),
            Arc::new(move |row_type, row| write_db.update_config(row_type, row)),
        ))
    }

    /// Execute the same ordered commands as Go `SetupTestDatabase`.
    pub fn setup_test_database(&self, schema_base: Option<&Path>) -> anyhow::Result<()> {
        let schema = match schema_base {
            Some(base) => std::fs::read_to_string(base.join("cadence/schema.json"))?.into(),
            None => std::borrow::Cow::Borrowed(include_str!("../schema/mongodb/schema.json")),
        };
        let commands: Vec<Document> = serde_json::from_str(&schema)?;
        outside_runtime(|| -> Result<(), DriverError> {
            for command in commands {
                self.database.run_command(command).run()?;
            }
            Ok(())
        })?;
        Ok(())
    }

    pub fn teardown_test_database(&self) -> Result<(), DriverError> {
        outside_runtime(|| self.database.run_command(doc! { "dropDatabase": 1 }).run())?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mongodb::bson::{self, Bson};

    #[test]
    fn test_schema_matches_pinned_go() {
        let schema = include_str!("../schema/mongodb/schema.json");
        let reference = include_str!("../../../../go/schema/mongodb/cadence/schema.json");
        let versioned =
            include_str!("../../../../go/schema/mongodb/cadence/versioned/v0.1/base.json");
        assert_eq!(schema, reference);
        assert_eq!(
            serde_json::from_str::<Vec<Document>>(schema).unwrap(),
            serde_json::from_str::<Vec<Document>>(versioned).unwrap()
        );
    }

    #[test]
    fn go_config_document_uses_bson_field_names_and_binary() {
        let entry = MongoConfigEntry {
            row_type: 3,
            unix_timestamp_seconds: -123,
            row: ConfigStoreRow {
                version: 4,
                data: vec![0x59, 0xff],
                encoding: "thriftrw".into(),
            },
        };
        let mut document =
            bson::serialize_to_document(&ClusterConfigDocument::from(&entry)).unwrap();
        assert_eq!(
            document,
            doc! {
                "id": 0,
                "rowtype": 3,
                "version": 4_i64,
                "data": Bson::Binary(Binary {
                    subtype: BinarySubtype::Generic,
                    bytes: vec![0x59, 0xff],
                }),
                "dataencoding": "thriftrw",
                "unixtimestampseconds": -123_i64,
            }
        );
        // Go reads legacy/missing values and Mongo adds _id without affecting decoding.
        document.insert("_id", bson::oid::ObjectId::new());
        document.remove("id");
        let decoded: ClusterConfigDocument = bson::deserialize_from_document(document).unwrap();
        assert_eq!(decoded.into_entry(3).unwrap(), entry);
    }

    #[test]
    fn empty_blob_decodes_to_go_nil_data_blob() {
        let document: ClusterConfigDocument = bson::deserialize_from_document(
            doc! { "version": 7_i64, "data": Bson::Null, "dataencoding": "json" },
        )
        .unwrap();
        assert_eq!(
            document.into_entry(2).unwrap().row,
            ConfigStoreRow {
                version: 7,
                data: Vec::new(),
                encoding: String::new(),
            }
        );
    }

    #[test]
    fn database_is_required_but_connection_is_lazy() {
        let result = MongoDb::connect("127.0.0.1", 27017, "root", "cadence", "");
        assert_eq!(
            result.unwrap_err().to_string(),
            "database name cannot be empty"
        );
        let db = MongoDb::connect("127.0.0.1", 27017, "root", "cadence", "cadence").unwrap();
        assert_eq!(db.plugin_name(), "mongodb");
        // Drop the lazy client normally. Explicit shutdown waits for the driver's
        // topology monitor, which may still be trying to reach an absent server.
        drop(db);
    }
}
