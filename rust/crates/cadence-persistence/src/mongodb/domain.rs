//! The MongoDB domain table and shared notification-version fence.

use mongodb::{
    bson::{doc, Binary, Document},
    error::{Error as DriverError, ErrorKind},
    sync::{Client, ClientSession, Collection},
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{binary, is_duplicate_key, transaction, unique_index, MongoDb};
use crate::{
    matching_domain_metadata::{
        decode_go_sql_domain_metadata, encode_go_sql_domain_metadata, DomainMetadataPersistence,
        DomainReadError, GoSqlDomainPersistence, MatchingDomainMetadata,
        MatchingDomainMetadataError as E, MatchingDomainPage,
    },
    matching_postgres::outside_runtime,
};

const METADATA_ID: &str = "domains";
const ENCODING: &str = "thriftrw";

#[derive(Clone, Serialize, Deserialize)]
struct DomainRow {
    #[serde(rename = "_id")]
    id: Binary,
    name: String,
    is_global: bool,
    data: Binary,
    data_encoding: String,
}

impl DomainRow {
    fn encode(metadata: &MatchingDomainMetadata) -> Result<Self, E> {
        Ok(Self {
            id: domain_id(&metadata.info.uuid)?,
            name: metadata.info.name.clone(),
            is_global: metadata.is_global_domain,
            data: binary(encode_go_sql_domain_metadata(metadata)?),
            data_encoding: ENCODING.into(),
        })
    }

    fn decode(self, active_cluster: &str) -> Result<MatchingDomainMetadata, E> {
        decode_go_sql_domain_metadata(
            self.id.bytes,
            self.name,
            self.is_global,
            self.data.bytes,
            self.data_encoding,
            active_cluster,
        )
    }
}

#[derive(Clone, Deserialize)]
struct MetadataRow {
    notification_version: i64,
}

#[derive(Clone)]
pub struct MongoDomainStore {
    client: Client,
    domains: Collection<DomainRow>,
    metadata: Collection<MetadataRow>,
    active_cluster: String,
}

impl std::fmt::Debug for MongoDomainStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoDomainStore")
            .field("active_cluster", &self.active_cluster)
            .finish_non_exhaustive()
    }
}

impl MongoDomainStore {
    pub fn open(db: &MongoDb, active_cluster: impl Into<String>) -> anyhow::Result<Self> {
        let store = Self {
            client: db.client.clone(),
            domains: db.database.collection("domains"),
            metadata: db.database.collection("domain_metadata"),
            active_cluster: active_cluster.into(),
        };
        outside_runtime(|| -> anyhow::Result<()> {
            db.require_replica_set()?;
            store
                .domains
                .create_index(unique_index("domain_name_key", doc! { "name": 1 }))
                .run()?;
            match store
                .metadata
                .update_one(
                    doc! { "_id": METADATA_ID },
                    doc! { "$setOnInsert": { "notification_version": 1_i64 } },
                )
                .upsert(true)
                .run()
            {
                Ok(_) => Ok(()),
                Err(error) if is_duplicate_key(&error) => Ok(()),
                Err(error) => Err(error.into()),
            }
        })?;
        Ok(store)
    }

    fn advance_notification_version(
        &self,
        expected: i64,
        session: &mut ClientSession,
    ) -> Result<(), DriverError> {
        let result = self
            .metadata
            .update_one(
                doc! { "_id": METADATA_ID, "notification_version": expected },
                doc! { "$set": { "notification_version": expected.wrapping_add(1) } },
            )
            .session(&mut *session)
            .run()?;
        if result.matched_count == 1 {
            return Ok(());
        }
        let actual = self
            .metadata
            .find_one(doc! { "_id": METADATA_ID })
            .session(session)
            .run()?;
        let message = match actual {
            Some(actual) => format!(
                "domain metadata notification version changed: expected {expected}, found {}",
                actual.notification_version
            ),
            None => "MongoDB domain metadata has no notification-version row".into(),
        };
        Err(DriverError::custom(MutationError::Version(message)))
    }

    fn create_at_version(&self, row: &MatchingDomainMetadata, expected: i64) -> Result<(), E> {
        let mut row = row.clone();
        row.notification_version = expected;
        let stored = DomainRow::encode(&row)?;
        outside_runtime(|| {
            transaction(&self.client, |session| {
                self.domains
                    .insert_one(&stored)
                    .session(&mut *session)
                    .run()?;
                self.advance_notification_version(expected, session)
            })
            .map_err(driver_error)
        })
    }
}

enum MutationError {
    Missing(String),
    Version(String),
}

fn driver_error(error: DriverError) -> E {
    match error.get_custom::<MutationError>() {
        Some(MutationError::Missing(id)) => E::NotFound(id.clone()),
        Some(MutationError::Version(message)) => E::InvalidBlob(message.clone()),
        None => match error.kind.as_ref() {
            ErrorKind::Command(command) if command.code == 50 => E::OperationTimedOut,
            _ => E::MongoDb(error),
        },
    }
}

fn domain_id(id: &str) -> Result<Binary, E> {
    Uuid::parse_str(id)
        .map(|id| binary(id.as_bytes().to_vec()))
        .map_err(|_| E::InvalidUuid(id.into()))
}

impl GoSqlDomainPersistence for MongoDomainStore {
    fn create_domain(&self, metadata: &MatchingDomainMetadata) -> Result<i64, E> {
        let expected = self.get_metadata_version()?;
        self.create_at_version(metadata, expected)?;
        Ok(expected)
    }

    fn update_domain(&self, metadata: &MatchingDomainMetadata, expected: i64) -> Result<(), E> {
        let stored = DomainRow::encode(metadata)?;
        let id = metadata.info.uuid.clone();
        outside_runtime(|| {
            transaction(&self.client, |session| {
                let result = self
                    .domains
                    .update_one(
                        doc! { "_id": &stored.id },
                        doc! { "$set": {
                            "name": &stored.name,
                            "data": &stored.data,
                            "data_encoding": &stored.data_encoding,
                        } },
                    )
                    .session(&mut *session)
                    .run()?;
                if result.matched_count != 1 {
                    return Err(DriverError::custom(MutationError::Missing(id.clone())));
                }
                self.advance_notification_version(expected, session)
            })
            .map_err(driver_error)
        })
    }

    fn delete_domain(&self, id: &str) -> Result<(), E> {
        let id = domain_id(id)?;
        outside_runtime(|| {
            self.domains
                .delete_one(doc! { "_id": id })
                .run()
                .map_err(driver_error)?;
            Ok(())
        })
    }

    fn get_metadata_version(&self) -> Result<i64, E> {
        outside_runtime(|| {
            self.metadata
                .find_one(doc! { "_id": METADATA_ID })
                .run()
                .map_err(driver_error)?
                .map(|row| row.notification_version)
                .ok_or_else(|| {
                    E::InvalidBlob("MongoDB domain metadata has no notification-version row".into())
                })
        })
    }

    fn get_domain(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, E> {
        let (filter, identity) = match (
            name.filter(|name| !name.is_empty()),
            id.filter(|id| !id.is_empty()),
        ) {
            (Some(_), Some(_)) => return Err(E::BothIdAndName),
            (None, None) => return Err(E::EmptyIdentity),
            (Some(name), None) => (doc! { "name": name }, name),
            (None, Some(id)) => (doc! { "_id": domain_id(id)? }, id),
        };
        outside_runtime(|| {
            self.domains
                .find_one(filter)
                .run()
                .map_err(driver_error)?
                .ok_or_else(|| E::NotFound(identity.into()))?
                .decode(&self.active_cluster)
        })
    }

    fn list_domains(
        &self,
        page_size: i32,
        page_token: Option<&[u8]>,
    ) -> Result<MatchingDomainPage, E> {
        if page_size < 0 {
            return Err(E::ListDomainsMissingArgs);
        }
        if page_size == 0 {
            return Err(E::InvalidPageSize);
        }
        let filter = page_token.map_or_else(Document::new, |token| {
            doc! { "_id": { "$gt": binary(token.to_vec()) } }
        });
        outside_runtime(|| {
            let rows = self
                .domains
                .find(filter)
                .sort(doc! { "_id": 1 })
                .limit(i64::from(page_size))
                .run()
                .map_err(driver_error)?
                .collect::<Result<Vec<_>, _>>()
                .map_err(driver_error)?;
            let next_page_token = if rows.len() == page_size as usize {
                rows.last().map(|row| row.id.bytes.clone())
            } else {
                None
            };
            let domains = rows
                .into_iter()
                .map(|row| row.decode(&self.active_cluster))
                .collect::<Result<Vec<_>, _>>()?;
            Ok(MatchingDomainPage {
                domains,
                next_page_token,
            })
        })
    }
}

impl DomainMetadataPersistence for MongoDomainStore {
    fn metadata_version(&self) -> Result<i64, String> {
        self.get_metadata_version()
            .map_err(|error| error.to_string())
    }

    fn get_domain(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, String> {
        GoSqlDomainPersistence::get_domain(self, name, id).map_err(|error| error.to_string())
    }

    fn get_domain_typed(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, DomainReadError> {
        GoSqlDomainPersistence::get_domain(self, name, id).map_err(Into::into)
    }

    fn list_domains(
        &self,
        page_size: i32,
        page_token: Option<&[u8]>,
    ) -> Result<MatchingDomainPage, String> {
        GoSqlDomainPersistence::list_domains(self, page_size, page_token)
            .map_err(|error| error.to_string())
    }

    fn create_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        expected: i64,
    ) -> Result<(), String> {
        self.create_at_version(metadata, expected)
            .map_err(|error| error.to_string())
    }

    fn update_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        expected: i64,
    ) -> Result<(), String> {
        GoSqlDomainPersistence::update_domain(self, metadata, expected)
            .map_err(|error| error.to_string())
    }

    fn delete_domain(&self, id: &str) -> Result<(), String> {
        GoSqlDomainPersistence::delete_domain(self, id).map_err(|error| error.to_string())
    }
}
