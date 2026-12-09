//! Byte-preserving semaphore metadata and conditional bucket ownership.

use std::collections::BTreeMap;

use async_trait::async_trait;
use cadence_common::go_string::GoString;
use mongodb::{
    bson::{doc, Binary, Document},
    sync::Collection,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::{binary, blocking, is_duplicate_key, unique_index, MongoDb};
use crate::{
    matching_postgres::outside_runtime,
    semaphores::{
        AcquireError, GrantOutcome, SemaphoreBucketPage, SemaphoreError, SemaphoreMetadata,
        SemaphorePersistence, SemaphoreRow, DEFAULT_BUCKET_SIZE, MAX_BUCKET_SIZE,
        SEMAPHORE_SCAN_PAGE_SIZE_MESSAGE,
    },
    semaphores_native::{SemaphoreBucketPageBytes, SemaphorePersistenceBytes, SemaphoreRowBytes},
};

#[derive(Clone, Serialize, Deserialize)]
struct Metadata {
    #[serde(rename = "_id")]
    id: Document,
    capacity: SemaphoreMetadata,
}

#[derive(Clone, Serialize, Deserialize)]
struct Hold {
    bucket: Document,
    token: i32,
    owner: Binary,
}

#[derive(Clone)]
pub struct MongoSemaphoreStore {
    metadata: Collection<Metadata>,
    holds: Collection<Hold>,
}

impl std::fmt::Debug for MongoSemaphoreStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MongoSemaphoreStore")
            .finish_non_exhaustive()
    }
}

impl MongoSemaphoreStore {
    pub fn open(db: &MongoDb) -> anyhow::Result<Self> {
        let holds = db.database.collection("semaphore_holds");
        outside_runtime(|| {
            holds
                .create_indexes([
                    unique_index("semaphore_bucket_token", doc! { "bucket": 1, "token": 1 }),
                    unique_index("semaphore_bucket_owner", doc! { "bucket": 1, "owner": 1 }),
                ])
                .run()
        })?;
        Ok(Self {
            metadata: db.database.collection("semaphore_metadata"),
            holds,
        })
    }

    fn capacity(&self, id: &Document) -> Result<SemaphoreMetadata, AcquireError> {
        self.metadata
            .find_one(doc! { "_id": id })
            .run()
            .map_err(internal)?
            .map(|row| row.capacity)
            .ok_or_else(|| missing("semaphore not found"))
    }

    fn check_token(&self, id: &Document, bucket: i32, token: i32) -> Result<(), AcquireError> {
        if self
            .capacity(id)?
            .bucket_token_range(bucket)?
            .contains(&token)
        {
            Ok(())
        } else {
            Err(missing("semaphore token is out of range"))
        }
    }
}

#[async_trait]
impl SemaphorePersistenceBytes for MongoSemaphoreStore {
    async fn create_semaphore(
        &self,
        domain: &GoString,
        name: &GoString,
        size: i32,
        bucket_size: i32,
    ) -> Result<SemaphoreMetadata, SemaphoreError> {
        if size <= 0 {
            return Err(SemaphoreError::Invalid(format!(
                "Size must be positive, got {size}"
            )));
        }
        if !(0..=MAX_BUCKET_SIZE).contains(&bucket_size) {
            return Err(SemaphoreError::Invalid(format!(
                "BucketSize must not exceed {MAX_BUCKET_SIZE}, got {bucket_size}"
            )));
        }
        let id = semaphore_id(domain, name)
            .map_err(|error| SemaphoreError::Invalid(error.to_string()))?;
        let capacity = SemaphoreMetadata {
            size,
            bucket_size: if bucket_size == 0 {
                DEFAULT_BUCKET_SIZE
            } else {
                bucket_size
            },
        };
        let existing = name.go_quoted_string();
        let metadata = self.metadata.clone();
        blocking(
            move || match metadata
                .insert_one(Metadata {
                    id,
                    capacity: capacity.clone(),
                })
                .run()
            {
                Ok(_) => Ok(capacity),
                Err(error) if is_duplicate_key(&error) => Err(SemaphoreError::Exists(format!(
                    "semaphore {existing} already exists"
                ))),
                Err(error) => Err(SemaphoreError::Internal(error.to_string())),
            },
            |error| SemaphoreError::Internal(error.to_string()),
        )
        .await
    }

    async fn get_semaphore_metadata(
        &self,
        domain: &GoString,
        name: &GoString,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        let id = semaphore_id(domain, name)?;
        let store = self.clone();
        blocking(move || store.capacity(&id), internal).await
    }

    async fn scan_semaphore_bucket(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        page_size: usize,
        next_page_token: Option<&[u8]>,
    ) -> Result<SemaphoreBucketPageBytes, AcquireError> {
        if page_size == 0 {
            return Err(AcquireError::Invalid(
                SEMAPHORE_SCAN_PAGE_SIZE_MESSAGE.into(),
            ));
        }
        let id = semaphore_id(domain, name)?;
        let offset = match next_page_token {
            Some(token) => {
                let offset: [u8; 8] = token.try_into().map_err(|_| invalid_token())?;
                usize::try_from(u64::from_be_bytes(offset)).map_err(|_| invalid_token())?
            }
            None => 0,
        };
        let store = self.clone();
        blocking(
            move || {
                let range = store.capacity(&id)?.bucket_token_range(bucket)?;
                let holds = store
                    .holds
                    .find(doc! { "bucket": bucket_key(id, bucket) })
                    .run()
                    .map_err(internal)?
                    .map(|row| {
                        row.map(|row| (row.token, GoString::from(row.owner.bytes)))
                            .map_err(internal)
                    })
                    .collect::<Result<BTreeMap<_, _>, _>>()?;
                let mut rows: Vec<_> = range
                    .map(|token_id| SemaphoreRowBytes::Token {
                        token_id,
                        holder: holds.get(&token_id).cloned().unwrap_or_default(),
                    })
                    .collect();
                rows.extend(holds.into_iter().map(|(held_token, owner_id)| {
                    SemaphoreRowBytes::Owner {
                        owner_id,
                        held_token,
                    }
                }));
                if offset > rows.len() {
                    return Err(invalid_token());
                }
                let end = offset.saturating_add(page_size).min(rows.len());
                let next_page_token =
                    (end < rows.len()).then(|| (end as u64).to_be_bytes().to_vec());
                Ok(SemaphoreBucketPageBytes {
                    rows: rows[offset..end].to_vec(),
                    next_page_token,
                })
            },
            internal,
        )
        .await
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        token: i32,
    ) -> Result<GoString, AcquireError> {
        let id = semaphore_id(domain, name)?;
        let store = self.clone();
        blocking(
            move || {
                store.check_token(&id, bucket, token)?;
                store
                    .holds
                    .find_one(doc! { "bucket": bucket_key(id, bucket), "token": token })
                    .run()
                    .map(|row| {
                        row.map_or_else(GoString::default, |row| GoString::from(row.owner.bytes))
                    })
                    .map_err(internal)
            },
            internal,
        )
        .await
    }

    async fn get_semaphore_ownership_by_owner(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        owner: &GoString,
    ) -> Result<i32, AcquireError> {
        let filter = doc! { "bucket": bucket_key(semaphore_id(domain, name)?, bucket),
        "owner": binary(owner.as_bytes().to_vec()) };
        let holds = self.holds.clone();
        blocking(
            move || {
                holds
                    .find_one(filter)
                    .run()
                    .map_err(internal)?
                    .map(|row| row.token)
                    .ok_or_else(|| missing("semaphore owner has no token"))
            },
            internal,
        )
        .await
    }

    async fn grant_semaphore_token(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        token: i32,
        owner: &GoString,
    ) -> Result<GrantOutcome, AcquireError> {
        if owner.as_bytes().is_empty() {
            return Err(AcquireError::Invalid(
                "semaphore owner must not be empty".into(),
            ));
        }
        let id = semaphore_id(domain, name)?;
        let owner = binary(owner.as_bytes().to_vec());
        let store = self.clone();
        blocking(
            move || {
                store.check_token(&id, bucket, token)?;
                let bucket = bucket_key(id, bucket);
                let hold = Hold {
                    bucket: bucket.clone(),
                    token,
                    owner: owner.clone(),
                };
                match store.holds.insert_one(hold).run() {
                    Ok(_) => Ok(GrantOutcome::Applied),
                    Err(error) if is_duplicate_key(&error) => {
                        let row = store
                            .holds
                            .find_one(doc! { "bucket": &bucket, "owner": &owner })
                            .run()
                            .map_err(internal)?;
                        Ok(row.map_or(GrantOutcome::SlotTaken, |row| {
                            GrantOutcome::AlreadyHeld(row.token)
                        }))
                    }
                    Err(error) => Err(internal(error)),
                }
            },
            internal,
        )
        .await
    }

    async fn release_semaphore_token(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        token: i32,
        owner: &GoString,
    ) -> Result<bool, AcquireError> {
        let id = semaphore_id(domain, name)?;
        let owner = binary(owner.as_bytes().to_vec());
        let store = self.clone();
        blocking(
            move || {
                store.check_token(&id, bucket, token)?;
                let result = store
                    .holds
                    .delete_one(
                        doc! { "bucket": bucket_key(id, bucket), "token": token, "owner": owner },
                    )
                    .run()
                    .map_err(internal)?;
                Ok(result.deleted_count == 1)
            },
            internal,
        )
        .await
    }
}

#[async_trait]
impl SemaphorePersistence for MongoSemaphoreStore {
    async fn create_semaphore(
        &self,
        domain: &str,
        name: &str,
        size: i32,
        bucket_size: i32,
    ) -> Result<SemaphoreMetadata, SemaphoreError> {
        SemaphorePersistenceBytes::create_semaphore(
            self,
            &domain.into(),
            &name.into(),
            size,
            bucket_size,
        )
        .await
    }

    async fn get_semaphore_metadata(
        &self,
        domain: &str,
        name: &str,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        SemaphorePersistenceBytes::get_semaphore_metadata(self, &domain.into(), &name.into()).await
    }

    async fn scan_semaphore_bucket(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        page_size: usize,
        token: Option<&[u8]>,
    ) -> Result<SemaphoreBucketPage, AcquireError> {
        let page = SemaphorePersistenceBytes::scan_semaphore_bucket(
            self,
            &domain.into(),
            &name.into(),
            bucket,
            page_size,
            token,
        )
        .await?;
        let rows = page
            .rows
            .into_iter()
            .map(|row| match row {
                SemaphoreRowBytes::Token { token_id, holder } => holder
                    .into_utf8()
                    .map(|holder| SemaphoreRow::Token { token_id, holder })
                    .map_err(internal),
                SemaphoreRowBytes::Owner {
                    owner_id,
                    held_token,
                } => owner_id
                    .into_utf8()
                    .map(|owner_id| SemaphoreRow::Owner {
                        owner_id,
                        held_token,
                    })
                    .map_err(internal),
                SemaphoreRowBytes::Unknown => Ok(SemaphoreRow::Unknown),
            })
            .collect::<Result<_, _>>()?;
        Ok(SemaphoreBucketPage {
            rows,
            next_page_token: page.next_page_token,
        })
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        token: i32,
    ) -> Result<String, AcquireError> {
        SemaphorePersistenceBytes::get_semaphore_ownership_by_token(
            self,
            &domain.into(),
            &name.into(),
            bucket,
            token,
        )
        .await?
        .into_utf8()
        .map_err(internal)
    }

    async fn get_semaphore_ownership_by_owner(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        owner: &str,
    ) -> Result<i32, AcquireError> {
        SemaphorePersistenceBytes::get_semaphore_ownership_by_owner(
            self,
            &domain.into(),
            &name.into(),
            bucket,
            &owner.into(),
        )
        .await
    }

    async fn grant_semaphore_token(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        token: i32,
        owner: &str,
    ) -> Result<GrantOutcome, AcquireError> {
        SemaphorePersistenceBytes::grant_semaphore_token(
            self,
            &domain.into(),
            &name.into(),
            bucket,
            token,
            &owner.into(),
        )
        .await
    }

    async fn release_semaphore_token(
        &self,
        domain: &str,
        name: &str,
        bucket: i32,
        token: i32,
        owner: &str,
    ) -> Result<bool, AcquireError> {
        SemaphorePersistenceBytes::release_semaphore_token(
            self,
            &domain.into(),
            &name.into(),
            bucket,
            token,
            &owner.into(),
        )
        .await
    }
}

fn semaphore_id(domain: &GoString, name: &GoString) -> Result<Document, AcquireError> {
    let id = Uuid::try_parse_ascii(domain.as_bytes())
        .map_err(|error| AcquireError::Invalid(error.to_string()))?;
    Ok(doc! { "domain": binary(id.as_bytes().to_vec()), "name": binary(name.as_bytes().to_vec()) })
}

fn bucket_key(mut id: Document, bucket: i32) -> Document {
    id.insert("bucket", bucket);
    id
}

fn invalid_token() -> AcquireError {
    AcquireError::Invalid("invalid semaphore page token".into())
}

fn missing(message: &str) -> AcquireError {
    cadence_api::errors::EntityNotExistsError::new(message.to_owned()).into()
}

fn internal(error: impl std::fmt::Display) -> AcquireError {
    AcquireError::TypedInternal(error.to_string())
}
