//! Byte-preserving semaphore metadata and mutually exclusive token and owner
//! indexes. Each grant and release updates both indexes in one transaction.
use std::collections::BTreeMap;

use async_trait::async_trait;
use aws_sdk_dynamodb::types::{Delete, TransactWriteItem};
use cadence_common::go_string::GoString;
use uuid::Uuid;

use crate::{
    semaphores::{
        AcquireError, GrantOutcome, SemaphoreBucketPage, SemaphoreError, SemaphoreMetadata,
        SemaphorePersistence, SemaphoreRow, DEFAULT_BUCKET_SIZE, MAX_BUCKET_SIZE,
        SEMAPHORE_SCAN_PAGE_SIZE_MESSAGE,
    },
    semaphores_native::{SemaphoreBucketPageBytes, SemaphorePersistenceBytes, SemaphoreRowBytes},
};

use super::{
    binary, get_i64, key, number, publish::digest, sdk_error, string, take_bytes, DynamoError,
    DynamoTable, Item,
};

#[derive(Clone, Debug)]
pub struct DynamoSemaphoreStore {
    table: DynamoTable,
}

impl DynamoSemaphoreStore {
    pub fn new(table: DynamoTable) -> Self {
        Self { table }
    }

    async fn capacity(&self, name: &str) -> Result<SemaphoreMetadata, AcquireError> {
        let item = self
            .table
            .get(name, "meta")
            .await
            .map_err(acquire_error)?
            .ok_or_else(|| missing("semaphore not found"))?;
        Ok(SemaphoreMetadata {
            size: read_i32(&item, "size")?,
            bucket_size: read_i32(&item, "bucket_size")?,
        })
    }

    async fn check_token(&self, name: &str, bucket: i32, token: i32) -> Result<(), AcquireError> {
        if self
            .capacity(name)
            .await?
            .bucket_token_range(bucket)?
            .contains(&token)
        {
            Ok(())
        } else {
            Err(missing("semaphore token is out of range"))
        }
    }

    async fn ownership(
        &self,
        partition: &str,
        owner: &GoString,
    ) -> Result<Option<i32>, AcquireError> {
        self.table
            .get(partition, &owner_key(owner))
            .await
            .map_err(acquire_error)?
            .map(|row| read_i32(&row, "token"))
            .transpose()
    }
}

#[async_trait]
impl SemaphorePersistenceBytes for DynamoSemaphoreStore {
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
        let partition = semaphore_partition(domain, name)
            .map_err(|err| SemaphoreError::Invalid(err.to_string()))?;
        let capacity = SemaphoreMetadata {
            size,
            bucket_size: if bucket_size == 0 {
                DEFAULT_BUCKET_SIZE
            } else {
                bucket_size
            },
        };
        let mut row = key(&partition, "meta");
        row.insert("size".into(), number(i64::from(capacity.size)));
        row.insert(
            "bucket_size".into(),
            number(i64::from(capacity.bucket_size)),
        );
        let put = self.table.insert(row).map_err(semaphore_error)?;
        match self.table.transact(vec![put]).await {
            Ok(()) => Ok(capacity),
            Err(error) if error.canceled_at(0) => Err(SemaphoreError::Exists(format!(
                "semaphore {} already exists",
                name.go_quoted_string()
            ))),
            Err(error) => Err(semaphore_error(error)),
        }
    }

    async fn get_semaphore_metadata(
        &self,
        domain: &GoString,
        name: &GoString,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        self.capacity(&semaphore_partition(domain, name)?).await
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
        let name = semaphore_partition(domain, name)?;
        let tokens = self.capacity(&name).await?.bucket_token_range(bucket)?;
        let partition = bucket_partition(&name, bucket);
        let offset = match next_page_token {
            Some(token) => {
                let token = token.try_into().map_err(|_| invalid_token())?;
                usize::try_from(u64::from_be_bytes(token)).map_err(|_| invalid_token())?
            }
            None => 0,
        };
        let mut holds = BTreeMap::new();
        let mut cursor = None;
        loop {
            let output = self
                .table
                .query(&partition)
                .key_condition_expression("pk = :pk AND begins_with(sk, :token)")
                .expression_attribute_values(":token", string("token#"))
                .set_exclusive_start_key(cursor)
                .send()
                .await
                .map_err(sdk_error)
                .map_err(acquire_error)?;
            for mut row in output.items.unwrap_or_default() {
                let token = read_i32(&row, "token")?;
                holds.insert(
                    token,
                    GoString::from(take_bytes(&mut row, "owner").map_err(acquire_error)?),
                );
            }
            cursor = output.last_evaluated_key.filter(|key| !key.is_empty());
            if cursor.is_none() {
                break;
            }
        }
        let mut rows: Vec<_> = tokens
            .map(|token_id| SemaphoreRowBytes::Token {
                token_id,
                holder: holds.get(&token_id).cloned().unwrap_or_default(),
            })
            .collect();
        rows.extend(
            holds
                .into_iter()
                .map(|(held_token, owner_id)| SemaphoreRowBytes::Owner {
                    owner_id,
                    held_token,
                }),
        );
        if offset > rows.len() {
            return Err(invalid_token());
        }
        let end = offset.saturating_add(page_size).min(rows.len());
        Ok(SemaphoreBucketPageBytes {
            rows: rows[offset..end].to_vec(),
            next_page_token: (end < rows.len()).then(|| (end as u64).to_be_bytes().to_vec()),
        })
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        token: i32,
    ) -> Result<GoString, AcquireError> {
        let name = semaphore_partition(domain, name)?;
        self.check_token(&name, bucket, token).await?;
        let Some(mut row) = self
            .table
            .get(&bucket_partition(&name, bucket), &token_key(token))
            .await
            .map_err(acquire_error)?
        else {
            return Ok(GoString::default());
        };
        Ok(GoString::from(
            take_bytes(&mut row, "owner").map_err(acquire_error)?,
        ))
    }

    async fn get_semaphore_ownership_by_owner(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        owner: &GoString,
    ) -> Result<i32, AcquireError> {
        let partition = bucket_partition(&semaphore_partition(domain, name)?, bucket);
        self.ownership(&partition, owner)
            .await?
            .ok_or_else(|| missing("semaphore owner has no token"))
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
        let name = semaphore_partition(domain, name)?;
        self.check_token(&name, bucket, token).await?;
        let partition = bucket_partition(&name, bucket);
        let mut slot = key(&partition, &token_key(token));
        slot.insert("owner".into(), binary(owner.as_bytes().to_vec()));
        slot.insert("token".into(), number(i64::from(token)));
        let mut hold = key(&partition, &owner_key(owner));
        hold.insert("token".into(), number(i64::from(token)));
        let writes = vec![
            self.table.insert(slot).map_err(acquire_error)?,
            self.table.insert(hold).map_err(acquire_error)?,
        ];
        match self.table.transact(writes).await {
            Ok(()) => Ok(GrantOutcome::Applied),
            Err(error) if error.canceled_at(0) || error.canceled_at(1) => Ok(self
                .ownership(&partition, owner)
                .await?
                .map_or(GrantOutcome::SlotTaken, GrantOutcome::AlreadyHeld)),
            Err(error) => Err(acquire_error(error)),
        }
    }

    async fn release_semaphore_token(
        &self,
        domain: &GoString,
        name: &GoString,
        bucket: i32,
        token: i32,
        owner: &GoString,
    ) -> Result<bool, AcquireError> {
        let name = semaphore_partition(domain, name)?;
        self.check_token(&name, bucket, token).await?;
        let partition = bucket_partition(&name, bucket);
        let slot = Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(&partition, &token_key(token))))
            .condition_expression("#owner = :owner")
            .expression_attribute_names("#owner", "owner")
            .expression_attribute_values(":owner", binary(owner.as_bytes().to_vec()))
            .build()
            .map_err(internal)?;
        let hold = Delete::builder()
            .table_name(&self.table.name)
            .set_key(Some(key(&partition, &owner_key(owner))))
            .condition_expression("#token = :token")
            .expression_attribute_names("#token", "token")
            .expression_attribute_values(":token", number(i64::from(token)))
            .build()
            .map_err(internal)?;
        match self
            .table
            .transact(vec![
                TransactWriteItem::builder().delete(slot).build(),
                TransactWriteItem::builder().delete(hold).build(),
            ])
            .await
        {
            Ok(()) => Ok(true),
            Err(error) if error.canceled_at(0) => Ok(false),
            Err(error) => Err(acquire_error(error)),
        }
    }
}

#[async_trait]
impl SemaphorePersistence for DynamoSemaphoreStore {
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

pub(super) fn semaphore_partition(
    domain: &GoString,
    name: &GoString,
) -> Result<String, AcquireError> {
    let id = Uuid::try_parse_ascii(domain.as_bytes())
        .map_err(|error| AcquireError::Invalid(error.to_string()))?;
    Ok(format!("semaphore#{id}#{}", digest(name.as_bytes())))
}

fn bucket_partition(name: &str, bucket: i32) -> String {
    format!("{name}#{bucket}")
}

fn owner_key(owner: &GoString) -> String {
    format!("owner#{}", digest(owner.as_bytes()))
}

fn token_key(token: i32) -> String {
    format!("token#{token:08x}")
}

fn read_i32(row: &Item, field: &str) -> Result<i32, AcquireError> {
    i32::try_from(get_i64(row, field).map_err(acquire_error)?).map_err(internal)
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

fn acquire_error(error: DynamoError) -> AcquireError {
    match error {
        DynamoError::Busy(message) => AcquireError::Throttled(message),
        error => internal(error),
    }
}

fn semaphore_error(error: DynamoError) -> SemaphoreError {
    match error {
        DynamoError::Busy(message) => SemaphoreError::Throttled(message),
        error => SemaphoreError::Internal(error.to_string()),
    }
}
