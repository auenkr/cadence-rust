use cadence_common::go_string::GoString;

use super::MongoDb;
use crate::{
    semaphore_tasks::{
        BucketState, SemaphoreTask, SemaphoreTaskBucket, SemaphoreTaskError, SemaphoreTaskStore,
    },
    semaphores::{
        AcquireError, GrantOutcome, SemaphoreBucketPage, SemaphoreError, SemaphoreMetadata,
        SemaphorePersistence,
    },
    semaphores_native::{SemaphoreBucketPageBytes, SemaphorePersistenceBytes},
};

fn unimplemented(operation: &str, plugin_operation: &str) -> String {
    format!("{operation} operation failed. Error: {plugin_operation} is not implemented")
}
#[async_trait::async_trait]
impl SemaphorePersistence for MongoDb {
    async fn create_semaphore(
        &self,
        _domain_id: &str,
        _name: &str,
        _size: i32,
        _bucket_size: i32,
    ) -> Result<SemaphoreMetadata, SemaphoreError> {
        Err(SemaphoreError::Internal(unimplemented(
            "CreateSemaphore",
            "InsertSemaphoreMetadata",
        )))
    }

    async fn get_semaphore_metadata(
        &self,
        _domain_id: &str,
        _name: &str,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphore",
            "SelectSemaphoreMetadata",
        )))
    }

    async fn scan_semaphore_bucket(
        &self,
        _domain_id: &str,
        _name: &str,
        _bucket: i32,
        _page_size: usize,
        _next_page_token: Option<&[u8]>,
    ) -> Result<SemaphoreBucketPage, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "ScanSemaphoreBucket",
            "SelectSemaphoreTokenRowsByBucket",
        )))
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        _domain_id: &str,
        _name: &str,
        _bucket: i32,
        _token_id: i32,
    ) -> Result<String, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphoreOwnershipByToken",
            "SelectSemaphoreOwnershipByToken",
        )))
    }

    async fn get_semaphore_ownership_by_owner(
        &self,
        _domain_id: &str,
        _name: &str,
        _bucket: i32,
        _owner_id: &str,
    ) -> Result<i32, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphoreOwnershipByOwner",
            "SelectSemaphoreOwnershipByOwner",
        )))
    }

    async fn grant_semaphore_token(
        &self,
        _domain_id: &str,
        _name: &str,
        _bucket: i32,
        _token_id: i32,
        _owner_id: &str,
    ) -> Result<GrantOutcome, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GrantSemaphoreToken",
            "GrantSemaphoreToken",
        )))
    }

    async fn release_semaphore_token(
        &self,
        _domain_id: &str,
        _name: &str,
        _bucket: i32,
        _token_id: i32,
        _owner_id: &str,
    ) -> Result<bool, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "ReleaseSemaphoreToken",
            "ReleaseSemaphoreToken",
        )))
    }
}
#[async_trait::async_trait]
impl SemaphorePersistenceBytes for MongoDb {
    async fn create_semaphore(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _size: i32,
        _bucket_size: i32,
    ) -> Result<SemaphoreMetadata, SemaphoreError> {
        Err(SemaphoreError::Internal(unimplemented(
            "CreateSemaphore",
            "InsertSemaphoreMetadata",
        )))
    }

    async fn get_semaphore_metadata(
        &self,
        _domain: &GoString,
        _name: &GoString,
    ) -> Result<SemaphoreMetadata, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphore",
            "SelectSemaphoreMetadata",
        )))
    }

    async fn scan_semaphore_bucket(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _bucket: i32,
        _page_size: usize,
        _next_page_token: Option<&[u8]>,
    ) -> Result<SemaphoreBucketPageBytes, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "ScanSemaphoreBucket",
            "SelectSemaphoreTokenRowsByBucket",
        )))
    }

    async fn get_semaphore_ownership_by_token(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _bucket: i32,
        _token_id: i32,
    ) -> Result<GoString, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphoreOwnershipByToken",
            "SelectSemaphoreOwnershipByToken",
        )))
    }

    async fn get_semaphore_ownership_by_owner(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _bucket: i32,
        _owner_id: &GoString,
    ) -> Result<i32, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GetSemaphoreOwnershipByOwner",
            "SelectSemaphoreOwnershipByOwner",
        )))
    }

    async fn grant_semaphore_token(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _bucket: i32,
        _token_id: i32,
        _owner_id: &GoString,
    ) -> Result<GrantOutcome, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "GrantSemaphoreToken",
            "GrantSemaphoreToken",
        )))
    }

    async fn release_semaphore_token(
        &self,
        _domain: &GoString,
        _name: &GoString,
        _bucket: i32,
        _token_id: i32,
        _owner_id: &GoString,
    ) -> Result<bool, AcquireError> {
        Err(AcquireError::TypedInternal(unimplemented(
            "ReleaseSemaphoreToken",
            "ReleaseSemaphoreToken",
        )))
    }
}
#[async_trait::async_trait]
impl SemaphoreTaskStore for MongoDb {
    async fn claim_bucket(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _range_id: i64,
    ) -> Result<BucketState, SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "ClaimSemaphoreTaskBucket",
            "SelectSemaphoreTaskControlRow",
        )))
    }

    async fn get_bucket_state(
        &self,
        _bucket: &SemaphoreTaskBucket,
    ) -> Result<BucketState, SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "GetSemaphoreTaskBucketState",
            "SelectSemaphoreTaskControlRow",
        )))
    }

    async fn update_bucket_state(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _range_id: i64,
        _ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "UpdateSemaphoreTaskBucketState",
            "UpdateSemaphoreTaskControlRow",
        )))
    }

    async fn create_tasks(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _range_id: i64,
        _tasks: &[SemaphoreTask],
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "CreateSemaphoreTasks",
            "InsertSemaphoreTasks",
        )))
    }

    async fn get_tasks(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _read_level: i64,
        _max_read_level: i64,
        _batch_size: i32,
    ) -> Result<Vec<SemaphoreTask>, SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "GetSemaphoreTasks",
            "SelectSemaphoreTasks",
        )))
    }

    async fn range_complete_tasks(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _read_level: i64,
        _ack_level: i64,
    ) -> Result<(), SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "RangeCompleteSemaphoreTasks",
            "RangeDeleteSemaphoreTasks",
        )))
    }

    async fn get_tasks_count(
        &self,
        _bucket: &SemaphoreTaskBucket,
        _read_level: i64,
    ) -> Result<i64, SemaphoreTaskError> {
        Err(SemaphoreTaskError::Internal(unimplemented(
            "GetSemaphoreTasksCount",
            "GetSemaphoreTasksCount",
        )))
    }
}
