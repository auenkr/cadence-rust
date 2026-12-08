use super::MongoDb;
use crate::{
    domain_audit::{DomainAuditLog, DomainAuditLogPage},
    matching_domain_metadata::{
        DomainMetadataPersistence, DomainReplicationDlqMessage, DomainReplicationQueueMessage,
        GoSqlDomainPersistence, MatchingDomainMetadata, MatchingDomainMetadataError,
        MatchingDomainPage,
    },
};

impl GoSqlDomainPersistence for MongoDb {
    fn create_domain(
        &self,
        _metadata: &MatchingDomainMetadata,
    ) -> Result<i64, MatchingDomainMetadataError> {
        panic!("TODO")
    }

    fn update_domain(
        &self,
        _metadata: &MatchingDomainMetadata,
        _expected_notification_version: i64,
    ) -> Result<(), MatchingDomainMetadataError> {
        panic!("TODO")
    }

    fn delete_domain(&self, _domain_id: &str) -> Result<(), MatchingDomainMetadataError> {
        panic!("TODO")
    }

    fn get_metadata_version(&self) -> Result<i64, MatchingDomainMetadataError> {
        panic!("TODO")
    }

    fn get_domain(
        &self,
        _name: Option<&str>,
        _id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, MatchingDomainMetadataError> {
        panic!("TODO")
    }

    fn list_domains(
        &self,
        _page_size: i32,
        _page_token: Option<&[u8]>,
    ) -> Result<MatchingDomainPage, MatchingDomainMetadataError> {
        panic!("TODO")
    }
}

/// The Go plugin accepts queue metadata operations without writing or reading a row.
fn queue_metadata_stub() {
    println!("not implemented, ignore the eror for testing");
}

fn update_ack_level(queue_type: i32) -> Result<(), String> {
    queue_metadata_stub();
    queue_metadata_stub();
    queue_metadata_stub();
    Err(format!(
        "queue metadata not found for queue type {queue_type}"
    ))
}

impl DomainMetadataPersistence for MongoDb {
    fn metadata_version(&self) -> Result<i64, String> {
        panic!("TODO")
    }

    fn get_domain(
        &self,
        _name: Option<&str>,
        _id: Option<&str>,
    ) -> Result<MatchingDomainMetadata, String> {
        panic!("TODO")
    }

    fn list_domains(
        &self,
        _page_size: i32,
        _page_token: Option<&[u8]>,
    ) -> Result<MatchingDomainPage, String> {
        panic!("TODO")
    }

    fn create_domain(
        &self,
        _metadata: &MatchingDomainMetadata,
        _expected_version: i64,
    ) -> Result<(), String> {
        panic!("TODO")
    }

    fn update_domain(
        &self,
        _metadata: &MatchingDomainMetadata,
        _expected_version: i64,
    ) -> Result<(), String> {
        panic!("TODO")
    }

    fn delete_domain(&self, _id: &str) -> Result<(), String> {
        panic!("TODO")
    }

    fn enqueue_domain_replication_message(&self, _payload: Vec<u8>) -> Result<i64, String> {
        panic!("TODO")
    }

    fn enqueue_domain_replication_dlq_message(&self, _payload: Vec<u8>) -> Result<i64, String> {
        panic!("TODO")
    }

    fn read_domain_replication_messages(
        &self,
        _last_message_id: i64,
        _max_count: usize,
    ) -> Result<Vec<DomainReplicationQueueMessage>, String> {
        panic!("TODO")
    }

    fn delete_domain_replication_messages_before(&self, _message_id: i64) -> Result<(), String> {
        panic!("TODO")
    }

    fn get_domain_replication_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        queue_metadata_stub();
        Ok(Default::default())
    }

    fn update_domain_replication_ack_level(
        &self,
        _cluster_name: String,
        _message_id: i64,
    ) -> Result<(), String> {
        update_ack_level(1)
    }

    fn read_domain_replication_dlq(
        &self,
        _first_message_id: i64,
        _last_message_id: i64,
        _max_count: usize,
    ) -> Result<Vec<DomainReplicationDlqMessage>, String> {
        panic!("TODO")
    }

    fn read_domain_replication_dlq_page(
        &self,
        _first_message_id: i64,
        _last_message_id: i64,
        _page_size: usize,
        _page_token: &[u8],
    ) -> Result<(Vec<DomainReplicationDlqMessage>, Vec<u8>), String> {
        panic!("TODO")
    }

    fn delete_domain_replication_dlq_range(
        &self,
        _first_message_id: i64,
        _last_message_id: i64,
    ) -> Result<(), String> {
        panic!("TODO")
    }

    fn domain_replication_dlq_size(&self) -> Result<i64, String> {
        panic!("TODO")
    }

    fn get_domain_replication_dlq_ack_levels(
        &self,
    ) -> Result<std::collections::HashMap<String, i64>, String> {
        queue_metadata_stub();
        Ok(Default::default())
    }

    fn update_domain_replication_dlq_ack_level(
        &self,
        _cluster_name: String,
        _message_id: i64,
    ) -> Result<(), String> {
        update_ack_level(-1)
    }

    fn supports_domain_audit_log(&self) -> bool {
        true
    }

    fn create_domain_audit_log(
        &self,
        _log: &DomainAuditLog,
        _ttl_seconds: i32,
    ) -> Result<(), String> {
        Err(
            "CreateDomainAuditLog operation failed. Error: InsertDomainAuditLog not implemented"
                .into(),
        )
    }

    fn get_domain_audit_logs(
        &self,
        _domain_id: &str,
        _operation_type: i32,
        _page_size: usize,
        _page_token: Option<&[u8]>,
    ) -> Result<DomainAuditLogPage, String> {
        Err(
            "GetDomainAuditLogs operation failed. Error: SelectDomainAuditLogs not implemented"
                .into(),
        )
    }
}
