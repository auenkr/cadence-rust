use std::{collections::HashMap, sync::Arc};

use aws_sdk_dynamodb::types::{AttributeValue, Delete, Put, TransactWriteItem, Update};
use uuid::Uuid;

use crate::domain_audit::{DomainAuditLog, DomainAuditLogPage};
use crate::history_contract::PersistenceError;
use crate::matching_domain_metadata::{
    decode_go_sql_domain_metadata, encode_go_sql_domain_metadata, DomainMetadataPersistence,
    DomainReadError, DomainReplicationDlqMessage, DomainReplicationQueueMessage,
    MatchingDomainMetadata, MatchingDomainMetadataError as MetadataError, MatchingDomainPage,
};

use super::domain_queue::Queue;
use super::publish::{load_row_data, Publication};
use super::{
    get_str, key, number, sdk_error, string, BlockingDriver, DynamoError, DynamoTable, Item,
    DOMAIN_VERSION, SYSTEM, VERSION,
};

const DOMAINS: &str = "domains";
const NAME: &str = "name";
const GLOBAL: &str = "global";
const ENCODING: &str = "thriftrw";

#[derive(Debug, thiserror::Error)]
enum DomainError {
    #[error(transparent)]
    Metadata(#[from] MetadataError),
    #[error(transparent)]
    Dynamo(#[from] DynamoError),
    #[error(transparent)]
    Payload(#[from] PersistenceError),
    #[error("domain {0} already exists")]
    AlreadyExists(String),
    #[error("domain metadata notification version changed: expected {0}")]
    Version(i64),
}

impl From<aws_sdk_dynamodb::error::BuildError> for DomainError {
    fn from(error: aws_sdk_dynamodb::error::BuildError) -> Self {
        Self::Dynamo(error.into())
    }
}

type Result<T> = std::result::Result<T, DomainError>;

/// Domain metadata access for the synchronous Frontend/Matching contract.
#[derive(Clone, Debug)]
pub struct DynamoDomainStore {
    table: DynamoTable,
    cluster: String,
    driver: Arc<BlockingDriver>,
}

impl DynamoDomainStore {
    pub fn new(table: DynamoTable, current_cluster: impl Into<String>) -> std::io::Result<Self> {
        Ok(Self {
            table,
            cluster: current_cluster.into(),
            driver: Arc::new(BlockingDriver::new()?),
        })
    }

    fn advance_counter(&self, expected: i64) -> Result<TransactWriteItem> {
        let next = expected
            .checked_add(1)
            .ok_or_else(|| DynamoError::Data("domain notification counter overflow".into()))?;
        Ok(TransactWriteItem::builder()
            .update(
                Update::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(SYSTEM, DOMAIN_VERSION)))
                    .condition_expression("#version = :expected")
                    .update_expression("SET #version = :next")
                    .expression_attribute_names("#version", VERSION)
                    .expression_attribute_values(":expected", number(expected))
                    .expression_attribute_values(":next", number(next))
                    .build()?,
            )
            .build())
    }

    async fn create(&self, metadata: &MatchingDomainMetadata, expected: i64) -> Result<()> {
        let mut metadata = metadata.clone();
        metadata.notification_version = expected;
        let id = parse_id(&metadata.info.uuid)?.to_string();
        let name = &metadata.info.name;
        let mut publication = Publication::unfenced(&self.table);
        let row = encode(&id, &metadata, metadata.is_global_domain, &mut publication)?;
        publication.add(self.table.insert(row)?);
        publication.add(self.table.insert(name_index(name, &id))?);
        publication.add(self.advance_counter(expected)?);
        let result = publication.publish_rows().await?;
        match result {
            Err(error) if error.canceled_at(0) || error.canceled_at(1) => {
                Err(DomainError::AlreadyExists(name.clone()))
            }
            Err(error) if error.canceled_at(2) => Err(DomainError::Version(expected)),
            other => Ok(other?),
        }
    }

    async fn update(&self, metadata: &MatchingDomainMetadata, expected: i64) -> Result<()> {
        let id = parse_id(&metadata.info.uuid)?.to_string();
        let old = self
            .table
            .get(DOMAINS, &id)
            .await?
            .ok_or_else(|| MetadataError::NotFound(id.clone()))?;
        let old_name = get_str(&old, NAME)?;
        let name = &metadata.info.name;
        let mut publication = Publication::unfenced(&self.table);
        let row = encode(&id, metadata, read_global(&old)?, &mut publication)?;
        publication.add(self.advance_counter(expected)?);
        publication.add(
            TransactWriteItem::builder()
                .put(
                    Put::builder()
                        .table_name(&self.table.name)
                        .set_item(Some(row))
                        .condition_expression("#name = :old")
                        .expression_attribute_names("#name", NAME)
                        .expression_attribute_values(":old", string(old_name))
                        .build()?,
                )
                .build(),
        );
        if name != old_name {
            publication.add(self.table.insert(name_index(name, &id))?);
            publication.add(self.delete_name(old_name, &id)?);
        }
        match publication.publish_rows().await? {
            Err(error) if error.canceled_at(0) => Err(DomainError::Version(expected)),
            Err(error) if error.canceled_at(1) => Err(MetadataError::NotFound(id).into()),
            Err(error) if error.canceled_at(2) => Err(DomainError::AlreadyExists(name.clone())),
            other => Ok(other?),
        }
    }

    fn delete_name(&self, name: &str, id: &str) -> Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .delete(
                Delete::builder()
                    .table_name(&self.table.name)
                    .set_key(Some(key(&name_partition(name), NAME)))
                    .condition_expression("domain_id = :id")
                    .expression_attribute_values(":id", string(id))
                    .build()?,
            )
            .build())
    }

    async fn delete(&self, id: &str) -> Result<()> {
        let id = parse_id(id)?.to_string();
        for _ in 0..4 {
            let Some(row) = self.table.get(DOMAINS, &id).await? else {
                return Ok(());
            };
            let name = get_str(&row, NAME)?;
            let delete = TransactWriteItem::builder()
                .delete(
                    Delete::builder()
                        .table_name(&self.table.name)
                        .set_key(Some(key(DOMAINS, &id)))
                        .condition_expression("#name = :name")
                        .expression_attribute_names("#name", NAME)
                        .expression_attribute_values(":name", string(name))
                        .build()?,
                )
                .build();
            match self
                .table
                .transact(vec![delete, self.delete_name(name, &id)?])
                .await
            {
                Err(error) if error.canceled_at(0) => continue, // Concurrent delete or rename.
                other => return Ok(other?),
            }
        }
        Err(DynamoError::Busy(format!("concurrent deletion or rename of domain {id}")).into())
    }

    async fn read(&self, name: Option<&str>, id: Option<&str>) -> Result<MatchingDomainMetadata> {
        let name = name.filter(|name| !name.is_empty());
        let id = id.filter(|id| !id.is_empty());
        let (id, identity) = match (name, id) {
            (Some(_), Some(_)) => return Err(MetadataError::BothIdAndName.into()),
            (None, None) => return Err(MetadataError::EmptyIdentity.into()),
            (None, Some(id)) => (parse_id(id)?.to_string(), id),
            (Some(name), None) => {
                let index = self
                    .table
                    .get(&name_partition(name), NAME)
                    .await?
                    .ok_or_else(|| MetadataError::NotFound(name.into()))?;
                (get_str(&index, "domain_id")?.to_owned(), name)
            }
        };
        let row = self
            .table
            .get(DOMAINS, &id)
            .await?
            .ok_or_else(|| MetadataError::NotFound(identity.into()))?;
        if let Some(name) = name {
            if get_str(&row, NAME)? != name {
                return Err(MetadataError::NotFound(identity.into()).into());
            }
        }
        self.decode(row).await
    }

    async fn list(&self, page_size: i32, token: Option<&[u8]>) -> Result<MatchingDomainPage> {
        if page_size <= 0 {
            return Err(MetadataError::InvalidPageSize.into());
        }
        let mut start_key = token
            .map(|token| Uuid::from_slice(token).map(|id| key(DOMAINS, &id.to_string())))
            .transpose()
            .map_err(|error| MetadataError::InvalidUuid(error.to_string()))?;
        let mut domains = Vec::new();
        let mut remaining = page_size;
        loop {
            let page = self
                .table
                .query(DOMAINS)
                .limit(remaining)
                .set_exclusive_start_key(start_key)
                .send()
                .await
                .map_err(sdk_error)?;
            for row in page.items.unwrap_or_default() {
                domains.push(self.decode(row).await?);
                remaining -= 1;
            }
            start_key = page.last_evaluated_key.filter(|key| !key.is_empty());
            if remaining == 0 || start_key.is_none() {
                break;
            }
        }
        let next_page_token = if remaining == 0 {
            domains
                .last()
                .map(|row| parse_id(&row.info.uuid).map(|id| id.into_bytes().to_vec()))
                .transpose()?
        } else {
            None
        };
        Ok(MatchingDomainPage {
            domains,
            next_page_token,
        })
    }

    async fn decode(&self, row: Item) -> Result<MatchingDomainMetadata> {
        let id = parse_id(get_str(&row, "sk")?)?;
        let name = get_str(&row, NAME)?.to_owned();
        let global = read_global(&row)?;
        let blob = load_row_data(&self.table, row).await?;
        Ok(decode_go_sql_domain_metadata(
            id.into_bytes().to_vec(),
            name,
            global,
            blob,
            ENCODING.into(),
            &self.cluster,
        )?)
    }
}

fn parse_id(id: &str) -> Result<Uuid> {
    Uuid::parse_str(id).map_err(|error| MetadataError::InvalidUuid(error.to_string()).into())
}

fn name_partition(name: &str) -> String {
    format!("domain-name#{name}")
}

fn name_index(name: &str, id: &str) -> Item {
    let mut row = key(&name_partition(name), NAME);
    row.insert("domain_id".into(), string(id));
    row
}

fn encode(
    id: &str,
    metadata: &MatchingDomainMetadata,
    global: bool,
    publication: &mut Publication<'_>,
) -> Result<Item> {
    let mut row = key(DOMAINS, id);
    row.insert(NAME.into(), string(&metadata.info.name));
    row.insert(GLOBAL.into(), AttributeValue::Bool(global));
    publication.save_row_data(&mut row, encode_go_sql_domain_metadata(metadata)?)?;
    Ok(row)
}

fn read_global(item: &Item) -> super::Result<bool> {
    match item.get(GLOBAL) {
        Some(AttributeValue::Bool(global)) => Ok(*global),
        _ => Err(DynamoError::Data(
            "missing boolean domain global flag".into(),
        )),
    }
}

impl DomainMetadataPersistence for DynamoDomainStore {
    fn metadata_version(&self) -> std::result::Result<i64, String> {
        self.driver
            .run(self.table.domain_version())
            .map_err(|error| error.to_string())
    }

    fn get_domain(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> std::result::Result<MatchingDomainMetadata, String> {
        self.driver
            .run(self.read(name, id))
            .map_err(|error| error.to_string())
    }

    fn get_domain_typed(
        &self,
        name: Option<&str>,
        id: Option<&str>,
    ) -> std::result::Result<MatchingDomainMetadata, DomainReadError> {
        self.driver
            .run(self.read(name, id))
            .map_err(|error| match error {
                DomainError::Metadata(error) => error.into(),
                other => DomainReadError::Other(other.to_string()),
            })
    }

    fn list_domains(
        &self,
        page_size: i32,
        token: Option<&[u8]>,
    ) -> std::result::Result<MatchingDomainPage, String> {
        self.driver
            .run(self.list(page_size, token))
            .map_err(|error| error.to_string())
    }

    fn create_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        expected: i64,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(self.create(metadata, expected))
            .map_err(|error| error.to_string())
    }

    fn update_domain(
        &self,
        metadata: &MatchingDomainMetadata,
        expected: i64,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(self.update(metadata, expected))
            .map_err(|error| error.to_string())
    }

    fn delete_domain(&self, id: &str) -> std::result::Result<(), String> {
        self.driver
            .run(self.delete(id))
            .map_err(|error| error.to_string())
    }

    fn enqueue_domain_replication_message(
        &self,
        payload: Vec<u8>,
    ) -> std::result::Result<i64, String> {
        self.driver
            .run(Queue::Main.enqueue(&self.table, payload))
            .map_err(|err| err.to_string())
    }

    fn enqueue_domain_replication_dlq_message(
        &self,
        payload: Vec<u8>,
    ) -> std::result::Result<i64, String> {
        self.enqueue_domain_replication_dlq_message_typed(payload)
            .map_err(|err| err.to_string())
    }

    fn enqueue_domain_replication_dlq_message_typed(
        &self,
        payload: Vec<u8>,
    ) -> std::result::Result<i64, PersistenceError> {
        self.driver.run(Queue::Dlq.enqueue(&self.table, payload))
    }

    fn read_domain_replication_messages(
        &self,
        last: i64,
        count: usize,
    ) -> std::result::Result<Vec<DomainReplicationQueueMessage>, String> {
        self.driver
            .run(Queue::Main.read(&self.table, last, i64::MAX, count))
            .map(|rows| {
                rows.into_iter()
                    .map(|(id, payload)| DomainReplicationQueueMessage { id, payload })
                    .collect()
            })
            .map_err(|err| err.to_string())
    }

    fn delete_domain_replication_messages_before(
        &self,
        id: i64,
    ) -> std::result::Result<(), String> {
        self.delete_domain_replication_messages_before_typed(id)
            .map_err(|err| err.to_string())
    }

    fn delete_domain_replication_messages_before_typed(
        &self,
        id: i64,
    ) -> std::result::Result<(), PersistenceError> {
        self.driver
            .run(Queue::Main.delete(&self.table, -1, id.saturating_sub(1)))
    }

    fn get_domain_replication_ack_levels(
        &self,
    ) -> std::result::Result<HashMap<String, i64>, String> {
        self.get_domain_replication_ack_levels_typed()
            .map_err(|err| err.to_string())
    }

    fn get_domain_replication_ack_levels_typed(
        &self,
    ) -> std::result::Result<HashMap<String, i64>, PersistenceError> {
        self.driver.run(Queue::Main.acks(&self.table))
    }

    fn update_domain_replication_ack_level(
        &self,
        cluster: String,
        id: i64,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(Queue::Main.update_ack(&self.table, cluster, id))
            .map_err(|err| err.to_string())
    }

    fn read_domain_replication_dlq(
        &self,
        first: i64,
        last: i64,
        count: usize,
    ) -> std::result::Result<Vec<DomainReplicationDlqMessage>, String> {
        self.driver
            .run(Queue::Dlq.read(&self.table, first, last, count))
            .map(|rows| {
                rows.into_iter()
                    .map(|(id, payload)| DomainReplicationDlqMessage { id, payload })
                    .collect()
            })
            .map_err(|err| err.to_string())
    }

    fn delete_domain_replication_dlq_range(
        &self,
        first: i64,
        last: i64,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(Queue::Dlq.delete(&self.table, first, last))
            .map_err(|err| err.to_string())
    }

    fn domain_replication_dlq_size(&self) -> std::result::Result<i64, String> {
        self.driver
            .run(Queue::Dlq.count(&self.table))
            .map_err(|err| err.to_string())
    }

    fn get_domain_replication_dlq_ack_levels(
        &self,
    ) -> std::result::Result<HashMap<String, i64>, String> {
        self.driver
            .run(Queue::Dlq.acks(&self.table))
            .map_err(|err| err.to_string())
    }

    fn update_domain_replication_dlq_ack_level(
        &self,
        cluster: String,
        id: i64,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(Queue::Dlq.update_ack(&self.table, cluster, id))
            .map_err(|err| err.to_string())
    }

    fn supports_domain_audit_log(&self) -> bool {
        true
    }

    fn create_domain_audit_log(
        &self,
        log: &DomainAuditLog,
        ttl_seconds: i32,
    ) -> std::result::Result<(), String> {
        self.driver
            .run(super::audit::create(&self.table, log, ttl_seconds))
    }

    fn get_domain_audit_logs(
        &self,
        domain: &str,
        operation: i32,
        page_size: usize,
        token: Option<&[u8]>,
    ) -> std::result::Result<DomainAuditLogPage, String> {
        self.driver.run(super::audit::get_page(
            &self.table,
            domain,
            operation,
            page_size,
            token,
        ))
    }
}
