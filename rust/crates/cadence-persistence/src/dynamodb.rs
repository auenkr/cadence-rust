//! Native DynamoDB persistence. The schema is independent of the unimplemented
//! Go DynamoDB plugin. Cadence payloads retain their existing encodings.

mod audit;
mod config;
mod domain_queue;
mod domains;
mod executions;
mod history;
mod history_dlq;
mod matching;
mod publish;
mod semaphore;
mod semaphore_tasks;
mod shards;
mod staging;
mod visibility;

pub use config::DynamoConfigStore;
pub use domains::DynamoDomainStore;
pub use executions::DynamoExecutionStore;
pub use history::{DynamoHistoryEvents, DynamoHistoryReader};
pub use history_dlq::DynamoHistoryTaskDlqStore;
pub use matching::DynamoMatchingTaskStore;
pub use semaphore::DynamoSemaphoreStore;
pub use semaphore_tasks::DynamoSemaphoreTaskStore;
pub use shards::DynamoShardStore;
pub use visibility::DynamoVisibilityStore;

use std::collections::HashMap;
use std::future::Future;
use std::sync::Arc;
use std::time::Duration;

use aws_sdk_dynamodb::client::Waiters;
use aws_sdk_dynamodb::error::{BuildError, DisplayErrorContext, ProvideErrorMetadata, SdkError};
use aws_sdk_dynamodb::operation::query::builders::QueryFluentBuilder;
use aws_sdk_dynamodb::primitives::Blob;
use aws_sdk_dynamodb::types::{
    AttributeDefinition, AttributeValue, BillingMode, CancellationReason, KeySchemaElement,
    KeyType, Put, ScalarAttributeType, TableStatus, TransactWriteItem,
};
use aws_sdk_dynamodb::Client;
use uuid::Uuid;

type Item = HashMap<String, AttributeValue>;
type Result<T> = std::result::Result<T, DynamoError>;

const SYSTEM: &str = "system";
const SCHEMA: &str = "schema";
const DOMAIN_VERSION: &str = "domain-version";
const VERSION: &str = "version";
const SCHEMA_VERSION: i64 = 1;
const ABSENT: &str = "attribute_not_exists(pk)";

#[derive(Debug, thiserror::Error)]
pub enum DynamoError {
    #[error("DynamoDB operation timed out: {0}")]
    Timeout(String),
    #[error("DynamoDB unavailable: {0}")]
    Unavailable(String),
    #[error("DynamoDB is busy: {0}")]
    Busy(String),
    #[error("DynamoDB request failed: {0}")]
    Request(String),
    #[error("invalid DynamoDB persistence data: {0}")]
    Data(String),
    #[error("DynamoDB transaction canceled: {0:?}")]
    Canceled(Vec<CancellationReason>),
}

impl From<BuildError> for DynamoError {
    fn from(error: BuildError) -> Self {
        Self::Request(error.to_string())
    }
}

impl DynamoError {
    fn canceled_at(&self, index: usize) -> bool {
        matches!(self, Self::Canceled(reasons)
            if reasons.get(index).and_then(CancellationReason::code) == Some("ConditionalCheckFailed"))
    }
}

fn sdk_error<E>(error: SdkError<E>) -> DynamoError
where
    E: ProvideErrorMetadata + std::error::Error + 'static,
{
    let code = error
        .as_service_error()
        .and_then(ProvideErrorMetadata::code);
    let message = DisplayErrorContext(&error).to_string();
    match code {
        Some(
            "ThrottlingException"
            | "ProvisionedThroughputExceededException"
            | "RequestLimitExceeded"
            | "TransactionConflictException"
            | "TransactionInProgressException",
        ) => DynamoError::Busy(message),
        Some("InternalServerError" | "ServiceUnavailable") => DynamoError::Unavailable(message),
        _ => match error {
            SdkError::TimeoutError(_) => DynamoError::Timeout(message),
            SdkError::DispatchFailure(ref failure) if failure.is_timeout() => {
                DynamoError::Timeout(message)
            }
            SdkError::DispatchFailure(ref failure) if failure.is_io() => {
                DynamoError::Unavailable(message)
            }
            _ => DynamoError::Request(message),
        },
    }
}

#[derive(Debug)]
struct BlockingDriver {
    runtime: Option<tokio::runtime::Runtime>,
}

impl BlockingDriver {
    fn new() -> std::io::Result<Self> {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()?;
        Ok(Self {
            runtime: Some(runtime),
        })
    }

    fn run<T: Send>(&self, future: impl Future<Output = T> + Send) -> T {
        crate::matching_postgres::outside_runtime(move || {
            self.runtime
                .as_ref()
                .expect("active DynamoDB runtime")
                .block_on(future)
        })
    }
}

impl Drop for BlockingDriver {
    fn drop(&mut self) {
        if let Some(runtime) = self.runtime.take() {
            runtime.shutdown_background();
        }
    }
}

/// One dedicated Cadence table, addressed by the string keys `pk` and `sk`.
#[derive(Clone, Debug)]
pub struct DynamoTable {
    client: Client,
    name: String,
    recovery: Option<Arc<staging::Recovery>>,
}

impl DynamoTable {
    /// Use an explicit SDK client for DynamoDB Local, assumed roles, or custom
    /// SDK settings. Call bootstrap (provisioning) or verify (runtime) before use.
    pub fn new(client: Client, name: impl Into<String>) -> Self {
        Self {
            client,
            name: name.into(),
            recovery: None,
        }
    }

    /// Open a configured runtime table through the synchronous service factory.
    pub fn connect(name: &str, bootstrap: bool) -> anyhow::Result<Self> {
        anyhow::ensure!(!name.trim().is_empty(), "DynamoDB table name is required");
        let driver = BlockingDriver::new()?;
        let mut table = driver.run(async {
            let table = Self::from_aws_environment(name).await;
            if bootstrap {
                table.bootstrap().await?;
            } else {
                table.verify().await?;
            }
            Ok::<_, DynamoError>(table)
        })?;
        table.recovery = Some(Arc::new(staging::Recovery::start(
            &table,
            true,
            true,
            Some(driver),
        )));
        Ok(table)
    }

    /// Start recovery for History staging on the current async service runtime.
    /// The job stops when the last clone of this table is dropped.
    pub fn recover_history_staging(&mut self) {
        self.start_staging_recovery(true, false);
    }

    fn start_staging_recovery(&mut self, history: bool, matching: bool) {
        if self.recovery.is_none() {
            self.recovery = Some(Arc::new(staging::Recovery::start(
                self, history, matching, None,
            )));
        }
    }

    /// Use the AWS SDK region and credential provider chains.
    pub async fn from_aws_environment(name: impl Into<String>) -> Self {
        let config = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .timeout_config(
                aws_sdk_dynamodb::config::timeout::TimeoutConfig::builder()
                    .operation_timeout(Duration::from_secs(10))
                    .operation_attempt_timeout(Duration::from_secs(3))
                    .build(),
            )
            .load()
            .await;
        Self::new(Client::new(&config), name)
    }

    /// Create the on-demand table if needed and initialize its version and
    /// domain notification counter atomically. Safe for concurrent provisioners.
    pub async fn bootstrap(&self) -> Result<()> {
        match self
            .client
            .describe_table()
            .table_name(&self.name)
            .send()
            .await
        {
            Ok(_) => {}
            Err(error)
                if error
                    .as_service_error()
                    .is_some_and(|e| e.is_resource_not_found_exception()) =>
            {
                let mut create = self
                    .client
                    .create_table()
                    .table_name(&self.name)
                    .billing_mode(BillingMode::PayPerRequest);
                for (name, kind) in [("pk", KeyType::Hash), ("sk", KeyType::Range)] {
                    create = create
                        .key_schema(
                            KeySchemaElement::builder()
                                .attribute_name(name)
                                .key_type(kind)
                                .build()?,
                        )
                        .attribute_definitions(
                            AttributeDefinition::builder()
                                .attribute_name(name)
                                .attribute_type(ScalarAttributeType::S)
                                .build()?,
                        );
                }
                if let Err(error) = create.send().await {
                    if !error
                        .as_service_error()
                        .is_some_and(|e| e.is_resource_in_use_exception())
                    {
                        return Err(sdk_error(error));
                    }
                }
            }
            Err(error) => return Err(sdk_error(error)),
        }
        self.client
            .wait_until_table_exists()
            .table_name(&self.name)
            .wait(Duration::from_secs(120))
            .await
            .map_err(|error| {
                DynamoError::Request(format!("wait for table {}: {error}", self.name))
            })?;
        self.verify_keys().await?;
        if self.get(SYSTEM, SCHEMA).await?.is_none() {
            let mut schema = key(SYSTEM, SCHEMA);
            schema.insert(VERSION.into(), number(SCHEMA_VERSION));
            let mut counter = key(SYSTEM, DOMAIN_VERSION);
            counter.insert(VERSION.into(), number(0));
            let initialized = self
                .transact(vec![self.insert(schema)?, self.insert(counter)?])
                .await;
            if let Err(error) = initialized {
                if !error.canceled_at(0) {
                    return Err(error);
                }
            }
        }
        self.verify_version().await
    }

    /// Check an existing table without mutating it.
    pub async fn verify(&self) -> Result<()> {
        self.verify_keys().await?;
        self.verify_version().await
    }

    async fn verify_keys(&self) -> Result<()> {
        let description = self
            .client
            .describe_table()
            .table_name(&self.name)
            .send()
            .await
            .map_err(sdk_error)?;
        let table = description
            .table()
            .ok_or_else(|| DynamoError::Data("missing table description".into()))?;
        if table.table_status() != Some(&TableStatus::Active)
            || table.key_schema().len() != 2
            || [("pk", KeyType::Hash), ("sk", KeyType::Range)]
                .iter()
                .any(|(name, kind)| {
                    !table
                        .key_schema()
                        .iter()
                        .any(|key| key.attribute_name() == *name && key.key_type() == kind)
                        || !table.attribute_definitions().iter().any(|attribute| {
                            attribute.attribute_name() == *name
                                && *attribute.attribute_type() == ScalarAttributeType::S
                        })
                })
        {
            return Err(DynamoError::Data(format!(
                "table {} must be active with string keys pk (partition) and sk (sort)",
                self.name
            )));
        }
        Ok(())
    }

    async fn verify_version(&self) -> Result<()> {
        let schema = self.get(SYSTEM, SCHEMA).await?.ok_or_else(|| {
            DynamoError::Data(format!("table {} has not been bootstrapped", self.name))
        })?;
        let version = get_i64(&schema, VERSION)?;
        if version != SCHEMA_VERSION {
            return Err(DynamoError::Data(format!(
                "unsupported schema version {version}"
            )));
        }
        self.domain_version().await?;
        Ok(())
    }

    async fn domain_version(&self) -> Result<i64> {
        let row = self
            .get(SYSTEM, DOMAIN_VERSION)
            .await?
            .ok_or_else(|| DynamoError::Data("missing domain notification counter".into()))?;
        get_i64(&row, VERSION)
    }

    async fn get(&self, pk: &str, sk: &str) -> Result<Option<Item>> {
        let output = self
            .client
            .get_item()
            .table_name(&self.name)
            .set_key(Some(key(pk, sk)))
            .consistent_read(true)
            .send()
            .await
            .map_err(sdk_error)?;
        Ok(output.item)
    }

    fn query(&self, pk: &str) -> QueryFluentBuilder {
        self.client
            .query()
            .table_name(&self.name)
            .consistent_read(true)
            .key_condition_expression("pk = :pk")
            .expression_attribute_values(":pk", string(pk))
    }

    fn insert(&self, item: Item) -> Result<TransactWriteItem> {
        Ok(TransactWriteItem::builder()
            .put(
                Put::builder()
                    .table_name(&self.name)
                    .set_item(Some(item))
                    .condition_expression(ABSENT)
                    .build()?,
            )
            .build())
    }

    async fn transact(&self, items: Vec<TransactWriteItem>) -> Result<()> {
        let request = self
            .client
            .transact_write_items()
            .set_transact_items(Some(items))
            .client_request_token(Uuid::new_v4().to_string());
        let mut delays_ms = [20, 40, 80].into_iter();
        loop {
            match request.clone().send().await {
                Ok(_) => return Ok(()),
                Err(error) => {
                    let Some(aws_sdk_dynamodb::operation::transact_write_items::TransactWriteItemsError::TransactionCanceledException(canceled)) = error.as_service_error() else {
                        return Err(sdk_error(error));
                    };
                    let reasons = canceled.cancellation_reasons();
                    if reasons
                        .iter()
                        .any(|reason| matches!(reason.code(), Some("ConditionalCheckFailed")))
                    {
                        return Err(DynamoError::Canceled(reasons.to_vec()));
                    }
                    if !reasons.iter().any(|reason| {
                        matches!(
                            reason.code(),
                            Some(
                                "TransactionConflict"
                                    | "ThrottlingError"
                                    | "ProvisionedThroughputExceeded"
                            )
                        )
                    }) {
                        return Err(DynamoError::Request(
                            DisplayErrorContext(&error).to_string(),
                        ));
                    }
                    let Some(delay_ms) = delays_ms.next() else {
                        return Err(DynamoError::Busy(DisplayErrorContext(&error).to_string()));
                    };
                    let jitter = rand::random::<u64>() % 20;
                    tokio::time::sleep(Duration::from_millis(delay_ms + jitter)).await;
                }
            }
        }
    }
}

fn key(pk: &str, sk: &str) -> Item {
    [("pk".into(), string(pk)), ("sk".into(), string(sk))].into()
}

// Flipping the sign bit makes fixed-width hexadecimal keys sort as signed
// integers, including negative versions and transaction IDs.
const SIGN_BIT: u64 = 1 << 63;

fn ordered_i64(value: i64) -> u64 {
    value as u64 ^ SIGN_BIT
}

fn string(value: impl Into<String>) -> AttributeValue {
    AttributeValue::S(value.into())
}

fn number(value: i64) -> AttributeValue {
    AttributeValue::N(value.to_string())
}

fn binary(value: Vec<u8>) -> AttributeValue {
    AttributeValue::B(Blob::new(value))
}

fn get_str<'a>(item: &'a Item, name: &str) -> Result<&'a str> {
    match item.get(name) {
        Some(AttributeValue::S(value)) => Ok(value),
        _ => Err(DynamoError::Data(format!(
            "missing string attribute {name}"
        ))),
    }
}

fn get_i64(item: &Item, name: &str) -> Result<i64> {
    let value = match item.get(name) {
        Some(AttributeValue::N(value)) => value.parse().ok(),
        _ => None,
    };
    value.ok_or_else(|| DynamoError::Data(format!("missing or invalid integer attribute {name}")))
}

fn take_bytes(item: &mut Item, name: &str) -> Result<Vec<u8>> {
    match item.remove(name) {
        Some(AttributeValue::B(value)) => Ok(value.into_inner()),
        _ => Err(DynamoError::Data(format!(
            "missing binary attribute {name}"
        ))),
    }
}
