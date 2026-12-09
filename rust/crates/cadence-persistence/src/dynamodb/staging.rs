//! Renewable staging guards and bounded recovery for service-owned tables.

use std::time::Duration;

use aws_sdk_dynamodb::types::{TransactWriteItem, Update};
use tokio::task::JoinHandle;

use super::{key, number, string, BlockingDriver, DynamoTable, Result};

const LEASE_SECONDS: i64 = 300;
// Old writers have no lease heartbeat. Allow an extended grace period during rollout.
const LEGACY_GRACE_SECONDS: i64 = 3600;
const ACTIVE_DELAY: Duration = Duration::from_secs(1);
const IDLE_DELAY: Duration = Duration::from_secs(30);
pub(super) const PAGE_SIZE: i32 = 32;
pub(super) const ABANDONED: &str = "abandoned";

pub(super) const RECOVERABLE: &str = "(#phase = :abandoned OR (#phase = :pending AND (lease_until < :now OR (attribute_not_exists(lease_until) AND #opened < :legacy))))";

pub(super) fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

pub(super) fn lease() -> super::AttributeValue {
    number(now() + LEASE_SECONDS)
}

#[derive(Clone, Copy)]
pub(super) struct Cutoffs {
    pub lease: i64,
    pub legacy: i64,
}

impl Cutoffs {
    pub(super) fn current() -> Self {
        let now = now();
        Self {
            lease: now,
            legacy: now - LEGACY_GRACE_SECONDS,
        }
    }

    pub(super) fn explicit(cutoff: i64) -> Self {
        Self {
            lease: cutoff.min(now()),
            legacy: cutoff,
        }
    }
}

#[derive(Clone, Copy)]
pub(super) struct Guard {
    pub pending: &'static str,
    pub opened: &'static str,
}

impl Guard {
    pub(super) fn renew(
        self,
        table: &DynamoTable,
        pk: &str,
        sk: &str,
    ) -> Result<TransactWriteItem> {
        let update = Update::builder()
            .table_name(&table.name)
            .set_key(Some(key(pk, sk)))
            .condition_expression("#phase = :pending")
            .update_expression("SET lease_until = :lease")
            .expression_attribute_names("#phase", "phase")
            .expression_attribute_values(":pending", string(self.pending))
            .expression_attribute_values(":lease", lease())
            .build()?;
        Ok(TransactWriteItem::builder().update(update).build())
    }

    pub(super) async fn claim(
        self,
        table: &DynamoTable,
        pk: &str,
        sk: &str,
        cutoffs: Cutoffs,
    ) -> Result<bool> {
        let update = Update::builder()
            .table_name(&table.name)
            .set_key(Some(key(pk, sk)))
            .condition_expression(RECOVERABLE)
            .update_expression("SET #phase = :abandoned")
            .expression_attribute_names("#phase", "phase")
            .expression_attribute_names("#opened", self.opened)
            .expression_attribute_values(":pending", string(self.pending))
            .expression_attribute_values(":abandoned", string(ABANDONED))
            .expression_attribute_values(":now", number(cutoffs.lease))
            .expression_attribute_values(":legacy", number(cutoffs.legacy))
            .build()?;
        match table
            .transact(vec![TransactWriteItem::builder().update(update).build()])
            .await
        {
            Ok(()) => Ok(true),
            Err(error) if error.canceled_at(0) => Ok(false),
            Err(error) => Err(error),
        }
    }
}

#[derive(Debug)]
pub(super) struct Recovery {
    task: JoinHandle<()>,
    _driver: Option<BlockingDriver>,
}

impl Recovery {
    pub(super) fn start(
        table: &DynamoTable,
        history: bool,
        matching: bool,
        driver: Option<BlockingDriver>,
    ) -> Self {
        // The task holds its table client without holding its own lifetime guard.
        let table = DynamoTable::new(table.client.clone(), table.name.clone());
        let runtime = driver
            .as_ref()
            .map(|driver| {
                driver
                    .runtime
                    .as_ref()
                    .expect("active DynamoDB runtime")
                    .handle()
                    .clone()
            })
            .unwrap_or_else(tokio::runtime::Handle::current);
        let task = runtime.spawn(async move {
            let mut history_start = None;
            let mut matching_start = None;
            loop {
                let cutoffs = Cutoffs::current();
                if history {
                    match super::publish::reap_page(&table, history_start.clone(), cutoffs).await {
                        Ok(next) => history_start = next,
                        Err(error) => eprintln!(
                            "DynamoDB History staging recovery on {}: {error}",
                            table.name
                        ),
                    }
                }
                if matching {
                    match super::matching::reap_page(&table, matching_start.clone(), cutoffs).await
                    {
                        Ok(next) => matching_start = next,
                        Err(error) => eprintln!(
                            "DynamoDB Matching staging recovery on {}: {error}",
                            table.name
                        ),
                    }
                }
                let delay = if history_start.is_some() || matching_start.is_some() {
                    ACTIVE_DELAY
                } else {
                    IDLE_DELAY
                };
                tokio::time::sleep(delay).await;
            }
        });
        Self {
            task,
            _driver: driver,
        }
    }
}

impl Drop for Recovery {
    fn drop(&mut self) {
        self.task.abort();
    }
}

#[cfg(test)]
mod tests;
