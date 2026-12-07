//! Go's outbound domain replication queue housekeeping for MySQL and PostgreSQL.
use std::{sync::Arc, time::Duration};

use cadence_persistence::matching_domain_metadata::DomainMetadataPersistence;
use tokio::{sync::watch, task::JoinHandle, time};

const INTERVAL: Duration = Duration::from_secs(5 * 60);

pub(crate) fn start(
    store: Arc<dyn DomainMetadataPersistence>,
    mut stop: watch::Receiver<bool>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticks = time::interval_at(time::Instant::now() + INTERVAL, INTERVAL);
        ticks.set_missed_tick_behavior(time::MissedTickBehavior::Skip);
        loop {
            tokio::select! {
                biased;
                _ = stop.wait_for(|stopped| *stopped) => break,
                _ = ticks.tick() => {}
            }
            let store = store.clone();
            match tokio::task::spawn_blocking(move || purge_once(store.as_ref())).await {
                Ok(Ok(())) => {}
                Ok(Err(err)) => eprintln!("worker domain replication queue purge failed: {err}"),
                Err(err) => eprintln!("worker domain replication queue purge task failed: {err}"),
            }
        }
    })
}

fn purge_once(store: &dyn DomainMetadataPersistence) -> Result<(), String> {
    let acks = store.get_domain_replication_ack_levels()?;
    if let Some(minimum) = purge_boundary(acks.into_values()) {
        store.delete_domain_replication_messages_before(minimum)?;
    }
    Ok(())
}

fn purge_boundary(acks: impl IntoIterator<Item = i64>) -> Option<i64> {
    acks.into_iter().min().filter(|&ack| ack != i64::MAX)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn purge_uses_slowest_consumer_and_skips_unset_boundaries() {
        assert_eq!(purge_boundary([]), None);
        assert_eq!(purge_boundary([i64::MAX, i64::MAX]), None);
        assert_eq!(purge_boundary([7, 2, i64::MAX]), Some(2));
        assert_eq!(purge_boundary([7, -1]), Some(-1));
    }
}
