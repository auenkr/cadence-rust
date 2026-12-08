//! Go's outbound domain replication queue housekeeping for SQL backends.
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

    #[test]
    #[ignore = "requires isolated MySQL and PostgreSQL databases seeded by rust-ci"]
    fn purge_seeded_sql_queues() {
        for (backend, addr, user) in [
            ("mysql", "127.0.0.1:3306", "root"),
            ("postgres", "127.0.0.1:5432", "postgres"),
        ] {
            let config = serde_yaml::from_str(&format!(
                "persistence:
  defaultStore: queue
  visibilityStore: queue
  datastores:
    queue:
      sql:
        pluginName: {backend}
        databaseName: worker_queue
        connectAddr: {addr}
        connectProtocol: tcp
        user: {user}
        password: cadence
        nShards: 1
"
            ))
            .unwrap();
            let stores = crate::persistence::open(&config).unwrap();
            let store = stores.domain_metadata.as_ref();
            assert!(store
                .get_domain_replication_ack_levels()
                .unwrap()
                .is_empty());
            for message_id in 0..4 {
                assert_eq!(
                    store.enqueue_domain_replication_message(vec![42]).unwrap(),
                    message_id
                );
            }
            store
                .enqueue_domain_replication_dlq_message(vec![43])
                .unwrap();
            purge_once(store).unwrap();
            assert_eq!(
                store
                    .read_domain_replication_messages(-1, 10)
                    .unwrap()
                    .len(),
                4
            );

            store
                .update_domain_replication_ack_level("fast".into(), 7)
                .unwrap();
            store
                .update_domain_replication_ack_level("slow".into(), 2)
                .unwrap();
            purge_once(store).unwrap();
            let retained = store.read_domain_replication_messages(-1, 10).unwrap();
            assert!(retained.into_iter().map(|row| row.id).eq([2, 3]));
            assert_eq!(store.domain_replication_dlq_size().unwrap(), 1);
            assert_eq!(
                store.get_domain_replication_ack_levels().unwrap()["slow"],
                2
            );
            assert_eq!(
                store.enqueue_domain_replication_message(vec![44]).unwrap(),
                8
            );
        }
    }
}
