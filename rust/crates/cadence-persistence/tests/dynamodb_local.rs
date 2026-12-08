use aws_sdk_dynamodb::config::{BehaviorVersion, Credentials, Region};
use aws_sdk_dynamodb::Client;
use cadence_api::types::{DomainConfiguration, DomainInfo, DomainReplicationConfiguration};
use cadence_persistence::dynamodb::{DynamoDomainStore, DynamoShardStore, DynamoTable};
use cadence_persistence::history_sql::{HistoryPersistenceError, ShardRow, ShardStore};
use cadence_persistence::matching_domain_metadata::{
    DomainMetadataPersistence, DomainReadError, MatchingDomainMetadata,
};

const ALPHA: &str = "00000000-0000-4000-8000-000000000001";
const BETA: &str = "00000000-0000-4000-8000-000000000002";

fn domain(id: &str, name: &str) -> MatchingDomainMetadata {
    MatchingDomainMetadata {
        info: DomainInfo {
            uuid: id.into(),
            name: name.into(),
            ..Default::default()
        },
        configuration: DomainConfiguration::default(),
        replication: DomainReplicationConfiguration::default(),
        is_global_domain: false,
        archival_bucket: String::new(),
        status_raw: 0,
        archival_status_raw: 0,
        history_archival_status_raw: 0,
        visibility_archival_status_raw: 0,
        config_version: 0,
        notification_version: 0,
        failover_notification_version: 0,
        failover_version: 0,
        previous_failover_version: -1,
        failover_end_time_nanos: None,
        last_updated_time_nanos: 123,
        bad_binaries: None,
        isolation_groups: None,
        async_workflow_config: None,
        active_clusters_config: None,
        decoded_bad_binaries: None,
        decoded_isolation_groups: None,
        decoded_async_workflow_config: None,
        config_decode_error: None,
    }
}

fn shard(range_id: i64) -> ShardRow {
    ShardRow {
        shard_id: 17,
        range_id,
        data: vec![0, range_id as u8, 255],
        data_encoding: "thriftrw".into(),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "run via rust-ci dynamodb_local after provisioning DynamoDB Local"]
async fn dynamodb_local_restart() {
    let config = aws_sdk_dynamodb::Config::builder()
        .behavior_version(BehaviorVersion::latest())
        .region(Region::new("us-east-1"))
        .credentials_provider(Credentials::new(
            "localaccess",
            "localsecret",
            None,
            None,
            "local",
        ))
        .endpoint_url(std::env::var("CADENCE_DYNAMODB_TEST_ENDPOINT").unwrap())
        .build();
    let table = DynamoTable::new(Client::from_conf(config), "cadence-rust-restart");
    let shards = DynamoShardStore::new(table.clone());
    let domains = DynamoDomainStore::new(table.clone(), "active").unwrap();
    match std::env::var("CADENCE_DYNAMODB_TEST_PHASE").as_deref() {
        Ok("write") => {
            assert!(table.verify().await.is_err());
            table.bootstrap().await.unwrap();
            table.bootstrap().await.unwrap();
            assert_eq!(domains.metadata_version().unwrap(), 0);
            domains.create_domain(&domain(ALPHA, "alpha"), 0).unwrap();
            assert!(domains.create_domain(&domain(BETA, "alpha"), 1).is_err());
            assert!(domains
                .create_domain(&domain(ALPHA, "duplicate-id"), 1)
                .is_err());
            assert!(domains
                .create_domain(&domain(BETA, "stale-version"), 0)
                .is_err());
            assert_eq!(domains.metadata_version().unwrap(), 1);
            for name in ["duplicate-id", "stale-version"] {
                assert!(matches!(
                    domains.get_domain_typed(Some(name), None),
                    Err(DomainReadError::NotFound(_))
                ));
            }
            assert!(matches!(
                domains.get_domain_typed(None, Some(BETA)),
                Err(DomainReadError::NotFound(_))
            ));
            domains.create_domain(&domain(BETA, "beta"), 1).unwrap();
            assert!(domains.update_domain(&domain(ALPHA, "beta"), 2).is_err());
            assert_eq!(domains.metadata_version().unwrap(), 2);
            let mut alpha = domain(ALPHA, "alpha-renamed");
            alpha.info.description = "durable".into();
            alpha.notification_version = 2;
            domains.update_domain(&alpha, 2).unwrap();
            assert_eq!(domains.metadata_version().unwrap(), 3);
            assert!(matches!(
                domains.get_domain_typed(Some("alpha"), None),
                Err(DomainReadError::NotFound(_))
            ));

            assert!(matches!(
                shards.get_shard(17).await,
                Err(HistoryPersistenceError::EntityNotExists(_))
            ));
            shards.create_shard(shard(1)).await.unwrap();
            assert!(matches!(
                shards.create_shard(shard(11)).await,
                Err(HistoryPersistenceError::AlreadyExists(_))
            ));
            let (first, second) = tokio::join!(
                shards.update_shard(shard(2), 1),
                shards.update_shard(shard(2), 1)
            );
            assert_ne!(first.is_ok(), second.is_ok());
            assert_eq!(
                first.and(second),
                Err(HistoryPersistenceError::ShardOwnershipLost {
                    shard_id: 17,
                    previous_range_id: 1,
                    current_range_id: 2,
                })
            );
        }
        Ok("read") => {
            table.verify().await.unwrap();
            assert_eq!(domains.metadata_version().unwrap(), 3);
            let alpha = domains.get_domain(Some("alpha-renamed"), None).unwrap();
            assert_eq!(alpha.info.uuid, ALPHA);
            assert_eq!(alpha.info.description, "durable");
            assert_eq!(alpha.notification_version, 2);
            assert_eq!(domains.get_domain(None, Some(ALPHA)).unwrap(), alpha);
            let first = domains.list_domains(1, None).unwrap();
            assert_eq!(first.domains, vec![alpha]);
            let second = domains
                .list_domains(1, first.next_page_token.as_deref())
                .unwrap();
            assert_eq!(second.domains[0].info.uuid, BETA);
            assert!(domains
                .list_domains(1, second.next_page_token.as_deref())
                .unwrap()
                .domains
                .is_empty());
            assert_eq!(shards.get_shard(17).await.unwrap(), shard(2));

            domains.delete_domain(ALPHA).unwrap();
            domains.delete_domain(ALPHA).unwrap();
            assert!(matches!(
                domains.get_domain_typed(Some("alpha-renamed"), None),
                Err(DomainReadError::NotFound(_))
            ));
            assert_eq!(domains.metadata_version().unwrap(), 3);
            domains
                .create_domain(&domain(ALPHA, "alpha-renamed"), 3)
                .unwrap();
            shards.update_shard(shard(3), 2).await.unwrap();
        }
        _ => panic!("set CADENCE_DYNAMODB_TEST_PHASE to write or read"),
    }
}
