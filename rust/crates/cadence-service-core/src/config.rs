//! Server configuration, mirroring the subset of `go/common/config/config.go`
//! needed to boot: persistence store, per-service RPC addresses, log level,
//! and cluster metadata.
//!
//! Field names match the YAML keys used by `go/config/*.yaml` so existing
//! config files load without modification. Like the Go loader, `${VAR:default}`
//! and `$VAR` expressions are expanded from the environment before parsing.

use std::collections::{HashMap, HashSet};
use std::path::Path;

use serde::{Deserialize, Deserializer, Serialize};

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct Config {
    /// Go top-level metric migration policies (common/config.Config).
    #[serde(default, rename = "histograms")]
    pub histograms: crate::matching_metrics_migration::HistogramMigration,
    #[serde(default, rename = "gauge-migration")]
    pub gauge_migration: crate::matching_metrics_migration::GaugeMigration,
    #[serde(default, rename = "counter-migration")]
    pub counter_migration: crate::matching_metrics_migration::CounterMigration,
    /// Go's dynamicconfig.client provider stanza (filebased is supported for
    /// Matching; other providers are rejected explicitly by the runtime).
    #[serde(default, rename = "dynamicconfig")]
    pub dynamic_config: DynamicConfigConfig,
    /// Legacy spelling retained by Go config files.
    #[serde(default, rename = "dynamicConfigClient")]
    pub legacy_dynamic_config_client: Option<DynamicConfigClientConfig>,
    /// Mirrors Go dynamic config `worker.enableScheduler` (default false):
    /// schedule APIs are rejected until the operator enables them.
    #[serde(default, rename = "enableScheduler")]
    pub enable_scheduler: bool,
    /// Mirrors Go dynamic config `system.enableDistributedSemaphore`
    /// (default false).
    #[serde(default, rename = "enableDistributedSemaphore")]
    pub enable_distributed_semaphore: bool,
    #[serde(default)]
    pub persistence: PersistenceConfig,
    #[serde(default)]
    pub log: LogConfig,
    #[serde(default)]
    pub services: HashMap<String, ServiceConfig>,
    #[serde(default, rename = "clusterGroupMetadata")]
    pub cluster_metadata: Option<ClusterMetadata>,
    #[serde(default, rename = "clusterMetadata")]
    pub legacy_cluster_metadata: Option<ClusterMetadata>,
    /// Deprecated Go `dcRedirectionPolicy`; copied into
    /// `clusterGroupMetadata.clusterRedirectionPolicy` when that is unset.
    #[serde(default, rename = "dcRedirectionPolicy")]
    pub dc_redirection_policy: Option<cadence_common::cluster::ClusterRedirectionPolicy>,
    /// Ringpop peer discovery options used by Matching. These are parsed here
    /// for Go-compatible configuration; runtime wiring is intentionally separate.
    #[serde(default)]
    pub ringpop: RingpopConfig,
    /// Outbound shard-manager target. This field is intentionally parsed even
    /// before the Matching runtime wires the client, so Go config cannot be
    /// silently ignored by the Rust server.
    #[serde(default, rename = "shardDistributorClient")]
    pub shard_distributor_client: ShardDistributorClientConfig,
    /// Matching's shard-manager namespace/executor settings.
    #[serde(default, rename = "shard-distributor-matching")]
    pub shard_distributor_matching: ShardDistributorMatchingConfig,
    #[serde(default, rename = "shard-distributor-history")]
    pub shard_distributor_history: ShardDistributorConfig,
    #[serde(default, rename = "numMatchingShards")]
    pub num_matching_shards: u32,
    /// Go common/config.Config.AsyncWorkflowQueues. Provider-specific `config`
    /// remains an untyped YAML value, matching Go's yaml.Node contract.
    /// Go `archiverfx.Archival` section; kept as raw YAML and interpreted by
    /// the Frontend archival readers.
    #[serde(default)]
    pub archival: Option<serde_yaml::Value>,
    /// Go `domainDefaults` (archival default status/URI for new domains).
    #[serde(default, rename = "domainDefaults")]
    pub domain_defaults: Option<serde_yaml::Value>,
    #[serde(default, rename = "asyncWorkflowQueues")]
    pub async_workflow_queues: HashMap<String, AsyncWorkflowQueueProviderConfig>,
    /// Go `authorization` section (common/config/authorization.go).
    #[serde(default)]
    pub authorization: AuthorizationConfig,
    /// Go `publicClient`: how internal components dial the Frontend.
    #[serde(default, rename = "publicClient")]
    pub public_client: PublicClientConfig,
    /// Go `headerForwardingRules`: inbound headers copied to outbound calls.
    #[serde(default, rename = "headerForwardingRules")]
    pub header_forwarding_rules: Vec<crate::header_forwarding::HeaderRule>,
    /// Go `common/config.Config.Kafka` (`kafkaConfig.go`): clusters, topics and applications.
    #[serde(default)]
    pub kafka: KafkaConfig,
    /// Go `blobstore` section (`filestore.outputDirectory`), used by the
    /// worker shard scanners; kept as raw YAML.
    #[serde(default)]
    pub blobstore: Option<serde_yaml::Value>,
}

/// Go `config.KafkaConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaConfig {
    #[serde(default)]
    pub tls: KafkaTls,
    #[serde(default)]
    pub sasl: KafkaSasl,
    #[serde(default)]
    pub clusters: HashMap<String, KafkaClusterConfig>,
    #[serde(default)]
    pub topics: HashMap<String, KafkaTopicConfig>,
    #[serde(default)]
    pub applications: HashMap<String, KafkaTopicList>,
    #[serde(default)]
    pub version: String,
}

/// Go `config.TLS` (yaml keys as in `common/config/tls.go`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaTls {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, rename = "certFile")]
    pub cert_file: String,
    #[serde(default, rename = "keyFile")]
    pub key_file: String,
    #[serde(default, rename = "caFile")]
    pub ca_file: String,
    #[serde(default, rename = "caFiles")]
    pub ca_files: Vec<String>,
    #[serde(default, rename = "enableHostVerification")]
    pub enable_host_verification: bool,
    #[serde(default, rename = "requireClientAuth")]
    pub require_client_auth: bool,
    #[serde(default, rename = "serverName")]
    pub server_name: String,
}

/// Go `config.SASL` (`common/config/sasl.go`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaSasl {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    /// plain, sha512 or sha256
    #[serde(default)]
    pub algorithm: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaClusterConfig {
    #[serde(default)]
    pub brokers: Vec<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaTopicConfig {
    #[serde(default)]
    pub cluster: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KafkaTopicList {
    #[serde(default)]
    pub topic: String,
    #[serde(default, rename = "dlq-topic")]
    pub dlq_topic: String,
}

impl KafkaConfig {
    /// Go `KafkaConfig.GetTopicsForApplication`/`GetKafkaClusterForTopic`/
    /// `GetBrokersForKafkaCluster` plus the `NewKafkaClient` ":9092" default port.
    pub fn producer_target(&self, app: &str) -> Result<(String, Vec<String>), String> {
        let topics = self
            .applications
            .get(app)
            .ok_or_else(|| format!("Missing Topics Config for application {app}"))?;
        let topic = &topics.topic;
        let topic_cfg = self
            .topics
            .get(topic)
            .ok_or_else(|| format!("Missing Topic Config for Topic {topic}"))?;
        let cluster = self.clusters.get(&topic_cfg.cluster).ok_or_else(|| {
            format!(
                "Missing Kafka Cluster Config for Cluster {}",
                topic_cfg.cluster
            )
        })?;
        if cluster.brokers.is_empty() {
            return Err(format!(
                "Missing Kafka Brokers Config for Cluster {}",
                topic_cfg.cluster
            ));
        }
        let brokers = cluster
            .brokers
            .iter()
            .map(|b| {
                if b.contains(':') {
                    b.clone()
                } else {
                    format!("{b}:9092")
                }
            })
            .collect();
        Ok((topic.clone(), brokers))
    }
}

/// Go `config.PublicClient`. Empty `hostPort` is filled from the current
/// cluster's RPC address by `public_client_resolved`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PublicClientConfig {
    #[serde(default, rename = "hostPort")]
    pub host_port: String,
    #[serde(default)]
    pub transport: String,
    /// Go time.Duration (nanoseconds, or a duration string); 0 means 10s.
    #[serde(default, rename = "RefreshInterval")]
    pub refresh_interval: Option<serde_yaml::Value>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AuthorizationConfig {
    #[serde(default, rename = "oauthAuthorizer")]
    pub oauth_authorizer: OAuthAuthorizerConfig,
    #[serde(default, rename = "noopAuthorizer")]
    pub noop_authorizer: NoopAuthorizerConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct NoopAuthorizerConfig {
    #[serde(default)]
    pub enable: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthAuthorizerConfig {
    #[serde(default)]
    pub enable: bool,
    #[serde(default, rename = "maxJwtTTL")]
    pub max_jwt_ttl: i64,
    #[serde(default, rename = "jwtCredentials")]
    pub jwt_credentials: Option<JwtCredentialsConfig>,
    #[serde(default)]
    pub provider: Option<OAuthProviderConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JwtCredentialsConfig {
    #[serde(default)]
    pub algorithm: String,
    #[serde(default, rename = "publicKey")]
    pub public_key: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct OAuthProviderConfig {
    #[serde(default, rename = "jwksURL")]
    pub jwks_url: String,
    #[serde(default, rename = "groupsAttributePath")]
    pub groups_attribute_path: String,
    #[serde(default, rename = "adminAttributePath")]
    pub admin_attribute_path: String,
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct AsyncWorkflowQueueProviderConfig {
    #[serde(default, rename = "type")]
    pub queue_type: String,
    #[serde(default)]
    pub config: Option<serde_yaml::Value>,
}

/// The built-in History provider has no configuration fields in Go.
pub const HISTORY_ASYNC_QUEUE_TYPE: &str = "history";

pub fn validate_history_async_queue_yaml(config: Option<&serde_yaml::Value>) -> Result<(), String> {
    match config {
        Some(serde_yaml::Value::Null | serde_yaml::Value::Mapping(_)) => Ok(()),
        _ => Err("bad config: expected an object".into()),
    }
}

pub fn validate_history_async_queue_blob(
    config: Option<&cadence_api::types::DataBlob>,
) -> Result<(), String> {
    use cadence_api::enums::EncodingType;

    let encoding = config
        .and_then(|blob| blob.encoding_type)
        .unwrap_or(EncodingType::ThriftRW);
    if encoding != EncodingType::JSON {
        return Err(format!(
            "bad config: unsupported encoding type {}",
            encoding.as_str()
        ));
    }
    let data = config.map(|blob| blob.data.as_slice()).unwrap_or_default();
    match serde_json::from_slice::<serde_json::Value>(data) {
        Ok(serde_json::Value::Null | serde_json::Value::Object(_)) => Ok(()),
        Ok(_) => Err("bad config: expected an object".into()),
        Err(error) => Err(format!("bad config: {error}")),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MetricsConfig {
    #[serde(default)]
    pub m3: Option<crate::matching_metrics_m3::M3MetricsConfig>,
    #[serde(default)]
    pub statsd: Option<crate::matching_metrics_statsd::StatsdMetricsConfig>,
    #[serde(default)]
    pub prometheus: Option<crate::matching_metrics_prometheus::PrometheusMetricsConfig>,
    #[serde(default)]
    pub tags: std::collections::BTreeMap<String, String>,
    #[serde(default)]
    pub prefix: String,
    #[serde(
        default,
        deserialize_with = "de_go_duration",
        rename = "reportingInterval"
    )]
    pub reporting_interval_nanos: i64,
}

impl MetricsConfig {
    pub fn validate(&self) -> anyhow::Result<()> {
        let mut active_reporter = self.m3.is_some();
        if let Some(statsd) = &self.statsd {
            if active_reporter {
                anyhow::bail!("metrics: cannot configure more than one reporter type (m3, statsd, prometheus)");
            }
            active_reporter = !statsd.host_port.trim().is_empty();
        }
        if self.prometheus.is_some() && active_reporter {
            anyhow::bail!(
                "metrics: cannot configure more than one reporter type (m3, statsd, prometheus)"
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDistributorClientConfig {
    #[serde(default, rename = "hostPort")]
    pub host_port: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDistributorConfig {
    #[serde(default)]
    pub namespaces: Vec<ShardDistributorNamespaceConfig>,
    #[serde(default, deserialize_with = "de_go_duration", rename = "peer_ttl")]
    pub peer_ttl_nanos: i64,
}

pub type ShardDistributorMatchingConfig = ShardDistributorConfig;

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardDistributorNamespaceConfig {
    #[serde(default)]
    pub namespace: String,
    #[serde(
        default,
        deserialize_with = "de_go_duration",
        rename = "heartbeat_interval"
    )]
    pub heartbeat_interval_nanos: i64,
    #[serde(default, deserialize_with = "de_go_duration", rename = "ttl_shard")]
    pub ttl_shard_nanos: i64,
    #[serde(default, deserialize_with = "de_go_duration", rename = "ttl_report")]
    pub ttl_report_nanos: i64,
}

impl ShardDistributorConfig {
    pub const DEFAULT_PEER_TTL_NANOS: i64 = 120_000_000_000;
    pub const DEFAULT_REPORT_TTL_NANOS: i64 = 60_000_000_000;

    /// Go shard-manager uses a two-minute peer TTL when the configured value
    /// is non-positive.
    #[must_use]
    pub fn effective_peer_ttl_nanos(&self) -> i64 {
        if self.peer_ttl_nanos <= 0 {
            Self::DEFAULT_PEER_TTL_NANOS
        } else {
            self.peer_ttl_nanos
        }
    }

    /// Cadence Matching's processor report TTL defaults to one minute; the
    /// value is consumed by the processor factory rather than sent on wire.
    #[must_use]
    pub fn report_ttl_nanos(&self) -> i64 {
        self.namespaces
            .first()
            .map(|namespace| namespace.ttl_report_nanos)
            .filter(|ttl| *ttl != 0)
            .unwrap_or(Self::DEFAULT_REPORT_TTL_NANOS)
    }

    /// Whether the configured Matching namespace has a shard-distributor client.
    #[must_use]
    pub fn active(&self, client: &ShardDistributorClientConfig) -> bool {
        !self.namespaces.is_empty() && !client.host_port.trim().is_empty()
    }

    pub fn validate_for_matching(
        &self,
        client: &ShardDistributorClientConfig,
    ) -> anyhow::Result<()> {
        if self.namespaces.len() > 1 {
            anyhow::bail!(
                "Matching supports at most one shard-distributor namespace (got {})",
                self.namespaces.len()
            );
        }
        for namespace in &self.namespaces {
            if namespace.namespace.is_empty() {
                anyhow::bail!("shard-distributor namespace cannot be empty");
            }
            if namespace.heartbeat_interval_nanos <= 0 {
                anyhow::bail!(
                    "shard-distributor namespace {} heartbeat_interval must be greater than 0",
                    namespace.namespace
                );
            }
        }
        anyhow::ensure!(
            self.namespaces.is_empty() || self.active(client),
            "shard-distributor-matching namespaces require shardDistributorClient.hostPort"
        );
        Ok(())
    }

    fn validate_for_history(&self) -> anyhow::Result<()> {
        let mut namespaces = HashSet::new();
        for (index, config) in self.namespaces.iter().enumerate() {
            let name = &config.namespace;
            anyhow::ensure!(
                !name.is_empty(),
                "shard-distributor-history: namespace {index}: namespace name cannot be empty"
            );
            anyhow::ensure!(
                config.heartbeat_interval_nanos > 0,
                "shard-distributor-history: namespace {index} ({name}): heartbeat_interval must be greater than 0"
            );
            anyhow::ensure!(
                namespaces.insert(name),
                "shard-distributor-history: duplicate namespace: {name}"
            );
        }
        anyhow::ensure!(
            self.namespaces.len() <= 1,
            "shard-distributor-history: exactly one namespace must be configured, got {}",
            self.namespaces.len()
        );
        if let Some(config) = self.namespaces.first() {
            anyhow::ensure!(
                config.ttl_shard_nanos == 0,
                "shard-distributor-history: ttl_shard must be 0 because history shards are permanent, got {}",
                crate::openfeature::client::go_duration_string(config.ttl_shard_nanos)
            );
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicConfigConfig {
    #[serde(default)]
    pub client: String,
    #[serde(default, rename = "configstore")]
    pub config_store: ConfigStoreClientConfig,
    #[serde(default, rename = "filebased")]
    pub file_based: DynamicConfigClientConfig,
    #[serde(default, rename = "openfeature")]
    pub open_feature: OpenFeatureClientConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DynamicConfigClientConfig {
    #[serde(default)]
    pub filepath: String,
    #[serde(
        default,
        rename = "pollInterval",
        deserialize_with = "de_duration_string"
    )]
    pub poll_interval: String,
}

/// Go `configstore/config.ClientConfig` (`common/dynamicconfig/configstore/config`).
/// Durations are nanoseconds, as Go's `time.Duration`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConfigStoreClientConfig {
    /// Rust extension for a dedicated MongoDB cluster configuration datastore.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub datastore: String,
    #[serde(default, rename = "pollInterval", deserialize_with = "de_go_duration")]
    pub poll_interval_nanos: i64,
    #[serde(default, rename = "updateRetryAttempts")]
    pub update_retry_attempts: i32,
    #[serde(default, rename = "FetchTimeout", deserialize_with = "de_go_duration")]
    pub fetch_timeout_nanos: i64,
    #[serde(default, rename = "UpdateTimeout", deserialize_with = "de_go_duration")]
    pub update_timeout_nanos: i64,
}

/// Go `openfeatureclient/config.Config`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct OpenFeatureClientConfig {
    #[serde(default, rename = "providerName")]
    pub provider_name: String,
    #[serde(default)]
    pub provider: Option<serde_yaml::Value>,
}

/// Go `configstore.configStoreMinPollInterval`.
const CONFIG_STORE_MIN_POLL_INTERVAL_NANOS: i64 = 2_000_000_000;

impl ConfigStoreClientConfig {
    /// Go `defaultConfigValues` (`configstore/config_store_client.go:66-71`).
    pub fn go_defaults() -> Self {
        Self {
            datastore: String::new(),
            poll_interval_nanos: 10_000_000_000,
            update_retry_attempts: 1,
            fetch_timeout_nanos: 2,
            update_timeout_nanos: 2,
        }
    }

    /// Go `validateClientConfig` (`config_store_client.go:604-621`).
    pub fn validate(&self) -> Result<(), String> {
        if self.poll_interval_nanos < CONFIG_STORE_MIN_POLL_INTERVAL_NANOS {
            return Err("poll interval should be at least 2s".into());
        }
        if self.update_retry_attempts < 0 {
            return Err("UpdateRetryAttempts must be non-negative".into());
        }
        if self.fetch_timeout_nanos <= 0 {
            return Err("FetchTimeout must be positive".into());
        }
        if self.update_timeout_nanos <= 0 {
            return Err("UpdateTimeout must be positive".into());
        }
        Ok(())
    }

    pub fn open_mongodb(
        &self,
        persistence: &PersistenceConfig,
    ) -> anyhow::Result<Option<cadence_persistence::config_store::ConfigStoreBindings>> {
        let Some(nosql) = persistence.mongodb_config_store(&self.datastore)? else {
            return Ok(None);
        };
        #[cfg(feature = "mongodb")]
        {
            let db = cadence_persistence::mongodb::MongoDb::connect(
                &nosql.hosts,
                nosql.port,
                &nosql.user,
                &nosql.password,
                &nosql.keyspace,
            )?;
            Ok(Some(db.config_bindings()?))
        }
        #[cfg(not(feature = "mongodb"))]
        {
            let _ = nosql;
            Err(MongoDatastoreError::Disabled("dynamic config store".into()).into())
        }
    }
}

/// Provider chosen by Go `dynamicconfigfx.New` (`dynamicconfigfx/fx.go:69-130`).
#[derive(Debug, Clone, PartialEq)]
pub enum DynamicConfigProvider<'a> {
    FileBased(&'a DynamicConfigClientConfig),
    /// Config as Go uses it: invalid values are replaced by `go_defaults()`.
    ConfigStore(ConfigStoreClientConfig),
    OpenFeature(&'a OpenFeatureClientConfig),
    /// Go `dynamicconfig.NewNopClient()`: explicit "nop" or no configured client.
    Nop,
}

impl Config {
    /// Resolve Go's modern/legacy client selection. Empty modern clients defer
    /// to the legacy stanza; nonempty modern clients take precedence.
    pub fn selected_dynamic_config_client(&self) -> Option<(&str, &DynamicConfigClientConfig)> {
        if !self.dynamic_config.client.is_empty() {
            Some((&self.dynamic_config.client, &self.dynamic_config.file_based))
        } else {
            self.legacy_dynamic_config_client
                .as_ref()
                .map(|config| ("filebased", config))
        }
    }

    /// Resolve the case-sensitive Go client selection and validate its settings.
    pub fn dynamic_config_provider(&self) -> anyhow::Result<DynamicConfigProvider<'_>> {
        let modern = &self.dynamic_config;
        Ok(match modern.client.as_str() {
            "" => self
                .legacy_dynamic_config_client
                .as_ref()
                .filter(|config| !config.filepath.is_empty())
                .map_or(DynamicConfigProvider::Nop, DynamicConfigProvider::FileBased),
            "nop" => DynamicConfigProvider::Nop,
            "filebased" if modern.file_based.filepath.is_empty() => {
                anyhow::bail!("initialising filebased dynamic config client: filepath is not set")
            }
            "filebased" => DynamicConfigProvider::FileBased(&modern.file_based),
            "configstore" => {
                if modern.config_store.datastore.is_empty()
                    && modern.config_store.validate().is_err()
                {
                    DynamicConfigProvider::ConfigStore(ConfigStoreClientConfig::go_defaults())
                } else {
                    modern.config_store.validate().map_err(anyhow::Error::msg)?;
                    DynamicConfigProvider::ConfigStore(modern.config_store.clone())
                }
            }
            "openfeature" => DynamicConfigProvider::OpenFeature(&modern.open_feature),
            client => {
                anyhow::bail!("unknown dynamic config client {client:?} (dynamicconfig.client)")
            }
        })
    }
}

fn de_duration_string<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    use serde::de::Error;
    match serde_yaml::Value::deserialize(d)? {
        serde_yaml::Value::Null => Ok(String::new()),
        serde_yaml::Value::Number(n) => n
            .as_i64()
            .map(|nanos| format!("{nanos}ns"))
            .ok_or_else(|| Error::custom(format!("invalid duration {n:?}"))),
        serde_yaml::Value::String(s) => Ok(s),
        other => Err(Error::custom(format!("invalid duration {other:?}"))),
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RingpopConfig {
    #[serde(default)]
    pub name: String,
    #[serde(default, rename = "broadcastAddress")]
    pub broadcast_address: String,
    #[serde(default, rename = "bootstrapMode")]
    pub bootstrap_mode: BootstrapMode,
    #[serde(default, rename = "bootstrapHosts")]
    pub bootstrap_hosts: Vec<String>,
    #[serde(default, rename = "bootstrapFile")]
    pub bootstrap_file: String,
    /// Go time.Duration in signed nanoseconds; zero is replaced with 10 seconds by Validate.
    #[serde(
        default,
        rename = "maxJoinDuration",
        deserialize_with = "de_go_duration"
    )]
    pub max_join_duration_nanos: i64,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub enum BootstrapMode {
    #[default]
    None,
    File,
    Hosts,
    Custom,
    Dns,
    DnsSrv,
}

impl<'de> Deserialize<'de> for BootstrapMode {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        use serde::de::Error;
        let s = String::deserialize(d)?;
        match s.to_lowercase().as_str() {
            "hosts" => Ok(Self::Hosts),
            "file" => Ok(Self::File),
            "custom" => Ok(Self::Custom),
            "dns" => Ok(Self::Dns),
            "dns-srv" => Ok(Self::DnsSrv),
            _ => Err(Error::custom(format!(
                "invalid ringpop bootstrap mode {s:?}"
            ))),
        }
    }
}

impl RingpopConfig {
    pub fn validate(&mut self) -> anyhow::Result<()> {
        if self.name.is_empty() {
            anyhow::bail!("ringpop config missing `name` param");
        }
        if self.max_join_duration_nanos == 0 {
            self.max_join_duration_nanos = 10_000_000_000;
        }
        match self.bootstrap_mode {
            BootstrapMode::File if self.bootstrap_file.is_empty() => {
                anyhow::bail!("ringpop config missing bootstrap file param")
            }
            BootstrapMode::Hosts | BootstrapMode::Dns | BootstrapMode::DnsSrv
                if self.bootstrap_hosts.is_empty() =>
            {
                anyhow::bail!("ringpop config missing boostrap hosts param")
            }
            BootstrapMode::Custom => anyhow::bail!("ringpop bootstrapMode custom is not supported"),
            // Go fmt %q applied to the zero-valued integer enum renders the
            // corresponding NUL rune, including the literal escape.
            BootstrapMode::None => {
                anyhow::bail!("ringpop config with unknown boostrap mode '\\x00'")
            }
            _ => {}
        }
        Ok(())
    }
}

pub(crate) fn de_go_duration<'de, D: Deserializer<'de>>(d: D) -> Result<i64, D::Error> {
    use serde::de::Error;
    let value = serde_yaml::Value::deserialize(d)?;
    match value {
        serde_yaml::Value::Null => Ok(0),
        serde_yaml::Value::Number(n) => n
            .as_i64()
            .ok_or_else(|| Error::custom(format!("invalid duration {n:?}"))),
        serde_yaml::Value::String(s) => parse_go_duration(&s).map_err(Error::custom),
        other => Err(Error::custom(format!("invalid duration {other:?}"))),
    }
}

/// Go's YAML decoder leaves a field at its zero value for an empty (`key:`) or
/// `null` entry; serde rejects a unit where a string is expected. The Docker config
/// template renders many empty values (`user:`, `password:`, `broadcastAddress:`),
/// so drop null mapping entries before deserializing.
fn strip_null_values(value: serde_yaml::Value) -> serde_yaml::Value {
    use serde_yaml::Value;
    match value {
        Value::Mapping(map) => Value::Mapping(
            map.into_iter()
                .filter(|(_, v)| !v.is_null())
                .map(|(k, v)| (k, strip_null_values(v)))
                .collect(),
        ),
        Value::Sequence(items) => {
            Value::Sequence(items.into_iter().map(strip_null_values).collect())
        }
        other => other,
    }
}

pub fn parse_go_duration(input: &str) -> Result<i64, String> {
    let (negative, mut rest) = if let Some(r) = input.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = input.strip_prefix('+') {
        (false, r)
    } else {
        (false, input)
    };
    if rest.is_empty() {
        return Err(format!("invalid duration {input:?}"));
    }
    if rest == "0" {
        return Ok(0);
    }
    let mut total = 0u128;
    while !rest.is_empty() {
        let number_end = rest
            .find(|c: char| !c.is_ascii_digit() && c != '.')
            .unwrap_or(rest.len());
        if number_end == 0 {
            return Err(format!("invalid duration {input:?}"));
        }
        let number = &rest[..number_end];
        rest = &rest[number_end..];
        let (unit, scale) = [
            ("ns", 1u128),
            ("us", 1_000),
            ("µs", 1_000),
            ("μs", 1_000),
            ("ms", 1_000_000),
            ("s", 1_000_000_000),
            ("m", 60_000_000_000),
            ("h", 3_600_000_000_000),
        ]
        .into_iter()
        .find(|(u, _)| rest.starts_with(u))
        .ok_or_else(|| format!("invalid duration {input:?}"))?;
        if number.matches('.').count() > 1 {
            return Err(format!("invalid duration {input:?}"));
        }
        let (whole, fraction) = number.split_once('.').unwrap_or((number, ""));
        if whole.is_empty() && fraction.is_empty() {
            return Err(format!("invalid duration {input:?}"));
        }
        let whole: u128 = if whole.is_empty() {
            0
        } else {
            whole
                .parse()
                .map_err(|_| format!("invalid duration {input:?}"))?
        };
        let integral = whole
            .checked_mul(scale)
            .ok_or_else(|| format!("invalid duration {input:?}"))?;
        let fraction = if fraction.is_empty() {
            0
        } else {
            if !fraction.bytes().all(|b| b.is_ascii_digit()) {
                return Err(format!("invalid duration {input:?}"));
            }
            // time.ParseDuration accumulates at most a signed-64-bit fraction,
            // grows a float scale as it reads digits, then evaluates
            // float64(f) * (unit / scale) before truncating to nanoseconds.
            let mut numerator = 0u64;
            let mut fraction_scale = 1.0f64;
            let mut overflow = false;
            for digit in fraction.bytes() {
                if overflow {
                    continue;
                }
                if numerator > (i64::MAX as u64) / 10 {
                    overflow = true;
                    continue;
                }
                let next = numerator * 10 + u64::from(digit - b'0');
                if next > (1u64 << 63) {
                    overflow = true;
                    continue;
                }
                numerator = next;
                fraction_scale *= 10.0;
            }
            ((numerator as f64) * (scale as f64 / fraction_scale)) as u128
        };
        total = total
            .checked_add(integral)
            .and_then(|v| v.checked_add(fraction))
            .ok_or_else(|| format!("invalid duration {input:?}"))?;
        rest = &rest[unit.len()..];
    }
    let limit = if negative {
        1u128 << 63
    } else {
        i64::MAX as u128
    };
    if total > limit {
        return Err(format!("invalid duration {input:?}"));
    }
    if negative {
        Ok((-(total as i128)) as i64)
    } else {
        Ok(total as i64)
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PersistenceConfig {
    #[serde(default, rename = "defaultStore")]
    pub default_store: String,
    /// Optional queue storage for the standalone Rust Matching process.
    #[serde(
        default,
        rename = "matchingQueueDynamoDB",
        skip_serializing_if = "Option::is_none"
    )]
    pub matching_queue_dynamodb: Option<MatchingQueueDynamoConfig>,
    /// Optional shard and execution storage for standalone Rust History.
    #[serde(
        default,
        rename = "historyExecutionDynamoDB",
        skip_serializing_if = "Option::is_none"
    )]
    pub history_execution_dynamodb: Option<HistoryExecutionDynamoConfig>,
    #[serde(default, rename = "visibilityStore")]
    pub visibility_store: String,
    #[serde(default, rename = "advancedVisibilityStore")]
    pub advanced_visibility_store: String,
    #[serde(default, rename = "numHistoryShards")]
    pub num_history_shards: i32,
    #[serde(default, rename = "datastores")]
    pub datastores: HashMap<String, DatastoreConfig>,
    /// Go `EnablePersistenceLatencyHistogramMetrics`; off unless configured.
    #[serde(default, rename = "enablePersistenceLatencyHistogramMetrics")]
    pub enable_persistence_latency_histogram_metrics: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MatchingQueueDynamoConfig {
    pub table: String,
    /// Provision a new table when explicitly requested. AWS deployments can
    /// provision it separately and grant the runtime access to existing data.
    #[serde(default)]
    pub bootstrap: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryExecutionDynamoConfig {
    pub table: String,
    #[serde(default)]
    pub bootstrap: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DatastoreConfig {
    /// Deprecated Go spelling of `nosql`; `fill_defaults` copies it over.
    #[serde(default)]
    pub cassandra: Option<NosqlConfig>,
    #[serde(default)]
    pub nosql: Option<NosqlConfig>,
    #[serde(default, rename = "shardedNosql")]
    pub sharded_nosql: Option<ShardedNosqlConfig>,
    #[serde(default)]
    pub sql: Option<SqlConfig>,
    /// Go `DataStore.ElasticSearch` (`elasticsearch:`), used by advanced visibility.
    #[serde(default)]
    pub elasticsearch: Option<ElasticSearchConfig>,
    /// Go `DataStore.Pinot` (`pinot:`), the Pinot advanced visibility store.
    #[serde(default)]
    pub pinot: Option<PinotVisibilityConfig>,
}

/// Go `config.PinotVisibilityConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinotVisibilityConfig {
    #[serde(default)]
    pub cluster: String,
    #[serde(default)]
    pub broker: String,
    #[serde(default)]
    pub table: String,
    #[serde(default, rename = "serviceName")]
    pub service_name: String,
    #[serde(default)]
    pub migration: PinotMigration,
}

/// Go `config.PinotMigration`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PinotMigration {
    #[serde(default)]
    pub enabled: bool,
}

impl crate::config::PersistenceConfig {
    /// The `pinot` config of the `pinot-visibility` advanced store, if selected.
    pub fn pinot_visibility(&self) -> Option<&PinotVisibilityConfig> {
        if self.advanced_visibility_store != crate::pinot::PINOT_VISIBILITY_STORE_NAME {
            return None;
        }
        self.datastores
            .get(crate::pinot::PINOT_VISIBILITY_STORE_NAME)
            .and_then(|d| d.pinot.as_ref())
    }
}

/// Subset of Go `config.ElasticSearchConfig` needed for admin index-mapping updates.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ElasticSearchConfig {
    #[serde(default)]
    pub url: EsUrl,
    #[serde(default)]
    pub indices: HashMap<String, String>,
    #[serde(default)]
    pub version: String,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, rename = "customHeaders")]
    pub custom_headers: HashMap<String, String>,
    /// Go `ConsumerName`: overrides the indexer Kafka consumer group.
    #[serde(default, rename = "consumerName")]
    pub consumer_name: String,
    /// Go `Migration`.
    #[serde(default)]
    pub migration: VisibilityMigration,
}

/// Go `config.VisibilityMigration`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct VisibilityMigration {
    #[serde(default)]
    pub enabled: bool,
}

/// Go `url.URL` as YAML-decoded by Cadence (`scheme`/`host`/`path`).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct EsUrl {
    #[serde(default)]
    pub scheme: String,
    #[serde(default)]
    pub host: String,
    #[serde(default)]
    pub path: String,
}

/// Go `config.ShardedNoSQL`; only the fields validated at startup are typed.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardedNosqlConfig {
    #[serde(default, rename = "defaultShard")]
    pub default_shard: String,
    #[serde(default, rename = "shardingPolicy")]
    pub sharding_policy: Option<serde_yaml::Value>,
    #[serde(default)]
    pub connections: HashMap<String, serde_yaml::Value>,
}

impl PersistenceConfig {
    /// Resolve native DynamoDB when it is explicitly selected as the default store.
    pub fn dynamodb_default_config(&self) -> anyhow::Result<Option<&NosqlConfig>> {
        let dynamodb = |name: &str| {
            self.datastores
                .get(name)
                .and_then(|store| store.nosql.as_ref())
                .filter(|config| config.plugin_name == "dynamodb")
        };
        anyhow::ensure!(
            dynamodb(&self.advanced_visibility_store).is_none(),
            "DynamoDB does not support persistence.advancedVisibilityStore"
        );
        let Some(config) = dynamodb(&self.default_store) else {
            anyhow::ensure!(
                dynamodb(&self.visibility_store).is_none(),
                "DynamoDB basic visibility requires a DynamoDB defaultStore"
            );
            return Ok(None);
        };
        anyhow::ensure!(
            !config.keyspace.trim().is_empty(),
            "DynamoDB defaultStore requires the table name in nosql.keyspace"
        );
        anyhow::ensure!(
            self.visibility_store.is_empty() || self.visibility_store == self.default_store,
            "DynamoDB requires visibilityStore to share its defaultStore"
        );
        anyhow::ensure!(
            self.matching_queue_dynamodb.is_none() && self.history_execution_dynamodb.is_none(),
            "DynamoDB defaultStore cannot be combined with standalone store overrides"
        );
        Ok(Some(config))
    }

    pub fn validate_sqlite_only_startup(&self) -> anyhow::Result<()> {
        #[cfg(feature = "sqlite-only-startup")]
        {
            anyhow::ensure!(
                self.matching_queue_dynamodb.is_none() && self.history_execution_dynamodb.is_none(),
                "SQLite-only package does not support DynamoDB persistence overrides"
            );
            anyhow::ensure!(
                self.advanced_visibility_store.is_empty(),
                "SQLite-only package does not support advancedVisibilityStore"
            );
            for (role, name) in [
                ("defaultStore", &self.default_store),
                ("visibilityStore", &self.visibility_store),
            ] {
                if let Some(store) = self.datastores.get(name) {
                    let backend = store
                        .sql
                        .as_ref()
                        .map(|sql| sql.plugin_name.as_str())
                        .or_else(|| store.nosql.as_ref().map(|nosql| nosql.plugin_name.as_str()))
                        .or_else(|| store.cassandra.as_ref().map(|_| "cassandra"))
                        .unwrap_or("non-SQLite");
                    anyhow::ensure!(
                        backend == "sqlite"
                            && store.nosql.is_none()
                            && store.sharded_nosql.is_none()
                            && store.cassandra.is_none()
                            && store.elasticsearch.is_none()
                            && store.pinot.is_none(),
                        "SQLite-only package does not support persistence.{role} {name:?} backend {backend:?}"
                    );
                }
            }
        }
        Ok(())
    }

    pub fn validate_mongodb_roles(&self) -> Result<(), MongoDatastoreError> {
        #[cfg(not(feature = "mongodb"))]
        for (role, name) in [
            ("defaultStore", &self.default_store),
            ("visibilityStore", &self.visibility_store),
            ("advancedVisibilityStore", &self.advanced_visibility_store),
        ] {
            if self
                .datastores
                .get(name)
                .and_then(|store| store.nosql.as_ref())
                .is_some_and(|nosql| nosql.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME)
            {
                return Err(MongoDatastoreError::Disabled(format!(
                    "persistence.{role} {name:?}"
                )));
            }
        }
        if self
            .datastores
            .get(&self.advanced_visibility_store)
            .and_then(|store| store.nosql.as_ref())
            .is_some_and(|nosql| nosql.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME)
        {
            return Err(MongoDatastoreError::UnsupportedRole {
                store: self.advanced_visibility_store.clone(),
                role: "advancedVisibilityStore",
            });
        }
        let visibility = self.mongodb_visibility_config()?;
        if self
            .datastores
            .get(&self.default_store)
            .and_then(|store| store.nosql.as_ref())
            .is_some_and(|nosql| nosql.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME)
            && !self.visibility_store.is_empty()
            && visibility.is_none()
        {
            return Err(MongoDatastoreError::UnsupportedRole {
                store: self.visibility_store.clone(),
                role: "visibilityStore",
            });
        }
        Ok(())
    }

    pub fn mongodb_visibility_config(&self) -> Result<Option<&NosqlConfig>, MongoDatastoreError> {
        let Some(store) = self.datastores.get(&self.visibility_store) else {
            return Ok(None);
        };
        let Some(nosql) = store
            .nosql
            .as_ref()
            .filter(|n| n.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME)
        else {
            return Ok(None);
        };
        if store.cassandra.is_some()
            || store.sql.is_some()
            || store.sharded_nosql.is_some()
            || store.elasticsearch.is_some()
            || store.pinot.is_some()
        {
            return Err(MongoDatastoreError::InvalidVisibilityStore(
                self.visibility_store.clone(),
            ));
        }
        Ok(Some(nosql))
    }

    fn mongodb_config_store(
        &self,
        name: &str,
    ) -> Result<Option<&NosqlConfig>, MongoDatastoreError> {
        if name.is_empty() {
            return Ok(None);
        }
        self.validate_mongodb_roles()?;
        #[cfg(not(feature = "mongodb"))]
        if self
            .datastores
            .get(name)
            .and_then(|store| store.nosql.as_ref())
            .is_some_and(|nosql| nosql.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME)
        {
            return Err(MongoDatastoreError::Disabled(format!(
                "dynamicconfig.configstore.datastore {name:?}"
            )));
        }
        if name == self.visibility_store || name == self.default_store {
            return Err(MongoDatastoreError::InvalidConfigStore(name.into()));
        }
        let store = self
            .datastores
            .get(name)
            .ok_or_else(|| MongoDatastoreError::MissingConfigStore(name.into()))?;
        if let Some(nosql) = store.nosql.as_ref().filter(|nosql| {
            nosql.plugin_name == cadence_persistence::mongodb::PLUGIN_NAME
                && store.cassandra.is_none()
                && store.sql.is_none()
                && store.sharded_nosql.is_none()
                && store.elasticsearch.is_none()
                && store.pinot.is_none()
        }) {
            Ok(Some(nosql))
        } else {
            Err(MongoDatastoreError::InvalidConfigStore(name.into()))
        }
    }

    /// Resolve the datastore name used by Go's persistence client for a
    /// manager role. Workflow execution, history, domains, and metadata use
    /// `defaultStore`; the database visibility manager exists only when
    /// `visibilityStore` is configured. Advanced visibility is a distinct
    /// manager and is not a SQL/Cassandra visibility store.
    ///
    /// Keeping this selection in one place prevents a service from silently
    /// routing visibility writes to the default store when the deployment
    /// configured a separate visibility database.
    pub fn store_name_for(&self, role: PersistenceStoreRole) -> Result<Option<&str>, String> {
        let configured = match role {
            PersistenceStoreRole::Default
            | PersistenceStoreRole::Domain
            | PersistenceStoreRole::Metadata
            | PersistenceStoreRole::History
            | PersistenceStoreRole::Execution => self.default_store.as_str(),
            PersistenceStoreRole::Visibility => self.visibility_store.as_str(),
        };
        if configured.is_empty() {
            return match role {
                PersistenceStoreRole::Default
                | PersistenceStoreRole::Domain
                | PersistenceStoreRole::Metadata
                | PersistenceStoreRole::History
                | PersistenceStoreRole::Execution => {
                    Err("Frontend persistence requires persistence.defaultStore".into())
                }
                PersistenceStoreRole::Visibility => Ok(None),
            };
        }
        if !self.datastores.contains_key(configured) {
            return Err(format!(
                "Frontend persistence store {configured:?} is not present in persistence.datastores"
            ));
        }
        Ok(Some(configured))
    }

    /// Resolve the backend selected for a manager role using Go's literal
    /// datastore key lookup semantics.
    pub fn datastore_for(
        &self,
        role: PersistenceStoreRole,
    ) -> Result<Option<&DatastoreConfig>, String> {
        let Some(name) = self.store_name_for(role)? else {
            return Ok(None);
        };
        Ok(self.datastores.get(name))
    }

    /// Go `Persistence.FillDefaults` (`common/config/persistence.go:46-72`)
    /// for the fields this model carries.
    pub fn fill_defaults(&mut self) {
        for store in self.datastores.values_mut() {
            if store.nosql.is_none() {
                if let Some(mut legacy) = store.cassandra.clone() {
                    // Go aliases one pointer, so both fields see the plugin name.
                    legacy.plugin_name = "cassandra".into();
                    store.cassandra = Some(legacy.clone());
                    store.nosql = Some(legacy);
                }
            }
            if let Some(sql) = store.sql.as_mut() {
                if sql.n_shards == 0 {
                    sql.n_shards = 1;
                }
            }
        }
    }

    /// Go `Persistence.Validate` (`persistence.go:75-176`) plus the
    /// `validate:"nonzero"` tags on `defaultStore` and `numHistoryShards`
    /// (`config.go:172,188`). The sharded-NoSQL history/tasklist policy
    /// checks are not ported.
    pub fn validate_go(&self) -> Result<(), String> {
        if self.default_store.is_empty() {
            return Err("failed to validate config: Persistence.DefaultStore: zero value".into());
        }
        if self.num_history_shards == 0 {
            return Err(
                "failed to validate config: Persistence.NumHistoryShards: zero value".into(),
            );
        }
        let mut keys = vec![self.default_store.as_str()];
        let mut advanced_only = false;
        if self.datastores.contains_key(&self.visibility_store) {
            keys.push(self.visibility_store.as_str());
        } else if !self
            .datastores
            .contains_key(&self.advanced_visibility_store)
        {
            return Err("must provide one of VisibilityStore and AdvancedVisibilityStore".into());
        } else {
            advanced_only = true;
        }
        for key in keys {
            let ds = self
                .datastores
                .get(key)
                .ok_or_else(|| format!("persistence config: missing config for datastore {key}"))?;
            if ds.cassandra.is_some() && ds.nosql.is_some() && ds.cassandra != ds.nosql {
                return Err(format!(
                    "persistence config: datastore {key}: only one of Cassandra or NoSQL can be specified"
                ));
            }
            let count = usize::from(ds.nosql.is_some())
                + usize::from(ds.sharded_nosql.is_some())
                + usize::from(ds.sql.is_some());
            if count != 1 {
                return Err(format!(
                    "persistence config: datastore {key}: must provide exactly one type of config, but provided {count}"
                ));
            }
            if let Some(sql) = &ds.sql {
                validate_sql(sql, advanced_only)?;
            }
            if let Some(sharded) = &ds.sharded_nosql {
                if sharded.default_shard.is_empty() {
                    return Err("ShardedNosql config: defaultShard can not be empty".into());
                }
                if !sharded.connections.contains_key(&sharded.default_shard) {
                    return Err(format!(
                        "ShardedNosql config: defaultShard ({}) is not defined in connections list",
                        sharded.default_shard
                    ));
                }
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PersistenceStoreRole {
    Default,
    /// Go's domain and metadata managers use persistence.defaultStore.
    Domain,
    Metadata,
    /// Workflow execution and history managers use persistence.defaultStore.
    History,
    Execution,
    Visibility,
}

#[derive(Debug, thiserror::Error)]
pub enum MongoDatastoreError {
    #[error("{0} uses the MongoDB backend, which this build was compiled without (cargo feature `mongodb`); use a build with MongoDB support or choose another backend")]
    Disabled(String),
    #[error("MongoDB datastore {store:?} does not support persistence.{role}")]
    UnsupportedRole { store: String, role: &'static str },
    #[error("dynamicconfig.configstore.datastore {0:?} is missing from persistence.datastores")]
    MissingConfigStore(String),
    #[error(
        "dynamicconfig.configstore.datastore {0:?} must be a dedicated MongoDB NoSQL datastore"
    )]
    InvalidConfigStore(String),
    #[error("persistence.visibilityStore {0:?} must specify a single MongoDB NoSQL backend")]
    InvalidVisibilityStore(String),
}

fn validate_sql(sql: &SqlConfig, advanced_only: bool) -> Result<(), String> {
    if sql.use_multiple_databases {
        if !advanced_only {
            return Err("sql persistence config: multipleSQLDatabases can only be used with advanced visibility only".into());
        }
        for (value, name) in [
            (&sql.database_name, "databaseName"),
            (&sql.connect_addr, "connectAddr"),
            (&sql.user, "user"),
            (&sql.password, "password"),
        ] {
            if !value.is_empty() {
                return Err(format!(
                    "sql persistence config: {name} can only be configured in multipleDatabasesConfig when UseMultipleDatabases is true"
                ));
            }
        }
        if sql.n_shards <= 1 || sql.multiple_databases_config.len() != sql.n_shards as usize {
            return Err("sql persistence config: nShards must be greater than one and equal to the length of multipleDatabasesConfig".into());
        }
        for entry in &sql.multiple_databases_config {
            if entry.database_name.is_empty() {
                return Err(
                    "sql multipleDatabasesConfig persistence config: databaseName can not be empty"
                        .into(),
                );
            }
            if entry.connect_addr.is_empty() {
                return Err(
                    "sql multipleDatabasesConfig persistence config: connectAddr can not be empty"
                        .into(),
                );
            }
        }
    } else if sql.plugin_name != "sqlite" {
        if sql.database_name.is_empty() {
            return Err("sql persistence config: databaseName can not be empty".into());
        }
        if sql.connect_addr.is_empty() {
            return Err("sql persistence config: connectAddr can not be empty".into());
        }
    }
    Ok(())
}

/// Mirrors Go `config.NoSQL`: `hosts` is a CSV string, not a list.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct NosqlConfig {
    #[serde(default, rename = "pluginName", alias = "plugin")]
    pub plugin_name: String,
    #[serde(default)]
    pub hosts: String,
    #[serde(default)]
    pub port: i32,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, rename = "allowedAuthenticators")]
    pub allowed_authenticators: Vec<String>,
    #[serde(default)]
    pub keyspace: String,
    /// Provision the configured native DynamoDB table at startup.
    #[serde(
        default,
        rename = "dynamodbBootstrap",
        skip_serializing_if = "is_false"
    )]
    pub dynamodb_bootstrap: bool,
    #[serde(default)]
    pub region: String,
    #[serde(default)]
    pub datacenter: String,
    #[serde(default, rename = "maxConns")]
    pub max_conns: i32,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    #[serde(default, rename = "protoVersion")]
    pub proto_version: i32,
    #[serde(
        default,
        rename = "connectTimeout",
        deserialize_with = "de_go_duration"
    )]
    pub connect_timeout_nanos: i64,
    #[serde(default, rename = "timeout", deserialize_with = "de_go_duration")]
    pub timeout_nanos: i64,
    #[serde(default)]
    pub consistency: String,
    #[serde(default, rename = "serialConsistency")]
    pub serial_consistency: String,
    /// Enables the Cassandra outbound queue write fence and Worker purge.
    /// All writers to this keyspace must use the fence before enabling purge.
    #[serde(default, rename = "domainReplicationQueueFencing")]
    pub domain_replication_queue_fencing: bool,
    #[serde(default, rename = "connectAttributes")]
    pub connect_attributes: HashMap<String, String>,
    #[serde(default, rename = "hostSelectionPolicy")]
    pub host_selection_policy: String,
}

fn is_false(value: &bool) -> bool {
    !value
}

impl NosqlConfig {
    /// Split the CSV `hosts` value the way Go callers do.
    #[must_use]
    #[allow(dead_code)]
    pub fn hosts_list(&self) -> Vec<String> {
        self.hosts
            .split(',')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect()
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SqlConfig {
    #[serde(default, rename = "pluginName")]
    pub plugin_name: String,
    #[serde(default, rename = "databaseName")]
    pub database_name: String,
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, rename = "connectAddr")]
    pub connect_addr: String,
    #[serde(default, rename = "connectProtocol")]
    pub connect_protocol: String,
    #[serde(default, rename = "connectAttributes")]
    pub connect_attributes: HashMap<String, String>,
    /// Go SQL persistence uses this for physical database routing.
    #[serde(default, rename = "nShards")]
    pub n_shards: i32,
    #[serde(default, rename = "useMultipleDatabases")]
    pub use_multiple_databases: bool,
    #[serde(default, rename = "multipleDatabasesConfig")]
    pub multiple_databases_config: Vec<MultipleDatabasesConfigEntry>,
    #[serde(default, rename = "maxConns")]
    pub max_conns: i64,
    #[serde(default, rename = "maxIdleConns")]
    pub max_idle_conns: i64,
    #[serde(
        default,
        rename = "maxConnLifetime",
        deserialize_with = "de_go_duration"
    )]
    pub max_conn_lifetime_nanos: i64,
    #[serde(default, rename = "encodingType")]
    pub encoding_type: String,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipleDatabasesConfigEntry {
    #[serde(default)]
    pub user: String,
    #[serde(default)]
    pub password: String,
    #[serde(default, rename = "databaseName")]
    pub database_name: String,
    #[serde(default, rename = "connectAddr")]
    pub connect_addr: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LogConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default)]
    pub stdout: bool,
}

fn default_log_level() -> String {
    "info".to_string()
}

impl Default for LogConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            stdout: true,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ServiceConfig {
    #[serde(default)]
    pub rpc: RpcConfig,
    #[serde(default, skip_serializing)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub pprof: PProfConfig,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PProfConfig {
    #[serde(default, deserialize_with = "de_flex_u16")]
    pub port: u16,
    #[serde(default)]
    pub host: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RpcConfig {
    #[serde(default, deserialize_with = "de_flex_u16")]
    pub port: u16,
    #[serde(default, rename = "grpcPort", deserialize_with = "de_flex_u16")]
    pub grpc_port: u16,
    #[serde(default, rename = "grpcMaxMsgSize")]
    pub grpc_max_msg_size: usize,
    #[serde(default)]
    pub host: String,
    #[serde(default, rename = "bindOnLocalHost")]
    pub bind_on_local_host: bool,
    #[serde(default, rename = "bindOnIP")]
    pub bind_on_ip: String,
    /// Go `rpc.tls`: secures this service's gRPC listener, and is used by
    /// gRPC peers that dial this service.
    #[serde(default)]
    pub tls: TlsConfig,
    #[serde(default)]
    pub http: Option<HttpConfig>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct HttpConfig {
    #[serde(default, deserialize_with = "de_flex_u16")]
    pub port: u16,
    #[serde(default)]
    pub procedures: Vec<String>,
    #[serde(default)]
    pub tls: Option<TlsConfig>,
    #[serde(default, rename = "TLSMode")]
    pub tls_mode: Option<String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct TlsConfig {
    #[serde(default)]
    pub enabled: bool,
    #[serde(default, rename = "certFile")]
    pub cert_file: String,
    #[serde(default, rename = "keyFile")]
    pub key_file: String,
    #[serde(default, rename = "caFile")]
    pub ca_file: String,
    #[serde(default, rename = "caFiles")]
    pub ca_files: Vec<String>,
    #[serde(default, rename = "enableHostVerification")]
    pub enable_host_verification: bool,
    #[serde(default, rename = "requireClientAuth")]
    pub require_client_auth: bool,
    #[serde(default, rename = "serverName")]
    pub server_name: String,
    #[serde(default, rename = "sslmode")]
    pub ssl_mode: String,
}

fn de_flex_u16<'de, D: Deserializer<'de>>(d: D) -> Result<u16, D::Error> {
    use serde::de::Error;
    let v = serde_yaml::Value::deserialize(d)?;
    match v {
        serde_yaml::Value::Number(n) => n
            .as_u64()
            .and_then(|n| u16::try_from(n).ok())
            .ok_or_else(|| Error::custom(format!("invalid port {n:?}"))),
        serde_yaml::Value::String(s) => s
            .trim()
            .parse::<u16>()
            .map_err(|_| Error::custom(format!("invalid port {s:?}"))),
        serde_yaml::Value::Null => Ok(0),
        other => Err(Error::custom(format!("invalid port {other:?}"))),
    }
}

pub type ClusterMetadata = cadence_common::cluster::GroupMetadata;

impl Config {
    /// Embedded development defaults keep the executable independent of the
    /// reference Go checkout. Explicit files still use the Go-shaped parser.
    pub fn development() -> anyhow::Result<Self> {
        let mut config = Self::from_yaml(include_str!("../../../config/development.yaml"))?;
        // The embedded settings have no external dynamic-config file.
        config.dynamic_config.client = "nop".to_owned();
        Ok(config)
    }

    pub fn from_file(path: impl AsRef<Path>) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path.as_ref())?;
        Self::from_yaml(&text)
    }

    pub fn from_yaml(text: &str) -> anyhow::Result<Self> {
        let value: serde_yaml::Value =
            serde_yaml::from_str(&expand_env(text).map_err(anyhow::Error::msg)?)?;
        let config: Self = serde_yaml::from_value(strip_null_values(value))?;
        let config = config.finish();
        config.validate_metric_migrations()?;
        config.shard_distributor_history.validate_for_history()?;
        Ok(config)
    }

    /// Go `config.Load` (`common/config/loader.go:67-131`): `base.yaml`, then
    /// `<env>.yaml`, then `<env>_<zone>.yaml` from `dir`, each existing file
    /// deep-merged over the previous (maps merge, everything else replaces).
    /// `env` defaults to `development`, `dir` to `config`.
    pub fn from_layers(dir: &str, env: &str, zone: &str) -> anyhow::Result<Self> {
        let env = if env.is_empty() { "development" } else { env };
        let dir = if dir.is_empty() { "config" } else { dir };
        let mut candidates = vec![
            Path::new(dir).join("base.yaml"),
            Path::new(dir).join(format!("{env}.yaml")),
        ];
        if !zone.is_empty() {
            candidates.push(Path::new(dir).join(format!("{env}_{zone}.yaml")));
        }
        let files: Vec<_> = candidates
            .into_iter()
            .filter(|path| path.exists())
            .collect();
        if files.is_empty() {
            anyhow::bail!("unable to get config files: no config files found within {dir}");
        }
        let mut merged = serde_yaml::Value::Null;
        for file in &files {
            let text = std::fs::read_to_string(file)?;
            let layer: serde_yaml::Value =
                serde_yaml::from_str(&expand_env(&text).map_err(anyhow::Error::msg)?)?;
            if !layer.is_null() {
                merged = merge_yaml(merged, layer);
            }
        }
        let config: Self = serde_yaml::from_value(strip_null_values(merged))?;
        let config = config.finish();
        config.validate_metric_migrations()?;
        config.shard_distributor_history.validate_for_history()?;
        Ok(config)
    }

    fn finish(mut self) -> Self {
        if self.cluster_metadata.is_none() {
            self.cluster_metadata
                .clone_from(&self.legacy_cluster_metadata);
        }
        if let Some(metadata) = self.cluster_metadata.as_mut() {
            metadata.fill_defaults();
            if metadata.cluster_redirection_policy.is_none() {
                metadata
                    .cluster_redirection_policy
                    .clone_from(&self.dc_redirection_policy);
            }
        }
        self.persistence.fill_defaults();
        self
    }

    /// Service names this binary knows how to run.
    /// Mirrors the four Cadence services plus the shard distributor.
    #[must_use]
    #[allow(dead_code)]
    pub fn known_services() -> &'static [&'static str] {
        &[
            "frontend",
            "history",
            "matching",
            "worker",
            "sharddistributor",
        ]
    }

    pub fn validate_metric_migrations(&self) -> anyhow::Result<()> {
        self.histograms.validate()?;
        self.gauge_migration.validate()?;
        self.counter_migration.validate()
    }

    pub fn matching_shard_count(&self) -> std::num::NonZeroU32 {
        const DEFAULT_MATCHING_SHARDS: std::num::NonZeroU32 =
            std::num::NonZeroU32::new(8192).unwrap();
        std::num::NonZeroU32::new(self.num_matching_shards).unwrap_or(DEFAULT_MATCHING_SHARDS)
    }

    pub fn validate(&self) -> anyhow::Result<()> {
        self.validate_metric_migrations()?;
        self.persistence.validate_sqlite_only_startup()?;
        #[cfg(feature = "sqlite-only-no-kafka")]
        self.validate_no_kafka()?;
        self.persistence.validate_mongodb_roles()?;
        self.persistence.dynamodb_default_config()?;
        if self.dynamic_config.client == "configstore" {
            self.persistence
                .mongodb_config_store(&self.dynamic_config.config_store.datastore)?;
        }
        if self.persistence.num_history_shards < 0 {
            anyhow::bail!("numHistoryShards cannot be negative");
        }
        let metadata = self
            .cluster_metadata
            .as_ref()
            .ok_or_else(|| anyhow::anyhow!("ClusterGroupMetadata cannot be empty"))?;
        let errors = metadata.validation_errors();
        if !errors.is_empty() {
            anyhow::bail!(errors.join("; "));
        }
        self.shard_distributor_matching
            .validate_for_matching(&self.shard_distributor_client)?;
        self.shard_distributor_history.validate_for_history()?;
        Ok(())
    }

    #[cfg(feature = "sqlite-only-no-kafka")]
    fn validate_no_kafka(&self) -> anyhow::Result<()> {
        anyhow::ensure!(
            self.kafka == KafkaConfig::default(),
            "SQLite-only package does not support Kafka configuration"
        );
        for (name, queue) in &self.async_workflow_queues {
            anyhow::ensure!(
                queue.queue_type != "kafka",
                "SQLite-only package does not support Kafka asyncWorkflowQueues entry {name:?}"
            );
        }
        Ok(())
    }

    pub fn validate_ringpop(&mut self) -> anyhow::Result<()> {
        self.ringpop.validate()
    }
}

/// Merge `over` onto `base` like go.uber.org/config: maps merge recursively,
/// scalars and sequences from the later file replace.
fn merge_yaml(base: serde_yaml::Value, over: serde_yaml::Value) -> serde_yaml::Value {
    use serde_yaml::Value;
    match (base, over) {
        (Value::Mapping(mut base), Value::Mapping(over)) => {
            for (key, value) in over {
                let merged = match base.remove(&key) {
                    Some(existing) => merge_yaml(existing, value),
                    None => value,
                };
                base.insert(key, merged);
            }
            Value::Mapping(base)
        }
        (_, over) => over,
    }
}

/// Expand environment references like go.uber.org/config v1.4 `Expand`
/// (`expand.go`): `${VAR}`, `${VAR:default}` (everything after the first
/// `:` is the default, `""` means empty), `$VAR` (`[A-Za-z_][A-Za-z0-9_]*`)
/// and `$$` for a literal `$`. A variable that is unset and has no default is
/// an error. Go expands after merging, which has stripped YAML comments, so
/// text after a comment `#` is left untouched here.
fn expand_env(text: &str) -> Result<String, String> {
    expand_with(text, &|name| std::env::var(name).ok())
}

fn expand_with(text: &str, lookup: &dyn Fn(&str) -> Option<String>) -> Result<String, String> {
    let mut out = String::with_capacity(text.len());
    for line in text.split_inclusive('\n') {
        let split = comment_start(line).unwrap_or(line.len());
        out.push_str(&expand_segment(&line[..split], lookup)?);
        out.push_str(&line[split..]);
    }
    Ok(out)
}

/// Byte index of a YAML comment `#` (start of line or after whitespace,
/// outside single/double quotes).
fn comment_start(line: &str) -> Option<usize> {
    let mut quote: Option<char> = None;
    let mut previous_space = true;
    let mut chars = line.char_indices().peekable();
    while let Some((index, c)) = chars.next() {
        match quote {
            Some('"') if c == '\\' => {
                chars.next();
            }
            Some(q) if c == q => quote = None,
            Some(_) => {}
            None => match c {
                '#' if previous_space => return Some(index),
                '"' | '\'' if previous_space => quote = Some(c),
                _ => {}
            },
        }
        previous_space = c.is_whitespace();
    }
    None
}

fn expand_segment(
    segment: &str,
    lookup: &dyn Fn(&str) -> Option<String>,
) -> Result<String, String> {
    let bytes = segment.as_bytes();
    let mut out = String::with_capacity(segment.len());
    let mut pos = 0;
    while pos < bytes.len() {
        let Some(offset) = segment[pos..].find('$') else {
            out.push_str(&segment[pos..]);
            break;
        };
        out.push_str(&segment[pos..pos + offset]);
        pos += offset;
        let Some(&next) = bytes.get(pos + 1) else {
            out.push('$');
            break;
        };
        if next == b'$' {
            out.push('$');
            pos += 2;
            continue;
        }
        let (token, end) = if next == b'{' {
            match segment[pos + 2..].find('}') {
                Some(close) => (&segment[pos + 2..pos + 2 + close], pos + 3 + close),
                None => {
                    out.push_str(&segment[pos..]);
                    break;
                }
            }
        } else if next == b'_' || next.is_ascii_alphabetic() {
            let len = bytes[pos + 1..]
                .iter()
                .take_while(|b| **b == b'_' || b.is_ascii_alphanumeric())
                .count();
            (&segment[pos + 1..pos + 1 + len], pos + 1 + len)
        } else {
            out.push('$');
            pos += 1;
            continue;
        };
        let (key, default) = match token.split_once(':') {
            Some((key, default)) => (key, default),
            None => (token, ""),
        };
        match lookup(key) {
            Some(value) => out.push_str(&value),
            None if default.is_empty() => {
                return Err(format!(
                    "couldn't expand environment: default is empty for {key:?} (use \"\" for empty string)"
                ));
            }
            None if default == "\"\"" => {}
            None => out.push_str(default),
        }
        pos = end;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lookup(pairs: &'static [(&'static str, &'static str)]) -> impl Fn(&str) -> Option<String> {
        move |name| {
            pairs
                .iter()
                .find(|(key, _)| *key == name)
                .map(|(_, value)| (*value).to_owned())
        }
    }

    #[test]
    fn empty_yaml_values_are_zero_values_like_go() {
        let cfg = Config::from_yaml(
            "persistence:\n  defaultStore: default\n  numHistoryShards: 4\n  datastores:\n    default:\n      sql:\n        pluginName: mysql\n        user:\n        password:\nringpop:\n  name: cadence\n  broadcastAddress:\n",
        );
        assert!(cfg.is_ok(), "{:?}", cfg.err());
    }

    #[test]
    fn env_expansion_follows_go_uber_config() {
        let env = lookup(&[("A", "1"), ("EMPTY", "")]);
        let expand = |text: &str| expand_with(text, &env);
        assert_eq!(expand("p: ${A}").unwrap(), "p: 1");
        assert_eq!(expand("p: $A").unwrap(), "p: 1");
        // Set-but-empty counts as set.
        assert_eq!(expand("p: ${EMPTY:7}").unwrap(), "p: ");
        assert_eq!(expand("p: ${MISSING:7}").unwrap(), "p: 7");
        // Everything after the first colon is the default, so `:-` keeps the dash.
        assert_eq!(expand("p: ${MISSING:-7}").unwrap(), "p: -7");
        assert_eq!(expand("p: ${MISSING:a:b}").unwrap(), "p: a:b");
        assert_eq!(expand("p: ${MISSING:\"\"}").unwrap(), "p: ");
        // Unset with no/empty default is an error, as in Go.
        assert!(expand("p: ${MISSING}")
            .unwrap_err()
            .contains("default is empty"));
        assert!(expand("p: ${MISSING:}").is_err());
        assert!(expand("p: $MISSING").is_err());
        // `$$` is a literal dollar; non-name characters after `$` are copied.
        assert_eq!(expand("p: $$A").unwrap(), "p: $A");
        assert_eq!(expand("p: $1 $ end $").unwrap(), "p: $1 $ end $");
        // Unterminated braces are copied through.
        assert_eq!(expand("p: ${A").unwrap(), "p: ${A");
        // Names start with a letter or underscore only; `$A_b1` is one name.
        assert_eq!(expand("p: $A,x").unwrap(), "p: 1,x");
    }

    #[test]
    fn env_expansion_skips_yaml_comments_but_not_quoted_hashes() {
        let env = lookup(&[("A", "1")]);
        let expand = |text: &str| expand_with(text, &env);
        assert_eq!(
            expand("p: ${A} # ${MISSING}\n# ${MISSING}\nq: '${A} # ${A}' # tail\n").unwrap(),
            "p: 1 # ${MISSING}\n# ${MISSING}\nq: '1 # 1' # tail\n"
        );
        assert_eq!(expand("p: a#${A}\n").unwrap(), "p: a#1\n");
    }

    #[test]
    fn layered_config_merges_base_env_and_zone_like_go_loader() {
        let dir = std::env::temp_dir().join(format!("cadence-layers-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("base.yaml"),
            "persistence:\n  defaultStore: base\n  numHistoryShards: 4\ndynamicconfig:\n  client: filebased\n  filebased:\n    filepath: base.yaml\n    pollInterval: 10s\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("production.yaml"),
            "persistence:\n  numHistoryShards: 8\ndynamicconfig:\n  filebased:\n    filepath: prod.yaml\n",
        )
        .unwrap();
        std::fs::write(
            dir.join("production_az1.yaml"),
            "dynamicconfig:\n  filebased:\n    pollInterval: 30s\n",
        )
        .unwrap();
        let dir_str = dir.to_str().unwrap();
        let cfg = Config::from_layers(dir_str, "production", "az1").unwrap();
        assert_eq!(cfg.persistence.default_store, "base");
        assert_eq!(cfg.persistence.num_history_shards, 8);
        assert_eq!(cfg.dynamic_config.client, "filebased");
        assert_eq!(cfg.dynamic_config.file_based.filepath, "prod.yaml");
        assert_eq!(cfg.dynamic_config.file_based.poll_interval, "30s");
        // No zone layer: only base + env.
        let cfg = Config::from_layers(dir_str, "production", "").unwrap();
        assert_eq!(cfg.dynamic_config.file_based.poll_interval, "10s");
        // Unknown env: base only (development.yaml absent is fine).
        let cfg = Config::from_layers(dir_str, "", "").unwrap();
        assert_eq!(cfg.persistence.num_history_shards, 4);
        std::fs::remove_dir_all(&dir).unwrap();
        let empty = std::env::temp_dir().join(format!("cadence-nolayers-{}", std::process::id()));
        std::fs::create_dir_all(&empty).unwrap();
        let error = Config::from_layers(empty.to_str().unwrap(), "x", "").unwrap_err();
        assert!(error.to_string().contains("no config files found"));
        std::fs::remove_dir_all(&empty).unwrap();
    }

    #[test]
    fn dynamic_config_provider_selection_matches_dynamicconfigfx() {
        let cfg = |yaml: &str| Config::from_yaml(yaml).unwrap();
        assert_eq!(
            cfg("{}").dynamic_config_provider().unwrap(),
            DynamicConfigProvider::Nop
        );
        assert_eq!(
            cfg("dynamicconfig: {client: nop}")
                .dynamic_config_provider()
                .unwrap(),
            DynamicConfigProvider::Nop
        );
        for client in ["FileBased", "bogus", "filebased"] {
            assert!(cfg(&format!("dynamicconfig: {{client: {client}}}"))
                .dynamic_config_provider()
                .is_err());
        }
        let legacy = cfg("dynamicConfigClient: {filepath: l.yaml}");
        assert!(matches!(
            legacy.dynamic_config_provider(),
            Ok(DynamicConfigProvider::FileBased(p)) if p.filepath == "l.yaml"
        ));
        // Numeric pollInterval is a Go time.Duration in nanoseconds.
        let numeric = cfg("dynamicconfig: {client: filebased, filebased: {filepath: f, pollInterval: 7000000000}}");
        assert!(matches!(
            numeric.dynamic_config_provider(),
            Ok(DynamicConfigProvider::FileBased(p)) if p.poll_interval == "7000000000ns"
        ));
        let good = cfg("dynamicconfig: {client: configstore, configstore: {pollInterval: 5s, updateRetryAttempts: 3, FetchTimeout: 4s, UpdateTimeout: 6s}}");
        assert!(matches!(
            good.dynamic_config_provider(),
            Ok(DynamicConfigProvider::ConfigStore(c)) if c.poll_interval_nanos == 5_000_000_000
                && c.update_retry_attempts == 3 && c.fetch_timeout_nanos == 4_000_000_000
        ));
        // Invalid values fall back to Go's defaults (10s, 1, 2ns, 2ns).
        let bad = cfg("dynamicconfig: {client: configstore, configstore: {pollInterval: 1s, updateRetryAttempts: 1, FetchTimeout: 1s, UpdateTimeout: 1s}}");
        assert_eq!(
            bad.dynamic_config_provider().unwrap(),
            DynamicConfigProvider::ConfigStore(ConfigStoreClientConfig::go_defaults())
        );
        assert!(ConfigStoreClientConfig {
            update_retry_attempts: -1,
            ..ConfigStoreClientConfig::go_defaults()
        }
        .validate()
        .is_err());
        assert!(ConfigStoreClientConfig {
            fetch_timeout_nanos: 0,
            ..ConfigStoreClientConfig::go_defaults()
        }
        .validate()
        .is_err());
        let feature = cfg("dynamicconfig: {client: openfeature, openfeature: {providerName: unleash, provider: {url: u}}}");
        assert!(matches!(
            feature.dynamic_config_provider(),
            Ok(DynamicConfigProvider::OpenFeature(f)) if f.provider_name == "unleash" && f.provider.is_some()
        ));
    }

    #[cfg(feature = "mongodb")]
    #[test]
    fn mongodb_is_only_selectable_as_a_dedicated_config_store() {
        let config = Config::from_yaml(
            r#"
dynamicconfig:
  client: configstore
  configstore:
    datastore: settings
    pollInterval: 2s
    FetchTimeout: 500ms
    UpdateTimeout: 500ms
persistence:
  defaultStore: primary
  visibilityStore: primary
  datastores:
    primary: {nosql: {pluginName: cassandra}}
    settings: {nosql: {pluginName: mongodb, keyspace: cadence_config}}
"#,
        )
        .unwrap();
        let DynamicConfigProvider::ConfigStore(client) = config.dynamic_config_provider().unwrap()
        else {
            panic!("expected the configstore provider");
        };
        assert_eq!(client.datastore, "settings");
        assert_eq!(
            config
                .persistence
                .mongodb_config_store(&client.datastore)
                .unwrap()
                .unwrap()
                .keyspace,
            "cadence_config",
        );
        let mut persistence = config.persistence;
        persistence.visibility_store = "settings".into();
        assert!(persistence.mongodb_visibility_config().unwrap().is_some());
        assert!(matches!(
            persistence.mongodb_config_store(&client.datastore),
            Err(MongoDatastoreError::InvalidConfigStore(_))
        ));
        persistence.advanced_visibility_store = "settings".into();
        assert!(matches!(
            persistence.validate_mongodb_roles(),
            Err(MongoDatastoreError::UnsupportedRole {
                role: "advancedVisibilityStore",
                ..
            })
        ));
    }

    #[cfg(not(feature = "mongodb"))]
    #[test]
    fn disabled_mongodb_backend_is_rejected_for_every_role() {
        let config = Config::from_yaml(
            r#"
dynamicconfig:
  client: configstore
  configstore:
    datastore: mongo
persistence:
  defaultStore: primary
  visibilityStore: primary
  datastores:
    primary: {nosql: {pluginName: cassandra}}
    mongo: {nosql: {pluginName: mongodb, keyspace: cadence}}
"#,
        )
        .unwrap();
        let mut persistence = config.persistence;
        assert!(persistence.validate_mongodb_roles().is_ok());

        let error = config
            .dynamic_config
            .config_store
            .open_mongodb(&persistence)
            .err()
            .expect("a configured MongoDB config store must be rejected");
        assert!(matches!(
            error.downcast_ref::<MongoDatastoreError>(),
            Some(MongoDatastoreError::Disabled(role)) if role == "dynamicconfig.configstore.datastore \"mongo\""
        ));

        persistence.default_store = "mongo".into();
        assert!(matches!(
            persistence.validate_mongodb_roles(),
            Err(MongoDatastoreError::Disabled(role)) if role == "persistence.defaultStore \"mongo\""
        ));
        persistence.default_store = "primary".into();
        persistence.visibility_store = "mongo".into();
        assert!(matches!(
            persistence.validate_mongodb_roles(),
            Err(MongoDatastoreError::Disabled(role)) if role == "persistence.visibilityStore \"mongo\""
        ));
        persistence.visibility_store = "primary".into();
        persistence.advanced_visibility_store = "mongo".into();
        assert!(matches!(
            persistence.validate_mongodb_roles(),
            Err(MongoDatastoreError::Disabled(role)) if role == "persistence.advancedVisibilityStore \"mongo\""
        ));
    }

    #[test]
    fn persistence_validation_follows_go_validate() {
        let ok = "persistence:\n  defaultStore: d\n  visibilityStore: v\n  numHistoryShards: 4\n  datastores:\n    d: {nosql: {pluginName: cassandra}}\n    v: {sql: {pluginName: mysql, databaseName: db, connectAddr: 'h:1'}}\n";
        let cfg = Config::from_yaml(ok).unwrap();
        cfg.persistence.validate_go().unwrap();
        let check = |from: &str, to: &str| {
            Config::from_yaml(&ok.replace(from, to))
                .unwrap()
                .persistence
                .validate_go()
                .unwrap_err()
        };
        assert!(check("numHistoryShards: 4", "numHistoryShards: 0").contains("NumHistoryShards"));
        assert!(check("defaultStore: d", "defaultStore: ''").contains("DefaultStore"));
        assert!(check("defaultStore: d", "defaultStore: zz")
            .contains("missing config for datastore zz"));
        assert!(check("visibilityStore: v", "visibilityStore: ''")
            .contains("one of VisibilityStore and AdvancedVisibilityStore"));
        assert!(check("databaseName: db, ", "").contains("databaseName can not be empty"));
        assert!(
            check("connectAddr: 'h:1'", "connectAddr: ''").contains("connectAddr can not be empty")
        );
        assert!(check("d: {nosql: {pluginName: cassandra}}", "d: {}").contains("provided 0"));
        // sqlite needs neither database nor address.
        Config::from_yaml(&ok.replace(
            "{pluginName: mysql, databaseName: db, connectAddr: 'h:1'}",
            "{pluginName: sqlite}",
        ))
        .unwrap()
        .persistence
        .validate_go()
        .unwrap();
        // Advanced-visibility-only is accepted.
        let advanced = ok.replace("visibilityStore: v", "advancedVisibilityStore: v");
        Config::from_yaml(&advanced)
            .unwrap()
            .persistence
            .validate_go()
            .unwrap();
        // Deprecated `cassandra` key is promoted to NoSQL with plugin "cassandra".
        let legacy = Config::from_yaml(&ok.replace(
            "d: {nosql: {pluginName: cassandra}}",
            "d: {cassandra: {hosts: h}}",
        ))
        .unwrap();
        let nosql = legacy.persistence.datastores["d"].nosql.as_ref().unwrap();
        assert_eq!(
            (nosql.plugin_name.as_str(), nosql.hosts.as_str()),
            ("cassandra", "h")
        );
        legacy.persistence.validate_go().unwrap();
        // SQL nShards defaults to 1.
        assert_eq!(
            cfg.persistence.datastores["v"]
                .sql
                .as_ref()
                .unwrap()
                .n_shards,
            1
        );
    }

    #[test]
    fn dynamic_config_modern_client_takes_precedence_and_legacy_is_supported() {
        let modern = Config::from_yaml("dynamicconfig:\n  client: filebased\n  filebased:\n    filepath: modern.yaml\n    pollInterval: 7s\ndynamicConfigClient:\n  filepath: legacy.yaml\n").unwrap();
        let (client, provider) = modern.selected_dynamic_config_client().unwrap();
        assert_eq!(client, "filebased");
        assert_eq!(provider.filepath, "modern.yaml");
        assert_eq!(provider.poll_interval, "7s");
        let legacy = Config::from_yaml("dynamicConfigClient:\n  filepath: legacy.yaml\n").unwrap();
        assert_eq!(
            legacy.selected_dynamic_config_client().unwrap().1.filepath,
            "legacy.yaml"
        );
        assert_eq!(parse_go_duration("2s").unwrap(), 2_000_000_000);
    }

    const SAMPLE: &str = r#"
persistence:
  defaultStore: default
  visibilityStore: visibility
  numHistoryShards: 4
  datastores:
    default:
      sql:
        pluginName: sqlite
        databaseName: cadence
        connectAddr: ":memory:"
log:
  stdout: true
  level: info
services:
  frontend:
    rpc:
      port: 1234
clusterMetadata:
  enableGlobalDomain: false
  primaryClusterName: active
  currentClusterName: active
  failoverVersionIncrement: 10
  clusterGroup:
    active:
      enabled: true
      initialFailoverVersion: 0
      rpcAddress: localhost:1234
"#;

    #[test]
    fn canonical_and_legacy_cluster_keys_use_go_precedence() {
        let legacy = Config::from_yaml(SAMPLE).unwrap();
        legacy.validate().unwrap();
        let cluster = &legacy.cluster_metadata.as_ref().unwrap().cluster_group["active"];
        assert_eq!(cluster.rpc_name, "cadence-frontend");
        assert_eq!(cluster.rpc_transport, "tchannel");
        let yaml = format!(
            "{}\nclusterMetadata: {{currentClusterName: shadow}}\n",
            SAMPLE.replace("clusterMetadata:", "clusterGroupMetadata:")
        );
        let both = Config::from_yaml(&yaml).unwrap();
        both.validate().unwrap();
        assert_eq!(
            both.cluster_metadata.as_ref().unwrap().current_cluster_name,
            "active"
        );
        let explicit_empty =
            Config::from_yaml(&format!("{SAMPLE}\nclusterGroupMetadata: {{}}\n")).unwrap();
        assert!(explicit_empty.validate().is_err());
        let missing = Config::from_yaml("log: {level: info}").unwrap();
        assert_eq!(
            missing.validate().unwrap_err().to_string(),
            "ClusterGroupMetadata cannot be empty"
        );
    }

    #[test]
    fn embedded_defaults_match_go_development_config() {
        let embedded = Config::development().unwrap();
        let mut reference =
            Config::from_yaml(include_str!("../../../../go/config/development.yaml")).unwrap();
        reference.dynamic_config.client = "nop".to_owned();
        assert_eq!(embedded, reference);
        embedded.validate().unwrap();
    }

    #[test]
    fn parses_go_style_config() {
        let cfg = Config::from_yaml(SAMPLE).unwrap();
        assert_eq!(cfg.persistence.num_history_shards, 4);
        assert_eq!(cfg.services["frontend"].rpc.port, 1234);
        assert_eq!(
            cfg.cluster_metadata.as_ref().unwrap().current_cluster_name,
            "active"
        );
        cfg.validate().unwrap();
    }

    #[test]
    fn parses_go_async_workflow_queue_provider_map_without_erasing_provider_config() {
        let config: Config = serde_yaml::from_str(
            "asyncWorkflowQueues:\n  primary:\n    type: kafka\n    config:\n      connection:\n        brokers: [kafka-a:9092, kafka-b:9092]\n      topic: workflows\n",
        )
        .unwrap();
        let provider = &config.async_workflow_queues["primary"];
        assert_eq!(provider.queue_type, "kafka");
        assert_eq!(provider.config.as_ref().unwrap()["topic"], "workflows");
        assert_eq!(
            provider.config.as_ref().unwrap()["connection"]["brokers"][0],
            "kafka-a:9092"
        );
    }

    #[test]
    fn async_workflow_queue_provider_config_defaults_like_go_zero_values() {
        let config: Config = serde_yaml::from_str("asyncWorkflowQueues:\n  empty: {}\n").unwrap();
        let provider = &config.async_workflow_queues["empty"];
        assert_eq!(provider.queue_type, "");
        assert_eq!(provider.config, None);
    }

    #[test]
    fn parses_go_sql_pool_and_tls_config_for_matching() {
        let cfg = Config::from_yaml(
            "persistence:\n  defaultStore: primary\n  datastores:\n    primary:\n      sql:\n        pluginName: mysql\n        user: cadence\n        password: secret\n        databaseName: cadence\n        connectProtocol: tcp\n        connectAddr: db.internal:3306\n        nShards: 4\n        maxConns: 32\n        maxIdleConns: 8\n        maxConnLifetime: 7m\n        encodingType: thriftrw\n        tls:\n          enabled: true\n          caFiles: [/ca/a.pem, /ca/b.pem]\n          certFile: /client/cert.pem\n          keyFile: /client/key.pem\n          enableHostVerification: true\n",
        )
        .unwrap();
        let sql = cfg.persistence.datastores["primary"].sql.as_ref().unwrap();
        assert_eq!(sql.user, "cadence");
        assert_eq!(sql.connect_protocol, "tcp");
        assert_eq!(sql.max_conns, 32);
        assert_eq!(sql.max_idle_conns, 8);
        assert_eq!(sql.max_conn_lifetime_nanos, 420_000_000_000);
        let tls = sql.tls.as_ref().unwrap();
        assert_eq!(
            tls.ca_files,
            vec!["/ca/a.pem".to_owned(), "/ca/b.pem".to_owned()]
        );
        assert!(tls.enable_host_verification);
    }

    #[test]
    fn parses_go_env_templated_ports() {
        let yaml = "services:\n  frontend:\n    rpc:\n      port: ${FRONTEND_PORT:7933}\n";
        let cfg = Config::from_yaml(yaml).unwrap();
        assert_eq!(cfg.services["frontend"].rpc.port, 7933);
    }

    #[test]
    fn parses_cassandra_csv_hosts() {
        let yaml = "persistence:\n  datastores:\n    cass-default:\n      nosql:\n        pluginName: cassandra\n        hosts: \"127.0.0.1, 127.0.0.2\"\n        keyspace: cadence\n";
        let cfg = Config::from_yaml(yaml).unwrap();
        let ds = &cfg.persistence.datastores["cass-default"];
        assert_eq!(
            ds.nosql.as_ref().unwrap().hosts_list(),
            vec!["127.0.0.1".to_string(), "127.0.0.2".to_string()]
        );
    }

    #[test]
    fn parses_real_go_base_config_subset() {
        // go/config/base.yaml only sets log today; ensure unknown keys are tolerated.
        let text = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../go/config/base.yaml"
        ));
        match text {
            Ok(t) => {
                let cfg = Config::from_yaml(&t).unwrap();
                assert_eq!(cfg.log.level, "info");
            }
            Err(_) => {
                // go/ checkout without config (e.g. sparse CI) — sample still covers parsing.
            }
        }
    }

    #[test]
    fn parses_real_go_development_config() {
        if let Ok(t) = std::fs::read_to_string(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../../go/config/development.yaml"
        )) {
            let cfg = Config::from_yaml(&t).unwrap();
            cfg.validate().unwrap();
            assert_eq!(cfg.persistence.num_history_shards, 4);
            assert_eq!(
                cfg.services["frontend"].rpc.port,
                std::env::var("FRONTEND_PORT")
                    .ok()
                    .and_then(|v| v.parse().ok())
                    .unwrap_or(7933)
            );
        }
    }

    #[test]
    fn shard_distributor_config_matches_go_names_and_duration_semantics() {
        let yaml = r#"
clusterMetadata:
  enableGlobalDomain: false
  primaryClusterName: active
  currentClusterName: active
  failoverVersionIncrement: 10
  clusterGroup:
    active: {enabled: true, initialFailoverVersion: 0, rpcAddress: localhost:7933}
shardDistributorClient: {hostPort: "localhost:7943"}
shard-distributor-matching:
  peer_ttl: 3m
  namespaces:
    - namespace: cadence-matching-dev
      heartbeat_interval: 1s
      ttl_shard: 5m
      ttl_report: 30s
"#;
        let cfg = Config::from_yaml(yaml).unwrap();
        cfg.validate().unwrap();
        assert_eq!(cfg.shard_distributor_client.host_port, "localhost:7943");
        assert_eq!(
            cfg.shard_distributor_matching.peer_ttl_nanos,
            180_000_000_000
        );
        assert_eq!(cfg.shard_distributor_matching.namespaces.len(), 1);
        let namespace = &cfg.shard_distributor_matching.namespaces[0];
        assert_eq!(namespace.namespace, "cadence-matching-dev");
        assert_eq!(namespace.heartbeat_interval_nanos, 1_000_000_000);
        assert_eq!(namespace.ttl_shard_nanos, 300_000_000_000);
        assert_eq!(namespace.ttl_report_nanos, 30_000_000_000);
        assert_eq!(
            cfg.shard_distributor_matching.report_ttl_nanos(),
            30_000_000_000
        );
        assert_eq!(
            cfg.shard_distributor_matching.effective_peer_ttl_nanos(),
            180_000_000_000
        );
    }

    #[test]
    fn shard_distributor_matching_validation_handles_zero_one_and_multiple_namespaces() {
        let mut cfg = Config::development().unwrap();
        cfg.shard_distributor_matching.namespaces.clear();
        cfg.shard_distributor_client.host_port.clear();
        cfg.validate().unwrap();
        assert_eq!(
            cfg.shard_distributor_matching.report_ttl_nanos(),
            60_000_000_000
        );
        assert_eq!(
            cfg.shard_distributor_matching.effective_peer_ttl_nanos(),
            120_000_000_000
        );

        cfg.shard_distributor_matching.namespaces = vec![ShardDistributorNamespaceConfig {
            namespace: "matching".into(),
            heartbeat_interval_nanos: 1,
            ttl_shard_nanos: 0,
            ttl_report_nanos: 0,
        }];
        assert!(cfg
            .validate()
            .unwrap_err()
            .to_string()
            .contains("shardDistributorClient.hostPort"));
        cfg.shard_distributor_client.host_port = "localhost:7943".into();
        cfg.validate().unwrap();
        assert!(cfg
            .shard_distributor_matching
            .active(&cfg.shard_distributor_client));
        assert_eq!(
            cfg.shard_distributor_matching.report_ttl_nanos(),
            60_000_000_000
        );

        cfg.shard_distributor_matching
            .namespaces
            .push(ShardDistributorNamespaceConfig {
                namespace: "another".into(),
                heartbeat_interval_nanos: 1,
                ttl_shard_nanos: 0,
                ttl_report_nanos: 0,
            });
        assert!(
            cfg.validate().is_err(),
            "Matching only supports one namespace"
        );
    }

    #[test]
    fn shard_distributor_rejects_invalid_namespace_and_heartbeat_interval() {
        let mut cfg = Config::development().unwrap();
        cfg.shard_distributor_matching.namespaces[0].heartbeat_interval_nanos = 0;
        assert!(cfg
            .validate()
            .unwrap_err()
            .to_string()
            .contains("heartbeat_interval"));
        cfg.shard_distributor_matching.namespaces[0].heartbeat_interval_nanos = 1;
        cfg.shard_distributor_matching.namespaces[0]
            .namespace
            .clear();
        assert!(cfg
            .validate()
            .unwrap_err()
            .to_string()
            .contains("cannot be empty"));
    }

    #[test]
    fn history_shard_distributor_accepts_one_permanent_namespace() {
        let mut cfg = Config::development().unwrap();
        let yaml = r#"
shard-distributor-history:
  namespaces:
    - namespace: cadence-history
      heartbeat_interval: 1s
      ttl_report: 1m
"#;
        cfg.shard_distributor_history = Config::from_yaml(yaml).unwrap().shard_distributor_history;
        cfg.validate().unwrap();

        let mut namespace = cfg.shard_distributor_history.namespaces[0].clone();
        namespace.namespace = "other-history".into();
        cfg.shard_distributor_history.namespaces.push(namespace);
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "shard-distributor-history: exactly one namespace must be configured, got 2"
        );

        cfg.shard_distributor_history.namespaces.pop();
        cfg.shard_distributor_history.namespaces[0].ttl_shard_nanos = 300_000_000_000;
        assert_eq!(
            cfg.validate().unwrap_err().to_string(),
            "shard-distributor-history: ttl_shard must be 0 because history shards are permanent, got 5m0s"
        );
    }

    #[test]
    fn rejects_negative_shards() {
        let mut cfg = Config::default();
        cfg.persistence.num_history_shards = -1;
        assert!(cfg.validate().is_err());
    }

    #[test]
    fn ringpop_configuration_maps_defaults_validation_and_signed_values() {
        let mut cfg = Config::from_yaml("ringpop: {name: matching, bootstrapMode: HoStS, bootstrapHosts: [' x:1 ', 'x:1'], maxJoinDuration: 30s}").unwrap();
        assert_eq!(cfg.ringpop.bootstrap_mode, BootstrapMode::Hosts);
        assert_eq!(cfg.ringpop.bootstrap_hosts, [" x:1 ", "x:1"]);
        assert_eq!(cfg.ringpop.max_join_duration_nanos, 30_000_000_000);
        cfg.validate_ringpop().unwrap();
        let mut zero =
            Config::from_yaml("ringpop: {name: x, bootstrapMode: file, bootstrapFile: seeds.json}")
                .unwrap();
        zero.validate_ringpop().unwrap();
        assert_eq!(zero.ringpop.max_join_duration_nanos, 10_000_000_000);
        let mut negative = Config::from_yaml(
            "ringpop: {name: x, bootstrapMode: hosts, bootstrapHosts: [a], maxJoinDuration: -2ms}",
        )
        .unwrap();
        negative.validate_ringpop().unwrap();
        assert_eq!(negative.ringpop.max_join_duration_nanos, -2_000_000);
        let err = Config::from_yaml("ringpop: {name: x, bootstrapMode: custom}")
            .unwrap()
            .ringpop;
        assert!(err
            .clone()
            .validate()
            .unwrap_err()
            .to_string()
            .contains("custom is not supported"));
        let missing = Config::from_yaml("ringpop: {name: x, bootstrapMode: hosts}")
            .unwrap()
            .ringpop;
        assert!(missing
            .clone()
            .validate()
            .unwrap_err()
            .to_string()
            .contains("boostrap hosts"));
        assert!(Config::from_yaml("ringpop: {name: x, bootstrapMode: weird}").is_err());
    }

    #[test]
    fn metrics_configuration_preserves_single_reporter_selection() {
        let parsed = Config::from_yaml(
            "services: {matching: {metrics: {prefix: cadence, reportingInterval: 250ms, tags: {zone: west}, statsd: {hostPort: ''}}}}",
        )
        .unwrap();
        let parsed = &parsed.services["matching"].metrics;
        assert_eq!(parsed.prefix, "cadence");
        assert_eq!(parsed.reporting_interval_nanos, 250_000_000);
        assert_eq!(parsed.tags.get("zone").map(String::as_str), Some("west"));
        parsed.validate().unwrap();
        let multiple =
            Config::from_yaml("services: {matching: {metrics: {statsd: {hostPort: '127.0.0.1:8125'}, prometheus: {}}}}")
                .unwrap();
        assert!(multiple.services["matching"]
            .metrics
            .validate()
            .unwrap_err()
            .to_string()
            .contains("more than one reporter"));
        let empty_statsd_plus_prom = Config::from_yaml(
            "services: {matching: {metrics: {statsd: {hostPort: ''}, prometheus: {}}}}",
        )
        .unwrap();
        empty_statsd_plus_prom.services["matching"]
            .metrics
            .validate()
            .unwrap();
        let m3_plus_empty_statsd = Config::from_yaml(
            "services: {matching: {metrics: {m3: {hostPort: '127.0.0.1:8125', service: cadence, env: dev}, statsd: {hostPort: ''}}}}",
        )
        .unwrap();
        assert!(m3_plus_empty_statsd.services["matching"]
            .metrics
            .validate()
            .is_err());
    }

    #[test]
    fn frontend_persistence_roles_select_go_default_and_visibility_stores() {
        let mut persistence: PersistenceConfig = serde_yaml::from_str(
            "defaultStore: primary\nvisibilityStore: visibility\ndatastores:\n  primary: {sql: {pluginName: sqlite, databaseName: primary.db}}\n  visibility: {sql: {pluginName: postgres, databaseName: visibility, connectAddr: 'localhost:5432'}}\n",
        )
        .unwrap();
        assert_eq!(
            persistence.store_name_for(PersistenceStoreRole::Default),
            Ok(Some("primary"))
        );
        for role in [
            PersistenceStoreRole::Domain,
            PersistenceStoreRole::Metadata,
            PersistenceStoreRole::History,
            PersistenceStoreRole::Execution,
        ] {
            assert_eq!(persistence.store_name_for(role), Ok(Some("primary")));
            assert!(persistence
                .datastore_for(role)
                .unwrap()
                .unwrap()
                .sql
                .is_some());
        }
        assert_eq!(
            persistence.store_name_for(PersistenceStoreRole::Visibility),
            Ok(Some("visibility"))
        );
        assert_eq!(
            persistence
                .datastore_for(PersistenceStoreRole::Visibility)
                .unwrap()
                .unwrap()
                .sql
                .as_ref()
                .unwrap()
                .plugin_name,
            "postgres"
        );

        persistence.visibility_store.clear();
        persistence.advanced_visibility_store = "other".into();
        assert_eq!(
            persistence.store_name_for(PersistenceStoreRole::Visibility),
            Ok(None)
        );

        let cassandra: PersistenceConfig = serde_yaml::from_str(
            "defaultStore: primary\ndatastores:\n  primary: {nosql: {pluginName: cassandra, hosts: '127.0.0.1'}}\n",
        )
        .unwrap();
        for role in [
            PersistenceStoreRole::Domain,
            PersistenceStoreRole::Metadata,
            PersistenceStoreRole::History,
            PersistenceStoreRole::Execution,
        ] {
            assert_eq!(cassandra.store_name_for(role), Ok(Some("primary")));
            assert_eq!(
                cassandra
                    .datastore_for(role)
                    .unwrap()
                    .unwrap()
                    .nosql
                    .as_ref()
                    .unwrap()
                    .plugin_name,
                "cassandra"
            );
        }
    }

    #[test]
    fn frontend_persistence_selection_keeps_go_literal_store_names_and_errors() {
        let mut persistence: PersistenceConfig = serde_yaml::from_str(
            "defaultStore: ' primary '\nvisibilityStore: visibility\ndatastores:\n  primary: {sql: {pluginName: sqlite, databaseName: primary.db}}\n  visibility: {sql: {pluginName: sqlite, databaseName: visibility.db}}\n",
        )
        .unwrap();
        assert!(persistence
            .store_name_for(PersistenceStoreRole::Default)
            .unwrap_err()
            .contains("\" primary \""));
        persistence.default_store.clear();
        assert!(persistence
            .store_name_for(PersistenceStoreRole::Default)
            .unwrap_err()
            .contains("defaultStore"));
        assert_eq!(
            persistence.store_name_for(PersistenceStoreRole::Visibility),
            Ok(Some("visibility"))
        );
        persistence.visibility_store.clear();
        assert_eq!(
            persistence.store_name_for(PersistenceStoreRole::Visibility),
            Ok(None)
        );
    }
}
