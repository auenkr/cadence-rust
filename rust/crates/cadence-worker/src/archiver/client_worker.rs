//! Go `archiver/client_worker.go` and `service.go startArchiver`: one SDK
//! worker on `cadence-system` / `cadence-archival-tl`.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use cadence_common::archiver::FilestoreWriterConfig;
use cadence_common::cloud_archiver::{CloudBackends, GcsConfig, S3Config};

use crate::archiver::activities::{self, ArchiveTargetConfig, BootstrapContainer};
use crate::archiver::workflow::{archival_workflow, ArchiverWorkflowConfig, DeleteHistoryFn};
use crate::archiver::{
    ARCHIVE_VISIBILITY_ACTIVITY_TYPE, TASK_LIST, UPLOAD_ACTIVITY_TYPE, WORKFLOW_TYPE,
};
use crate::dynconfig::WorkerDynamicConfig;
use crate::sdk::features::LocalFailure;

/// Static `archival:` section (Go `config.Archival`) parts the worker needs.
#[derive(Debug, Clone, Default)]
pub struct ArchivalSection {
    pub history_status: String,
    history: ProviderConfig,
    visibility: ProviderConfig,
}

#[derive(Debug, Clone, Default)]
struct ProviderConfig {
    filestore: Option<Result<FilestoreWriterConfig, cadence_common::archiver::ArchiverError>>,
    s3: Option<S3Config>,
    gcs: Option<GcsConfig>,
}

impl ArchivalSection {
    pub fn from_yaml(value: Option<&serde_yaml::Value>) -> Self {
        let Some(root) = value else {
            return Self::default();
        };
        let history = root.get("history");
        Self {
            history_status: history.map_or_else(String::new, |h| config_string(h, "status")),
            history: ProviderConfig::from_yaml(history),
            visibility: ProviderConfig::from_yaml(root.get("visibility")),
        }
    }
}

fn config_string(node: &serde_yaml::Value, key: &str) -> String {
    node.get(key)
        .and_then(serde_yaml::Value::as_str)
        .unwrap_or_default()
        .to_owned()
}

impl ProviderConfig {
    fn from_yaml(section: Option<&serde_yaml::Value>) -> Self {
        let Some(map) = section.and_then(|s| s.get("provider")) else {
            return Self::default();
        };
        Self {
            filestore: map.get("filestore").map(|n| {
                FilestoreWriterConfig::new(
                    &config_string(n, "fileMode"),
                    &config_string(n, "dirMode"),
                )
            }),
            s3: map.get("s3store").map(|n| S3Config {
                region: config_string(n, "region"),
                endpoint: Some(config_string(n, "endpoint")).filter(|e| !e.is_empty()),
                force_path_style: n
                    .get("s3ForcePathStyle")
                    .and_then(serde_yaml::Value::as_bool)
                    .unwrap_or(false),
            }),
            gcs: map.get("gstorage").map(|n| GcsConfig {
                credentials_path: config_string(n, "credentialsPath"),
            }),
        }
    }

    fn build(self) -> ArchiveTargetConfig {
        ArchiveTargetConfig {
            filestore: self.filestore,
            cloud: CloudBackends::new(
                self.s3,
                self.gcs,
                &cadence_service_core::cloud_store::HttpStoreFactory,
            ),
        }
    }
}

/// Go `ArchivalMetadata.GetHistoryConfig().ClusterConfiguredForArchival()`:
/// static status enabled and dynamic `system.historyArchivalStatus` enabled.
pub fn cluster_configured_for_archival(
    section: &ArchivalSection,
    dynamic: &WorkerDynamicConfig,
) -> bool {
    let norm = |s: &str| s.trim().to_lowercase();
    if norm(&section.history_status) != "enabled" {
        return false;
    }
    norm(&dynamic.string("system.historyArchivalStatus", "enabled")) == "enabled"
}

struct DynWorkflowConfig(WorkerDynamicConfig);

impl ArchiverWorkflowConfig for DynWorkflowConfig {
    fn archiver_concurrency(&self) -> i64 {
        self.0.int("worker.ArchiverConcurrency", 50)
    }
    fn archivals_per_iteration(&self) -> i64 {
        self.0.int("worker.ArchivalsPerIteration", 1000)
    }
    fn time_limit_per_archival_iteration(&self) -> Duration {
        self.0.duration(
            "worker.TimeLimitPerArchivalIteration",
            Duration::from_secs(15 * 24 * 3600),
        )
    }
}

/// Go `NewClientWorker(...).Start()`.
pub fn start(
    section: ArchivalSection,
    stores: &crate::persistence::WorkerStores,
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &WorkerDynamicConfig,
    metrics: crate::metrics::Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let d = dynamic.clone();
    let container = BootstrapContainer {
        history_v2: stores.history_v2.clone(),
        history_nodes: stores.history_nodes.clone(),
        history: section.history.build(),
        visibility: section.visibility.build(),
        allow_incomplete: Arc::new(move || d.bool("worker.AllowArchivingIncompleteHistory", false)),
        metrics,
    };

    let mut workflows = crate::sdk::registry::Registry::default();
    let wf_config = Arc::new(DynWorkflowConfig(dynamic.clone()));
    let wf_container = container.clone();
    workflows.register_workflow(WORKFLOW_TYPE, move |ctx, input| {
        let config = wf_config.clone();
        let c = wf_container.clone();
        let sink = c.metrics.clone();
        let delete: DeleteHistoryFn = Rc::new(move |request| {
            let handle = tokio::runtime::Handle::current();
            tokio::task::block_in_place(|| {
                handle.block_on(activities::delete_history_activity(&c, request))
            })
            .map_err(|reason| LocalFailure {
                reason,
                details: Vec::new(),
            })
        });
        async move { archival_workflow(ctx, input, config.as_ref(), delete, sink).await }
    });

    let mut acts = crate::sdk::activity::ActivityRegistry::default();
    let c = container.clone();
    acts.register(UPLOAD_ACTIVITY_TYPE, move |ctx, input| {
        activities::upload_history_activity(c.clone(), ctx, input)
    });
    let c = container.clone();
    acts.register(ARCHIVE_VISIBILITY_ACTIVITY_TYPE, move |_ctx, input| {
        activities::archive_visibility_activity(c.clone(), input)
    });
    acts.register(crate::archiver::DELETE_ACTIVITY_TYPE, move |_ctx, input| {
        activities::delete_history_remote(container.clone(), input)
    });
    crate::service::spawn_worker(
        client,
        crate::workercommon::SYSTEM_DOMAIN,
        TASK_LIST,
        workflows,
        acts,
        identity,
        stop,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn archival_section_reads_status_and_providers() {
        let y: serde_yaml::Value = serde_yaml::from_str(
            "history:\n  status: enabled\n  provider:\n    filestore:\n      fileMode: '0600'\n      dirMode: '0700'\n    s3store:\n      region: us-east-1\nvisibility:\n  status: enabled\n  provider:\n    s3store:\n      region: us-west-2\n",
        )
        .unwrap();
        let s = ArchivalSection::from_yaml(Some(&y));
        assert_eq!(s.history_status, "enabled");
        let writer = s.history.filestore.as_ref().unwrap().as_ref().unwrap();
        assert_eq!((writer.file_mode, writer.dir_mode), (0o600, 0o700));
        assert!(s.visibility.filestore.is_none());
        assert_eq!(s.history.s3.as_ref().unwrap().region, "us-east-1");
        assert_eq!(s.visibility.s3.as_ref().unwrap().region, "us-west-2");
        let dynamic = WorkerDynamicConfig::default();
        assert!(cluster_configured_for_archival(&s, &dynamic));
        assert!(!cluster_configured_for_archival(
            &ArchivalSection::default(),
            &dynamic
        ));
    }
}
