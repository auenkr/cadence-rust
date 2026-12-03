//! Go `archiver/client_worker.go` and `service.go startArchiver`: one SDK
//! worker on `cadence-system` / `cadence-archival-tl`.

use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use crate::archiver::activities::{self, BootstrapContainer};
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
    pub provider_keys: Vec<String>,
    pub s3: Option<cadence_common::cloud_archiver::S3Config>,
    pub gcs: Option<cadence_common::cloud_archiver::GcsConfig>,
}

impl ArchivalSection {
    pub fn from_yaml(value: Option<&serde_yaml::Value>) -> Self {
        let mut out = Self::default();
        let Some(root) = value else { return out };
        let s = |n: &serde_yaml::Value, k: &str| {
            n.get(k)
                .and_then(serde_yaml::Value::as_str)
                .unwrap_or_default()
                .to_owned()
        };
        if let Some(h) = root.get("history") {
            out.history_status = s(h, "status");
        }
        for kind in ["history", "visibility"] {
            let Some(map) = root
                .get(kind)
                .and_then(|k| k.get("provider"))
                .and_then(serde_yaml::Value::as_mapping)
            else {
                continue;
            };
            for key in map.keys().filter_map(serde_yaml::Value::as_str) {
                if !out.provider_keys.iter().any(|k| k == key) {
                    out.provider_keys.push(key.to_owned());
                }
            }
            if let Some(n) = map.get("s3store").filter(|_| out.s3.is_none()) {
                out.s3 = Some(cadence_common::cloud_archiver::S3Config {
                    region: s(n, "region"),
                    endpoint: Some(s(n, "endpoint")).filter(|e| !e.is_empty()),
                    force_path_style: n
                        .get("s3ForcePathStyle")
                        .and_then(serde_yaml::Value::as_bool)
                        .unwrap_or(false),
                });
            }
            if let Some(n) = map.get("gstorage").filter(|_| out.gcs.is_none()) {
                out.gcs = Some(cadence_common::cloud_archiver::GcsConfig {
                    credentials_path: s(n, "credentialsPath"),
                });
            }
        }
        out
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
    svc: &cadence_service_core::config::Config,
    stores: &crate::persistence::WorkerStores,
    client: crate::client::CadenceClient,
    identity: &str,
    dynamic: &WorkerDynamicConfig,
    metrics: crate::metrics::Sink,
    stop: &tokio::sync::watch::Receiver<bool>,
) -> Vec<tokio::task::JoinHandle<()>> {
    let section = ArchivalSection::from_yaml(svc.archival.as_ref());
    let provider = cadence_common::archiver::ArchiverProvider::new(section.provider_keys.clone())
        .with_cloud(cadence_common::cloud_archiver::CloudBackends::new(
            section.s3.clone(),
            section.gcs.clone(),
            &cadence_service_core::cloud_store::HttpStoreFactory,
        ));
    let d = dynamic.clone();
    let container = BootstrapContainer {
        history_v2: stores.history_v2.clone(),
        history_nodes: stores.raw.history_node_store.clone(),
        provider: Arc::new(provider),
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
    acts.register(UPLOAD_ACTIVITY_TYPE, move |_ctx, input| {
        activities::upload_history_activity(c.clone(), input)
    });
    let c = container;
    acts.register(ARCHIVE_VISIBILITY_ACTIVITY_TYPE, move |_ctx, input| {
        activities::archive_visibility_activity(c.clone(), input)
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
            "history:\n  status: enabled\n  provider:\n    filestore: {}\nvisibility:\n  status: enabled\n  provider:\n    filestore: {}\n",
        )
        .unwrap();
        let s = ArchivalSection::from_yaml(Some(&y));
        assert_eq!(s.history_status, "enabled");
        assert_eq!(s.provider_keys, ["filestore"]);
        let dynamic = WorkerDynamicConfig::default();
        assert!(cluster_configured_for_archival(&s, &dynamic));
        assert!(!cluster_configured_for_archival(
            &ArchivalSection::default(),
            &dynamic
        ));
    }
}
