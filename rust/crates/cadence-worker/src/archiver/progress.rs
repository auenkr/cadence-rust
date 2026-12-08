//! Cloud history iterator checkpoints stored in Cadence activity heartbeats.

use base64::engine::general_purpose::STANDARD;
use base64::Engine;
use cadence_common::archiver::GCLOUD_SCHEME;
use cadence_common::cloud_archiver::{ArchiveProgress, ProgressManager};
use serde::{Deserialize, Serialize};

use crate::sdk::{activity::ActivityContext, converter};

/// Go s3store `uploadProgress` and gcloud `progress` use different index
/// fields but both encode the iterator state as a JSON base64 byte slice.
#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "PascalCase", default)]
struct Checkpoint {
    #[serde(skip_serializing_if = "Option::is_none")]
    batch_idx: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    current_page_number: Option<usize>,
    iterator_state: Option<String>,
}

impl Checkpoint {
    fn encode(progress: &ArchiveProgress, gcs: bool) -> Result<Vec<u8>, serde_json::Error> {
        converter::encode(&Self {
            batch_idx: (!gcs).then_some(progress.batch_idx),
            current_page_number: gcs.then_some(progress.batch_idx),
            iterator_state: progress.iterator_state.as_ref().map(|s| STANDARD.encode(s)),
        })
    }

    fn decode(data: &[u8], gcs: bool) -> Result<ArchiveProgress, String> {
        let decoded: Self = converter::decode(data).map_err(|e| e.to_string())?;
        let index = if gcs {
            decoded.current_page_number
        } else {
            decoded.batch_idx
        };
        let iterator_state = decoded
            .iterator_state
            .map(|state| STANDARD.decode(state))
            .transpose()
            .map_err(|e| e.to_string())?;
        Ok(ArchiveProgress {
            batch_idx: index.unwrap_or_default(),
            iterator_state,
        })
    }
}

pub(super) struct HeartbeatProgress {
    ctx: ActivityContext,
    runtime: tokio::runtime::Handle,
    gcs: bool,
}

impl HeartbeatProgress {
    pub(super) fn new(ctx: ActivityContext, scheme: &str) -> Self {
        Self {
            ctx,
            runtime: tokio::runtime::Handle::current(),
            gcs: scheme == GCLOUD_SCHEME,
        }
    }
}

impl ProgressManager for HeartbeatProgress {
    fn has_progress(&self) -> bool {
        self.ctx.info.heartbeat_details.is_some()
    }

    fn load_progress(&self) -> Result<ArchiveProgress, String> {
        let input = self
            .ctx
            .info
            .heartbeat_details
            .as_deref()
            .ok_or("no progress information in the context")?;
        Checkpoint::decode(input, self.gcs)
    }

    fn record_progress(&self, progress: &ArchiveProgress) -> Result<(), String> {
        let data = Checkpoint::encode(progress, self.gcs).map_err(|e| e.to_string())?;
        // The cloud writer invokes this from spawn_blocking after each part.
        if let Err(e) = self.runtime.block_on(self.ctx.record_heartbeat(Some(data))) {
            eprintln!("archiver: could not record upload progress: {e}");
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn heartbeat_checkpoints_use_the_go_backend_fields() {
        let progress = ArchiveProgress {
            batch_idx: 3,
            iterator_state: Some(b"{}".to_vec()),
        };
        for (gcs, expected) in [
            (false, "{\"BatchIdx\":3,\"IteratorState\":\"e30=\"}\n"),
            (
                true,
                "{\"CurrentPageNumber\":3,\"IteratorState\":\"e30=\"}\n",
            ),
        ] {
            assert_eq!(
                Checkpoint::encode(&progress, gcs).unwrap(),
                expected.as_bytes()
            );
            assert_eq!(
                Checkpoint::decode(expected.as_bytes(), gcs).unwrap(),
                progress
            );
        }
    }
}

#[cfg(test)]
mod multipart_checkpoint_test;
