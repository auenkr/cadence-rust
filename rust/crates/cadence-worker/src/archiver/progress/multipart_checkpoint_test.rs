use std::cell::RefCell;
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use cadence_common::archiver::{
    parse_uri, ArchiveHistoryRequest, ArchiverError, GetHistoryRequest, HistoryBatchSource,
};
use cadence_common::cloud_archiver::{
    gcs_archive_history, gcs_get_history, s3_archive_history, s3_get_history, ArchiveOptions,
    CloudStoreFactory, GcsConfig, S3Config,
};
use cadence_service_core::cloud_store::HttpStoreFactory;
use serde_json::{json, Value};

use super::{ArchiveProgress, Checkpoint, ProgressManager};

struct RetryCheckpoint {
    gcs: bool,
    incoming: Vec<u8>,
    outgoing: Mutex<Vec<Vec<u8>>>,
}

impl RetryCheckpoint {
    fn from_seed(dir: &Path, gcs: bool) -> Arc<Self> {
        Arc::new(Self {
            gcs,
            incoming: fs::read(dir.join("go-checkpoint.json")).unwrap(),
            outgoing: Mutex::default(),
        })
    }

    fn assert_finished(&self, dir: &Path) {
        let outgoing = self.outgoing.lock().unwrap();
        assert_eq!(outgoing.len(), 1);
        let finished = Checkpoint::decode(&outgoing[0], self.gcs).unwrap();
        assert_eq!(finished.batch_idx, 2);
        assert_eq!(
            finished.iterator_state.as_deref(),
            Some(br#"{"NextEventID":0,"FinishedIteration":true}"#.as_slice())
        );
        fs::write(dir.join("rust-checkpoint.json"), &outgoing[0]).unwrap();
    }
}

impl ProgressManager for RetryCheckpoint {
    fn has_progress(&self) -> bool {
        true
    }

    fn load_progress(&self) -> Result<ArchiveProgress, String> {
        Checkpoint::decode(&self.incoming, self.gcs)
    }

    fn record_progress(&self, progress: &ArchiveProgress) -> Result<(), String> {
        let payload = Checkpoint::encode(progress, self.gcs).map_err(|error| error.to_string())?;
        self.outgoing.lock().unwrap().push(payload);
        Ok(())
    }
}

struct HistoryFixture<'a> {
    batches: &'a [Value],
    reads: RefCell<Vec<i64>>,
}

impl HistoryBatchSource for HistoryFixture<'_> {
    fn read_all(&self, _: &ArchiveHistoryRequest) -> Result<Option<Vec<Value>>, ArchiverError> {
        panic!("archival history must be read from the checkpoint cursor");
    }

    fn read_page(
        &self,
        _: &ArchiveHistoryRequest,
        first_event_id: i64,
    ) -> Result<Vec<Value>, ArchiverError> {
        self.reads.borrow_mut().push(first_event_id);
        assert_ne!(first_event_id, 1, "resume restarted at the first event");
        match first_event_id {
            2 => Ok(self.batches[1..].to_vec()),
            3 => Err(ArchiverError::EntityNotExists(
                "end of fixture history".into(),
            )),
            _ => panic!("unexpected history cursor {first_event_id}"),
        }
    }
}

#[test]
#[ignore = "requires the Go checkpoint seed and the CI S3 backend"]
fn resume_go_multipart_checkpoint_in_s3() {
    let dir = PathBuf::from(env::var_os("CADENCE_MULTIPART_DIR").unwrap());
    let bucket = env::var("CADENCE_S3_BUCKET").unwrap();
    let region = "us-east-1";
    let uri = parse_uri(&format!("s3://{bucket}/checkpoint")).unwrap();
    let store = HttpStoreFactory
        .s3(&S3Config {
            region: region.into(),
            endpoint: Some(env::var("CADENCE_MULTIPART_S3_ENDPOINT").unwrap()),
            force_path_style: true,
        })
        .unwrap();
    let expected: Vec<Value> =
        serde_json::from_slice(&fs::read(dir.join("expected-history.json")).unwrap()).unwrap();
    let progress = RetryCheckpoint::from_seed(&dir, false);
    let history = HistoryFixture {
        batches: &expected,
        reads: RefCell::default(),
    };
    let request = ArchiveHistoryRequest {
        domain_id: "domain".into(),
        domain_name: "domain-name".into(),
        workflow_id: "workflow".into(),
        run_id: "run".into(),
        next_event_id: 3,
        close_failover_version: 7,
        ..Default::default()
    };

    let prefix = "checkpoint/domain/history/workflow/run/7/";
    let first_key = format!("{prefix}0");
    let last_key = format!("{prefix}1");
    assert_eq!(
        store.list_all(&bucket, prefix).unwrap().as_slice(),
        std::slice::from_ref(&first_key)
    );
    let first_part = store.get_object(&bucket, &first_key).unwrap();
    let first_blob: Value = serde_json::from_slice(&first_part).unwrap();
    assert_eq!(first_blob["header"]["is_last"], json!(false));
    assert_eq!(first_blob["header"]["first_event_id"], json!(1));
    assert_eq!(first_blob["header"]["last_event_id"], json!(1));

    s3_archive_history(
        store.as_ref(),
        region,
        &uri,
        &request,
        &history,
        &ArchiveOptions {
            progress_manager: Some(progress.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(history.reads.into_inner(), [2, 3]);
    progress.assert_finished(&dir);

    let mut keys = store.list_all(&bucket, prefix).unwrap();
    keys.sort();
    assert_eq!(keys, [first_key.clone(), last_key.clone()]);
    assert_eq!(store.get_object(&bucket, &first_key).unwrap(), first_part);
    let last_blob: Value =
        serde_json::from_slice(&store.get_object(&bucket, &last_key).unwrap()).unwrap();
    assert_eq!(last_blob["header"]["is_last"], json!(true));
    assert_eq!(last_blob["header"]["first_event_id"], json!(2));
    assert_eq!(last_blob["header"]["last_event_id"], json!(2));

    let mut read = GetHistoryRequest {
        domain_id: request.domain_id,
        workflow_id: request.workflow_id,
        run_id: request.run_id,
        close_failover_version: Some(7),
        page_size: 1,
        next_page_token: Vec::new(),
    };
    let mut first = s3_get_history(store.as_ref(), region, &uri, &read).unwrap();
    assert!(!first.next_page_token.is_empty());
    read.next_page_token = first.next_page_token;
    let last = s3_get_history(store.as_ref(), region, &uri, &read).unwrap();
    assert!(last.next_page_token.is_empty());
    first.history_batches.extend(last.history_batches);
    assert_eq!(first.history_batches, expected);
    println!("resumed at event 2, preserved part 0, and read both complete history batches");
}

#[test]
#[ignore = "requires the Go checkpoint seed and the CI GCS emulator"]
fn resume_go_multipart_checkpoint_in_gcs() {
    let dir = PathBuf::from(env::var_os("CADENCE_MULTIPART_DIR").unwrap());
    let bucket = env::var("CADENCE_GCS_BUCKET").unwrap();
    let uri = parse_uri(&format!("gs://{bucket}/checkpoint")).unwrap();
    let store = HttpStoreFactory
        .gcs(&GcsConfig {
            credentials_path: String::new(),
        })
        .unwrap();
    let expected: Vec<Value> =
        serde_json::from_slice(&fs::read(dir.join("expected-history.json")).unwrap()).unwrap();
    let [first_key, last_key]: [String; 2] =
        serde_json::from_slice(&fs::read(dir.join("gcs-object-keys.json")).unwrap()).unwrap();
    let progress = RetryCheckpoint::from_seed(&dir, true);
    let history = HistoryFixture {
        batches: &expected,
        reads: RefCell::default(),
    };
    let request = ArchiveHistoryRequest {
        domain_id: "domain".into(),
        domain_name: "domain-name".into(),
        workflow_id: "workflow".into(),
        run_id: "run".into(),
        next_event_id: 3,
        close_failover_version: 7,
        ..Default::default()
    };
    assert_eq!(
        store.list_all(&bucket, "checkpoint/").unwrap().as_slice(),
        std::slice::from_ref(&first_key)
    );
    let first_part = store.get_object(&bucket, &first_key).unwrap();
    let first_batches: Vec<Value> = serde_json::from_slice(&first_part).unwrap();
    assert_eq!(first_batches, expected[..1]);

    gcs_archive_history(
        store.as_ref(),
        &uri,
        &request,
        &history,
        &ArchiveOptions {
            progress_manager: Some(progress.clone()),
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(history.reads.into_inner(), [2, 3]);
    progress.assert_finished(&dir);
    let mut keys = store.list_all(&bucket, "checkpoint/").unwrap();
    keys.sort();
    assert_eq!(keys, [first_key.clone(), last_key]);
    assert_eq!(store.get_object(&bucket, &first_key).unwrap(), first_part);

    let mut read = GetHistoryRequest {
        domain_id: request.domain_id,
        workflow_id: request.workflow_id,
        run_id: request.run_id,
        close_failover_version: Some(7),
        page_size: 1,
        next_page_token: Vec::new(),
    };
    let first = gcs_get_history(store.as_ref(), &uri, &read).unwrap();
    assert_eq!(first.history_batches, expected[..1]);
    assert!(!first.next_page_token.is_empty());
    read.next_page_token = first.next_page_token;
    let last = gcs_get_history(store.as_ref(), &uri, &read).unwrap();
    assert_eq!(last.history_batches, expected[1..]);
    assert!(last.next_page_token.is_empty());
    println!("resumed Go GCS checkpoint at event 2, preserved part 0, and read both pages");
}
