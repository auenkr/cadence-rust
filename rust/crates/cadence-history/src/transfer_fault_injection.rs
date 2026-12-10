//! Fault checkpoints for the isolated transfer recovery gate.
use std::path::Path;
use std::time::Duration;

pub(crate) async fn checkpoint(
    phase: &str,
    shard_id: i32,
    task_id: i64,
    schedule_id: i64,
    workflow_id: &str,
    run_id: &str,
) {
    let Ok(probe) = std::env::var("CADENCE_TRANSFER_FAULT") else {
        return;
    };
    let fence = probe == "fence" && phase == "commit";
    if (!fence && probe != phase) || schedule_id <= 2 {
        return;
    }
    let marker = Path::new("/cadence-data/transfer-fault.json");
    if marker.exists() {
        return;
    }
    let pending_marker = marker.with_extension("pending");
    let evidence = serde_json::json!({
        "phase": probe,
        "shard_id": shard_id,
        "task_id": task_id,
        "schedule_id": schedule_id,
        "workflow_id": workflow_id,
        "run_id": run_id,
    });
    std::fs::write(&pending_marker, evidence.to_string()).expect("write transfer fault marker");
    std::fs::rename(pending_marker, marker).expect("publish transfer fault marker");
    if fence {
        let resume = marker.with_extension("resume");
        while !resume.exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    } else {
        std::future::pending::<()>().await;
    }
}
