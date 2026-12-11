// Compiled only inside the pinned native History replay's test module.
use std::cell::Cell;
use std::io::Write;

use cadence_persistence::history_contract as pc;

use super::*;

type Fence = (i64, i64, std::collections::BTreeMap<pc::HistoryTaskCategory, Vec<pc::Task>>);
thread_local! {
    static CAPTURE: Cell<bool> = const { Cell::new(false) };
    static FENCE: Cell<Option<Fence>> = const { Cell::new(None) };
}

pub(in crate::wiring::assembly) fn create(request: &pc::CreateWorkflowExecutionRequest) {
    CAPTURE.with(|capture| {
        if capture.get() {
            assert!(matches!(request.mode, pc::CreateWorkflowMode::BrandNew));
            record(request.range_id, 0, &request.new_workflow_snapshot.tasks_by_category);
        }
    });
}

pub(in crate::wiring::assembly) fn update(request: &pc::UpdateWorkflowExecutionRequest) {
    CAPTURE.with(|capture| {
        if capture.get() {
            assert!(matches!(request.mode, pc::UpdateWorkflowMode::UpdateCurrent));
            assert!(request.new_workflow_snapshot.is_none());
            let mutation = &request.update_workflow_mutation;
            record(request.range_id, mutation.condition, &mutation.tasks_by_category);
        }
    });
}

fn record(range: i64, condition: i64, tasks: &std::collections::BTreeMap<pc::HistoryTaskCategory, Vec<pc::Task>>) {
    FENCE.with(|fence| assert!(fence.replace(Some((range, condition, tasks.clone()))).is_none()));
}

fn number(out: &mut Vec<u8>, n: i64) {
    out.extend_from_slice(&n.to_le_bytes());
}

fn bytes(out: &mut Vec<u8>, data: &[u8]) {
    number(out, data.len().try_into().unwrap());
    out.extend_from_slice(data);
}

fn blob(out: &mut Vec<u8>, value: &pc::DataBlob) {
    bytes(out, value.encoding.as_bytes());
    bytes(out, &value.data);
}

fn export_step(h: &Harness, wf: &str, run: &str, out: &mut Vec<u8>) {
    let (range, condition, tasks) = FENCE.with(Cell::take).unwrap();
    let nodes = h.history.nodes.lock().unwrap();
    let node = nodes.last().unwrap();
    let snap = h.execs.snapshot(wf, run).unwrap();
    let current = h.execs.current_run(wf).unwrap();
    assert_eq!(current.run_id, run);
    assert_eq!(node.shard_id, h.core.shard.shard_id());
    assert_eq!(range, h.core.shard.range_id());
    let row = snapshot_to_execution_row(&snap, node.shard_id, Encoding::ThriftRW).unwrap();
    let mut append = Vec::new();
    bytes(&mut append, node.tree_id.as_bytes());
    bytes(&mut append, node.branch_id.as_bytes());
    number(&mut append, node.transaction_id);
    number(&mut append, i64::from(node.is_new_branch));
    bytes(&mut append, node.info.as_bytes());
    number(&mut append, node.current_timestamp_unix_nanos);
    assert!(node.ancestors.is_empty());
    blob(&mut append, &node.data);

    let mut mutation = Vec::new();
    number(&mut mutation, row.last_write_version);
    number(&mut mutation, snap.start_version);
    number(&mut mutation, current.state.into());
    number(&mut mutation, current.close_status.into());
    bytes(&mut mutation, current.create_request_id.as_bytes());
    bytes(&mut mutation, row.data_encoding.as_bytes());
    bytes(&mut mutation, &row.data);
    number(&mut mutation, snap.activity_infos.len().try_into().unwrap());
    for activity in &snap.activity_infos {
        number(&mut mutation, activity.key);
        blob(&mut mutation, &activity.value);
    }
    number(&mut mutation, snap.workflow_timer_tasks.len().try_into().unwrap());
    for task in &snap.workflow_timer_tasks {
        number(&mut mutation, task.task_id);
        number(&mut mutation, task.version);
    }
    number(&mut mutation, snap.workflow_requests.len().try_into().unwrap());
    for request in &snap.workflow_requests {
        bytes(&mut mutation, request.request_id.as_bytes());
        number(&mut mutation, request.version);
        number(&mut mutation, request.request_type.into());
        blob(&mut mutation, &request.data);
    }
    assert!(snap.activity_heartbeats.is_empty());
    assert!(snap.timer_infos.is_empty());
    assert!(snap.child_execution_infos.is_empty());
    assert!(snap.request_cancel_infos.is_empty());
    assert!(snap.signal_infos.is_empty());
    assert!(snap.semaphore_infos.is_empty());
    assert!(snap.signal_requested_ids.is_empty());
    assert!(snap.buffered_events.is_empty());

    let mut task_rows = Vec::new();
    for (category, tasks) in tasks {
        for task in tasks {
            number(&mut task_rows, task.task_id);
            number(&mut task_rows, category.category_id.into());
            number(&mut task_rows, category.category_type.into());
            number(&mut task_rows, task.task_type.into());
            number(&mut task_rows, task.visibility_timestamp_unix_nanos);
            blob(&mut task_rows, &task.data);
        }
    }

    number(out, range);
    number(out, condition);
    number(out, node.node_id);
    number(out, row.next_event_id);
    out.extend_from_slice(&row.key.domain_id);
    out.extend_from_slice(&row.key.run_id);
    bytes(out, row.key.workflow_id.as_bytes());
    bytes(out, &append);
    bytes(out, &mutation);
    bytes(out, &task_rows);
}

#[test]
fn export_journal_fixtures() {
    let directory = std::env::var_os("JOURNAL_FIXTURES").unwrap();
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    for echo in &fixtures() {
        verify(echo);
        let h = echo.harness();
        let mut output = b"echo-v1\0".to_vec();
        CAPTURE.with(|capture| capture.set(true));
        rt.block_on(echo.play(
            &h,
            |_, run| export_step(&h, &echo.capture.workflow_id, run, &mut output),
            false,
        ));
        CAPTURE.with(|capture| capture.set(false));
        let path = std::path::Path::new(&directory).join(format!("{}.bin", echo.route()));
        std::fs::File::create(path).unwrap().write_all(&output).unwrap();
    }
}
