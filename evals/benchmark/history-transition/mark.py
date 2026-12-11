"""Add frame-pointer attribution boundaries to a disposable hosted checkout."""
from pathlib import Path


def edit(path, replacements):
    contents = path.read_text()
    for old, new in replacements:
        assert contents.count(old) == 1, (path, old)
        contents = contents.replace(old, new)
    path.write_text(contents)


crates = Path("rust/crates")
history = crates / "cadence-history/src"
persistence = crates / "cadence-persistence/src"
grpc = history / "wiring/server/grpc.rs"

# Tag the detached task's poll, since the parent RPC awaits its JoinHandle.
# black_box preserves the consuming frame if the compiler tries a tail call.
marker = """
macro_rules! transition_marker {
    ($mark:ident, $tag:literal) => {
        async fn $mark<T>(work: impl std::future::Future<Output = T>) -> T {
            #[inline(never)]
            fn poll<T>(
                work: std::pin::Pin<&mut impl std::future::Future<Output = T>>,
                cx: &mut std::task::Context<'_>,
            ) -> std::task::Poll<T> {
                std::hint::black_box($tag);
                std::hint::black_box(work.poll(cx))
            }
            let mut work = std::pin::pin!(work);
            std::future::poll_fn(|cx| poll(work.as_mut(), cx)).await
        }
    };
}
transition_marker!(transition_create, 1);
transition_marker!(transition_decision_started, 2);
transition_marker!(transition_activity_started, 3);
transition_marker!(transition_decision_completed, 4);
transition_marker!(transition_terminal, 5);
transition_marker!(transition_activity_completed, 6);

"""
replacements = [("pub struct GrpcHistory {", marker + "pub struct GrpcHistory {")]
for group, rpc, tag in (
    ("g1", "start_workflow_execution", "create"),
    ("g2", "record_decision_task_started", "decision_started"),
    ("g2", "record_activity_task_started", "activity_started"),
    ("g2", "respond_activity_task_completed", "activity_completed"),
):
    invoke = f"super::grpc_{group}::{rpc}(&s, r)"
    replacements.append((f"async move {{ {invoke}.await }}", f"transition_{tag}(async move {{ {invoke}.await }})"))
replacements.append((
    "                super::grpc_g2::respond_decision_task_completed(&s, r).await",
    """                let terminal = r.request.as_ref().is_some_and(|req| {
                    req.decisions.iter().any(|decision| {
                        matches!(
                            &decision.attributes,
                            Some(cadence_proto::api::decision::Attributes::CompleteWorkflowExecutionDecisionAttributes(_))
                        )
                    })
                });
                let handler = super::grpc_g2::respond_decision_task_completed(&s, r);
                if terminal {
                    transition_terminal(handler).await
                } else {
                    transition_decision_completed(handler).await
                }""",
))
edit(grpc, replacements)

for path, functions in (
    (history / "wiring/assembly/engine_close.rs", ("    pub(super) fn close_transaction(",)),
    (history / "wiring/assembly/engine_cache.rs", (
        "    pub(super) fn notify_tasks(", "    pub(super) fn finish_update(",
    )),
    (crates / "cadence-thrift/src/history_blob.rs", ("pub fn encode_slice(",)),
    (persistence / "sql_execution_store.rs", ("pub fn snapshot_to_execution_row(",)),
    (persistence / "sql_workflow_store.rs", (
        "    pub fn create(", "    pub fn update(", "    fn lock_condition(",
        "    fn assert_current(", "    pub fn lock_shard(", "    fn current_write(",
        "    fn maps(", "    fn tasks(", "    fn execution_write(",
    )),
    (persistence / "history_sql_sqlite.rs", ("    pub fn transaction<T>(", "    pub fn autocommit<T>(")),
):
    edit(path, [(fn, fn[:len(fn) - len(fn.lstrip())] + "#[inline(never)]\n" + fn) for fn in functions])
