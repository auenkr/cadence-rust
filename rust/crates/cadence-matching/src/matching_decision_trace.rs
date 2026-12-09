//! Opt-in decision delivery timings. Uses the existing decision_trace log
//! target and a process-local monotonic clock, independent of History's trace.
use cadence_persistence::matching_native_task_store::{AllocatedTaskBytes, TaskListKeyBytes};
use std::fmt;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::OnceLock;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

pub(crate) struct DecisionTrace {
    start: Instant,
    next_wait: AtomicU64,
}

pub(crate) fn enabled() -> Option<&'static DecisionTrace> {
    static TRACE: OnceLock<Option<DecisionTrace>> = OnceLock::new();
    TRACE
        .get_or_init(|| {
            matches!(
                std::env::var("CADENCE_TRACE_MATCHING_DECISION").as_deref(),
                Ok("1" | "true")
            )
            .then(|| DecisionTrace {
                start: Instant::now(),
                next_wait: AtomicU64::new(1),
            })
        })
        .as_ref()
}

// Hex preserves raw Go strings and keeps whitespace and control bytes out of
// the trace format. These fields are identifiers only.
struct Hex<'a>(&'a [u8]);

impl fmt::Display for Hex<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl DecisionTrace {
    pub(crate) fn task(
        &self,
        stage: &str,
        queue: Option<&TaskListKeyBytes>,
        task: &AllocatedTaskBytes,
        fields: fmt::Arguments<'_>,
    ) {
        let t_ns = self.start.elapsed().as_nanos();
        let epoch_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos();
        let run = task.data.run_id_bytes();
        let list = queue.map_or(&[][..], |key| key.name.as_bytes());
        let domain = queue.map(|key| key.domain_id);
        tracing::info!(
            target: "decision_trace",
            "MTRACE t_ns={t_ns} epoch_ns={epoch_ns} stage={stage} wf_hex={} run_hex={} schedule={} task={} list_hex={} queue_domain={domain:?} {fields}",
            Hex(task.data.workflow_id.as_bytes()),
            Hex(&run),
            task.data.schedule_id,
            task.task_id,
            Hex(list),
        );
    }

    pub(crate) fn register<'a>(&'a self, key: &'a TaskListKeyBytes) -> PollWait<'a> {
        let id = self.next_wait.fetch_add(1, Ordering::Relaxed);
        self.poll_event(key, id, "poll_registered");
        PollWait {
            trace: self,
            key,
            id,
        }
    }

    fn poll_event(&self, key: &TaskListKeyBytes, id: u64, stage: &str) {
        tracing::info!(
            target: "decision_trace",
            "MTRACE t_ns={} stage={stage} list_hex={} queue_domain={} wait={id}",
            self.start.elapsed().as_nanos(),
            Hex(key.name.as_bytes()),
            key.domain_id,
        );
    }
}

pub(crate) struct PollWait<'a> {
    trace: &'a DecisionTrace,
    key: &'a TaskListKeyBytes,
    pub(crate) id: u64,
}

impl Drop for PollWait<'_> {
    fn drop(&mut self) {
        self.trace.poll_event(self.key, self.id, "poll_wait_ended");
    }
}
