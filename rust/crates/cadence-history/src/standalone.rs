//! Process startup shared by the standalone and combined History binaries.
use tracing_subscriber::EnvFilter;

pub fn run() -> anyhow::Result<()> {
    // mysql's global buffer pool keeps up to 128 buffers of up to 4 MiB each alive for the process lifetime
    // (Go's driver pools nothing). Bound it before the first connection; explicit env values still win.
    for (k, v) in [
        ("RUST_MYSQL_BUFFER_POOL_CAP", "16"),
        ("RUST_MYSQL_BUFFER_SIZE_CAP", "32768"),
    ] {
        if std::env::var_os(k).is_none() {
            std::env::set_var(k, v);
        }
    }
    // Tokio defaults to available_parallelism, which accounts for Linux CPU
    // quotas, and honors an explicit TOKIO_WORKER_THREADS override.
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        // Default is 512 blocking threads kept alive 10s; each retains a stack
        // and allocator cache. Cap and shorten idle life for a small host.
        .max_blocking_threads(max_blocking_threads())
        .thread_keep_alive(std::time::Duration::from_secs(2))
        .build()?
        .block_on(run_service())
}

/// Blocking-pool cap: `CADENCE_HISTORY_MAX_BLOCKING_THREADS` (default 64). The persistence config is
/// parsed after the runtime exists, so operators with SQL maxConns above 48 should set this to
/// at least maxConns + 16; the cap never goes below 64.
fn max_blocking_threads() -> usize {
    std::env::var("CADENCE_HISTORY_MAX_BLOCKING_THREADS")
        .ok()
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(64)
        .max(64)
}

async fn run_service() -> anyhow::Result<()> {
    crate::mem_report::start();
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        // CADENCE_TRACE_DECISION=1 additionally enables the info-level decision timing trace.
        if crate::decision_trace::enabled() {
            EnvFilter::new("warn,decision_trace=info")
        } else {
            EnvFilter::new("warn")
        }
    });
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(false)
        .compact()
        .init();
    crate::launcher::run("cadence-history").await
}
