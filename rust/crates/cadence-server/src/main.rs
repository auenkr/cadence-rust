#[cfg(all(feature = "heap-profile", not(feature = "system-allocator")))]
mod heap_profile;

#[cfg(feature = "system-heap-profile")]
mod system_heap_profile;

#[cfg(all(
    target_os = "linux",
    target_env = "gnu",
    any(feature = "system-allocator", not(feature = "jemalloc-default"))
))]
mod system_allocator;

#[cfg(all(feature = "jemalloc-default", not(feature = "system-allocator")))]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

// tikv-jemalloc-sys builds jemalloc with the `_rjem_` symbol prefix, so the config must be exported as
// `_rjem_malloc_conf` (the unprefixed `malloc_conf` was never read). Same small-footprint settings as
// cadence-history: background purge, two arenas, small tcache, fast dirty-page decay.
// Deployments can override this via _RJEM_MALLOC_CONF.
#[cfg(all(feature = "jemalloc-default", not(feature = "system-allocator")))]
const JEMALLOC_CONFIG: &[u8] =
    b"background_thread:true,dirty_decay_ms:250,muzzy_decay_ms:0,narenas:2,tcache_max:4096\0";

#[cfg(all(feature = "jemalloc-default", not(feature = "system-allocator")))]
#[export_name = "_rjem_malloc_conf"]
pub static MALLOC_CONF: &u8 = &JEMALLOC_CONFIG[0];

use tracing_subscriber::EnvFilter;

fn main() -> anyhow::Result<()> {
    #[cfg(feature = "combined-history")]
    if let Some(program) = std::env::args_os().next() {
        let name = std::path::Path::new(&program).file_name();
        if name == Some(std::ffi::OsStr::new("cadence-history")) {
            return cadence_history::standalone::run();
        }
        #[cfg(feature = "compact-roles")]
        if name == Some(std::ffi::OsStr::new("cadence-worker")) {
            return cadence_worker::launcher::run("cadence-worker");
        }
    }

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
    // Apply glibc's arena cap before Tokio creates its worker threads. The
    // default multi-thread runtime settings match #[tokio::main].
    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        any(feature = "system-allocator", not(feature = "jemalloc-default"))
    ))]
    let arena_cap_applied = system_allocator::configure();
    #[cfg(not(all(
        target_os = "linux",
        target_env = "gnu",
        any(feature = "system-allocator", not(feature = "jemalloc-default"))
    )))]
    let arena_cap_applied = true;

    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(run(arena_cap_applied))
}

async fn run(_arena_cap_applied: bool) -> anyhow::Result<()> {
    #[cfg(all(feature = "heap-profile", not(feature = "system-allocator")))]
    heap_profile::start();
    #[cfg(feature = "system-heap-profile")]
    system_heap_profile::start();

    // Unset RUST_LOG keeps the default `warn` level, so nothing new is logged unless it is set.
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| {
        // CADENCE_TRACE_DECISION=1 additionally enables the info-level decision timing trace.
        if std::env::var("CADENCE_TRACE_DECISION")
            .map(|v| v == "1" || v == "true")
            .unwrap_or(false)
        {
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

    #[cfg(all(
        target_os = "linux",
        target_env = "gnu",
        any(feature = "system-allocator", not(feature = "jemalloc-default"))
    ))]
    {
        if !_arena_cap_applied {
            tracing::warn!("glibc rejected M_ARENA_MAX=2; periodic malloc_trim remains enabled");
        }
        system_allocator::start_periodic_trim();
    }

    if std::env::var_os("CADENCE_COLOCATED_HISTORY").as_deref() == Some("1".as_ref()) {
        #[cfg(feature = "colocated-history")]
        return run_colocated_history().await;
        #[cfg(not(feature = "colocated-history"))]
        anyhow::bail!(
            "CADENCE_COLOCATED_HISTORY requires a build with the colocated-history feature"
        );
    }
    cadence_matching::launcher::run_frontend_with_hook(
        "cadence-server",
        None,
        Box::new(cadence_frontend::workflow_backend::build_workflow_api),
    )
    .await
}

#[cfg(feature = "colocated-history")]
async fn run_colocated_history() -> anyhow::Result<()> {
    use cadence_service_core::cli::{Cli, Command};

    let mut frontend_cli = Cli::parse_as("cadence-server");
    let Command::Start {
        services,
        auto_setup,
        ..
    } = &mut frontend_cli.command
    else {
        anyhow::bail!("CADENCE_COLOCATED_HISTORY requires the start command");
    };
    anyhow::ensure!(
        services.len() == 3
            && ["frontend", "matching", "history"]
                .iter()
                .all(|role| services.iter().any(|service| service == role)),
        "CADENCE_COLOCATED_HISTORY requires --services=frontend,matching,history"
    );
    anyhow::ensure!(
        !*auto_setup,
        "install schema before starting co-located History"
    );
    services.retain(|service| service != "history");

    let mut history_cli = Cli::parse_as("cadence-server");
    let Command::Start { services, .. } = &mut history_cli.command else {
        unreachable!("the start command was validated above");
    };
    services.retain(|service| service == "history");

    let (ready, started) = tokio::sync::oneshot::channel();
    let (stop, stop_rx) = tokio::sync::watch::channel(false);
    let history = cadence_history::launcher::run_colocated(
        history_cli,
        cadence_history::launcher::ColocatedHistory {
            ready,
            stop: stop_rx,
        },
    );
    let signal = shutdown_signal();
    tokio::pin!(history, signal);
    tokio::select! {
        exit = &mut history => return exit.and_then(|_| Err(anyhow::anyhow!("co-located History exited during startup"))),
        startup = started => {
            if startup.is_err() {
                return history.await;
            }
        }
        result = &mut signal => {
            result?;
            let _ = stop.send(true);
            return history.await;
        }
    }

    let (frontend_stop, frontend_stop_rx) = tokio::sync::watch::channel(false);
    let frontend = cadence_matching::launcher::run_supervised_frontend(
        Box::new(cadence_frontend::workflow_backend::build_workflow_api),
        frontend_cli,
        frontend_stop_rx,
    );
    tokio::pin!(frontend);
    let drain_on_signal = async {
        let result = signal.await;
        let _ = frontend_stop.send(true);
        result?;
        std::future::pending::<anyhow::Result<()>>().await
    };
    tokio::select! {
        exit = &mut history => {
            let _ = frontend_stop.send(true);
            let drain = frontend.await;
            exit.and(drain).and_then(|_| Err(anyhow::anyhow!("co-located History stopped before Frontend and Matching")))
        }
        result = &mut frontend => {
            let _ = stop.send(true);
            let cleanup = history.await;
            result.and(cleanup)
        }
        result = drain_on_signal => result,
    }
}

#[cfg(feature = "colocated-history")]
async fn shutdown_signal() -> anyhow::Result<()> {
    let mut terminate = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        result = tokio::signal::ctrl_c() => result?,
        _ = terminate.recv() => {}
    }
    Ok(())
}
