use anyhow::{anyhow, bail, ensure, Context};
use cadence_service_core::cli::{Cli, Command};
use tokio::{
    runtime::Runtime,
    sync::{oneshot, watch},
};

const BIN: &str = "cadence-server";

pub enum Probe {
    SplitHistory,
    SplitMatching,
    Isolated { history: Runtime, matching: Runtime },
    Shared,
}

impl Probe {
    pub fn from_env() -> anyhow::Result<Option<Self>> {
        let Ok(layout) = std::env::var("CADENCE_RUNTIME_LAYOUT") else {
            return Ok(None);
        };
        let probe = match layout.as_str() {
            "split-history" => Self::SplitHistory,
            "split-matching" => Self::SplitMatching,
            "isolated" => Self::Isolated {
                history: runtime()?,
                matching: runtime()?,
            },
            "shared" => Self::Shared,
            _ => bail!("unknown CADENCE_RUNTIME_LAYOUT {layout}"),
        };
        Ok(Some(probe))
    }

    pub async fn run(&self) -> anyhow::Result<()> {
        let (history_runtime, matching_runtime) = match self {
            Self::SplitHistory => return cadence_history::launcher::run(BIN).await,
            Self::SplitMatching => return cadence_matching::launcher::run(BIN, None).await,
            Self::Isolated { history, matching } => {
                (history.handle().clone(), matching.handle().clone())
            }
            Self::Shared => (
                tokio::runtime::Handle::current(),
                tokio::runtime::Handle::current(),
            ),
        };
        if let Ok(addresses) = std::env::var("CADENCE_MEMORY_GRPC_PEERS") {
            ensure!(
                matches!(self, Self::Shared),
                "memory gRPC requires the shared runtime"
            );
            let (history, matching) = addresses.split_once(',').context(
                "CADENCE_MEMORY_GRPC_PEERS must be History and Matching loopback addresses",
            )?;
            cadence_service_core::memory_grpc::provision(history.parse()?, matching.parse()?)?;
        }
        #[cfg(unix)]
        if let Some(path) = std::env::var_os("CADENCE_MEMORY_GRPC_SNAPSHOT") {
            start_snapshots(path.into())?;
        }
        let history_cli = role_cli("history")?;
        let matching_cli = role_cli("matching")?;
        let frontend_cli = role_cli("frontend")?;
        let (history_stop, stop) = watch::channel(false);
        let (ready, started) = oneshot::channel();
        let mut history = history_runtime.spawn(cadence_history::launcher::run_colocated(
            history_cli,
            cadence_history::launcher::ColocatedHistory { ready, stop },
        ));
        let signal = shutdown_signal();
        tokio::pin!(signal);
        tokio::select! {
            result = &mut history => return exited("History during startup", result),
            result = started => {
                if result.is_err() {
                    return exited("History before readiness", history.await);
                }
            }
            result = &mut signal => {
                history_stop.send_replace(true);
                return result.and(history.await.context("joining History")?);
            }
        }

        let (matching_stop, stop) = watch::channel(false);
        let mut matching = matching_runtime.spawn(cadence_matching::launcher::run_supervised(
            matching_cli,
            None,
            stop,
        ));
        let (frontend_stop, stop) = watch::channel(false);
        let mut frontend = tokio::spawn(cadence_matching::launcher::run_supervised(
            frontend_cli,
            Some(Box::new(
                cadence_frontend::workflow_backend::build_workflow_api,
            )),
            stop,
        ));

        let (trigger, history_done, matching_done, frontend_done) = tokio::select! {
            result = &mut signal => (result, false, false, false),
            result = &mut history => (exited("History", result), true, false, false),
            result = &mut matching => (exited("Matching", result), false, true, false),
            result = &mut frontend => (exited("Frontend", result), false, false, true),
        };
        let mut result = trigger;
        for (name, stop, task, done) in [
            ("Frontend", frontend_stop, frontend, frontend_done),
            ("Matching", matching_stop, matching, matching_done),
            ("History", history_stop, history, history_done),
        ] {
            if done {
                continue;
            }
            stop.send_replace(true);
            if let Err(error) = task
                .await
                .with_context(|| format!("joining {name}"))
                .and_then(|r| r)
            {
                tracing::error!(role = name, %error, "supervised role shutdown failed");
                result = result.and(Err(error));
            }
        }
        result
    }
}

fn runtime() -> anyhow::Result<Runtime> {
    Ok(tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?)
}

fn role_cli(role: &str) -> anyhow::Result<Cli> {
    let mut cli = Cli::parse_as(BIN);
    let Command::Start {
        services,
        auto_setup,
        ..
    } = &mut cli.command
    else {
        bail!("shared-process scheduling probe requires start");
    };
    ensure!(
        !*auto_setup && services.len() == 3
            && ["frontend", "matching", "history"].iter().all(|role| services.iter().any(|s| s == role)),
        "shared-process scheduling probe requires preinstalled schema and --services frontend,matching,history"
    );
    services.retain(|service| service == role);
    Ok(cli)
}

fn exited(
    role: &str,
    result: Result<anyhow::Result<()>, tokio::task::JoinError>,
) -> anyhow::Result<()> {
    result
        .with_context(|| format!("joining {role}"))?
        .with_context(|| format!("{role} failed"))?;
    Err(anyhow!("{role} stopped unexpectedly"))
}

async fn shutdown_signal() -> anyhow::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await?;
    Ok(())
}

#[cfg(unix)]
fn start_snapshots(path: std::path::PathBuf) -> anyhow::Result<()> {
    let mut signal = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::user_defined1())?;
    tokio::spawn(async move {
        let staging = path.with_extension("partial");
        while signal.recv().await.is_some() {
            let result = std::fs::write(&staging, cadence_service_core::memory_grpc::snapshot())
                .and_then(|()| std::fs::rename(&staging, &path));
            if let Err(error) = result {
                tracing::error!(%error, "writing gRPC transport snapshot");
            }
        }
    });
    Ok(())
}
