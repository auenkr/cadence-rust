//! CLI and config entry point for the standalone Worker binary.

use cadence_service_core::cli::{Cli, Command};

fn load_config(cli: &Cli) -> anyhow::Result<cadence_service_core::config::Config> {
    let root = cli
        .root
        .as_deref()
        .map(std::path::PathBuf::from)
        .unwrap_or(std::env::current_dir()?);
    let config_path = match cli.config.as_deref() {
        Some(path) => {
            let path = std::path::Path::new(path);
            Some(if path.is_relative() {
                root.join(path)
            } else {
                path.to_path_buf()
            })
        }
        // Same default as the other services: `<root>/config` when present.
        None => {
            let dir = root.join("config");
            dir.is_dir().then_some(dir)
        }
    };
    match config_path {
        Some(path) if path.is_dir() => {
            let var = |names: &[&str]| names.iter().find_map(|n| std::env::var(n).ok());
            let env = cli
                .env
                .clone()
                .or_else(|| var(&["CADENCE_ENVIRONMENT"]))
                .unwrap_or_else(|| "development".to_string());
            let env = env.as_str();
            let zone = cli
                .zone
                .clone()
                .or_else(|| var(&["CADENCE_AVAILABILITY_ZONE", "CADENCE_AVAILABILTY_ZONE"]))
                .unwrap_or_default();
            let zone = zone.as_str();
            cadence_service_core::config::Config::from_layers(
                path.to_str()
                    .ok_or_else(|| anyhow::anyhow!("config path is not UTF-8"))?,
                env,
                zone,
            )
        }
        Some(path) => cadence_service_core::config::Config::from_file(path),
        None => cadence_service_core::config::Config::development(),
    }
}

pub fn run(bin_name: &'static str) -> anyhow::Result<()> {
    let cli = Cli::parse_as(bin_name);
    match &cli.command {
        Command::Version => {
            println!("cadence-worker {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
        Command::CheckConfig => {
            let config = load_config(&cli)?;
            config.validate()?;
            println!("configuration is valid");
            Ok(())
        }
        Command::Start { services, .. } => {
            if !services.is_empty() && !services.iter().any(|service| service == "worker") {
                anyhow::bail!("cadence-worker can only start the worker service")
            }
            let config = load_config(&cli)?;
            config.validate()?;
            crate::service::WorkerService::default().start(&config)
        }
    }
}
