//! Port of Go `cmd/tools/cassandra` (`tools/cassandra/main.go` + `handler.go`).
use cadence_persistence::schema_tool::*;
use clap::{Args, Parser, Subcommand};

#[derive(Parser)]
#[command(name = "cadence-cassandra-tool", about = "Command line tool for cadence cassandra operations")]
struct Cli {
    #[arg(long = "endpoint", visible_alias = "ep")]
    endpoint: Option<String>,
    #[arg(long = "port", short = 'p')]
    port: Option<i64>,
    #[arg(long = "user", short = 'u')]
    user: Option<String>,
    #[arg(long = "password", visible_alias = "pw")]
    password: Option<String>,
    #[arg(long = "allowed-authenticators", visible_alias = "aa", value_delimiter = ',')]
    allowed_authenticators: Vec<String>,
    #[arg(long = "timeout", short = 't')]
    timeout: Option<i64>,
    #[arg(long = "connect-timeout")]
    connect_timeout: Option<i64>,
    #[arg(long = "keyspace", short = 'k')]
    keyspace: Option<String>,
    #[arg(long = "quiet", short = 'q', num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    quiet: Option<bool>,
    #[arg(long = "protocol-version", visible_alias = "pv")]
    protocol_version: Option<i64>,
    #[arg(long = "tls", num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    tls: Option<bool>,
    #[arg(long = "tls-cert-file")]
    tls_cert_file: Option<String>,
    #[arg(long = "tls-key-file")]
    tls_key_file: Option<String>,
    #[arg(long = "tls-ca-file")]
    tls_ca_file: Option<String>,
    #[arg(long = "tls-enable-host-verification", num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    tls_enable_host_verification: Option<bool>,
    #[arg(long = "tls-server-name")]
    tls_server_name: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Args)]
struct SetupArgs {
    #[arg(long = "schema-file", short = 'f', default_value = "")]
    schema_file: String,
    #[arg(long = "version", short = 'v', default_value = "")]
    version: String,
    #[arg(long = "disable-versioning", short = 'd', num_args = 0..=1, default_missing_value = "true", require_equals = true, default_value = "false")]
    disable_versioning: bool,
    #[arg(long = "overwrite", short = 'o', num_args = 0..=1, default_missing_value = "true", require_equals = true, default_value = "false")]
    overwrite: bool,
}

#[derive(Args)]
struct UpdateArgs {
    #[arg(long = "version", short = 'v', default_value = "")]
    version: String,
    #[arg(long = "schema-dir", short = 'd', default_value = "")]
    schema_dir: String,
    #[arg(long = "dryrun", num_args = 0..=1, default_missing_value = "true", require_equals = true, default_value = "false")]
    dryrun: bool,
}

#[derive(Args)]
struct CreateArgs {
    #[arg(long = "keyspace", short = 'k', default_value = "")]
    keyspace: String,
    #[arg(long = "datacenter", visible_alias = "dc", default_value = "")]
    datacenter: String,
    #[arg(long = "replication-factor", visible_alias = "rf", default_value_t = 1)]
    replication_factor: i64,
}

#[derive(Subcommand)]
enum Cmd {
    /// setup initial version of cassandra schema
    #[command(name = "setup-schema", visible_alias = "setup")]
    Setup(SetupArgs),
    /// update cassandra schema to a specific version
    #[command(name = "update-schema", visible_alias = "update")]
    Update(UpdateArgs),
    /// creates a keyspace with simple strategy or network topology if datacenter name is provided
    #[command(name = "create-Keyspace", visible_alias = "create")]
    Create(CreateArgs),
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}
fn env_bool(key: &str) -> bool {
    std::env::var(key).map(|v| matches!(v.as_str(), "1" | "t" | "T" | "true" | "TRUE" | "True")).unwrap_or(false)
}
fn env_int(key: &str, default: i64) -> i64 {
    std::env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

fn client_config(cli: &Cli) -> CqlClientConfig {
    let tls_enabled = cli.tls.unwrap_or_else(|| env_bool("CASSANDRA_ENABLE_TLS"));
    CqlClientConfig {
        hosts: cli.endpoint.clone().unwrap_or_else(|| env_or("CASSANDRA_HOST", "127.0.0.1")),
        port: cli.port.unwrap_or_else(|| env_int("CASSANDRA_DB_PORT", DEFAULT_CASSANDRA_PORT)),
        user: cli.user.clone().unwrap_or_else(|| env_or("CASSANDRA_USER", "")),
        password: cli.password.clone().unwrap_or_else(|| env_or("CASSANDRA_PASSWORD", "")),
        allowed_authenticators: cli.allowed_authenticators.clone(),
        keyspace: cli.keyspace.clone().unwrap_or_else(|| env_or("CASSANDRA_KEYSPACE", "cadence")),
        timeout: cli.timeout.unwrap_or_else(|| env_int("CASSANDRA_TIMEOUT", DEFAULT_CASSANDRA_TIMEOUT)),
        connect_timeout: cli.connect_timeout.unwrap_or(DEFAULT_CASSANDRA_CONNECT_TIMEOUT),
        num_replicas: 0,
        proto_version: cli.protocol_version.unwrap_or_else(|| env_int("CASSANDRA_PROTO_VERSION", 0)),
        tls: tls_enabled.then(|| ToolTls {
            enabled: true,
            cert_file: cli.tls_cert_file.clone().unwrap_or_else(|| env_or("CASSANDRA_TLS_CERT", "")),
            key_file: cli.tls_key_file.clone().unwrap_or_else(|| env_or("CASSANDRA_TLS_KEY", "")),
            ca_file: cli.tls_ca_file.clone().unwrap_or_else(|| env_or("CASSANDRA_TLS_CA", "")),
            enable_host_verification: cli
                .tls_enable_host_verification
                .unwrap_or_else(|| env_bool("CASSANDRA_TLS_VERIFY_HOST")),
            server_name: cli.tls_server_name.clone().unwrap_or_else(|| env_or("CASSANDRA_TLS_SERVER_NAME", "")),
        }),
    }
}

fn run(cli: &Cli) -> ToolResult<()> {
    let mut cfg = client_config(cli);
    match &cli.cmd {
        Cmd::Setup(a) => {
            validate_cql_client_config(&mut cfg)?;
            let mut client = CqlClient::new(&cfg).map_err(ToolError::new)?;
            let mut setup = SetupConfig {
                schema_file_path: a.schema_file.clone(),
                initial_version: a.version.clone(),
                overwrite: a.overwrite,
                disable_versioning: a.disable_versioning,
            };
            setup_from_config(&mut setup, &mut client)
        }
        Cmd::Update(a) => {
            validate_cql_client_config(&mut cfg)?;
            let mut client = CqlClient::new(&cfg).map_err(ToolError::new)?;
            let mut upd = new_update_config(&a.schema_dir, a.dryrun, &a.version)?;
            upd.db_name = cfg.keyspace.clone();
            update_from_config(&mut upd, &mut client)
        }
        Cmd::Create(a) => {
            if a.keyspace.is_empty() {
                return Err(ToolError::config(format!("missing {} argument ", flag("keyspace"))));
            }
            cfg.keyspace = SYSTEM_KEYSPACE.to_string();
            cfg.num_replicas = a.replication_factor;
            validate_cql_client_config(&mut cfg)?;
            let client = CqlClient::new(&cfg).map_err(ToolError::new)?;
            let res = if a.datacenter.is_empty() {
                client.create_keyspace(&a.keyspace)
            } else {
                client.create_nts_keyspace(&a.keyspace, &a.datacenter)
            };
            res.map_err(|e| ToolError::new(format!("error creating keyspace:{e}")))
        }
    }
}

/// urfave/cli accepts single-dash long flags (`-ep`, `-rf`); clap needs `--`.
fn normalize_args() -> Vec<String> {
    std::env::args()
        .enumerate()
        .map(|(i, a)| if i > 0 && a.starts_with('-') && !a.starts_with("--") && a.len() > 2 { format!("-{a}") } else { a })
        .collect()
}

fn main() {
    let cli = match Cli::try_parse_from(normalize_args()) {
        Ok(c) => c,
        Err(e) => {
            let code = if e.use_stderr() { 1 } else { 0 };
            let _ = e.print();
            std::process::exit(code);
        }
    };
    if let Err(err) = run(&cli) {
        go_log(&err.text);
        if cli.quiet.unwrap_or(false) {
            println!("fail to run tool:  {}", err.text);
            return;
        }
        eprint!("{}", render_exit_error(&ToolError::wrap("fail to run tool: ", err)));
        std::process::exit(1);
    }
}
