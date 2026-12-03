//! Port of Go `cmd/tools/sql` (`tools/sql/main.go` + `handler.go`).
use cadence_persistence::schema_tool::*;
use clap::{Args, Parser, Subcommand};
use std::collections::HashMap;

#[derive(Parser)]
#[command(name = "cadence-sql-tool", about = "Command line tool for cadence sql operations")]
struct Cli {
    /// hostname or ip address of sql host to connect to
    #[arg(long = "endpoint", visible_alias = "ep")]
    endpoint: Option<String>,
    /// port of sql host to connect to
    #[arg(long = "port", short = 'p')]
    port: Option<i64>,
    /// user name used for authentication when connecting to sql host
    #[arg(long = "user", short = 'u')]
    user: Option<String>,
    /// password used for authentication when connecting to sql host
    #[arg(long = "password", visible_alias = "pw")]
    password: Option<String>,
    /// name of the sql database
    #[arg(long = "database", visible_alias = "db")]
    database: Option<String>,
    /// name of the sql plugin
    #[arg(long = "plugin", visible_alias = "pl")]
    plugin: Option<String>,
    /// Don't set exit status to 1 on error
    #[arg(long = "quiet", short = 'q', num_args = 0..=1, default_missing_value = "true", require_equals = true)]
    quiet: Option<bool>,
    /// sql connect attributes (k1=v1,k2=v2)
    #[arg(long = "connect-attributes", visible_alias = "ca")]
    connect_attributes: Option<String>,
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
    #[arg(long = "database", visible_alias = "db", default_value = "")]
    database: String,
}

#[derive(Subcommand)]
enum Cmd {
    /// setup initial version of sql schema
    #[command(name = "setup-schema", visible_alias = "setup")]
    Setup(SetupArgs),
    /// update sql schema to a specific version
    #[command(name = "update-schema", visible_alias = "update")]
    Update(UpdateArgs),
    /// creates a database
    #[command(name = "create-database", visible_alias = "create")]
    Create(CreateArgs),
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key).unwrap_or_else(|_| default.to_string())
}
fn env_bool(key: &str) -> bool {
    std::env::var(key).map(|v| matches!(v.as_str(), "1" | "t" | "T" | "true" | "TRUE" | "True")).unwrap_or(false)
}

fn connect_config(cli: &Cli, db_override: Option<&str>) -> ToolResult<SqlConnectConfig> {
    let host = cli.endpoint.clone().unwrap_or_else(|| env_or("SQL_HOST", "127.0.0.1"));
    let port = match cli.port {
        Some(p) => p,
        None => env_or("SQL_PORT", "3306").parse().unwrap_or(3306),
    };
    let mut attrs = HashMap::new();
    let ca = cli.connect_attributes.clone().unwrap_or_else(|| env_or("SQL_CONNECT_ATTRIBUTES", ""));
    for kv in ca.split(',').filter(|s| !s.is_empty()) {
        match kv.split_once('=') {
            Some((k, v)) => {
                attrs.insert(k.trim().to_string(), v.trim().to_string());
            }
            None => return Err(ToolError::new(format!("invalid connect attribute {kv:?}, expected key=value"))),
        }
    }
    let tls_enabled = cli.tls.unwrap_or_else(|| env_bool("SQL_TLS"));
    let cfg = SqlConnectConfig {
        connect_addr: if port > 0 { format!("{host}:{port}") } else { host },
        user: cli.user.clone().unwrap_or_else(|| env_or("SQL_USER", "")),
        password: cli.password.clone().unwrap_or_else(|| env_or("SQL_PASSWORD", "")),
        database_name: match db_override {
            Some(d) => d.to_string(),
            None => cli.database.clone().unwrap_or_else(|| env_or("SQL_DATABASE", "cadence")),
        },
        plugin_name: cli.plugin.clone().unwrap_or_else(|| env_or("SQL_PLUGIN", "mysql")),
        connect_attributes: attrs,
        tls: tls_enabled.then(|| ToolTls {
            enabled: true,
            cert_file: cli.tls_cert_file.clone().unwrap_or_else(|| env_or("SQL_TLS_CERT_FILE", "")),
            key_file: cli.tls_key_file.clone().unwrap_or_else(|| env_or("SQL_TLS_KEY_FILE", "")),
            ca_file: cli.tls_ca_file.clone().unwrap_or_else(|| env_or("SQL_TLS_CA_FILE", "")),
            enable_host_verification: cli
                .tls_enable_host_verification
                .unwrap_or_else(|| env_bool("SQL_TLS_ENABLE_HOST_VERIFICATION")),
            server_name: String::new(),
        }),
    };
    Ok(cfg)
}

fn run(cli: &Cli) -> ToolResult<()> {
    match &cli.cmd {
        Cmd::Setup(a) => {
            let cfg = connect_config(cli, None)?;
            validate_sql_connect_config(&cfg)?;
            let mut conn = SqlConnection::new(&cfg).map_err(ToolError::new)?;
            let mut setup = SetupConfig {
                schema_file_path: a.schema_file.clone(),
                initial_version: a.version.clone(),
                overwrite: a.overwrite,
                disable_versioning: a.disable_versioning,
            };
            setup_from_config(&mut setup, &mut conn)
        }
        Cmd::Update(a) => {
            let cfg = connect_config(cli, None)?;
            validate_sql_connect_config(&cfg)?;
            let mut conn = SqlConnection::new(&cfg).map_err(ToolError::new)?;
            let mut upd = new_update_config(&a.schema_dir, a.dryrun, &a.version)?;
            upd.db_name = cfg.database_name.clone();
            update_from_config(&mut upd, &mut conn)
        }
        Cmd::Create(a) => {
            let mut cfg = connect_config(cli, Some(""))?;
            cfg.database_name = String::new();
            if a.database.is_empty() {
                return Err(ToolError::config(format!("missing {} argument ", flag("database"))));
            }
            let mut conn = SqlConnection::new(&cfg).map_err(|e| ToolError::new(format!("error creating database:{e}")))?;
            conn.create_database(&a.database).map_err(|e| ToolError::new(format!("error creating database:{e}")))
        }
    }
}

/// urfave/cli accepts single-dash long flags (`-ep`, `-db`); clap needs `--`.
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
            println!("error executing command:  {}", err.text);
            return;
        }
        eprint!("{}", render_exit_error(&ToolError::wrap("error executing command: ", err)));
        std::process::exit(1);
    }
}
