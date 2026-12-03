//! Minimal port of the Go `cadence` CLI (`tools/cli`): only the global
//! connection flags and `domain register` / `domain describe`, which the
//! Docker auto-setup uses. Other commands report that they are not ported.
use cadence_proto::uber::cadence::api::v1 as api;
use clap::{Args, Parser, Subcommand};
use tonic::metadata::MetadataValue;

#[derive(Parser)]
#[command(name = "cadence", about = "A command-line tool for cadence users")]
struct Cli {
    /// host:port for cadence frontend service
    #[arg(long = "address", visible_alias = "ad")]
    address: Option<String>,
    /// cadence-frontend service name
    #[arg(long = "service_name", visible_alias = "sn", default_value = "cadence-frontend")]
    service_name: String,
    /// cadence workflow domain
    #[arg(long = "domain", visible_alias = "do", default_value = "")]
    domain: String,
    /// transport protocol (only grpc is supported by this port)
    #[arg(long = "transport", visible_alias = "t", default_value = "grpc")]
    transport: String,
    /// optional timeout for context of RPC call in seconds
    #[arg(long = "context_timeout", visible_alias = "ct", default_value_t = 5)]
    context_timeout: u64,
    #[command(subcommand)]
    cmd: Top,
}

#[derive(Subcommand)]
enum Top {
    /// Operate cadence domain
    #[command(name = "domain", visible_alias = "d")]
    Domain {
        #[command(subcommand)]
        cmd: DomainCmd,
    },
}

#[derive(Args)]
struct RegisterArgs {
    #[arg(long = "description", visible_alias = "desc", default_value = "")]
    description: String,
    #[arg(long = "owner_email", visible_alias = "oe", default_value = "")]
    owner_email: String,
    #[arg(long = "retention", visible_alias = "rd")]
    retention: Option<i64>,
    #[arg(long = "global_domain", visible_alias = "gd")]
    global_domain: Option<String>,
    #[arg(long = "active_cluster", visible_alias = "ac")]
    active_cluster: Option<String>,
    #[arg(long = "clusters", visible_alias = "cl", value_delimiter = ' ')]
    clusters: Vec<String>,
    #[arg(long = "security_token", visible_alias = "st", default_value = "")]
    security_token: String,
}

#[derive(Subcommand)]
enum DomainCmd {
    /// Register workflow domain
    #[command(name = "register", visible_alias = "re")]
    Register(RegisterArgs),
    /// Describe existing workflow domain
    #[command(name = "describe", visible_alias = "desc")]
    Describe,
}

const DEFAULT_RETENTION_DAYS: i64 = 3;

fn fail(msg: &str, err: impl std::fmt::Display) -> ! {
    eprintln!("Error: {msg}\nError details:\n  {err}");
    std::process::exit(1);
}

fn request<T>(cli: &Cli, msg: T) -> tonic::Request<T> {
    let mut req = tonic::Request::new(msg);
    req.set_timeout(std::time::Duration::from_secs(cli.context_timeout));
    let md = req.metadata_mut();
    md.insert("rpc-caller", MetadataValue::from_static("cadence-cli"));
    md.insert("rpc-service", cli.service_name.parse().unwrap_or(MetadataValue::from_static("cadence-frontend")));
    md.insert("rpc-encoding", MetadataValue::from_static("proto"));
    md.insert("cadence-client-name", MetadataValue::from_static("cli"));
    md.insert("cadence-client-feature-version", MetadataValue::from_static("1.7.0"));
    req
}

#[tokio::main(flavor = "current_thread")]
async fn main() {
    let cli = Cli::parse();
    if cli.transport != "grpc" {
        fail("only the grpc transport is supported by the Rust cadence CLI", &cli.transport);
    }
    let address = cli.address.clone().or_else(|| std::env::var("CADENCE_CLI_ADDRESS").ok()).unwrap_or_else(|| "127.0.0.1:7833".into());
    let channel = match tonic::transport::Endpoint::from_shared(format!("http://{address}")) {
        Ok(e) => match e.connect().await {
            Ok(c) => c,
            Err(e) => fail("Failed to create connection", e),
        },
        Err(e) => fail("Invalid address", e),
    };
    let mut client = api::domain_api_client::DomainApiClient::new(channel);
    if cli.domain.is_empty() {
        fail("Required flag not found: ", "option domain is required");
    }
    let Top::Domain { cmd } = &cli.cmd;
    match cmd {
        DomainCmd::Register(a) => {
            let is_global = match &a.global_domain {
                None => true,
                Some(v) => match v.as_str() {
                    "1" | "t" | "T" | "true" | "TRUE" | "True" => true,
                    "0" | "f" | "F" | "false" | "FALSE" | "False" => false,
                    _ => fail("Option global_domain format is invalid.", format!("strconv.ParseBool: parsing {v:?}: invalid syntax")),
                },
            };
            let days = a.retention.unwrap_or(DEFAULT_RETENTION_DAYS);
            let msg = api::RegisterDomainRequest {
                security_token: a.security_token.clone(),
                name: cli.domain.clone(),
                description: a.description.clone(),
                owner_email: a.owner_email.clone(),
                workflow_execution_retention_period: Some(prost_types::Duration { seconds: days * 86400, nanos: 0 }),
                clusters: a.clusters.iter().map(|c| api::ClusterReplicationConfiguration { cluster_name: c.clone() }).collect(),
                active_cluster_name: a.active_cluster.clone().unwrap_or_default(),
                is_global_domain: is_global,
                ..Default::default()
            };
            match client.register_domain(request(&cli, msg)).await {
                Ok(_) => println!("Domain {} successfully registered.", cli.domain),
                Err(s) if s.code() == tonic::Code::AlreadyExists => {
                    fail(&format!("Domain {} already registered.", cli.domain), s.message())
                }
                Err(s) => fail("Register Domain operation failed.", s.message()),
            }
        }
        DomainCmd::Describe => {
            let msg = api::DescribeDomainRequest { describe_by: Some(api::describe_domain_request::DescribeBy::Name(cli.domain.clone())) };
            match client.describe_domain(request(&cli, msg)).await {
                Ok(resp) => {
                    let r = resp.into_inner();
                    if let Some(info) = r.domain {
                        println!("Name: {}\nUUID: {}\nDescription: {}\nOwnerEmail: {}\nStatus: {}\nIsGlobal(XDC)Domain: {}\nActiveClusterName: {}",
                            info.name, info.id, info.description, info.owner_email, info.status, info.is_global_domain, info.active_cluster_name);
                    }
                }
                Err(s) if s.code() == tonic::Code::NotFound => fail(&format!("Domain {} does not exist.", cli.domain), s.message()),
                Err(s) => fail("Operation DescribeDomain failed.", s.message()),
            }
        }
    }
}
