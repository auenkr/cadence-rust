use std::fmt::Write as _;

#[path = "build/native_model.rs"]
mod native_model;
#[path = "build/native_service.rs"]
mod native_service;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let root = std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../go/idls/proto");
    let internal =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../../go/proto/internal");
    let shard_manager =
        std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../proto/shard-manager");
    if !root.exists() {
        return Err("Cadence IDL missing: run git submodule update --init go/idls".into());
    }
    std::env::set_var("PROTOC", protoc_bin_vendored::protoc_bin_path()?);
    let mut files = Vec::new();
    collect_protos(&root, &mut files)?;
    collect_protos(&internal, &mut files)?;
    collect_protos(&shard_manager, &mut files)?;
    files.sort();
    let out = std::path::PathBuf::from(std::env::var("OUT_DIR")?);
    tonic_build::configure()
        .extern_path(
            ".uber.cadence.api.v1.TaskListStatus",
            "crate::task_list_status::TaskListStatus",
        )
        .extern_path(
            ".uber.cadence.api.v1.TaskListPartitionConfig",
            "crate::task_list_partition::api::TaskListPartitionConfig",
        )
        .extern_path(
            ".uber.cadence.matching.v1.TaskListPartitionConfig",
            "crate::task_list_partition::matching::TaskListPartitionConfig",
        )
        .generate_default_stubs(true)
        .file_descriptor_set_path(
            std::path::PathBuf::from(std::env::var("OUT_DIR")?).join("cadence.bin"),
        )
        .compile_protos(
            &files,
            &[
                root.clone(),
                internal.clone(),
                shard_manager.clone(),
                protoc_bin_vendored::include_path()?,
            ],
        )?;
    native_model::generate(&out.join("cadence.bin"), &out.join("matching_native.rs"))?;
    let native_out = out.join("native-service");
    std::fs::create_dir_all(&native_out)?;
    tonic_build::configure()
        .out_dir(&native_out)
        .extern_path(".uber.cadence.matching.v1", "crate::native::matching")
        .extern_path(".uber.cadence.api.v1", "crate::native::api")
        .extern_path(
            ".uber.cadence.shared.v1",
            "crate::native::uber::cadence::shared::v1",
        )
        .extern_path(".uber.cadence.history.v1", "crate::native::history")
        .generate_default_stubs(true)
        .compile_protos(
            &[internal.join("uber/cadence/matching/v1/service.proto")],
            &[
                root.clone(),
                internal.clone(),
                shard_manager.clone(),
                protoc_bin_vendored::include_path()?,
            ],
        )?;
    native_service::generate(
        &out.join("cadence.bin"),
        &native_out.join("native_bridge.rs"),
    )?;
    if cfg!(feature = "shared-unary-eval") {
        for (directory, packages) in [
            (
                out.as_path(),
                &["api", "admin", "history", "matching", "sharddistributor"][..],
            ),
            (native_out.as_path(), &["matching"][..]),
        ] {
            for package in packages {
                share_unary_client_transport(
                    &directory.join(format!("uber.cadence.{package}.v1.rs")),
                )?;
            }
        }
    }
    println!("cargo:rerun-if-changed=build/native_model.rs");
    println!("cargo:rerun-if-changed=build/native_wire.rs");
    println!("cargo:rerun-if-changed=build/native_service.rs");
    Ok(())
}

// Tonic 0.12 emits these unary signatures and transport calls. Keep the
// transform inside each generated client so unrelated services and streams
// retain their original message types and transport code.
fn share_unary_client_transport(path: &std::path::Path) -> std::io::Result<()> {
    let source = std::fs::read_to_string(path)?;
    let mut generated = String::with_capacity(source.len());
    let mut modules = source.split("\npub mod ");
    generated.push_str(modules.next().expect("split always yields a prefix"));
    let mut count = 0;
    for module in modules {
        generated.push_str("\npub mod ");
        count += share_service_unary(module, &mut generated).ok_or_else(|| {
            std::io::Error::other(format!("unrecognized unary client in {}", path.display()))
        })?;
    }
    if count == 0 {
        return Err(std::io::Error::other(format!(
            "no generated unary client methods in {}",
            path.display()
        )));
    }
    std::fs::write(path, generated)
}

fn share_service_unary(module: &str, generated: &mut String) -> Option<usize> {
    const UNARY: &str = "self.inner.unary(req, path, codec).await";
    const PROST: &str = "let codec = tonic::codec::ProstCodec::default();";
    if !module.contains(UNARY) {
        generated.push_str(module);
        return Some(0);
    }

    let (declaration, body) = module.split_once(" {")?;
    if !declaration.ends_with("_client") {
        return None;
    }
    write!(generated, "{declaration} {{").unwrap();
    let mut methods = body.split(UNARY).peekable();
    let mut requests = String::new();
    let mut responses = String::new();
    let mut encoders = String::new();
    let mut count = 0;
    while let Some(part) = methods.next() {
        if methods.peek().is_none() {
            let closing = part.find("\n}")? + 1;
            generated.push_str(&part[..closing]);
            writeln!(
                generated,
                "#[allow(clippy::large_enum_variant)]
                enum UnaryRequest {{ {requests} }}
                #[allow(clippy::large_enum_variant)]
                enum UnaryResponse {{ {responses} }}
                impl crate::shared_unary::EncodeMessage for UnaryRequest {{
                    fn encode(self, buf: &mut tonic::codec::EncodeBuf<'_>)
                        -> Result<(), tonic::Status> {{
                        match self {{ {encoders} }}
                    }}
                }}"
            )
            .unwrap();
            generated.push_str(&part[closing..]);
            return Some(count);
        }

        let (_, method) = part.rsplit_once("pub async fn ")?;
        let (name, signature) = method.split_once('(')?;
        let request = message_type(signature, "tonic::IntoRequest<")?;
        let response = message_type(signature, "tonic::Response<")?;
        let variant: String = name
            .split('_')
            .filter_map(|word| {
                let mut chars = word.chars();
                Some(chars.next()?.to_ascii_uppercase().to_string() + chars.as_str())
            })
            .collect();
        writeln!(requests, "{variant}({request}),").unwrap();
        writeln!(responses, "{variant}({response}),").unwrap();
        writeln!(
            encoders,
            "Self::{variant}(message) => crate::shared_unary::encode(message, buf),"
        )
        .unwrap();

        let (head, tail) = part.rsplit_once(PROST)?;
        generated.push_str(head.trim_end_matches(' '));
        generated.push_str(tail.strip_prefix('\n').unwrap_or(tail));
        write!(
            generated,
            "let response = crate::shared_unary::call_transport(
                &mut self.inner,
                req.map(UnaryRequest::{variant}),
                path,
                |buf| crate::shared_unary::decode(buf, UnaryResponse::{variant}),
            ).await?;
            let (metadata, message, extensions) = response.into_parts();
            #[allow(unreachable_patterns)]
            match message {{
                UnaryResponse::{variant}(message) =>
                    Ok(tonic::Response::from_parts(metadata, message, extensions)),
                _ => Err(tonic::Status::internal(\"unexpected protobuf response type\")),
            }}"
        )
        .unwrap();
        count += 1;
    }
    None
}

fn message_type<'a>(signature: &'a str, prefix: &str) -> Option<&'a str> {
    let (_, tail) = signature.split_once(prefix)?;
    let (message, _) = tail.split_once('>')?;
    Some(message.trim().trim_end_matches(',').trim_end())
}

fn collect_protos(
    root: &std::path::Path,
    files: &mut Vec<std::path::PathBuf>,
) -> std::io::Result<()> {
    for entry in std::fs::read_dir(root)? {
        let path = entry?.path();
        if path.is_dir() {
            collect_protos(&path, files)?;
        } else if path.extension().is_some_and(|v| v == "proto") {
            files.push(path);
        }
    }
    Ok(())
}
