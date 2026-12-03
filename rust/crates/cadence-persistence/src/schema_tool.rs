//! Port of Go's schema tools: `go/tools/common/schema` (setup/update tasks,
//! versioned-dir resolution, manifest parsing), `go/tools/sql/conn.go` with the
//! MySQL/PostgreSQL `admin.go` queries, and `go/tools/cassandra/cqlclient.go`.
//! The command-line front ends live in `cadence-server/src/bin/`.

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

/// Error with Go `%w` wrapping: `text` is the full `Error()` string and
/// `wrapped` the wrapped error (if any), used by the CLI exit handler.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ToolError {
    pub text: String,
    pub wrapped: Option<Box<ToolError>>,
}

impl ToolError {
    pub fn new(text: impl Into<String>) -> Self {
        Self { text: text.into(), wrapped: None }
    }
    /// `fmt.Errorf(prefix + "%w", inner)`
    pub fn wrap(prefix: &str, inner: ToolError) -> Self {
        Self { text: format!("{prefix}{}", inner.text), wrapped: Some(Box::new(inner)) }
    }
    /// Go `schema.NewConfigError`.
    pub fn config(msg: impl AsRef<str>) -> Self {
        Self::new(format!("Config Error:{}", msg.as_ref()))
    }
}

impl std::fmt::Display for ToolError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.text)
    }
}

impl std::error::Error for ToolError {}

impl From<String> for ToolError {
    fn from(text: String) -> Self {
        Self::new(text)
    }
}

pub type ToolResult<T> = Result<T, ToolError>;

/// Go `log.Println`/`log.Printf` (stderr, `2006/01/02 15:04:05 ` prefix, UTC).
pub fn go_log(msg: impl AsRef<str>) {
    let secs = SystemTime::now().duration_since(UNIX_EPOCH).map(|d| d.as_secs()).unwrap_or(0);
    let stamp = chrono::DateTime::from_timestamp(secs as i64, 0)
        .map(|t| t.format("%Y/%m/%d %H:%M:%S").to_string())
        .unwrap_or_default();
    let msg = msg.as_ref();
    if msg.ends_with('\n') {
        eprint!("{stamp} {msg}");
    } else {
        eprintln!("{stamp} {msg}");
    }
}

/// Go `flag(opt)` helper.
pub fn flag(opt: &str) -> String {
    format!("(-{opt})")
}

/// Go os.PathError text for an io error (`open <path>: no such file or directory`).
pub fn go_path_err(op: &str, path: &str, error: &std::io::Error) -> String {
    format!("{op} {path}: {}", go_errno_text(error))
}

fn go_errno_text(error: &std::io::Error) -> String {
    match error.kind() {
        std::io::ErrorKind::NotFound => "no such file or directory".into(),
        std::io::ErrorKind::PermissionDenied => "permission denied".into(),
        std::io::ErrorKind::NotADirectory => "not a directory".into(),
        std::io::ErrorKind::IsADirectory => "is a directory".into(),
        _ => {
            let text = error.to_string();
            match text.find(" (os error") {
                Some(idx) => {
                    let mut t = text[..idx].to_string();
                    if let Some(first) = t.get(0..1) {
                        let lower = first.to_lowercase();
                        t.replace_range(0..1, &lower);
                    }
                    t
                }
                None => text,
            }
        }
    }
}

/// Go `rmspaceRegex.ReplaceAllString(s, " ")` with `\s+` (RE2 `[\t\n\f\r ]`).
pub fn rmspace(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut in_space = false;
    for c in s.chars() {
        if matches!(c, '\t' | '\n' | '\x0c' | '\r' | ' ') {
            if !in_space {
                out.push(' ');
                in_space = true;
            }
        } else {
            out.push(c);
            in_space = false;
        }
    }
    out
}

// ---------------------------------------------------------------- version.go

fn is_digits(s: &str) -> bool {
    !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit())
}

/// `^\d+(\.\d+)?$`
fn is_version_num(s: &str) -> bool {
    match s.split_once('.') {
        Some((a, b)) => is_digits(a) && is_digits(b),
        None => is_digits(s),
    }
}

/// `^v\d+(\.\d+)?$`
pub fn is_version_str(s: &str) -> bool {
    s.strip_prefix('v').is_some_and(is_version_num)
}

/// `^s\d+(\.\d+)?-\d+(\.\d+)?$`
pub fn is_squash_version_str(s: &str) -> bool {
    match s.strip_prefix('s').and_then(|r| r.split_once('-')) {
        Some((a, b)) => is_version_num(a) && is_version_num(b),
        None => false,
    }
}

fn go_atoi(s: &str) -> Option<i64> {
    let digits = s.strip_prefix(['+', '-']).unwrap_or(s);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    s.parse::<i64>().ok()
}

/// Go `parseVersion`: returns (major, minor); on a parse error the failing
/// part is 0 and parsing stops (errors are ignored by `cmpVersion`).
fn parse_version(ver: &str) -> (i64, i64) {
    if ver.is_empty() {
        return (0, 0);
    }
    let vals: Vec<&str> = ver.split('.').collect();
    let major = match go_atoi(vals[0]) {
        Some(v) => v,
        None => return (0, 0),
    };
    let minor = if vals.len() > 1 { go_atoi(vals[1]).unwrap_or(0) } else { 0 };
    (major, minor)
}

/// Go `cmpVersion`.
pub fn cmp_version(a: &str, b: &str) -> i64 {
    let (a_major, a_minor) = parse_version(a);
    let (b_major, b_minor) = parse_version(b);
    if a_major != b_major {
        return a_major - b_major;
    }
    a_minor - b_minor
}

/// Go `parseValidateVersion`.
pub fn parse_validate_version(ver: &str) -> Result<String, String> {
    if ver.is_empty() {
        return Err("version is empty".into());
    }
    if is_version_str(ver) {
        return Ok(ver[1..].to_string());
    }
    if !is_version_num(ver) {
        return Err("invalid version, expected format is x.x".into());
    }
    Ok(ver.to_string())
}

// ------------------------------------------------------------------- util.go

/// Go `ParseFile`: lines are trimmed, `--` starts a comment, statements are
/// terminated by `;` and lines are concatenated without a separator.
pub fn parse_file(content: &str) -> Vec<String> {
    let mut stmts = Vec::new();
    let mut curr = String::new();
    for line in content.split('\n') {
        let line = line.trim();
        if line.is_empty() {
            continue;
        }
        let token = line.split("--").next().unwrap_or("");
        if !token.is_empty() {
            curr.push_str(token);
            if curr.ends_with(';') {
                stmts.push(std::mem::take(&mut curr));
            }
        }
    }
    stmts
}

// -------------------------------------------------------------- types.go

/// Go `SchemaClient`. Errors carry the Go driver error text.
pub trait SchemaClient {
    fn exec_ddl_query(&mut self, stmt: &str) -> Result<(), String>;
    fn drop_all_tables(&mut self) -> Result<(), String>;
    fn create_schema_version_tables(&mut self) -> Result<(), String>;
    fn read_schema_version(&mut self) -> Result<String, String>;
    fn update_schema_version(&mut self, new_version: &str, min_compatible_version: &str) -> Result<(), String>;
    fn write_schema_update_log(&mut self, old_version: &str, new_version: &str, manifest_md5: &str, desc: &str) -> Result<(), String>;
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SetupConfig {
    pub schema_file_path: String,
    pub initial_version: String,
    pub overwrite: bool,
    pub disable_versioning: bool,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct UpdateConfig {
    pub db_name: String,
    pub target_version: String,
    pub schema_dir: Option<PathBuf>,
    pub is_dry_run: bool,
}

// ------------------------------------------------------------- handler.go

/// Go `VerifyCompatibleVersion`.
pub fn verify_compatible_version(db: &mut dyn SchemaClient, db_name: &str, expected: &str) -> ToolResult<()> {
    let version = db.read_schema_version().map_err(|e| {
        ToolError::wrap(&format!("reading schema version keyspace/database: {db_name:?}, error: "), ToolError::new(e))
    })?;
    if cmp_version(&version, expected) < 0 {
        return Err(ToolError::new(format!(
            "version mismatch for keyspace/database: {db_name:?}. Expected version: {expected} cannot be greater than Actual version: {version}"
        )));
    }
    Ok(())
}

/// Go `newSetupConfig` + `validateSetupConfig`.
pub fn validate_setup_config(config: &mut SetupConfig) -> ToolResult<()> {
    if config.schema_file_path.is_empty() && config.disable_versioning {
        return Err(ToolError::config(format!("missing schemaFilePath {}", flag("schema-file"))));
    }
    if (config.disable_versioning && !config.initial_version.is_empty())
        || (!config.disable_versioning && config.initial_version.is_empty())
    {
        return Err(ToolError::config(format!(
            "either {} or {} but not both must be specified",
            flag("disable-versioning"),
            flag("version")
        )));
    }
    if !config.disable_versioning {
        let ver = parse_validate_version(&config.initial_version)
            .map_err(|e| ToolError::config(format!("invalid {} argument:{e}", flag("version"))))?;
        config.initial_version = ver;
    }
    Ok(())
}

/// Go `newUpdateConfig` + `validateUpdateConfig`.
pub fn new_update_config(schema_dir: &str, dry_run: bool, target_version: &str) -> ToolResult<UpdateConfig> {
    if schema_dir.is_empty() {
        return Err(ToolError::config(format!("missing {} argument ", flag("schema-dir"))));
    }
    let mut config = UpdateConfig {
        db_name: String::new(),
        target_version: target_version.to_string(),
        schema_dir: Some(PathBuf::from(schema_dir)),
        is_dry_run: dry_run,
    };
    validate_update_config(&mut config)?;
    Ok(config)
}

pub fn validate_update_config(config: &mut UpdateConfig) -> ToolResult<()> {
    if config.schema_dir.is_none() {
        return Err(ToolError::config("schema file system is not set"));
    }
    if !config.target_version.is_empty() {
        let ver = parse_validate_version(&config.target_version)
            .map_err(|e| ToolError::config(format!("invalid {} argument:{e}", flag("version"))))?;
        config.target_version = ver;
    }
    Ok(())
}

pub fn setup_from_config(config: &mut SetupConfig, db: &mut dyn SchemaClient) -> ToolResult<()> {
    validate_setup_config(config)?;
    run_setup_task(db, config)
}

pub fn update_from_config(config: &mut UpdateConfig, db: &mut dyn SchemaClient) -> ToolResult<()> {
    validate_update_config(config)?;
    run_update_task(db, config)
}

// ----------------------------------------------------------- setuptask.go

pub fn run_setup_task(db: &mut dyn SchemaClient, config: &SetupConfig) -> ToolResult<()> {
    go_log(format!(
        "Starting schema setup, config=&{{SchemaFilePath:{} InitialVersion:{} Overwrite:{} DisableVersioning:{}}}\n",
        config.schema_file_path, config.initial_version, config.overwrite, config.disable_versioning
    ));
    if config.overwrite {
        db.drop_all_tables()?;
    }
    if !config.disable_versioning {
        go_log("Setting up version tables\n");
        db.create_schema_version_tables()?;
    }
    if !config.schema_file_path.is_empty() {
        let content = read_text(Path::new(&config.schema_file_path))
            .map_err(|e| ToolError::new(go_path_err("open", &config.schema_file_path, &e)))?;
        let stmts = parse_file(&content);
        go_log("----- Creating types and tables -----");
        for stmt in &stmts {
            go_log(rmspace(stmt));
            db.exec_ddl_query(stmt)?;
        }
        go_log("----- Done -----");
    }
    if !config.disable_versioning {
        go_log(format!("Setting initial schema version to {}\n", config.initial_version));
        db.update_schema_version(&config.initial_version, &config.initial_version)?;
        go_log("Updating schema update log\n");
        db.write_schema_update_log("0", &config.initial_version, "", "initial version")?;
    }
    go_log("Schema setup complete");
    Ok(())
}

fn read_text(path: &Path) -> std::io::Result<String> {
    let bytes = std::fs::read(path)?;
    Ok(String::from_utf8_lossy(&bytes).into_owned())
}

// ---------------------------------------------------------- updatetask.go

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Manifest {
    pub curr_version: String,
    pub min_compatible_version: String,
    pub description: String,
    pub schema_update_cql_files: Vec<String>,
    pub md5: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChangeSet {
    pub version: String,
    pub manifest: Manifest,
    pub cql_stmts: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SquashVersion {
    pub prev: String,
    pub ver: String,
    pub dir_name: String,
}

const WHITELISTED_CQL_PREFIXES: [&str; 4] = ["CREATE", "ALTER", "INSERT", "DROP"];

pub fn run_update_task(db: &mut dyn SchemaClient, config: &UpdateConfig) -> ToolResult<()> {
    go_log(format!(
        "UpdateSchemeTask started, config=&{{DBName:{} TargetVersion:{} SchemaFS:{} IsDryRun:{}}}\n",
        config.db_name,
        config.target_version,
        config.schema_dir.as_deref().map(|p| p.display().to_string()).unwrap_or_else(|| "<nil>".into()),
        config.is_dry_run
    ));
    let curr_ver = db
        .read_schema_version()
        .map_err(|e| ToolError::new(format!("error reading current schema version:{e}")))?;
    let updates = build_change_set(config, &curr_ver)?;
    if config.is_dry_run {
        go_log("In DryRun mode, this command will only print queries without executing.....");
        if updates.is_empty() {
            go_log("Found zero updates to run");
        }
        for upd in &updates {
            let m = &upd.manifest;
            go_log(format!(
                "DryRun of updating to version: {}, manifest: &{{{} {} {} [{}] {}}} \n",
                upd.version,
                m.curr_version,
                m.min_compatible_version,
                m.description,
                m.schema_update_cql_files.join(" "),
                m.md5
            ));
            for stmt in &upd.cql_stmts {
                go_log(format!("DryRun query:{stmt} \n"));
            }
        }
    } else {
        execute_updates(db, curr_ver, &updates)?;
    }
    go_log("UpdateSchemeTask done\n");
    Ok(())
}

fn execute_updates(db: &mut dyn SchemaClient, mut curr_ver: String, updates: &[ChangeSet]) -> ToolResult<()> {
    if updates.is_empty() {
        go_log(format!("found zero updates from current version {curr_ver}"));
        return Ok(());
    }
    let upd_start = Instant::now();
    for cs in updates {
        let cs_start = Instant::now();
        go_log(format!("---- Executing updates for version {} ----\n", cs.version));
        for stmt in &cs.cql_stmts {
            go_log(rmspace(stmt));
            db.exec_ddl_query(stmt)
                .map_err(|e| ToolError::new(format!("error executing CQL statement:{e}")))?;
        }
        go_log("---- Done ----\n");
        db.update_schema_version(&cs.version, &cs.manifest.min_compatible_version)
            .map_err(|e| ToolError::new(format!("failed to update schema_version table, err={e}")))?;
        db.write_schema_update_log(&curr_ver, &cs.manifest.curr_version, &cs.manifest.md5, &cs.manifest.description)
            .map_err(|e| ToolError::new(format!("failed to add entry to schema_update_history, err={e}")))?;
        go_log(format!(
            "Schema updated from {} to {}, elapsed {}\n",
            curr_ver,
            cs.version,
            go_duration(cs_start.elapsed())
        ));
        curr_ver = cs.version.clone();
    }
    go_log(format!("All schema changes completed in {}\n", go_duration(upd_start.elapsed())));
    Ok(())
}

/// Approximation of Go `time.Duration.String`.
pub fn go_duration(d: Duration) -> String {
    format!("{d:?}")
}

/// Go `UpdateTask.BuildChangeSet`.
pub fn build_change_set(config: &UpdateConfig, curr_ver: &str) -> ToolResult<Vec<ChangeSet>> {
    let root = config.schema_dir.clone().unwrap_or_default();
    let ver_dirs = read_schema_dir(&root, curr_ver, &config.target_version)
        .map_err(|e| ToolError::new(format!("error listing schema dir:{e}")))?;
    let mut result = Vec::new();
    for vd in ver_dirs {
        let m = read_manifest(&root, &vd)
            .map_err(|e| ToolError::new(format!("error processing manifest for version {vd}:{e}")))?;
        let expected = if is_squash_version_str(&vd) {
            squash_dir_to_version(&vd).1
        } else {
            dir_to_version(&vd).to_string()
        };
        if m.curr_version != expected {
            return Err(ToolError::new(format!(
                "manifest version doesn't match with dirname, dir={vd},manifest.version={}",
                m.curr_version
            )));
        }
        let stmts = parse_sql_stmts(&root, &vd, &m)?;
        validate_cql_stmts(&stmts).map_err(|e| ToolError::new(format!("error processing version {vd}:{e}")))?;
        result.push(ChangeSet { version: m.curr_version.clone(), manifest: m, cql_stmts: stmts });
    }
    Ok(result)
}

fn parse_sql_stmts(root: &Path, dir: &str, manifest: &Manifest) -> ToolResult<Vec<String>> {
    let mut result = Vec::new();
    for file in &manifest.schema_update_cql_files {
        let path = format!("{dir}/{file}");
        let content = read_text(&root.join(&path))
            .map_err(|e| ToolError::new(format!("error opening file {path}, err={}", go_path_err("open", &path, &e))))?;
        result.extend(parse_file(&content));
    }
    if result.is_empty() {
        return Err(ToolError::new(format!("found 0 updates in dir {dir}")));
    }
    Ok(result)
}

pub fn validate_cql_stmts(stmts: &[String]) -> Result<(), String> {
    for stmt in stmts {
        if !WHITELISTED_CQL_PREFIXES.iter().any(|p| stmt.starts_with(p)) {
            return Err(format!("CQL prefix not in whitelist, stmt={stmt}"));
        }
    }
    Ok(())
}

/// Go `encoding/json` field lookup: exact key first, then case-insensitive.
fn json_field<'a>(obj: &'a serde_json::Map<String, serde_json::Value>, name: &str) -> Option<&'a serde_json::Value> {
    obj.get(name).or_else(|| obj.iter().find(|(k, _)| k.eq_ignore_ascii_case(name)).map(|(_, v)| v))
}

fn json_string(obj: &serde_json::Map<String, serde_json::Value>, name: &str) -> Result<String, String> {
    match json_field(obj, name) {
        None | Some(serde_json::Value::Null) => Ok(String::new()),
        Some(serde_json::Value::String(s)) => Ok(s.clone()),
        Some(other) => Err(format!(
            "json: cannot unmarshal {} into Go struct field manifest.{name} of type string",
            json_kind(other)
        )),
    }
}

fn json_kind(v: &serde_json::Value) -> &'static str {
    match v {
        serde_json::Value::Bool(_) => "bool",
        serde_json::Value::Number(_) => "number",
        serde_json::Value::String(_) => "string",
        serde_json::Value::Array(_) => "array",
        serde_json::Value::Object(_) => "object",
        serde_json::Value::Null => "null",
    }
}

/// Go `readManifest`.
pub fn read_manifest(root: &Path, subdir: &str) -> Result<Manifest, String> {
    let blob = std::fs::read(root.join(subdir).join("manifest.json"))
        .map_err(|e| go_path_err("open", "manifest.json", &e))?;
    let value: serde_json::Value = serde_json::from_slice(&blob).map_err(|e| e.to_string())?;
    let obj = match value {
        serde_json::Value::Object(obj) => obj,
        serde_json::Value::Null => serde_json::Map::new(),
        other => {
            return Err(format!("json: cannot unmarshal {} into Go value of type schema.manifest", json_kind(&other)));
        }
    };
    let mut manifest = Manifest {
        curr_version: json_string(&obj, "CurrVersion")?,
        min_compatible_version: json_string(&obj, "MinCompatibleVersion")?,
        description: json_string(&obj, "Description")?,
        ..Default::default()
    };
    match json_field(&obj, "SchemaUpdateCqlFiles") {
        None | Some(serde_json::Value::Null) => {}
        Some(serde_json::Value::Array(items)) => {
            for item in items {
                match item {
                    serde_json::Value::String(s) => manifest.schema_update_cql_files.push(s.clone()),
                    serde_json::Value::Null => manifest.schema_update_cql_files.push(String::new()),
                    other => {
                        return Err(format!(
                            "json: cannot unmarshal {} into Go struct field manifest.SchemaUpdateCqlFiles of type string",
                            json_kind(other)
                        ))
                    }
                }
            }
        }
        Some(other) => {
            return Err(format!(
                "json: cannot unmarshal {} into Go struct field manifest.SchemaUpdateCqlFiles of type []string",
                json_kind(other)
            ))
        }
    }
    manifest.curr_version =
        parse_validate_version(&manifest.curr_version).map_err(|_| "invalid CurrVersion in manifest".to_string())?;
    let min_ver = parse_validate_version(&manifest.min_compatible_version)?;
    if manifest.min_compatible_version.is_empty() {
        return Err("invalid MinCompatibleVersion in manifest".into());
    }
    manifest.min_compatible_version = min_ver;
    if manifest.schema_update_cql_files.is_empty() {
        return Err("manifest missing SchemaUpdateCqlFiles".into());
    }
    manifest.md5 = md5_hex(&blob);
    Ok(manifest)
}

/// Go `readSchemaDir` (sorted directory listing, then filter / shortest path).
pub fn read_schema_dir(root: &Path, start_ver: &str, end_ver: &str) -> Result<Vec<String>, String> {
    let entries = std::fs::read_dir(root).map_err(|e| go_path_err("open", ".", &e))?;
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| go_path_err("readdirent", ".", &e))?;
        let is_dir = entry.file_type().map(|t| t.is_dir()).unwrap_or(false);
        if is_dir {
            names.push(entry.file_name().to_string_lossy().into_owned());
        }
    }
    names.sort();
    let (result, squashes) = filter_directories(&names, start_ver, end_ver)?;
    if squashes.is_empty() || result.is_empty() {
        return Ok(result);
    }
    let end = dir_to_version(result.last().expect("non-empty")).to_string();
    Ok(find_shortest_path(start_ver, &end, &result, &squashes))
}

/// Go `filterDirectories`.
pub fn filter_directories(
    dir_names: &[String],
    start_ver: &str,
    end_ver: &str,
) -> Result<(Vec<String>, Vec<SquashVersion>), String> {
    let mut end_found = false;
    let mut highest_ver = String::new();
    let mut result = Vec::new();
    let mut squashes = Vec::new();
    let has_end_ver = !end_ver.is_empty();
    if has_end_ver && cmp_version(start_ver, end_ver) >= 0 {
        return Err(format!("startVer ({start_ver}) must be less than endVer ({end_ver})"));
    }
    for dirname in dir_names {
        let (prev, ver) = if is_version_str(dirname) {
            (String::new(), dir_to_version(dirname).to_string())
        } else if is_squash_version_str(dirname) {
            let (p, v) = squash_dir_to_version(dirname);
            if cmp_version(&p, &v) >= 0 {
                return Err(format!("invalid squashed version {dirname:?}, {p} >= {v}"));
            }
            (p, v)
        } else {
            continue;
        };
        if highest_ver.is_empty() || cmp_version(&ver, &highest_ver) > 0 {
            highest_ver = ver.clone();
        }
        let lowcmp = cmp_version(&ver, start_ver);
        let highcmp = if has_end_ver { cmp_version(&ver, end_ver) } else { 0 };
        if lowcmp <= 0 || highcmp > 0 {
            continue;
        }
        if !prev.is_empty() && cmp_version(&prev, start_ver) < 0 {
            continue;
        }
        end_found = end_found || highcmp == 0;
        if prev.is_empty() {
            result.push(dirname.clone());
        } else {
            squashes.push(SquashVersion { prev, ver, dir_name: dirname.clone() });
        }
    }
    if has_end_ver && !end_found {
        return Err(format!("version dir not found for target version {end_ver}"));
    }
    if !has_end_ver && result.is_empty() && squashes.is_empty() {
        if highest_ver.is_empty() || cmp_version(start_ver, &highest_ver) != 0 {
            return Err(format!("no subdirs found with version >= {start_ver}"));
        }
        return Ok((result, Vec::new()));
    }
    result.sort_by(|a, b| cmp_version(dir_to_version(a), dir_to_version(b)).cmp(&0));
    Ok((result, squashes))
}

pub fn dir_to_version(dir: &str) -> &str {
    &dir[1..]
}

pub fn squash_dir_to_version(dir: &str) -> (String, String) {
    let mut splits = dir[1..].split('-');
    (splits.next().unwrap_or("").to_string(), splits.next().unwrap_or("").to_string())
}

/// Go `findShortestPath` (gonum Dijkstra over unit-weight edges).
pub fn find_shortest_path(start_ver: &str, end_ver: &str, increments: &[String], shortcuts: &[SquashVersion]) -> Vec<String> {
    let mut node_map: HashMap<String, usize> = HashMap::new();
    let add_node = |v: &str, m: &mut HashMap<String, usize>| -> usize {
        let id = m.len();
        m.insert(v.to_string(), id);
        id
    };
    let start = add_node(start_ver, &mut node_map);
    let end = add_node(end_ver, &mut node_map);
    // (from, to) -> dirName; SetEdge replaces an existing edge.
    let mut edges: Vec<((usize, usize), String)> = Vec::new();
    let set_edge = |from: usize, to: usize, dir: &str, edges: &mut Vec<((usize, usize), String)>| {
        if let Some(e) = edges.iter_mut().find(|(k, _)| *k == (from, to)) {
            e.1 = dir.to_string();
        } else {
            edges.push(((from, to), dir.to_string()));
        }
    };
    let mut prev = start;
    for inc in increments {
        let v = dir_to_version(inc);
        let next = if v != end_ver { add_node(v, &mut node_map) } else { end };
        set_edge(prev, next, inc, &mut edges);
        prev = next;
    }
    for s in shortcuts {
        if let (Some(&l), Some(&r)) = (node_map.get(&s.prev), node_map.get(&s.ver)) {
            set_edge(l, r, &s.dir_name, &mut edges);
        }
    }
    // Unit weights: BFS yields a shortest path.
    let n = node_map.len().max(end + 1);
    let mut pred: Vec<Option<usize>> = vec![None; n];
    let mut seen = vec![false; n];
    seen[start] = true;
    let mut queue = std::collections::VecDeque::from([start]);
    while let Some(u) = queue.pop_front() {
        let mut outs: Vec<usize> = edges.iter().filter(|((f, _), _)| *f == u).map(|((_, t), _)| *t).collect();
        outs.sort_unstable();
        for t in outs {
            if !seen[t] {
                seen[t] = true;
                pred[t] = Some(u);
                queue.push_back(t);
            }
        }
    }
    if !seen[end] || start == end {
        return Vec::new();
    }
    let mut path = vec![end];
    let mut cur = end;
    while let Some(p) = pred[cur] {
        path.push(p);
        cur = p;
    }
    path.reverse();
    path.windows(2)
        .map(|w| edges.iter().find(|(k, _)| *k == (w[0], w[1])).map(|(_, d)| d.clone()).unwrap_or_default())
        .collect()
}

/// MD5 (RFC 1321) hex digest, used only to version manifests like Go.
pub fn md5_hex(data: &[u8]) -> String {
    const S: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20, 5, 9, 14, 20,
        4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    let k: Vec<u32> = (0..64).map(|i| ((i as f64 + 1.0).sin().abs() * 4294967296.0) as u32).collect();
    let (mut a0, mut b0, mut c0, mut d0) = (0x67452301u32, 0xefcdab89u32, 0x98badcfeu32, 0x10325476u32);
    let mut msg = data.to_vec();
    let bit_len = (data.len() as u64).wrapping_mul(8);
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    for chunk in msg.chunks(64) {
        let m: Vec<u32> = chunk.chunks(4).map(|w| u32::from_le_bytes([w[0], w[1], w[2], w[3]])).collect();
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = match i / 16 {
                0 => ((b & c) | (!b & d), i),
                1 => ((d & b) | (!d & c), (5 * i + 1) % 16),
                2 => (b ^ c ^ d, (3 * i + 5) % 16),
                _ => (c ^ (b | !d), (7 * i) % 16),
            };
            let f = f.wrapping_add(a).wrapping_add(k[i]).wrapping_add(m[g]);
            a = d;
            d = c;
            c = b;
            b = b.wrapping_add(f.rotate_left(S[i]));
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    [a0, b0, c0, d0].iter().flat_map(|v| v.to_le_bytes()).map(|b| format!("{b:02x}")).collect()
}

fn now_utc_naive() -> chrono::NaiveDateTime {
    let d = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
    chrono::DateTime::from_timestamp(d.as_secs() as i64, d.subsec_nanos())
        .unwrap_or_default()
        .naive_utc()
}

fn year_month(now: chrono::NaiveDateTime) -> (i32, i32) {
    use chrono::Datelike;
    (now.year(), now.month() as i32)
}

// ------------------------------------------------------- tools/sql/conn.go

/// Go `config.TLS` subset used by the schema tools.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ToolTls {
    pub enabled: bool,
    pub cert_file: String,
    pub key_file: String,
    pub ca_file: String,
    pub enable_host_verification: bool,
    pub server_name: String,
}

/// Go `config.SQL` subset built by `parseConnectConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SqlConnectConfig {
    pub connect_addr: String,
    pub user: String,
    pub password: String,
    pub database_name: String,
    pub plugin_name: String,
    pub connect_attributes: HashMap<String, String>,
    pub tls: Option<ToolTls>,
}

/// Go `ValidateConnectConfig`.
pub fn validate_sql_connect_config(cfg: &SqlConnectConfig) -> ToolResult<()> {
    if cfg.connect_addr.is_empty() {
        return Err(ToolError::config(format!("missing sql endpoint argument {}", flag("endpoint"))));
    }
    if cfg.database_name.is_empty() {
        return Err(ToolError::config(format!("missing {} argument", flag("database"))));
    }
    if let Some(tls) = cfg.tls.as_ref().filter(|t| t.enabled) {
        let ca = !tls.ca_file.is_empty();
        let cert = !tls.cert_file.is_empty();
        let key = !tls.key_file.is_empty();
        if cert != key {
            return Err(ToolError::config("must have both CertFile and KeyFile set"));
        }
        if !ca && !cert && !key {
            return Err(ToolError::config("must provide tls certs to use"));
        }
    }
    Ok(())
}

#[allow(clippy::large_enum_variant)]
enum SqlBackend {
    MySql(mysql::Conn),
    Postgres(postgres::Client),
}

/// Go `tools/sql.Connection` (an AdminDB for mysql or postgres).
pub struct SqlConnection {
    db_name: String,
    backend: SqlBackend,
}

fn mysql_err(e: mysql::Error) -> String {
    match e {
        mysql::Error::MySqlError(e) => format!("Error {} ({}): {}", e.code, e.state, e.message),
        other => other.to_string(),
    }
}

fn pg_err(e: postgres::Error) -> String {
    match e.as_db_error() {
        Some(db) => format!("pq: {}", db.message()),
        None => e.to_string(),
    }
}

impl SqlConnection {
    /// Go `NewConnection` -> `sql.NewSQLAdminDB`.
    pub fn new(cfg: &SqlConnectConfig) -> Result<Self, String> {
        let backend = match cfg.plugin_name.as_str() {
            "mysql" => {
                let tls = cfg.tls.as_ref().map(|t| crate::matching_mysql::MySqlTlsConfig {
                    enabled: t.enabled,
                    ssl_mode: String::new(),
                    ca_file: t.ca_file.clone(),
                    cert_file: t.cert_file.clone(),
                    key_file: t.key_file.clone(),
                    enable_host_verification: t.enable_host_verification,
                    require_client_auth: false,
                });
                let store_cfg = crate::matching_mysql::MySqlTaskStoreConfig {
                    user: cfg.user.clone(),
                    password: cfg.password.clone(),
                    database_name: cfg.database_name.clone(),
                    connect_protocol: "tcp".into(),
                    connect_addr: cfg.connect_addr.clone(),
                    connect_attributes: cfg.connect_attributes.clone(),
                    max_conns: 0,
                    max_idle_conns: 0,
                    max_conn_lifetime: None,
                    n_shards: 1,
                    use_multiple_databases: false,
                    multiple_databases_config: Vec::new(),
                    encoding: crate::matching_blob::BlobEncoding::ThriftRW,
                    tls,
                };
                let opts = crate::matching_mysql::mysql_options(&store_cfg).map_err(|e| e.to_string())?;
                let opts = if cfg.database_name.is_empty() {
                    mysql::Opts::from(mysql::OptsBuilder::from_opts(opts).db_name(None::<String>))
                } else {
                    opts
                };
                SqlBackend::MySql(mysql::Conn::new(opts).map_err(mysql_err)?)
            }
            "postgres" => {
                // postgres doesn't allow to connect with empty dbName, the admin dbName is "postgres"
                let db_name = if cfg.database_name.is_empty() { "postgres".to_string() } else { cfg.database_name.clone() };
                let shard = crate::matching_postgres::PostgresShardConfig {
                    connect_addr: cfg.connect_addr.clone(),
                    user: cfg.user.clone(),
                    password: cfg.password.clone(),
                    database_name: db_name,
                    connect_attributes: cfg.connect_attributes.clone(),
                    tls: cfg.tls.as_ref().map(|t| crate::matching_postgres::PostgresTlsConfig {
                        enabled: t.enabled,
                        ssl_mode: String::new(),
                        ca_file: t.ca_file.clone(),
                        cert_file: t.cert_file.clone(),
                        key_file: t.key_file.clone(),
                    }),
                };
                let (options, tls) = crate::matching_postgres::postgres_options(&shard).map_err(|e| e.to_string())?;
                let client = match tls {
                    Some(tls) => {
                        let connector = crate::matching_postgres::postgres_tls_connector(&tls).map_err(|e| e.to_string())?;
                        options.connect(connector).map_err(pg_err)?
                    }
                    None => options.connect(postgres::NoTls).map_err(pg_err)?,
                };
                SqlBackend::Postgres(client)
            }
            other => return Err(format!("plugin {other:?} not found")),
        };
        Ok(Self { db_name: cfg.database_name.clone(), backend })
    }

    fn exec(&mut self, stmt: &str, params: Vec<SqlParam>) -> Result<(), String> {
        match &mut self.backend {
            SqlBackend::MySql(conn) => {
                use mysql::prelude::Queryable;
                if params.is_empty() {
                    conn.query_drop(stmt).map_err(mysql_err)
                } else {
                    let values: Vec<mysql::Value> = params
                        .into_iter()
                        .map(|p| match p {
                            SqlParam::Str(s) => mysql::Value::from(s),
                            SqlParam::Int(i) => mysql::Value::from(i),
                            SqlParam::Time(t) => mysql::Value::from(t),
                        })
                        .collect();
                    conn.exec_drop(stmt, mysql::Params::Positional(values)).map_err(mysql_err)
                }
            }
            SqlBackend::Postgres(client) => {
                if params.is_empty() {
                    client.batch_execute(stmt).map_err(pg_err)
                } else {
                    let boxed: Vec<Box<dyn postgres::types::ToSql + Sync>> = params
                        .into_iter()
                        .map(|p| -> Box<dyn postgres::types::ToSql + Sync> {
                            match p {
                                SqlParam::Str(s) => Box::new(s),
                                SqlParam::Int(i) => Box::new(i),
                                SqlParam::Time(t) => Box::new(t),
                            }
                        })
                        .collect();
                    let refs: Vec<&(dyn postgres::types::ToSql + Sync)> = boxed.iter().map(|b| b.as_ref()).collect();
                    client.execute(stmt, &refs).map(|_| ()).map_err(pg_err)
                }
            }
        }
    }

    fn query_strings(&mut self, stmt: &str, arg: Option<&str>) -> Result<Vec<Option<String>>, String> {
        match &mut self.backend {
            SqlBackend::MySql(conn) => {
                use mysql::prelude::Queryable;
                match arg {
                    Some(a) => conn.exec::<Option<String>, _, _>(stmt, (a,)).map_err(mysql_err),
                    None => conn.query::<Option<String>, _>(stmt).map_err(mysql_err),
                }
            }
            SqlBackend::Postgres(client) => {
                let rows = match arg {
                    Some(a) => client.query(stmt, &[&a]),
                    None => client.query(stmt, &[]),
                }
                .map_err(pg_err)?;
                rows.iter().map(|r| r.try_get::<_, Option<String>>(0).map_err(pg_err)).collect()
            }
        }
    }

    pub fn is_mysql(&self) -> bool {
        matches!(self.backend, SqlBackend::MySql(_))
    }

    pub fn list_tables(&mut self) -> Result<Vec<String>, String> {
        let rows = if self.is_mysql() {
            let q = format!("SHOW TABLES FROM {}", self.db_name);
            self.query_strings(&q, None)?
        } else {
            self.query_strings("select table_name from information_schema.tables where table_schema='public'", None)?
        };
        Ok(rows.into_iter().map(Option::unwrap_or_default).collect())
    }

    pub fn drop_table(&mut self, name: &str) -> Result<(), String> {
        self.exec(&format!("DROP TABLE IF EXISTS {name}"), Vec::new())
    }

    pub fn create_database(&mut self, name: &str) -> Result<(), String> {
        let q = if self.is_mysql() {
            format!("CREATE DATABASE {name} CHARACTER SET UTF8")
        } else {
            format!("CREATE database {name}")
        };
        self.exec(&q, Vec::new())
    }

    pub fn drop_database(&mut self, name: &str) -> Result<(), String> {
        self.exec(&format!("DROP DATABASE IF EXISTS {name}"), Vec::new())
    }
}

enum SqlParam {
    Str(String),
    Int(i32),
    Time(chrono::NaiveDateTime),
}

impl SchemaClient for SqlConnection {
    fn exec_ddl_query(&mut self, stmt: &str) -> Result<(), String> {
        self.exec(stmt, Vec::new())
    }

    fn drop_all_tables(&mut self) -> Result<(), String> {
        for tab in self.list_tables()? {
            self.drop_table(&tab)?;
        }
        Ok(())
    }

    fn create_schema_version_tables(&mut self) -> Result<(), String> {
        let (version, history) = if self.is_mysql() {
            (
                "CREATE TABLE IF NOT EXISTS schema_version(db_name VARCHAR(255) not null PRIMARY KEY, creation_time DATETIME(6), curr_version VARCHAR(64), min_compatible_version VARCHAR(64));",
                "CREATE TABLE IF NOT EXISTS schema_update_history(year int not null, month int not null, update_time DATETIME(6) not null, description VARCHAR(255), manifest_md5 VARCHAR(64), new_version VARCHAR(64), old_version VARCHAR(64), PRIMARY KEY (year, month, update_time));",
            )
        } else {
            (
                "CREATE TABLE IF NOT EXISTS schema_version(db_name VARCHAR(255) not null PRIMARY KEY, creation_time TIMESTAMP, curr_version VARCHAR(64), min_compatible_version VARCHAR(64));",
                "CREATE TABLE IF NOT EXISTS schema_update_history(year int not null, month int not null, update_time TIMESTAMP not null, description VARCHAR(255), manifest_md5 VARCHAR(64), new_version VARCHAR(64), old_version VARCHAR(64), PRIMARY KEY (year, month, update_time));",
            )
        };
        self.exec(version, Vec::new())?;
        self.exec(history, Vec::new())
    }

    fn read_schema_version(&mut self) -> Result<String, String> {
        let q = if self.is_mysql() {
            "SELECT curr_version from schema_version where db_name=?"
        } else {
            "SELECT curr_version from schema_version where db_name=$1"
        };
        let db = self.db_name.clone();
        match self.query_strings(q, Some(&db))?.into_iter().next() {
            None => Err("sql: no rows in result set".into()),
            Some(None) => Err(
                "sql: Scan error on column index 0, name \"curr_version\": converting NULL to string is unsupported".into(),
            ),
            Some(Some(v)) => Ok(v),
        }
    }

    fn update_schema_version(&mut self, new_version: &str, min_compatible_version: &str) -> Result<(), String> {
        let q = if self.is_mysql() {
            "REPLACE into schema_version(db_name, creation_time, curr_version, min_compatible_version) VALUES (?,?,?,?)"
        } else {
            "INSERT into schema_version(db_name, creation_time, curr_version, min_compatible_version) VALUES ($1,$2,$3,$4)
										ON CONFLICT (db_name) DO UPDATE
										  SET creation_time = excluded.creation_time,
										   	  curr_version = excluded.curr_version,
										      min_compatible_version = excluded.min_compatible_version;"
        };
        let params = vec![
            SqlParam::Str(self.db_name.clone()),
            SqlParam::Time(now_utc_naive()),
            SqlParam::Str(new_version.into()),
            SqlParam::Str(min_compatible_version.into()),
        ];
        self.exec(q, params)
    }

    fn write_schema_update_log(&mut self, old_version: &str, new_version: &str, manifest_md5: &str, desc: &str) -> Result<(), String> {
        let q = if self.is_mysql() {
            "INSERT into schema_update_history(year, month, update_time, old_version, new_version, manifest_md5, description) VALUES(?,?,?,?,?,?,?)"
        } else {
            "INSERT into schema_update_history(year, month, update_time, old_version, new_version, manifest_md5, description) VALUES($1,$2,$3,$4,$5,$6,$7)"
        };
        let now = now_utc_naive();
        let (year, month) = year_month(now);
        let params = vec![
            SqlParam::Int(year),
            SqlParam::Int(month),
            SqlParam::Time(now),
            SqlParam::Str(old_version.into()),
            SqlParam::Str(new_version.into()),
            SqlParam::Str(manifest_md5.into()),
            SqlParam::Str(desc.into()),
        ];
        self.exec(q, params)
    }
}

// ----------------------------------------------- tools/cassandra/cqlclient.go

pub const DEFAULT_CASSANDRA_TIMEOUT: i64 = 30;
pub const DEFAULT_CASSANDRA_CONNECT_TIMEOUT: i64 = 2;
pub const DEFAULT_CASSANDRA_PORT: i64 = 9042;
pub const SYSTEM_KEYSPACE: &str = "system";
const DEFAULT_NUM_REPLICAS: i64 = 1;

/// Go `CQLClientConfig`.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CqlClientConfig {
    pub hosts: String,
    pub port: i64,
    pub user: String,
    pub password: String,
    pub allowed_authenticators: Vec<String>,
    pub keyspace: String,
    pub timeout: i64,
    pub connect_timeout: i64,
    pub num_replicas: i64,
    pub proto_version: i64,
    pub tls: Option<ToolTls>,
}

/// Go `validateCQLClientConfig`.
pub fn validate_cql_client_config(config: &mut CqlClientConfig) -> ToolResult<()> {
    if config.hosts.is_empty() {
        return Err(ToolError::config(format!("missing cassandra endpoint argument {}", flag("endpoint"))));
    }
    if config.keyspace.is_empty() {
        return Err(ToolError::config(format!("missing {} argument ", flag("keyspace"))));
    }
    if config.port == 0 {
        config.port = DEFAULT_CASSANDRA_PORT;
    }
    if config.num_replicas == 0 {
        config.num_replicas = DEFAULT_NUM_REPLICAS;
    }
    Ok(())
}

/// Go `CqlClientImpl` (consistency ALL, like the Go tool).
pub struct CqlClient {
    cfg: CqlClientConfig,
    session: crate::cassandra::CqlSession,
    runtime: tokio::runtime::Runtime,
}

impl CqlClient {
    /// Go `NewCQLClient`: session creation is retried 3 times with
    /// exponential backoff (1s initial, 10s max).
    pub fn new(cfg: &CqlClientConfig) -> Result<Self, String> {
        let hosts: Vec<String> = cfg.hosts.split(',').map(|h| h.trim().to_string()).collect();
        let mut session_cfg = crate::cassandra::CassandraSessionConfig::from_parts(
            hosts,
            cfg.port as i32,
            cfg.user.clone(),
            cfg.password.clone(),
            cfg.keyspace.clone(),
        )
        .map_err(|e| e.to_string())?;
        if cfg.proto_version != 0 && cfg.proto_version != 4 {
            return Err(format!(
                "Cassandra protoVersion {} is not supported by the Scylla Rust driver (the driver only speaks CQL protocol v4)",
                cfg.proto_version
            ));
        }
        session_cfg.request_timeout = Duration::from_secs(cfg.timeout.max(0) as u64);
        session_cfg.connect_timeout = Duration::from_secs(cfg.connect_timeout.max(0) as u64);
        session_cfg.consistency = scylla::frame::types::Consistency::All;
        session_cfg.allowed_authenticators = cfg.allowed_authenticators.iter().filter(|a| !a.is_empty()).cloned().collect();
        session_cfg.tls = cfg.tls.as_ref().filter(|t| t.enabled).map(|t| crate::cassandra::CassandraTlsConfig {
            ca_files: if t.ca_file.is_empty() { Vec::new() } else { vec![PathBuf::from(&t.ca_file)] },
            cert_file: (!t.cert_file.is_empty()).then(|| PathBuf::from(&t.cert_file)),
            key_file: (!t.key_file.is_empty()).then(|| PathBuf::from(&t.key_file)),
            verify_hostname: t.enable_host_verification,
            server_name: (!t.server_name.is_empty()).then(|| t.server_name.clone()),
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(|e| e.to_string())?;
        let mut delay = Duration::from_secs(1);
        let mut attempt = 0;
        let session = loop {
            attempt += 1;
            match runtime.block_on(session_cfg.connect()) {
                Ok(s) => break s,
                Err(e) if attempt >= 3 => return Err(e.to_string()),
                Err(_) => {
                    std::thread::sleep(delay);
                    delay = (delay * 2).min(Duration::from_secs(10));
                }
            }
        };
        Ok(Self { cfg: cfg.clone(), session, runtime })
    }

    fn exec(&self, stmt: &str, values: Vec<scylla::value::CqlValue>) -> Result<(), String> {
        let mut statement = scylla::statement::Statement::new(stmt.to_string());
        statement.set_consistency(scylla::frame::types::Consistency::All);
        self.runtime
            .block_on(scylla::client::session::Session::query_unpaged(&self.session, statement, values))
            .map(|_| ())
            .map_err(|e| e.to_string())
    }

    fn query_strings(&self, stmt: &str, arg: &str) -> Result<Vec<Option<String>>, String> {
        let mut statement = scylla::statement::Statement::new(stmt.to_string());
        statement.set_consistency(scylla::frame::types::Consistency::All);
        let result = self
            .runtime
            .block_on(scylla::client::session::Session::query_unpaged(&self.session, statement, (arg,)))
            .map_err(|e| e.to_string())?;
        let rows = result.into_rows_result().map_err(|e| e.to_string())?;
        rows.rows::<(Option<String>,)>()
            .map_err(|e| e.to_string())?
            .map(|r| r.map(|(s,)| s).map_err(|e| e.to_string()))
            .collect()
    }

    pub fn create_keyspace(&self, name: &str) -> Result<(), String> {
        self.exec(
            &format!(
                "CREATE KEYSPACE IF NOT EXISTS {name} WITH replication = {{ 'class' : 'SimpleStrategy', 'replication_factor' : {}}};",
                self.cfg.num_replicas
            ),
            Vec::new(),
        )
    }

    pub fn create_nts_keyspace(&self, name: &str, datacenter: &str) -> Result<(), String> {
        self.exec(
            &format!(
                "CREATE KEYSPACE IF NOT EXISTS {name} WITH replication = {{ 'class' : 'NetworkTopologyStrategy', '{datacenter}' : {}}};",
                self.cfg.num_replicas
            ),
            Vec::new(),
        )
    }

    pub fn drop_keyspace(&self, name: &str) -> Result<(), String> {
        self.exec(&format!("DROP KEYSPACE {name}"), Vec::new())
    }

    pub fn list_tables(&self) -> Result<Vec<String>, String> {
        Ok(self
            .query_strings("SELECT table_name from system_schema.tables where keyspace_name=?", &self.cfg.keyspace)?
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect())
    }

    pub fn list_types(&self) -> Result<Vec<String>, String> {
        Ok(self
            .query_strings("SELECT type_name from system_schema.types where keyspace_name=?", &self.cfg.keyspace)?
            .into_iter()
            .map(Option::unwrap_or_default)
            .collect())
    }
}

fn cql_ts(now: chrono::NaiveDateTime) -> scylla::value::CqlValue {
    scylla::value::CqlValue::Timestamp(scylla::value::CqlTimestamp(now.and_utc().timestamp_millis()))
}

impl SchemaClient for CqlClient {
    fn exec_ddl_query(&mut self, stmt: &str) -> Result<(), String> {
        self.exec(stmt, Vec::new())
    }

    /// Go `DropAllTablesTypes`.
    fn drop_all_tables(&mut self) -> Result<(), String> {
        let tables = self.list_tables()?;
        go_log(format!("Dropping following tables: [{}]\n", tables.join(" ")));
        for table in &tables {
            if let Err(e) = self.exec(&format!("DROP TABLE {table}"), Vec::new()) {
                go_log(format!("Error dropping table {table}, err={e}\n"));
            }
        }
        let mut types = self.list_types()?;
        go_log(format!("Dropping following types: [{}]\n", types.join(" ")));
        let num_types = types.len();
        let mut last_err = None;
        let mut i = 0;
        while i < num_types && !types.is_empty() {
            let mut errored = Vec::new();
            for t in &types {
                if let Err(e) = self.exec(&format!("DROP TYPE {t}"), Vec::new()) {
                    go_log(format!("Error dropping type {t}, err={e}\n"));
                    errored.push(t.clone());
                    last_err = Some(e);
                } else {
                    last_err = None;
                }
            }
            types = errored;
            i += 1;
        }
        match (types.is_empty(), last_err) {
            (false, Some(e)) => Err(e),
            _ => Ok(()),
        }
    }

    fn create_schema_version_tables(&mut self) -> Result<(), String> {
        self.exec(
            "CREATE TABLE schema_version(keyspace_name text PRIMARY KEY, creation_time timestamp, curr_version text, min_compatible_version text);",
            Vec::new(),
        )?;
        self.exec(
            "CREATE TABLE schema_update_history(year int, month int, update_time timestamp, description text, manifest_md5 text, new_version text, old_version text, PRIMARY KEY ((year, month), update_time));",
            Vec::new(),
        )
    }

    fn read_schema_version(&mut self) -> Result<String, String> {
        let keyspace = self.cfg.keyspace.clone();
        let rows = self
            .query_strings("SELECT curr_version from schema_version where keyspace_name=?", &keyspace)
            .map_err(|e| format!("reading schema version: {e}"))?;
        match rows.into_iter().next() {
            Some(v) => Ok(v.unwrap_or_default()),
            None => Err("reading schema version: %!w(<nil>)".into()),
        }
    }

    fn update_schema_version(&mut self, new_version: &str, min_compatible_version: &str) -> Result<(), String> {
        use scylla::value::CqlValue;
        self.exec(
            "INSERT into schema_version(keyspace_name, creation_time, curr_version, min_compatible_version) VALUES (?,?,?,?)",
            vec![
                CqlValue::Text(self.cfg.keyspace.clone()),
                cql_ts(now_utc_naive()),
                CqlValue::Text(new_version.into()),
                CqlValue::Text(min_compatible_version.into()),
            ],
        )
    }

    fn write_schema_update_log(&mut self, old_version: &str, new_version: &str, manifest_md5: &str, desc: &str) -> Result<(), String> {
        use scylla::value::CqlValue;
        let now = now_utc_naive();
        let (year, month) = year_month(now);
        self.exec(
            "INSERT into schema_update_history(year, month, update_time, old_version, new_version, manifest_md5, description) VALUES(?,?,?,?,?,?,?)",
            vec![
                CqlValue::Int(year),
                CqlValue::Int(month),
                cql_ts(now),
                CqlValue::Text(old_version.into()),
                CqlValue::Text(new_version.into()),
                CqlValue::Text(manifest_md5.into()),
                CqlValue::Text(desc.into()),
            ],
        )
    }
}

/// Go `commoncli.ExitHandler` output (no colour: stderr is not a TTY in
/// containers; fatih/color disables colour then).
pub fn render_exit_error(err: &ToolError) -> String {
    let mut chain = vec![err];
    let mut cur = err;
    while let Some(next) = cur.wrapped.as_deref() {
        chain.push(next);
        cur = next;
    }
    let mut msgs: Vec<String> = chain.iter().map(|e| e.text.clone()).collect();
    for i in 1..chain.len() {
        let trimmed = msgs[i - 1].trim().strip_suffix(chain[i].text.trim()).unwrap_or(msgs[i - 1].trim()).trim().to_string();
        msgs[i - 1] = trimmed.strip_suffix(':').unwrap_or(&trimmed).to_string();
    }
    let mut out = format!("Error: {}\n", msgs[0]);
    if msgs.len() > 1 {
        out.push_str("Error details:\n");
        for m in &msgs[1..] {
            for line in m.split('\n') {
                out.push_str(&format!("  {line}\n"));
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn version_parsing_matches_go() {
        assert_eq!(parse_validate_version("v1.2").unwrap(), "1.2");
        assert_eq!(parse_validate_version("0.1").unwrap(), "0.1");
        assert_eq!(parse_validate_version("1").unwrap(), "1");
        assert_eq!(parse_validate_version("").unwrap_err(), "version is empty");
        assert!(parse_validate_version("1.2.3").is_err());
        assert!(parse_validate_version("v1.a").is_err());
        assert!(cmp_version("0.10", "0.9") > 0);
        assert!(cmp_version("1.0", "0.30") > 0);
        assert_eq!(cmp_version("1", "1.0"), 0);
        assert!(is_squash_version_str("s0.1-0.5"));
        assert!(!is_squash_version_str("s0.1"));
        assert!(is_version_str("v10.11"));
    }

    #[test]
    fn parse_file_matches_go() {
        let content = "-- comment\nCREATE TABLE a (\n  x int -- trailing\n);\n\nINSERT INTO a VALUES (1);\n";
        assert_eq!(parse_file(content), vec!["CREATE TABLE a (x int );".to_string(), "INSERT INTO a VALUES (1);".to_string()]);
        assert_eq!(rmspace("a \t\n b"), "a b");
    }

    #[test]
    fn md5_known_vectors() {
        assert_eq!(md5_hex(b""), "d41d8cd98f00b204e9800998ecf8427e");
        assert_eq!(md5_hex(b"The quick brown fox jumps over the lazy dog"), "9e107d9d372bb6826bd81d3542a419d6");
        assert_eq!(md5_hex(&[b'a'; 100]), "36a92cc94a9e0fa21f625f8bfb007adf");
    }

    fn names(v: &[&str]) -> Vec<String> {
        v.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn filter_directories_matches_go() {
        let dirs = names(&["v0.1", "v0.2", "v0.10", "v1.5", "v2.5", "v3.5", "v10.2", "abc", "2.0", "3.0"]);
        let (r, s) = filter_directories(&dirs, "0.0", "").unwrap();
        assert_eq!(r, names(&["v0.1", "v0.2", "v0.10", "v1.5", "v2.5", "v3.5", "v10.2"]));
        assert!(s.is_empty());
        let (r, _) = filter_directories(&dirs, "0.5", "3.5").unwrap();
        assert_eq!(r, names(&["v0.10", "v1.5", "v2.5", "v3.5"]));
        let (r, _) = filter_directories(&dirs, "10.2", "").unwrap();
        assert!(r.is_empty());
        assert_eq!(filter_directories(&dirs, "10.3", "").unwrap_err(), "no subdirs found with version >= 10.3");
        assert_eq!(filter_directories(&dirs, "1.0", "2.0").unwrap_err(), "version dir not found for target version 2.0");
        assert_eq!(filter_directories(&dirs, "2.0", "1.0").unwrap_err(), "startVer (2.0) must be less than endVer (1.0)");
        assert!(filter_directories(&names(&["s0.5-0.1"]), "0.0", "").unwrap_err().starts_with("invalid squashed version"));
    }

    #[test]
    fn shortest_path_uses_squash() {
        let inc = names(&["v0.1", "v0.2", "v0.3", "v0.4"]);
        let squash = vec![SquashVersion { prev: "0.0".into(), ver: "0.3".into(), dir_name: "s0.0-0.3".into() }];
        assert_eq!(find_shortest_path("0.0", "0.4", &inc, &squash), names(&["s0.0-0.3", "v0.4"]));
        assert_eq!(find_shortest_path("0.0", "0.4", &inc, &[]), inc);
    }

    struct Mock {
        version: String,
        executed: Vec<String>,
        log: Vec<(String, String, String)>,
    }

    impl SchemaClient for Mock {
        fn exec_ddl_query(&mut self, stmt: &str) -> Result<(), String> {
            self.executed.push(stmt.into());
            Ok(())
        }
        fn drop_all_tables(&mut self) -> Result<(), String> {
            Ok(())
        }
        fn create_schema_version_tables(&mut self) -> Result<(), String> {
            Ok(())
        }
        fn read_schema_version(&mut self) -> Result<String, String> {
            Ok(self.version.clone())
        }
        fn update_schema_version(&mut self, new_version: &str, _min: &str) -> Result<(), String> {
            self.version = new_version.into();
            Ok(())
        }
        fn write_schema_update_log(&mut self, old: &str, new: &str, md5: &str, _desc: &str) -> Result<(), String> {
            self.log.push((old.into(), new.into(), md5.into()));
            Ok(())
        }
    }

    #[test]
    fn update_task_applies_versioned_dirs() {
        let dir = tempfile::tempdir().unwrap();
        for (v, stmt) in [("v0.1", "CREATE TABLE a (x int);"), ("v0.2", "ALTER TABLE a ADD y int;")] {
            let d = dir.path().join(v);
            std::fs::create_dir(&d).unwrap();
            let ver = &v[1..];
            std::fs::write(
                d.join("manifest.json"),
                format!(r#"{{"CurrVersion":"{ver}","MinCompatibleVersion":"{ver}","Description":"d","SchemaUpdateCqlFiles":["s.sql"]}}"#),
            )
            .unwrap();
            std::fs::write(d.join("s.sql"), stmt).unwrap();
        }
        let mut db = Mock { version: "0.0".into(), executed: vec![], log: vec![] };
        let mut cfg = new_update_config(dir.path().to_str().unwrap(), false, "").unwrap();
        update_from_config(&mut cfg, &mut db).unwrap();
        assert_eq!(db.version, "0.2");
        assert_eq!(db.executed, names(&["CREATE TABLE a (x int);", "ALTER TABLE a ADD y int;"]));
        assert_eq!(db.log[0].0, "0.0");
        assert_eq!(db.log[1].0, "0.1");
        assert_eq!(db.log[0].2.len(), 32);

        // Non-whitelisted statements are rejected.
        std::fs::create_dir(dir.path().join("v0.3")).unwrap();
        std::fs::write(
            dir.path().join("v0.3/manifest.json"),
            r#"{"currversion":"0.3","MinCompatibleVersion":"0.3","SchemaUpdateCqlFiles":["s.sql"]}"#,
        )
        .unwrap();
        std::fs::write(dir.path().join("v0.3/s.sql"), "SELECT 1;").unwrap();
        let err = update_from_config(&mut cfg, &mut db).unwrap_err();
        assert_eq!(err.text, "error processing version v0.3:CQL prefix not in whitelist, stmt=SELECT 1;");
    }

    #[test]
    fn setup_config_validation_matches_go() {
        let mut c = SetupConfig { initial_version: "v0.0".into(), ..Default::default() };
        validate_setup_config(&mut c).unwrap();
        assert_eq!(c.initial_version, "0.0");
        let mut c = SetupConfig::default();
        assert_eq!(
            validate_setup_config(&mut c).unwrap_err().text,
            "Config Error:either (-disable-versioning) or (-version) but not both must be specified"
        );
        let mut c = SetupConfig { disable_versioning: true, ..Default::default() };
        assert_eq!(validate_setup_config(&mut c).unwrap_err().text, "Config Error:missing schemaFilePath (-schema-file)");
        assert_eq!(
            new_update_config("", false, "").unwrap_err().text,
            "Config Error:missing (-schema-dir) argument "
        );
    }

    #[test]
    fn exit_error_rendering() {
        let inner = ToolError::new("Config Error:missing (-database) argument");
        let err = ToolError::wrap("error executing command: ", inner);
        assert_eq!(
            render_exit_error(&err),
            "Error: error executing command\nError details:\n  Config Error:missing (-database) argument\n"
        );
        assert_eq!(render_exit_error(&ToolError::new("boom")), "Error: boom\n");
    }
}
