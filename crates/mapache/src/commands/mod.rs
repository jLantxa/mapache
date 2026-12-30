// Subcommands
pub mod cmd_amend;
pub mod cmd_bundle;
pub mod cmd_cache;
pub mod cmd_cat;
pub mod cmd_clean;
pub mod cmd_completion;
pub mod cmd_config;
pub mod cmd_copy;
mod cmd_diff;
pub mod cmd_dump;
pub mod cmd_ecc;
pub mod cmd_find;
pub mod cmd_forget;
pub mod cmd_init;
pub mod cmd_key;
pub mod cmd_log;
pub mod cmd_ls;
#[cfg(feature = "mount")]
pub mod cmd_mount;
pub mod cmd_rebuild_index;
pub mod cmd_recall;
pub mod cmd_rechunk;
pub mod cmd_repack;
pub mod cmd_restore;
pub mod cmd_snapshot;
pub mod cmd_stats;
pub mod cmd_sync;
pub mod cmd_tui;
pub mod cmd_unlock;
pub mod cmd_verify;

pub mod cleanup;
pub mod error;

pub(crate) use error::ToExitCode;

use std::{collections::BTreeSet, env, path::PathBuf, str::FromStr, sync::Arc};

use clap::{ArgGroup, Args, CommandFactory, FromArgMatches, Parser, Subcommand};
use serde::{Deserialize, Serialize, Serializer};
use zeroize::Zeroizing;

use crate::{
    backend::{BackendOptions, StorageBackend},
    commands::error::CmdError,
    common::{
        self, ContentIdType, ID,
        compression_policy::CompressionPolicy,
        config::{self, MapacheConfig, load_config},
        defaults::{
            DEFAULT_COMPRESSION, DEFAULT_INDEX_MODE, DEFAULT_PACK_SIZE_MIB, DEFAULT_VERBOSITY,
            MAX_CONFIGURABLE_PACK_SIZE_MIB, MIN_CONFIGURABLE_PACK_SIZE_MIB, init_runtime_defaults,
        },
        error::{MapacheError, Result},
        global::{MAPACHE_VERSION_INFO, THIS_MAPACHE_VERSION, set_global_opts_with_args},
        parallelism::{self, MemoryBudget, Policy},
        time::Duration,
        vars,
    },
    repository::{
        index::IndexMode,
        lock::LockHandle,
        repo::{Auth, RepoConfig, Repository},
        snapshot::{Snapshot, SnapshotStream},
        storage::SecureStorage,
    },
    ui::{
        self,
        cli::{self, color::Colorize},
    },
    utils::{self, size},
};

/// mapache CLI definition
#[derive(Parser, Debug)]
#[command(
    name = "mapache",
    version = THIS_MAPACHE_VERSION,
    about = "🦝 Secure, reliable, efficient backup tool",
    long_about = "🦝 mapache — secure, reliable, efficient backup tool\n\n\
        mapache creates encrypted, deduplicated backups of your files.\n\
        Data is split using content-defined chunking (FastCDC), compressed,\n\
        encrypted with AES-256-GCM-SIV, verified end to end, and stored in\n\
        compact pack files. Concurrency adapts to the machine it runs on.\n"
)]
pub struct Cli {
    /// Path to a TOML configuration file
    #[clap(long = "with-config", global = true)]
    pub config: Option<PathBuf>,

    #[command(subcommand)]
    pub command: Command,
}

/// Top-level commands (flat list)
#[derive(Subcommand, Debug)]
pub enum Command {
    Amend(WithGlobal<cmd_amend::CmdArgs>),
    Bundle(WithGlobal<cmd_bundle::CmdArgs>),
    Cache(cmd_cache::CmdArgs),
    Cat(WithGlobal<cmd_cat::CmdArgs>),
    Clean(WithGlobal<cmd_clean::CmdArgs>),
    Copy(WithGlobal<cmd_copy::CmdArgs>),
    Completion(cmd_completion::CmdArgs),
    Config(cmd_config::CmdArgs),
    Diff(WithGlobal<cmd_diff::CmdArgs>),
    Dump(WithGlobal<cmd_dump::CmdArgs>),
    Ecc(WithGlobal<cmd_ecc::CmdArgs>),
    Find(WithGlobal<cmd_find::CmdArgs>),
    Forget(WithGlobal<cmd_forget::CmdArgs>),
    Init(WithGlobal<cmd_init::CmdArgs>),
    Key(WithGlobal<cmd_key::CmdArgs>),
    Log(WithGlobal<cmd_log::CmdArgs>),
    Ls(WithGlobal<cmd_ls::CmdArgs>),
    #[cfg(feature = "mount")]
    Mount(WithGlobal<cmd_mount::CmdArgs>),
    RebuildIndex(WithGlobal<cmd_rebuild_index::CmdArgs>),
    Recall(WithGlobal<cmd_recall::CmdArgs>),
    Rechunk(WithGlobal<cmd_rechunk::CmdArgs>),
    Repack(WithGlobal<cmd_repack::CmdArgs>),
    Restore(WithGlobal<cmd_restore::CmdArgs>),
    Snapshot(WithGlobal<cmd_snapshot::CmdArgs>),
    Stats(WithGlobal<cmd_stats::CmdArgs>),
    Sync(WithGlobal<cmd_sync::CmdArgs>),
    Tui(WithGlobal<cmd_tui::CmdArgs>),
    Unlock(WithGlobal<cmd_unlock::CmdArgs>),
    Verify(WithGlobal<cmd_verify::CmdArgs>),
}

/// Merge CLI arguments with configuration file values.
///
/// `other` (typically from config) is merged into `self` (typically from CLI),
/// so CLI flags take precedence: `self` only accepts a value from `other` when
/// the corresponding field in `self` is still `None`/empty (i.e. not provided on
/// the command line).
pub trait Merge {
    fn merge(&mut self, other: Self);
}

fn merge_opt<T>(dst: &mut Option<T>, src: Option<T>) {
    if dst.is_none() {
        *dst = src;
    }
}

/// Merges a presence-only boolean flag with its config value.
///
/// Flags declared with `ArgAction::SetTrue` are always `Some(..)` because clap
/// inserts a default `false` when the flag is absent, so the usual "CLI wins
/// only when set" rule would let that default shadow the config. Fold them
/// instead: the flag can force the value on, otherwise the config decides.
fn merge_flag(dst: &mut Option<bool>, src: Option<bool>) {
    *dst = Some(dst.unwrap_or(false) || src.unwrap_or(false));
}

#[derive(Parser, Debug)]
pub struct WithGlobal<T: clap::Args> {
    #[clap(flatten)]
    pub global: CliGlobalArgs,

    #[clap(flatten)]
    pub args: T,
}

#[derive(Parser, Debug, Clone, Serialize, Deserialize, Default)]
#[clap(group = ArgGroup::new("verbosity_group").multiple(true))]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct CliGlobalArgs {
    /// Repository path
    #[clap(short, long)]
    pub repo: Option<String>,

    /// Disable cache
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub no_cache: Option<bool>,

    /// SSH private key
    #[clap(long)]
    #[serde(deserialize_with = "config::deserialize_config_path_opt")]
    pub ssh_privatekey: Option<PathBuf>,

    /// SSH known_hosts file
    #[clap(long)]
    #[serde(deserialize_with = "config::deserialize_config_path_opt")]
    pub ssh_known_hosts: Option<PathBuf>,

    /// Path to a file to read repository authentication credentials
    #[clap(long)]
    #[serde(deserialize_with = "config::deserialize_config_path_opt")]
    pub auth_file: Option<PathBuf>,

    /// Command whose standard output is a JSON object with the repository
    /// credentials (`{"username": ..., "password": ...}`). Used when no
    /// `--auth-file` is provided. Can also be set via MAPACHE_PASSWORD_COMMAND.
    #[clap(long = "password-command")]
    pub password_command: Option<String>,

    /// Pack target size in MiB
    #[clap(long = "pack-size", value_parser = pack_size_parser)]
    #[serde(rename = "pack-size", alias = "pack-size-mib")]
    pub pack_size_mib: Option<f32>,

    /// Memory budget for parallel work: `auto` or a size such as `4GiB`
    #[clap(long = "memory-budget", value_parser = parse_memory_budget)]
    #[serde(skip)]
    pub memory_budget: Option<MemoryBudget>,

    /// Scale the CPU-derived parallelism (0.25-4.0; below 1 uses fewer workers)
    #[clap(long = "cpu-scale", value_parser = parse_cpu_scale)]
    #[serde(skip)]
    pub cpu_scale: Option<f32>,

    /// Path to a KeyFile
    #[clap(short = 'k', long = "key-file")]
    #[serde(
        rename = "key-file",
        deserialize_with = "config::deserialize_config_path_opt"
    )]
    pub key: Option<PathBuf>,

    /// Disable logging (verbosity = 0)
    #[clap(long, group = "verbosity_group", action = clap::ArgAction::SetTrue)]
    pub quiet: Option<bool>,

    /// Enable json output
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub json: Option<bool>,

    /// Set the verbosity level [0-3]
    #[clap(short, long, group = "verbosity_group")]
    pub verbosity: Option<u32>,

    /// Compression level [auto|none|fastest|fast|balanced|better|best|level:val]
    #[clap(long = "compression", value_parser = parse_compression_level)]
    #[serde(
        rename = "compression",
        alias = "compression-level",
        deserialize_with = "deserialize_compression_opt"
    )]
    pub compression_level: Option<Compression>,

    /// Skip compression for files matching these glob patterns (repeatable).
    /// Intended for already-compressed data (e.g. `*.mp4`, `*.zip`).
    #[clap(long = "skip-compression")]
    pub skip_compression: Option<Vec<String>>,

    /// Force compression for files matching these glob patterns (repeatable),
    /// overriding `--skip-compression` and content skipping.
    #[clap(long = "force-compression")]
    pub force_compression: Option<Vec<String>>,

    /// Whether to skip compressing data that does not benefit from it.
    /// Config-file only (`skip-incompressible`); use `--no-skip-incompressible`
    /// on the command line.
    #[clap(skip)]
    pub skip_incompressible: Option<bool>,

    /// Compress everything, even incompressible data, instead of skipping it.
    #[clap(long)]
    #[serde(skip)]
    pub no_skip_incompressible: bool,

    /// Retry acquiring a lock if the repository is already locked. Takes a duration
    /// string like 5m, 30s or 5m30s.
    #[clap(long = "retry-lock", value_parser = utils::parse_duration_string)]
    #[serde(
        rename = "retry-lock",
        deserialize_with = "deserialize_duration_opt",
        serialize_with = "serialize_duration_opt"
    )]
    pub retry_lock_duration: Option<Duration>,

    /// Limit upload speed (e.g. 10MB/s, 500KB/s)
    #[clap(long = "limit-upload", value_parser = parse_bandwidth)]
    #[serde(
        rename = "limit-upload",
        deserialize_with = "deserialize_bandwidth_opt",
        serialize_with = "serialize_bandwidth_opt"
    )]
    pub limit_upload: Option<u64>,

    /// Limit download speed (e.g. 10MB/s, 500KB/s)
    #[clap(long = "limit-download", value_parser = parse_bandwidth)]
    #[serde(
        rename = "limit-download",
        deserialize_with = "deserialize_bandwidth_opt",
        serialize_with = "serialize_bandwidth_opt"
    )]
    pub limit_download: Option<u64>,

    /// Index loading mode: eager (load all indices in memory) or lazy (load indices on demand)
    #[clap(long = "index-mode", value_parser = parse_index_mode)]
    #[serde(rename = "index-mode")]
    pub index_mode: Option<IndexMode>,

    /// Disable repository locking (read-only operations)
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub no_lock: Option<bool>,
}

impl CliGlobalArgs {
    pub(crate) fn template() -> Self {
        Self {
            repo: Some("/path/to/repo".to_string()),
            no_cache: Some(false),
            ssh_privatekey: Some(PathBuf::from("~/.ssh/id_ed25519")),
            ssh_known_hosts: Some(PathBuf::from("~/.ssh/known_hosts")),
            auth_file: Some(PathBuf::from("~/.mapache/auth")),
            password_command: Some("pass show mapache".to_string()),
            pack_size_mib: Some(DEFAULT_PACK_SIZE_MIB),
            memory_budget: Some(MemoryBudget::Auto),
            cpu_scale: Some(parallelism::DEFAULT_CPU_SCALE),
            key: Some(PathBuf::from("~/.mapache/repo.key")),
            quiet: Some(false),
            json: Some(false),
            verbosity: Some(DEFAULT_VERBOSITY),
            compression_level: Some(DEFAULT_COMPRESSION),
            skip_compression: Some(vec!["*.mp4".to_string(), "*.zip".to_string()]),
            force_compression: Some(vec!["*.json".to_string()]),
            skip_incompressible: Some(true),
            no_skip_incompressible: false,
            retry_lock_duration: Some(Duration::from_mins(5)),
            limit_upload: Some(10 * 1024 * 1024),
            limit_download: Some(50 * 1024 * 1024),
            index_mode: Some(DEFAULT_INDEX_MODE),
            no_lock: Some(false),
        }
    }
}

/// CLI flags for overriding hooks. Flattened into each command's CmdArgs.
#[derive(Args, Debug, Clone, Default, Serialize, Deserialize)]
pub struct HookArgs {
    /// Shell command to run before the main command (overrides TOML pre-hook)
    #[clap(long = "pre-hook")]
    #[serde(skip)]
    pub pre_hook: Option<String>,

    /// Shell command to run after the main command (overrides TOML post-hook)
    #[clap(long = "post-hook")]
    #[serde(skip)]
    pub post_hook: Option<String>,
}

impl Merge for CliGlobalArgs {
    fn merge(&mut self, other: Self) {
        merge_opt(&mut self.repo, other.repo);
        merge_flag(&mut self.no_cache, other.no_cache);
        merge_opt(&mut self.ssh_privatekey, other.ssh_privatekey);
        merge_opt(&mut self.ssh_known_hosts, other.ssh_known_hosts);
        merge_opt(&mut self.auth_file, other.auth_file);
        merge_opt(&mut self.password_command, other.password_command);
        merge_opt(&mut self.pack_size_mib, other.pack_size_mib);
        merge_opt(&mut self.memory_budget, other.memory_budget);
        merge_opt(&mut self.cpu_scale, other.cpu_scale);
        merge_opt(&mut self.key, other.key);
        merge_flag(&mut self.quiet, other.quiet);
        merge_flag(&mut self.json, other.json);
        merge_opt(&mut self.verbosity, other.verbosity);
        merge_opt(&mut self.compression_level, other.compression_level);
        merge_opt(&mut self.skip_compression, other.skip_compression);
        merge_opt(&mut self.force_compression, other.force_compression);
        merge_opt(&mut self.skip_incompressible, other.skip_incompressible);
        merge_opt(&mut self.retry_lock_duration, other.retry_lock_duration);
        merge_opt(&mut self.limit_upload, other.limit_upload);
        merge_opt(&mut self.limit_download, other.limit_download);
        merge_opt(&mut self.index_mode, other.index_mode);
        merge_flag(&mut self.no_lock, other.no_lock);
    }
}

fn deserialize_compression_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Compression>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|s| Compression::from_str(&s).map_err(serde::de::Error::custom))
        .transpose()
}

fn deserialize_duration_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|s| utils::parse_duration_string(&s).map_err(serde::de::Error::custom))
        .transpose()
}

fn deserialize_bandwidth_opt<'de, D>(deserializer: D) -> std::result::Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|s| utils::parse_bandwidth(&s).map_err(serde::de::Error::custom))
        .transpose()
}

fn serialize_duration_opt<S>(
    val: &Option<Duration>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match val {
        Some(d) => {
            let millis =
                u64::try_from(d.as_millis().unsigned_abs()).map_err(serde::ser::Error::custom)?;
            let std_dur = std::time::Duration::from_millis(millis);
            serializer.serialize_some(&utils::pretty_print_duration(std_dur).replace(' ', ""))
        }
        None => serializer.serialize_none(),
    }
}

fn serialize_bandwidth_opt<S>(
    val: &Option<u64>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error>
where
    S: Serializer,
{
    match val {
        Some(b) => {
            let s = if *b >= utils::size::GiB {
                format!("{} GiB/s", b / utils::size::GiB)
            } else if *b >= utils::size::MiB {
                format!("{} MiB/s", b / utils::size::MiB)
            } else if *b >= utils::size::KiB {
                format!("{} KiB/s", b / utils::size::KiB)
            } else {
                format!("{b} B/s")
            };
            serializer.serialize_some(&s)
        }
        None => serializer.serialize_none(),
    }
}

/// Resolved global options (concrete values after merging CLI + config + env + defaults)
#[derive(Debug, Clone)]
pub struct GlobalArgs {
    pub repo: String,
    pub no_cache: bool,
    pub ssh_privatekey: Option<PathBuf>,
    pub ssh_known_hosts: Option<PathBuf>,
    pub auth_file: Option<PathBuf>,
    pub password_command: Option<String>,
    pub pack_size_mib: f32,
    pub memory_budget: Option<MemoryBudget>,
    pub cpu_scale: Option<f32>,
    pub key: Option<PathBuf>,
    pub quiet: bool,
    pub json: bool,
    pub verbosity: Option<u32>,
    pub compression_level: Compression,
    pub retry_lock_duration: Option<Duration>,
    pub limit_upload: Option<u64>,
    pub limit_download: Option<u64>,
    pub index_mode: IndexMode,
    pub no_lock: bool,
    pub skip_compression: Vec<String>,
    pub force_compression: Vec<String>,
    pub skip_incompressible: bool,
}

impl GlobalArgs {
    /// Builds the compression policy from resolved globals.
    pub fn compress_policy(&self) -> CompressionPolicy {
        CompressionPolicy {
            skip_compression: self.skip_compression.clone(),
            force_compression: self.force_compression.clone(),
            // Skipping is pointless when compression is disabled entirely.
            probe: self.skip_incompressible && !matches!(self.compression_level, Compression::None),
        }
    }

    pub fn backend_options(&self, dry: bool) -> BackendOptions {
        BackendOptions {
            repo_path: self.repo.clone(),
            ssh_privatekey: self.ssh_privatekey.clone(),
            ssh_known_hosts: self.ssh_known_hosts.clone(),
            dry_backend: dry,
            limit_upload: self.limit_upload,
            limit_download: self.limit_download,
        }
    }

    pub fn to_repo_config(&self) -> RepoConfig {
        use crate::common::defaults;
        let index_mode = match self.index_mode {
            IndexMode::Lazy(_) => IndexMode::Lazy(defaults::runtime().lru_max_blobs),
            other => other,
        };
        RepoConfig {
            pack_size: (self.pack_size_mib * size::MiB as f32) as u64,
            use_cache: !self.no_cache,
            compression: self.compression_level,
            index_mode,
            compress_policy: self.compress_policy(),
        }
    }
}

/// Converts merged CLI+config global options into concrete GlobalArgs.
/// Applies defaults for any remaining None values.
fn cli_to_global_args(cli: &CliGlobalArgs) -> std::result::Result<GlobalArgs, String> {
    let repo = cli
        .repo
        .clone()
        .or_else(|| env::var("MAPACHE_REPOSITORY").ok())
        .unwrap_or_default();

    let pack_size_mib = cli.pack_size_mib.unwrap_or(DEFAULT_PACK_SIZE_MIB);
    let compression_level = cli.compression_level.unwrap_or(DEFAULT_COMPRESSION);

    Ok(GlobalArgs {
        repo,
        no_cache: cli.no_cache.unwrap_or(false),
        ssh_privatekey: cli.ssh_privatekey.clone(),
        ssh_known_hosts: cli.ssh_known_hosts.clone(),
        auth_file: cli.auth_file.clone(),
        password_command: cli
            .password_command
            .clone()
            .or_else(|| env::var(vars::PASSWORD_COMMAND_ENVVAR).ok()),
        pack_size_mib,
        memory_budget: cli.memory_budget,
        cpu_scale: cli.cpu_scale,
        key: cli.key.clone(),
        quiet: cli.quiet.unwrap_or(false),
        json: cli.json.unwrap_or(false),
        verbosity: cli.verbosity,
        compression_level,
        retry_lock_duration: cli.retry_lock_duration,
        limit_upload: cli.limit_upload,
        limit_download: cli.limit_download,
        index_mode: cli.index_mode.unwrap_or(DEFAULT_INDEX_MODE),
        no_lock: cli.no_lock.unwrap_or(false),
        skip_compression: cli.skip_compression.clone().unwrap_or_default(),
        force_compression: cli.force_compression.clone().unwrap_or_default(),
        skip_incompressible: resolve_skip_incompressible(cli),
    })
}

/// Resolves whether incompressible data is skipped, honouring the CLI
/// `--no-skip-incompressible` override, then the config `skip-incompressible`
/// key, then the on-by-default value.
fn resolve_skip_incompressible(cli: &CliGlobalArgs) -> bool {
    if cli.no_skip_incompressible {
        false
    } else {
        cli.skip_incompressible.unwrap_or(true)
    }
}

fn parse_bandwidth(s: &str) -> std::result::Result<u64, String> {
    utils::parse_bandwidth(s).map_err(|e| e.to_string())
}

fn parse_index_mode(s: &str) -> std::result::Result<IndexMode, String> {
    IndexMode::from_str(s)
}

fn pack_size_parser(s: &str) -> std::result::Result<f32, String> {
    let val = s
        .parse::<f32>()
        .map_err(|e| format!("Invalid pack size: {e}"))?;
    if !(MIN_CONFIGURABLE_PACK_SIZE_MIB..=MAX_CONFIGURABLE_PACK_SIZE_MIB).contains(&val) {
        return Err(format!(
            "Pack size must be between {MIN_CONFIGURABLE_PACK_SIZE_MIB} and {MAX_CONFIGURABLE_PACK_SIZE_MIB} MiB"
        ));
    }
    Ok(val)
}

fn parse_memory_budget(s: &str) -> std::result::Result<MemoryBudget, String> {
    s.parse()
}

fn parse_cpu_scale(s: &str) -> std::result::Result<f32, String> {
    let value = s
        .trim()
        .parse::<f32>()
        .map_err(|e| format!("Invalid CPU scale: {e}"))?;
    if !parallelism::is_valid_cpu_scale(value) {
        return Err(format!(
            "CPU scale must be between {} and {}",
            parallelism::MIN_CPU_SCALE,
            parallelism::MAX_CPU_SCALE
        ));
    }
    Ok(value)
}

#[derive(Debug, Copy, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Compression {
    None,
    Auto,
    Fastest,
    Fast,
    Balanced,
    Better,
    Best,
    Manual(i32),
}

impl Compression {
    pub fn to_level(&self) -> i32 {
        match self {
            // `None` disables blob compression; metadata is still compressed
            // with the default level.
            Self::None => DEFAULT_COMPRESSION.to_level(),

            // `auto` currently resolves to the `fast` preset. It exists as a
            // distinct value so the level can be chosen automatically in the
            // future without changing the CLI.
            Self::Auto => Self::Fast.to_level(),

            Self::Fastest => 1,
            Self::Fast => 3,
            Self::Balanced => 5,
            Self::Better => 10,
            Self::Best => 19,

            Self::Manual(level) => *level,
        }
    }
}

impl FromStr for Compression {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        let result = match s.to_lowercase().as_str() {
            "auto" => Some(Self::Auto),
            "none" => Some(Self::None),
            "fastest" => Some(Self::Fastest),
            "fast" => Some(Self::Fast),
            "balanced" => Some(Self::Balanced),
            "better" => Some(Self::Better),
            "best" => Some(Self::Best),
            _ => None,
        };

        if let Some(variant) = result {
            return Ok(variant);
        }

        match s.strip_prefix("level:") {
            Some(val) => val
                .parse::<i32>()
                .map(Self::Manual)
                .map_err(|_| format!("Invalid compression level: {val}")),
            None => Err(format!("Invalid compression format: {s}")),
        }
    }
}

impl std::fmt::Display for Compression {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Auto => write!(f, "auto"),
            Self::None => write!(f, "none"),
            Self::Fastest => write!(f, "fastest"),
            Self::Fast => write!(f, "fast"),
            Self::Balanced => write!(f, "balanced"),
            Self::Better => write!(f, "better"),
            Self::Best => write!(f, "best"),
            Self::Manual(level) => write!(f, "level:{level}"),
        }
    }
}

fn parse_compression_level(s: &str) -> std::result::Result<Compression, String> {
    Compression::from_str(s)
}

#[derive(Debug, Clone, Serialize, Deserialize, Default, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum UseSnapshot {
    #[default]
    Latest,
    SnapshotId(String),
}

impl FromStr for UseSnapshot {
    type Err = String;

    fn from_str(s: &str) -> std::result::Result<Self, Self::Err> {
        match s.to_lowercase().as_str() {
            "latest" => Ok(Self::Latest),
            _ if !s.is_empty() => Ok(Self::SnapshotId(s.to_string())),
            _ => Err("invalid snapshot: use 'latest' or a snapshot ID".to_string()),
        }
    }
}

impl std::fmt::Display for UseSnapshot {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Latest => write!(f, "latest"),
            Self::SnapshotId(id) => write!(f, "{id}"),
        }
    }
}

pub(crate) async fn find_use_snapshot(
    repo: Arc<Repository>,
    use_snapshot: &UseSnapshot,
) -> Result<Option<(ID, Snapshot)>> {
    match use_snapshot {
        UseSnapshot::Latest => Ok(SnapshotStream::new(repo.clone()).await?.latest().await?),
        UseSnapshot::SnapshotId(prefix) => {
            // A full lowercase hex ID names the snapshot file directly, so no
            // directory listing is needed to resolve the prefix.
            if prefix.len() == 2 * common::ID_LENGTH
                && prefix
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
                && let Ok(id) = ID::from_hex(prefix)
            {
                let snap = repo.load_snapshot(&id, None).await?;
                return Ok(Some((id, snap)));
            }
            let (id, _) = repo.find(ContentIdType::Snapshot, prefix).await?;
            let snap = repo.load_snapshot(&id, None).await?;
            Ok(Some((id, snap)))
        }
    }
}

pub(crate) const EMPTY_TAG_MARK: &str = "[]";

/// Parse a string as `usize`, rejecting zero values.
pub(crate) fn parse_positive_usize(s: &str) -> std::result::Result<usize, String> {
    let n = s
        .parse::<usize>()
        .map_err(|_| format!("'{s}' is not a valid number"))?;
    if n == 0 {
        return Err("value must be greater than 0".to_string());
    }
    Ok(n)
}

pub(crate) fn parse_tags(s: Option<&str>) -> BTreeSet<String> {
    s.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|t| !t.is_empty())
        .map(String::from)
        .collect()
}

/// Resolve global args with config merging.
fn resolve_global(
    cli: &CliGlobalArgs,
    config: &MapacheConfig,
) -> std::result::Result<GlobalArgs, String> {
    let mut g = cli.clone();
    if let Some(cfg) = &config.global {
        g.merge(cfg.clone());
    }
    cli_to_global_args(&g)
}

/// Resolve global args and merge optional command-specific config.
fn resolve_global_with_extra<T: Merge + Clone + clap::Args>(
    mut cmd: WithGlobal<T>,
    config: &MapacheConfig,
    extra: &Option<T>,
) -> (std::result::Result<GlobalArgs, String>, WithGlobal<T>) {
    if let Some(cfg) = extra {
        cmd.args.merge(cfg.clone());
    }
    (resolve_global(&cmd.global, config), cmd)
}

/// CLI entry point
pub async fn parse_and_run() -> i32 {
    cli::color::init_console();
    let args = Cli::from_arg_matches(
        &Cli::command()
            .version(MAPACHE_VERSION_INFO.as_str())
            .get_matches_from(std::env::args_os()),
    )
    .unwrap_or_else(|e| e.exit());

    // Load config if --with-config provided
    let config = match &args.config {
        Some(path) => match load_config(path) {
            Ok(c) => c,
            Err(e) => {
                ui::cli::error!("{e}");
                return 1;
            }
        },
        None => MapacheConfig::default(),
    };

    // Initialize hooks for the current command only
    let command_name = match &args.command {
        Command::Snapshot(_) => Some("snapshot"),
        Command::Restore(_) => Some("restore"),
        Command::Forget(_) => Some("forget"),
        Command::Clean(_) => Some("clean"),
        Command::Verify(_) => Some("verify"),
        _ => None,
    };
    let cmd_hooks =
        command_name.and_then(|name| config.hooks.as_ref().and_then(|h| h.get_command(name)));

    let (global_result, command_result) = match args.command {
        // Commands without repository URL
        n @ (Command::Cache(_) | Command::Completion(_) | Command::Config(_)) => {
            (Ok(GlobalArgs::default_no_repo()), n)
        }
        // Bundle resolves global args (repo is optional, needed only for export/import)
        Command::Bundle(cmd) => (resolve_global(&cmd.global, &config), Command::Bundle(cmd)),
        // Commands with command-specific config merged into args
        Command::Forget(cmd) => {
            let (g, cmd) = resolve_global_with_extra(cmd, &config, &config.forget);
            (g, Command::Forget(cmd))
        }
        Command::Restore(cmd) => {
            let (g, cmd) = resolve_global_with_extra(cmd, &config, &config.restore);
            (g, Command::Restore(cmd))
        }
        Command::Snapshot(cmd) => {
            let (g, cmd) = resolve_global_with_extra(cmd, &config, &config.snapshot);
            (g, Command::Snapshot(cmd))
        }
        // Standard commands — merge global args only
        Command::Amend(cmd) => (resolve_global(&cmd.global, &config), Command::Amend(cmd)),
        Command::Cat(cmd) => (resolve_global(&cmd.global, &config), Command::Cat(cmd)),
        Command::Clean(cmd) => (resolve_global(&cmd.global, &config), Command::Clean(cmd)),
        Command::Copy(cmd) => (resolve_global(&cmd.global, &config), Command::Copy(cmd)),
        Command::Diff(cmd) => (resolve_global(&cmd.global, &config), Command::Diff(cmd)),
        Command::Dump(cmd) => (resolve_global(&cmd.global, &config), Command::Dump(cmd)),
        Command::Ecc(cmd) => (resolve_global(&cmd.global, &config), Command::Ecc(cmd)),
        Command::Find(cmd) => (resolve_global(&cmd.global, &config), Command::Find(cmd)),
        Command::Init(cmd) => (resolve_global(&cmd.global, &config), Command::Init(cmd)),
        Command::Key(cmd) => (resolve_global(&cmd.global, &config), Command::Key(cmd)),
        Command::Log(cmd) => (resolve_global(&cmd.global, &config), Command::Log(cmd)),
        Command::Ls(cmd) => (resolve_global(&cmd.global, &config), Command::Ls(cmd)),
        #[cfg(feature = "mount")]
        Command::Mount(cmd) => (resolve_global(&cmd.global, &config), Command::Mount(cmd)),
        Command::RebuildIndex(cmd) => (
            resolve_global(&cmd.global, &config),
            Command::RebuildIndex(cmd),
        ),
        Command::Recall(cmd) => (resolve_global(&cmd.global, &config), Command::Recall(cmd)),
        Command::Rechunk(cmd) => (resolve_global(&cmd.global, &config), Command::Rechunk(cmd)),
        Command::Repack(cmd) => (resolve_global(&cmd.global, &config), Command::Repack(cmd)),
        Command::Stats(cmd) => (resolve_global(&cmd.global, &config), Command::Stats(cmd)),
        Command::Sync(cmd) => (resolve_global(&cmd.global, &config), Command::Sync(cmd)),
        Command::Tui(cmd) => (resolve_global(&cmd.global, &config), Command::Tui(cmd)),
        Command::Unlock(cmd) => (resolve_global(&cmd.global, &config), Command::Unlock(cmd)),
        Command::Verify(cmd) => (resolve_global(&cmd.global, &config), Command::Verify(cmd)),
    };

    let global = match global_result {
        Ok(g) => g,
        Err(e) => {
            ui::cli::error!("{e}");
            return 1;
        }
    };

    // Resolve the parallelism plan before the runtime defaults, which read the
    // plan for any concurrency value that was not overridden.
    let policy = Policy::from_sources(
        config.runtime.as_ref(),
        global.memory_budget,
        global.cpu_scale,
    );
    parallelism::init(
        policy,
        (global.pack_size_mib * size::MiB as f32) as u64,
        config.runtime.as_ref(),
    );
    init_runtime_defaults(config.runtime.as_ref());

    let json_enabled = global.json;

    set_global_opts_with_args(&global);

    ui::debug::init_debugger();

    tracing::info!(target: "mapache", "called with args: {}", std::env::args().collect::<Vec<_>>().join(" "));

    let result: std::result::Result<(), error::CmdError> = match command_result {
        // Commands without global args
        Command::Bundle(cmd) => cmd_bundle::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Cache(cmd) => cmd_cache::run(&cmd).map_err(CmdError::new),
        Command::Completion(cmd) => cmd_completion::run(&cmd).map_err(CmdError::new),
        Command::Config(cmd) => cmd_config::run(&cmd).await.map_err(CmdError::new),
        // Tui needs extra config
        Command::Tui(cmd) => {
            let snapshot_cfg = config.snapshot.clone();
            let forget_cfg = config.forget.clone();
            cmd_tui::run(&global, &cmd.args, snapshot_cfg, forget_cfg)
                .await
                .map_err(CmdError::new)
        }
        // Standard async commands
        Command::Amend(cmd) => cmd_amend::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Cat(cmd) => cmd_cat::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Clean(cmd) => cmd_clean::run(&global, &cmd.args, cmd_hooks)
            .await
            .map_err(CmdError::new),
        Command::Copy(cmd) => cmd_copy::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Diff(cmd) => cmd_diff::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Dump(cmd) => cmd_dump::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Ecc(cmd) => cmd_ecc::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Find(cmd) => cmd_find::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Forget(cmd) => cmd_forget::run(&global, &cmd.args, cmd_hooks)
            .await
            .map_err(CmdError::new),
        Command::Init(cmd) => cmd_init::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Key(cmd) => cmd_key::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Log(cmd) => cmd_log::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Ls(cmd) => cmd_ls::run(&global, &cmd.args).await.map_err(CmdError::new),
        #[cfg(feature = "mount")]
        Command::Mount(cmd) => cmd_mount::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::RebuildIndex(cmd) => cmd_rebuild_index::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Recall(cmd) => cmd_recall::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Rechunk(cmd) => cmd_rechunk::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Repack(cmd) => cmd_repack::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Restore(cmd) => cmd_restore::run(&global, &cmd.args, cmd_hooks)
            .await
            .map_err(CmdError::new),
        Command::Snapshot(cmd) => cmd_snapshot::run(&global, &cmd.args, cmd_hooks)
            .await
            .map_err(CmdError::new),
        Command::Stats(cmd) => cmd_stats::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Sync(cmd) => cmd_sync::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Unlock(cmd) => cmd_unlock::run(&global, &cmd.args)
            .await
            .map_err(CmdError::new),
        Command::Verify(cmd) => cmd_verify::run(&global, &cmd.args, cmd_hooks)
            .await
            .map_err(CmdError::new),
    };

    if let Err(ref e) = result {
        let exit_code = e.exit_code();

        tracing::error!(target: "mapache", "return exit code {}: {}", exit_code, e);

        if !json_enabled {
            ui::cli::error!("{:#}", e);
        } else {
            #[derive(Serialize)]
            struct ErrorMessage {
                msg: String,
                exit_code: i32,
            }

            ui::json::emit_static(
                "exit_error",
                &ErrorMessage {
                    msg: e.to_string(),
                    exit_code,
                },
            );
        }
        return exit_code;
    }

    tracing::info!(target: "mapache", "return with code 0");
    0
}

impl GlobalArgs {
    fn default_no_repo() -> Self {
        Self {
            repo: String::new(),
            no_cache: false,
            ssh_privatekey: None,
            ssh_known_hosts: None,
            auth_file: None,
            password_command: None,
            pack_size_mib: DEFAULT_PACK_SIZE_MIB,
            memory_budget: None,
            cpu_scale: None,
            key: None,
            quiet: false,
            json: false,
            verbosity: None,
            compression_level: DEFAULT_COMPRESSION,
            retry_lock_duration: None,
            limit_upload: None,
            limit_download: None,
            index_mode: DEFAULT_INDEX_MODE,
            no_lock: false,
            skip_compression: Vec::new(),
            force_compression: Vec::new(),
            skip_incompressible: true,
        }
    }
}

/// Resolves authentication from file/env or falls back to interactive prompt,
/// then retries the open operation on auth errors.
async fn open_with_retry<T, F, Fut>(
    auth_file: Option<&PathBuf>,
    password_command: Option<&str>,
    open_fn: F,
) -> Result<T>
where
    F: Fn(Zeroizing<String>, String) -> Fut,
    Fut: std::future::Future<Output = Result<T>>,
{
    let auth = match utils::get_auth_with_command(&auth_file.cloned(), password_command) {
        Ok(a) => a,
        Err(e) if password_command.is_some() => return Err(e),
        Err(e) => {
            tracing::warn!("{e:#} — falling back to interactive prompt");
            None
        }
    };

    // If auth is provided (from file or env), try it once.
    if let Some(a) = auth {
        return open_fn(a.password, a.username).await;
    }

    // Otherwise, loop with prompts
    const MAX_PASSWORD_RETRIES: u32 = 3;
    let mut password_try_count = 0;

    loop {
        let current_auth = cli::request_auth().map_err(|e| MapacheError::Auth(e.to_string()))?;

        match open_fn(current_auth.password, current_auth.username).await {
            Ok(val) => return Ok(val),
            Err(e) => {
                let is_retryable = matches!(e, MapacheError::Auth(_));

                if is_retryable {
                    password_try_count += 1;
                    if password_try_count < MAX_PASSWORD_RETRIES {
                        cli::log!("Incorrect username or password. Try again.");
                        continue;
                    }
                }
                return Err(e);
            }
        }
    }
}

/// Helper to open a repository with interactive authentication if needed.
pub async fn open_repository(
    auth_file: Option<&PathBuf>,
    password_command: Option<&str>,
    key_file_path: Option<&PathBuf>,
    backend: Arc<dyn StorageBackend>,
    config: RepoConfig,
) -> Result<(Arc<Repository>, Arc<SecureStorage>)> {
    open_with_retry(auth_file, password_command, |password, username| {
        let backend = backend.clone();
        let config = config.clone();
        async move {
            let auth = Auth { username, password };
            Repository::try_open_unlocked(&auth, key_file_path, backend, config).await
        }
    })
    .await
}

/// Helper to open a repository with a lock and interactive authentication if needed,
/// ensuring the lock is released when the provided closure finishes.
///
/// When `no_lock` is true, the repository is opened without acquiring a lock and a
/// no-op lock handle is returned.
#[allow(clippy::too_many_arguments)]
pub async fn with_repository_lock<F, Fut, T, E>(
    auth_file: Option<&PathBuf>,
    password_command: Option<&str>,
    key_file_path: Option<&PathBuf>,
    backend: Arc<dyn StorageBackend>,
    config: RepoConfig,
    exclusive_lock: bool,
    retry_duration: Option<Duration>,
    no_lock: bool,
    f: F,
) -> std::result::Result<T, E>
where
    F: FnOnce(Arc<Repository>, Arc<SecureStorage>, Option<LockHandle>) -> Fut,
    Fut: std::future::Future<Output = std::result::Result<T, E>>,
    E: From<MapacheError>,
{
    let (repo, storage, lock) = if no_lock {
        let (repo, storage) =
            open_repository(auth_file, password_command, key_file_path, backend, config).await?;
        (repo, storage, None)
    } else {
        let (repo, storage, lock) = open_repository_with_lock(
            auth_file,
            password_command,
            key_file_path,
            backend,
            config,
            exclusive_lock,
            retry_duration,
        )
        .await?;
        (repo, storage, Some(lock))
    };

    let res = if let Some(ref lock) = lock {
        f(repo, storage, Some(lock.clone())).await
    } else {
        f(repo, storage, None).await
    };
    if let Some(ref lock) = lock {
        lock.unlock().await;
    }
    res
}

/// Helper to open a repository with a lock and interactive authentication if needed.
pub async fn open_repository_with_lock(
    auth_file: Option<&PathBuf>,
    password_command: Option<&str>,
    key_file_path: Option<&PathBuf>,
    backend: Arc<dyn StorageBackend>,
    config: RepoConfig,
    exclusive_lock: bool,
    retry_duration: Option<Duration>,
) -> Result<(Arc<Repository>, Arc<SecureStorage>, LockHandle)> {
    open_with_retry(auth_file, password_command, |password, username| {
        let backend = backend.clone();
        let config = config.clone();
        async move {
            let auth = Auth { username, password };
            Repository::try_open_with_lock(
                &auth,
                key_file_path,
                backend,
                config,
                exclusive_lock,
                retry_duration,
            )
            .await
        }
    })
    .await
}

/// Returns a formatted "[DRY RUN]" prefix if dry run is enabled, empty string otherwise.
pub(crate) fn dry_run_prefix(dry_run: bool) -> String {
    if dry_run {
        format!("{} ", "[DRY RUN]".bold().purple())
    } else {
        String::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_bandwidth() {
        assert_eq!(parse_bandwidth("1000").unwrap(), 1000);
        assert_eq!(parse_bandwidth("1K").unwrap(), 1024);
        assert_eq!(parse_bandwidth("1KB").unwrap(), 1000);
        assert_eq!(parse_bandwidth("1M").unwrap(), 1024 * 1024);
        assert_eq!(parse_bandwidth("1MB").unwrap(), 1000 * 1000);
        assert_eq!(parse_bandwidth("1G").unwrap(), 1024 * 1024 * 1024);
        assert_eq!(parse_bandwidth("1GB").unwrap(), 1000 * 1000 * 1000);
        assert_eq!(
            parse_bandwidth("1.5M").unwrap(),
            (1.5 * 1024.0 * 1024.0) as u64
        );
        assert_eq!(parse_bandwidth("10MiB/s").unwrap(), 10 * 1024 * 1024);
    }

    #[test]
    fn test_pack_size_parser() {
        assert!(pack_size_parser("0").is_err());
        assert!(pack_size_parser("3.9").is_err());
        assert!(matches!(pack_size_parser("4"), Ok(4.0)));
        assert!(matches!(pack_size_parser("16"), Ok(16.0)));
        assert!(matches!(pack_size_parser("32"), Ok(32.0)));
        assert!(matches!(pack_size_parser("4095"), Ok(4095.0)));
        assert!(pack_size_parser("4096").is_err());
        assert!(pack_size_parser("8000").is_err());
    }

    #[test]
    fn test_merge_opt_cli_takes_precedence() {
        let mut cli = Some(7);
        merge_opt(&mut cli, Some(3));
        assert_eq!(cli, Some(7), "CLI value must not be overridden by config");

        let mut cli_unset = None;
        merge_opt(&mut cli_unset, Some(3));
        assert_eq!(cli_unset, Some(3), "config fills in unset CLI value");

        merge_opt(&mut cli, None);
        assert_eq!(cli, Some(7), "None config must not clear CLI value");
    }

    #[test]
    fn test_global_args_config_does_not_override_cli() {
        let cli = CliGlobalArgs {
            repo: Some("/repo/cli".into()),
            no_cache: Some(true),
            pack_size_mib: Some(64.0),
            ..Default::default()
        };
        let config = CliGlobalArgs {
            repo: Some("/repo/config".into()),
            no_cache: Some(false),
            pack_size_mib: Some(16.0),
            ..Default::default()
        };

        let mut merged = cli.clone();
        merged.merge(config.clone());
        assert_eq!(merged.repo.as_deref(), Some("/repo/cli"));
        assert_eq!(merged.no_cache, Some(true));
        assert_eq!(merged.pack_size_mib, Some(64.0));

        let mut cli_unset = CliGlobalArgs {
            repo: None,
            ..Default::default()
        };
        cli_unset.merge(config);
        assert_eq!(cli_unset.repo.as_deref(), Some("/repo/config"));
    }

    #[test]
    fn test_path_filter_flags_keep_commas_and_do_not_swallow_positionals() {
        let comma_path = "/data/Grand Theft Auto - San Andreas (Europe) (En,Fr,De,Es,It).iso";

        let cli = Cli::try_parse_from([
            "mapache",
            "snapshot",
            "--exclude",
            comma_path,
            "/data/source",
            "--exclude",
            "**/.git",
        ])
        .expect("snapshot path filters must parse");
        let Command::Snapshot(snapshot) = cli.command else {
            panic!("expected snapshot command");
        };
        assert_eq!(snapshot.args.paths, vec![PathBuf::from("/data/source")]);
        assert_eq!(
            snapshot.args.exclude,
            Some(vec![comma_path.to_string(), "**/.git".to_string()])
        );

        let cli = Cli::try_parse_from([
            "mapache",
            "restore",
            "latest",
            "--include",
            comma_path,
            "--exclude",
            comma_path,
        ])
        .expect("restore path filters must parse");
        let Command::Restore(restore) = cli.command else {
            panic!("expected restore command");
        };
        assert_eq!(restore.args.include, Some(vec![comma_path.to_string()]));
        assert_eq!(restore.args.exclude, Some(vec![comma_path.to_string()]));

        let cli = Cli::try_parse_from(["mapache", "amend", "latest", "--exclude", comma_path])
            .expect("amend path filters must parse");
        let Command::Amend(amend) = cli.command else {
            panic!("expected amend command");
        };
        assert_eq!(amend.args.exclude, Some(vec![comma_path.to_string()]));
    }

    #[test]
    fn test_compression_pattern_flags_repeat_and_keep_positionals() {
        #[derive(clap::Parser, Debug)]
        #[command(no_binary_name = true)]
        struct Parse {
            #[command(flatten)]
            global: CliGlobalArgs,
            paths: Vec<String>,
        }

        let parsed = Parse::try_parse_from([
            "--skip-compression",
            "*.mp4",
            "--skip-compression",
            "*.zip",
            "--force-compression",
            "*.json",
            "/data/one",
            "/data/two",
        ])
        .expect("compression flags plus positionals must parse");

        assert_eq!(
            parsed.global.skip_compression.as_deref(),
            Some(&["*.mp4".to_string(), "*.zip".to_string()][..])
        );
        assert_eq!(
            parsed.global.force_compression.as_deref(),
            Some(&["*.json".to_string()][..])
        );
        assert_eq!(
            parsed.paths,
            vec!["/data/one", "/data/two"],
            "pattern flags must not swallow positional paths"
        );
    }

    #[test]
    fn test_skip_incompressible_resolution() {
        // Default: enabled.
        let cli = CliGlobalArgs::default();
        assert!(resolve_skip_incompressible(&cli));

        // Config key can disable it.
        let cli = CliGlobalArgs {
            skip_incompressible: Some(false),
            ..Default::default()
        };
        assert!(!resolve_skip_incompressible(&cli));

        // CLI `--no-skip-incompressible` overrides the config.
        let cli = CliGlobalArgs::try_parse_from(["mapache", "--no-skip-incompressible"])
            .expect("--no-skip-incompressible must parse");
        assert!(!resolve_skip_incompressible(&cli));

        let cli = CliGlobalArgs {
            skip_incompressible: Some(true),
            no_skip_incompressible: true,
            ..Default::default()
        };
        assert!(!resolve_skip_incompressible(&cli));
    }

    #[test]
    fn compression_auto_uses_default_level() {
        assert_eq!(Compression::Auto.to_level(), Compression::Fast.to_level());
        assert_eq!(
            "auto".parse::<Compression>().unwrap().to_level(),
            Compression::Fast.to_level()
        );
        assert_eq!(Compression::Auto.to_string(), "auto");
    }

    #[test]
    fn test_compress_policy_built_from_globals() {
        let cli = CliGlobalArgs {
            skip_compression: Some(vec!["*.mp4".into()]),
            force_compression: Some(vec!["*.json".into()]),
            skip_incompressible: None,
            ..Default::default()
        };
        let globals = cli_to_global_args(&cli).expect("globals must resolve");
        let policy = globals.compress_policy();
        assert_eq!(policy.skip_compression, vec!["*.mp4".to_string()]);
        assert_eq!(policy.force_compression, vec!["*.json".to_string()]);
        assert!(policy.probe, "content skipping must default to enabled");
    }

    #[test]
    fn test_compress_policy_probe_disabled_without_compression() {
        let cli = CliGlobalArgs {
            compression_level: Some(Compression::None),
            ..Default::default()
        };
        let globals = cli_to_global_args(&cli).expect("globals must resolve");
        assert!(
            !globals.compress_policy().probe,
            "content skipping is pointless when compression is disabled"
        );
    }

    #[test]
    fn test_password_command_resolution() {
        // CLI flag.
        let cli =
            CliGlobalArgs::try_parse_from(["mapache", "--password-command", "pass show repo"])
                .expect("--password-command must parse");
        assert_eq!(cli.password_command.as_deref(), Some("pass show repo"));

        // Config value is merged (CLI wins when both are set).
        let mut merged = CliGlobalArgs::default();
        merged.merge(CliGlobalArgs {
            password_command: Some("from-config".into()),
            ..Default::default()
        });
        assert_eq!(merged.password_command.as_deref(), Some("from-config"));

        let mut merged =
            CliGlobalArgs::try_parse_from(["mapache", "--password-command", "from-cli"])
                .expect("--password-command must parse");
        merged.merge(CliGlobalArgs {
            password_command: Some("from-config".into()),
            ..Default::default()
        });
        assert_eq!(merged.password_command.as_deref(), Some("from-cli"));

        // Environment fallback, and CLI precedence over the environment.
        const ENVVAR: &str = vars::PASSWORD_COMMAND_ENVVAR;
        // SAFETY: Modifying environment variables in tests.
        unsafe { std::env::set_var(ENVVAR, "from-env") };

        let globals = cli_to_global_args(&CliGlobalArgs::default()).expect("globals must resolve");
        assert_eq!(globals.password_command.as_deref(), Some("from-env"));

        let cli = CliGlobalArgs::try_parse_from(["mapache", "--password-command", "from-cli"])
            .expect("--password-command must parse");
        let globals = cli_to_global_args(&cli).expect("globals must resolve");
        assert_eq!(globals.password_command.as_deref(), Some("from-cli"));

        // SAFETY: Modifying environment variables in tests.
        unsafe { std::env::remove_var(ENVVAR) };
    }

    #[tokio::test]
    async fn failed_password_command_does_not_fall_back_to_prompt() {
        let open_called = std::sync::atomic::AtomicBool::new(false);
        let result = open_with_retry::<(), _, _>(None, Some("exit 7"), |_, _| {
            open_called.store(true, std::sync::atomic::Ordering::Relaxed);
            async { Err(MapacheError::Internal("open should not be called".into())) }
        })
        .await;

        assert!(matches!(result, Err(MapacheError::Config(_))));
        assert!(!open_called.load(std::sync::atomic::Ordering::Relaxed));
    }
}
