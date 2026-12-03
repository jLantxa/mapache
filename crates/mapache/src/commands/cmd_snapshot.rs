use std::{
    collections::BTreeSet,
    io,
    path::PathBuf,
    str::FromStr,
    sync::{Arc, atomic::AtomicBool},
    time::Instant,
};

use clap::{ArgGroup, Args};
use serde::{Deserialize, Serialize};

use crate::{
    archiver::{self, SnapshotOptions, progress::SnapshotProcessSummary},
    backend::{StorageHint, new_backend_with_prompt},
    commands::{
        Compression, EMPTY_TAG_MARK, GlobalArgs, HookArgs, Merge, ToExitCode, UseSnapshot,
        cleanup::CleanupHandler, find_use_snapshot, merge_flag, merge_opt, parse_positive_usize,
        parse_tags, with_repository_lock,
    },
    common::{
        self, ContentIdType, ID,
        config::{self, CommandHooks},
        defaults::SHORT_SNAPSHOT_ID_LEN,
        error::MapacheError,
        hooks, parallelism,
        vars::{PASSWORD_ENVVAR, USERNAME_ENVVAR, get_envvar},
    },
    fs::{
        self, calculate_lcp,
        filter::{
            PathFilter, WalkOptions, merge_filtered_paths, normalized_exclude_paths,
            read_filtered_paths_from_file,
        },
    },
    repository::{
        lock::LockHandle,
        repo::Repository,
        snapshot::{SnapshotPair, SnapshotSummary},
    },
    ui::{
        self,
        cli::{
            color::Colorize,
            snapshot,
            table::{Alignment, Table},
        },
        events::{BackupEvent, Event, EventSender},
        json::snapshot as json_snapshot,
    },
    utils,
};

#[derive(Debug, thiserror::Error)]
pub enum SnapshotError {
    #[error("backend error: {0}")]
    BackendError(String),
    #[error("failed to open repository: {0}")]
    RepoOpenFail(String),
    #[error("invalid source path: {0}")]
    SourcePathError(String),
    #[error("parent snapshot not found: {0}")]
    ParentNotFound(String),
    #[error("snapshot creation failed: {0}")]
    SnapshotFailed(String),
    #[error("snapshot interrupted by user")]
    Interrupted,
    #[error(transparent)]
    Repo(#[from] MapacheError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ToExitCode for SnapshotError {
    fn to_exit_code(&self) -> i32 {
        match self {
            SnapshotError::BackendError(_) => 11,
            SnapshotError::RepoOpenFail(_) => 12,
            SnapshotError::SourcePathError(_) => 20,
            SnapshotError::ParentNotFound(_) => 21,
            SnapshotError::SnapshotFailed(_) => 30,
            SnapshotError::Interrupted => 130,
            SnapshotError::Repo(_) => 1,
            SnapshotError::Io(_) => 4,
        }
    }
}

#[derive(Args, Debug, Clone, Serialize, Deserialize, Default)]
#[clap(group = ArgGroup::new("scan_mode").multiple(false))]
#[clap(
    about = "Create a new snapshot",
    long_about = "Create a new snapshot of the given paths.\n\n\
        Files are split using content-defined chunking, deduplicated across\n\
        snapshots, compressed with zstd, and encrypted with AES-256-GCM-SIV.\n"
)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct CmdArgs {
    /// List of paths to backup
    #[clap(value_parser)]
    #[serde(deserialize_with = "config::deserialize_config_paths_vec")]
    pub paths: Vec<PathBuf>,

    /// Use a single directory path as the snapshot root
    #[clap(long = "as-root", action = clap::ArgAction::SetTrue)]
    pub as_root: Option<bool>,

    /// A path to exclude. Can be used multiple times.
    #[clap(long, value_parser)]
    #[serde(deserialize_with = "config::deserialize_config_string_vec_opt")]
    pub exclude: Option<Vec<String>>,

    /// A file containing a list of paths to exclude, one per line.
    #[clap(long, value_parser)]
    #[serde(deserialize_with = "config::deserialize_config_path_opt")]
    pub exclude_file: Option<PathBuf>,

    /// Exclude the contents of directories that contain one of these marker
    /// files. The directory and the marker files themselves are kept.
    #[clap(long = "exclude-if-present", value_parser)]
    pub exclude_if_present: Option<Vec<String>>,

    /// Exclude the contents of directories that contain a CACHEDIR.TAG file.
    /// Shorthand for `--exclude-if-present CACHEDIR.TAG`.
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub exclude_caches: Option<bool>,

    /// Exclude regular files larger than this size (e.g. `10MB`, `1GiB`).
    /// Excluded files are counted as skipped, so `--fail-on-skipped` can
    /// report them.
    #[clap(long, value_parser = parse_size)]
    pub exclude_larger_than: Option<u64>,

    /// Read the list of source paths to back up from this file, one per line.
    #[clap(long, value_parser)]
    #[serde(deserialize_with = "config::deserialize_config_path_opt")]
    pub files_from: Option<PathBuf>,

    /// Hostname to record in the snapshot (defaults to the system hostname).
    #[clap(long = "host")]
    #[serde(alias = "host")]
    pub hostname: Option<String>,

    /// Tags
    #[clap(long = "tags", value_parser)]
    #[serde(rename = "tags", alias = "tags-str")]
    pub tags_str: Option<String>,

    /// Snapshot description
    #[clap(long, value_parser)]
    pub description: Option<String>,

    /// Force a complete analysis of all files and directories
    #[clap(long, group = "scan_mode")]
    pub no_parent: bool,

    /// Don't scan the file system
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub no_scan: Option<bool>,

    /// Do not descend into a different filesystem
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub one_file_system: Option<bool>,

    /// Use a filesystem snapshot (VSS shadow copy) as the read source on
    /// Windows, so files kept open by running programs can be captured.
    /// Requires administrator privileges; falls back to live reads with a
    /// warning when unavailable.
    #[clap(long = "use-fs-snapshot", action = clap::ArgAction::SetTrue)]
    pub use_fs_snapshot: Option<bool>,

    /// Fail instead of saving a snapshot when source items are skipped
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub fail_on_skipped: Option<bool>,

    /// Don't create a snapshot if there are no changes since the parent snapshot
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub skip_if_unchanged: Option<bool>,

    /// Use a snapshot as parent (ID or 'latest'). This snapshot will be the base when analyzing differences.
    #[clap(long, group = "scan_mode", value_parser = clap::value_parser!(UseSnapshot))]
    #[serde(deserialize_with = "deserialize_use_snapshot_opt")]
    pub parent: Option<UseSnapshot>,

    /// Number of files to process in parallel. Must be greater than 0.
    #[clap(long = "readers", value_parser = parse_readers)]
    #[serde(rename = "readers", alias = "num-readers")]
    pub num_readers: Option<usize>,

    /// Number of writer threads. Must be greater than 0.
    #[clap(long = "packers", value_parser = parse_packers)]
    #[serde(rename = "packers", alias = "num-packers")]
    pub num_packers: Option<usize>,

    /// Dry run
    #[clap(long)]
    pub dry_run: bool,

    /// Store the access time for all files and directories.
    /// Enabling this may result in significantly more metadata, so it's off by default.
    #[clap(long, action = clap::ArgAction::SetTrue)]
    pub with_atime: Option<bool>,

    /// Read backup data from stdin as a single file at /stdin.
    /// Mutually exclusive with paths, excludes, and parent snapshot.
    /// Requires --auth-file, --password-command or MAPACHE_USERNAME/MAPACHE_PASSWORD env vars.
    #[clap(long, conflicts_with_all = &["paths", "exclude", "exclude_file", "exclude_if_present", "exclude_caches", "exclude_larger_than", "files_from", "parent", "as_root"])]
    pub stdin: bool,

    #[clap(flatten)]
    pub hook_args: HookArgs,
}

impl CmdArgs {
    pub(crate) fn template() -> Self {
        Self {
            paths: vec![PathBuf::from("/home/user/Documents")],
            as_root: Some(false),
            exclude: Some(vec!["**/node_modules".to_string(), "**/.git".to_string()]),
            exclude_file: None,
            exclude_if_present: None,
            exclude_caches: Some(false),
            exclude_larger_than: None,
            files_from: None,
            hostname: None,
            tags_str: Some("work,important".to_string()),
            description: Some("Daily backup".to_string()),
            no_parent: false,
            no_scan: Some(false),
            one_file_system: Some(false),
            use_fs_snapshot: Some(false),
            fail_on_skipped: Some(false),
            skip_if_unchanged: Some(false),
            parent: Some(UseSnapshot::Latest),
            num_readers: None,
            num_packers: None,
            dry_run: false,
            with_atime: Some(false),
            stdin: false,
            hook_args: HookArgs::default(),
        }
    }
}

impl Merge for CmdArgs {
    fn merge(&mut self, other: Self) {
        let cli_parent = self.parent.is_some();

        if self.paths.is_empty() {
            self.paths = other.paths;
        }

        merge_flag(&mut self.as_root, other.as_root);

        config::merge_option_vec(&mut self.exclude, other.exclude);

        merge_opt(&mut self.exclude_file, other.exclude_file);
        config::merge_option_vec(&mut self.exclude_if_present, other.exclude_if_present);
        merge_flag(&mut self.exclude_caches, other.exclude_caches);
        merge_opt(&mut self.exclude_larger_than, other.exclude_larger_than);
        merge_opt(&mut self.files_from, other.files_from);
        merge_opt(&mut self.hostname, other.hostname);
        merge_opt(&mut self.tags_str, other.tags_str);
        merge_opt(&mut self.description, other.description);

        self.no_parent |= other.no_parent;
        // An explicit `--parent` on the command line wins over `no-parent`
        // from the config file; the CLI args are mutually exclusive.
        if cli_parent {
            self.no_parent = false;
        }

        merge_flag(&mut self.no_scan, other.no_scan);
        merge_flag(&mut self.one_file_system, other.one_file_system);
        merge_flag(&mut self.use_fs_snapshot, other.use_fs_snapshot);
        merge_flag(&mut self.fail_on_skipped, other.fail_on_skipped);
        merge_flag(&mut self.skip_if_unchanged, other.skip_if_unchanged);
        merge_opt(&mut self.parent, other.parent);
        merge_opt(&mut self.num_readers, other.num_readers);
        merge_opt(&mut self.num_packers, other.num_packers);

        // skip: dry_run

        merge_flag(&mut self.with_atime, other.with_atime);

        // skip: stdin
    }
}

fn deserialize_use_snapshot_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<UseSnapshot>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    opt.map(|s| UseSnapshot::from_str(&s).map_err(serde::de::Error::custom))
        .transpose()
}

pub struct SnapshotRunOptions {
    pub paths: Vec<PathBuf>,
    pub as_root: bool,
    pub exclude: Option<Vec<String>>,
    pub exclude_file: Option<PathBuf>,
    pub exclude_if_present: Vec<String>,
    pub exclude_larger_than: Option<u64>,
    pub tags: Option<String>,
    pub description: Option<String>,
    pub no_scan: bool,
    pub one_file_system: bool,
    pub fail_on_skipped: bool,
    pub skip_if_unchanged: bool,
    pub with_atime: bool,
    pub num_readers: usize,
    pub num_packers: usize,
    pub stdin: bool,
    pub hostname: Option<String>,
    /// Read sources through a VSS shadow copy (Windows, opt-in).
    pub use_fs_snapshot: bool,
    /// Compression preset override for this snapshot. `None` keeps the
    /// repository default (the global `--compression` preset).
    pub compression: Option<Compression>,
}

impl From<&CmdArgs> for SnapshotRunOptions {
    fn from(args: &CmdArgs) -> Self {
        let mut exclude_if_present = args.exclude_if_present.clone().unwrap_or_default();
        if args.exclude_caches.unwrap_or(false) {
            exclude_if_present.push("CACHEDIR.TAG".to_string());
        }

        let plan = parallelism::plan();
        let num_readers = args.num_readers.unwrap_or(plan.snapshot_readers);
        if args.num_readers.is_some() {
            parallelism::warn_if_over_group_budget(
                parallelism::Pipeline::Snapshot,
                parallelism::BudgetGroup::Scan,
                "snapshot.readers",
                num_readers,
                parallelism::snapshot_reader_bytes(),
            );
        }
        let num_packers = args.num_packers.unwrap_or(plan.snapshot_packers);
        if args.num_packers.is_some() {
            parallelism::warn_if_over_group_budget(
                parallelism::Pipeline::Snapshot,
                parallelism::BudgetGroup::Pack,
                "snapshot.packers",
                num_packers,
                parallelism::packer_worker_bytes(plan.pack_size),
            );
        }

        Self {
            paths: args.paths.clone(),
            as_root: args.as_root.unwrap_or(false),
            exclude: args.exclude.clone(),
            exclude_file: args.exclude_file.clone(),
            exclude_if_present,
            exclude_larger_than: args.exclude_larger_than,
            tags: args.tags_str.clone(),
            description: args.description.clone(),
            no_scan: args.no_scan.unwrap_or(false),
            one_file_system: args.one_file_system.unwrap_or(false),
            fail_on_skipped: args.fail_on_skipped.unwrap_or(false),
            skip_if_unchanged: args.skip_if_unchanged.unwrap_or(false),
            with_atime: args.with_atime.unwrap_or(false),
            num_readers,
            num_packers,
            stdin: args.stdin,
            hostname: args.hostname.clone(),
            use_fs_snapshot: args.use_fs_snapshot.unwrap_or(false),
            compression: None,
        }
    }
}

pub async fn run(
    global_args: &GlobalArgs,
    args: &CmdArgs,
    cmd_hooks: Option<&CommandHooks>,
) -> Result<(), SnapshotError> {
    tracing::info!(target: "snapshot", "Starting snapshot command");

    if args.stdin {
        let can_auth_non_interactively = global_args.auth_file.is_some()
            || global_args.password_command.is_some()
            || (get_envvar(USERNAME_ENVVAR).is_some() && get_envvar(PASSWORD_ENVVAR).is_some());

        if !can_auth_non_interactively {
            return Err(SnapshotError::SourcePathError(
                "--stdin requires --auth-file, --password-command or both \
                 MAPACHE_USERNAME and MAPACHE_PASSWORD env vars (stdin is \
                 consumed by backup data, so password cannot be prompted \
                 interactively)"
                    .to_string(),
            ));
        }
    }

    let mut options = SnapshotRunOptions::from(args);

    // Merge `--files-from` entries into the source path list.
    if !args.stdin
        && let Some(files_from) = &args.files_from
    {
        let entries = read_filtered_paths_from_file(files_from).map_err(|e| {
            SnapshotError::SourcePathError(format!(
                "error reading files-from {}: {}",
                files_from.display(),
                e.inner()
            ))
        })?;
        options.paths.extend(entries.into_iter().map(PathBuf::from));
    }

    if options.paths.is_empty() && !args.stdin {
        return Err(SnapshotError::SourcePathError(
            "no source paths provided.".to_string(),
        ));
    };

    // Verify source paths exist before acquiring the repository lock
    if !args.stdin {
        for path in &options.paths {
            let normalized = fs::get_absolute_normalized_path(path).map_err(|e| {
                SnapshotError::SourcePathError(format!(
                    "error processing path {}: {}",
                    path.display(),
                    e.inner()
                ))
            })?;
            if !normalized.try_exists().map_err(|e| {
                SnapshotError::SourcePathError(format!(
                    "error accessing path {}: {}",
                    normalized.display(),
                    e
                ))
            })? {
                return Err(SnapshotError::SourcePathError(format!(
                    "source path does not exist: {}",
                    normalized.display()
                )));
            }
        }
    }

    let dry_run = args.dry_run;

    let num_readers = options.num_readers;
    let json_output = global_args.json;

    let repo_result = with_repository_lock(
        global_args.auth_file.as_ref(),
        global_args.password_command.as_deref(),
        global_args.key.as_ref(),
        new_backend_with_prompt(global_args.backend_options(dry_run))
            .await
            .map_err(|e| {
                SnapshotError::SnapshotFailed(format!(
                    "failed to initialize backend: {}",
                    e.inner()
                ))
            })?,
        global_args.to_repo_config(),
        false,
        global_args.retry_lock_duration,
        global_args.no_lock,
        |repo, _, lock_handle| async move {
            let parent_snapshot_pair = if args.stdin {
                None
            } else {
                resolve_parent_snapshot(repo.clone(), args.no_parent, args.parent.clone()).await?
            };

            if !json_output {
                ui::cli::log!("");
                if dry_run {
                    ui::cli::log!("{}", "[DRY RUN]".bold().purple());
                }
                if args.no_parent {
                    ui::cli::log!("Full scan");
                } else if let Some(ref pair) = parent_snapshot_pair {
                    ui::cli::log!(
                        "Using snapshot {} as parent",
                        pair.id.to_short_hex(SHORT_SNAPSHOT_ID_LEN).bold().yellow()
                    );
                } else {
                    ui::cli::log!("{} No parent snapshot used.", "[!]".bold().cyan());
                }
            }

            let event_sender = if json_output {
                json_snapshot::make_event_sender(None, None)
            } else {
                snapshot::make_event_sender(None, None, num_readers)
            };

            hooks::run_command_pre(
                cmd_hooks,
                "snapshot",
                &global_args.repo,
                args.hook_args.pre_hook.as_deref(),
                dry_run,
            )
            .await?;

            let result = run_with_repo(
                repo,
                lock_handle,
                options,
                event_sender,
                parent_snapshot_pair,
                None,
            )
            .await?;

            match result {
                SnapshotOutcome::Saved(ref completion) => {
                    if json_output {
                        #[derive(serde::Serialize)]
                        struct SnapshotCompleteMsg {
                            summary: SnapshotProcessSummary,
                            raw_bytes_data: u64,
                            compressed_bytes_data: u64,
                            raw_bytes_meta: u64,
                            compressed_bytes_meta: u64,
                            time_taken_seconds: f64,
                        }

                        ui::json::emit_static(
                            "snapshot_complete",
                            &SnapshotCompleteMsg {
                                summary: completion.process_summary.clone(),
                                raw_bytes_data: completion.summary.raw_bytes,
                                compressed_bytes_data: completion.summary.encoded_bytes,
                                raw_bytes_meta: completion.meta_without_index_raw,
                                compressed_bytes_meta: completion.meta_without_index_encoded,
                                time_taken_seconds: completion.duration.as_secs_f64(),
                            },
                        );
                    } else {
                        ui::cli::log!("");
                        show_cli_summary(completion, args.dry_run);

                        // Command result, kept as a separate final line.
                        let prefix = super::dry_run_prefix(args.dry_run);
                        let skipped_suffix = if completion.summary.skipped_items > 0 {
                            format!(
                                " ({} skipped)",
                                completion.summary.skipped_items.to_string().bold().yellow()
                            )
                        } else {
                            String::new()
                        };
                        ui::cli::log!(
                            "{}Processed {} items / {} in {}{}",
                            prefix,
                            completion.summary.processed_items_count.to_string().bold(),
                            utils::format_size_binary(completion.summary.processed_bytes, 3).cyan(),
                            utils::pretty_print_duration(completion.duration).cyan(),
                            skipped_suffix
                        );
                    }
                }
                SnapshotOutcome::SkippedNoChanges if !json_output => {
                    ui::cli::log!("No changes detected since parent. Skipping snapshot.");
                }
                SnapshotOutcome::Interrupted => {
                    return Err(SnapshotError::Interrupted);
                }
                _ => {}
            }

            Ok(())
        },
    )
    .await;

    hooks::run_command_post(
        cmd_hooks,
        "snapshot",
        &global_args.repo,
        &repo_result,
        args.hook_args.post_hook.as_deref(),
        dry_run,
    )
    .await;

    repo_result
}

pub struct SnapshotCompletion {
    pub snapshot_id: ID,
    pub summary: SnapshotSummary,
    pub process_summary: SnapshotProcessSummary,
    pub meta_without_index_raw: u64,
    pub meta_without_index_encoded: u64,
    pub duration: std::time::Duration,
}

pub enum SnapshotOutcome {
    Saved(Box<SnapshotCompletion>),
    SkippedNoChanges,
    Interrupted,
}

pub(crate) async fn run_with_repo(
    repo: Arc<Repository>,
    lock_handle: Option<LockHandle>,
    options: SnapshotRunOptions,
    event_sender: EventSender,
    parent_snapshot_pair: Option<SnapshotPair>,
    shutdown_signal: Option<Arc<AtomicBool>>,
) -> Result<SnapshotOutcome, SnapshotError> {
    // Apply a per-snapshot compression override, if any. Interactive callers
    // (the TUI) use this to pick a preset without reopening the repository.
    let repo = match options.compression {
        Some(compression) => repo.with_compression(compression)?,
        None => repo,
    };

    let as_root = options.as_root;
    let skip_if_unchanged = options.skip_if_unchanged;
    let num_readers = options.num_readers;
    let num_packers = options.num_packers;
    let tags_str = options.tags.unwrap_or_else(|| EMPTY_TAG_MARK.to_string());

    let start = Instant::now();

    tracing::info!(target: "snapshot", "Reloading master index");
    repo.reload_master_index().await?;

    // Get source paths from arguments or readdir root path
    tracing::info!(target: "snapshot", "Processing source paths: {:?}", options.paths);

    // Windows VSS session (opt-in via --use-fs-snapshot): every source-reading
    // syscall transparently reads a writer-flushed shadow copy of the source
    // volumes, so files kept open by running programs are captured. The
    // session must be created before the source enumeration below. It is
    // best-effort: when VSS is unavailable it warns and the snapshot proceeds
    // with ordinary live reads (the same applies per volume when only some
    // drives can be shadowed). The session is released as soon as the source
    // reads are done, and its teardown deletes the shadow copies.
    let vss_session = if options.use_fs_snapshot && !options.stdin {
        fs::vss::VssSession::start(&options.paths).await
    } else {
        if options.use_fs_snapshot {
            ui::cli::warning!(
                "--use-fs-snapshot has no effect with --stdin; reading the \
                 backup stream from standard input"
            );
        }
        fs::vss::VssSession::inert()
    };

    let source_paths = if !as_root {
        options.paths.clone()
    } else {
        if options.paths.len() != 1 {
            return Err(SnapshotError::SourcePathError(
                "only one path can be the snapshot root".to_string(),
            ));
        }
        let root = &options.paths[0];
        // Enumerate the shadow copy when a session is active so the child
        // list matches the frozen volume. Child paths are joined onto the
        // original root: the walk stays in the original path space.
        let translated_root = fs::vss::translate(root);
        if !translated_root.is_dir() {
            return Err(SnapshotError::SourcePathError(
                "the snapshot root must be a directory".to_string(),
            ));
        }

        let mut dir = tokio::fs::read_dir(&*translated_root).await?;
        let mut paths = Vec::new();
        while let Some(entry) = dir.next_entry().await? {
            paths.push(root.join(entry.file_name()));
        }
        paths
    };

    let mut tags: BTreeSet<String> = parse_tags(Some(&tags_str));
    tags.retain(|tag| tag != EMPTY_TAG_MARK);

    // Canonicalize and deduplicate source paths
    let mut absolute_source_paths = BTreeSet::new();
    for path in &source_paths {
        match fs::get_absolute_normalized_path(path) {
            Ok(absolute_path) => {
                let _ = absolute_source_paths.insert(absolute_path);
            }
            Err(e) => {
                return Err(SnapshotError::SourcePathError(format!(
                    "error processing path {}: {}",
                    path.display(),
                    e.inner()
                )));
            }
        }
    }

    let (
        absolute_source_paths,
        snapshot_root_path,
        exclude_paths,
        parent_snapshot,
        no_scan,
        with_atime,
        stdin,
    ) = if options.stdin {
        (
            vec![PathBuf::from("/stdin")],
            PathBuf::from("/"),
            Vec::new(),
            None,
            true,
            false,
            true,
        )
    } else {
        // Read exclude paths from file if provided.
        let excludes_from_file = match &options.exclude_file {
            Some(path) => Some(read_filtered_paths_from_file(path).map_err(|e| {
                SnapshotError::SourcePathError(format!("error reading exclude file: {}", e.inner()))
            })?),
            None => None,
        };

        let all_excludes =
            merge_filtered_paths(options.exclude.as_ref(), excludes_from_file.as_ref());

        // Normalize the exclude paths and filter the source paths using the excludes
        let normalized_excludes: Option<Vec<PathBuf>> =
            normalized_exclude_paths(all_excludes.as_ref())?;
        let path_filter = PathFilter::new(None, normalized_excludes.clone());

        absolute_source_paths.retain(|p| path_filter.allow(p));
        let absolute_source_paths: Vec<PathBuf> = absolute_source_paths.into_iter().collect();

        // Extract the snapshot root path
        let snapshot_root_path = calculate_lcp(&absolute_source_paths, false);

        (
            absolute_source_paths,
            snapshot_root_path,
            normalized_excludes.unwrap_or_default(),
            parent_snapshot_pair.as_ref(),
            options.no_scan,
            options.with_atime,
            false,
        )
    };

    // Init cleanup handler (listens for SIGINT/SIGTERM, releases locks on signal).
    // When a shutdown_signal is provided (e.g. from the TUI) it is shared directly
    // with the archiver pipeline, so both OS signals and the TUI's Esc key abort
    // the work. Without one, a fresh signal is created internally.
    let event_sender_for_cleanup = event_sender.clone();
    let cleanup_handler = match shutdown_signal {
        Some(signal) => {
            CleanupHandler::new_with_interrupt_and_callback(signal.clone(), move || {
                event_sender_for_cleanup(Event::Backup(BackupEvent::Finished(
                    SnapshotProcessSummary {
                        processed_items_count: 0,
                        processed_bytes: 0,
                        diff_counts: Default::default(),
                        skipped_items: 0,
                    },
                )));
            })
        }
        None => CleanupHandler::new_with_callback(move || {
            event_sender_for_cleanup(Event::Backup(BackupEvent::Finished(
                SnapshotProcessSummary {
                    processed_items_count: 0,
                    processed_bytes: 0,
                    diff_counts: Default::default(),
                    skipped_items: 0,
                },
            )));
        }),
    };
    cleanup_handler.add_lock(lock_handle);

    repo.init_pack_saver(num_packers).map_err(|e| {
        SnapshotError::SnapshotFailed(format!("failed to initialize pack saver: {}", e.inner()))
    })?;

    // Process and save new snapshot
    tracing::info!(target: "snapshot", "Starting archival process");
    let walk_options = WalkOptions {
        exclude_if_present: options
            .exclude_if_present
            .iter()
            .map(std::ffi::OsString::from)
            .collect(),
        exclude_larger_than: options.exclude_larger_than,
    };
    let snapshot_result = archiver::snapshot(
        repo.clone(),
        SnapshotOptions {
            absolute_source_paths,
            snapshot_root_path,
            exclude_paths,
            parent_snapshot,
            tags,
            description: options.description.clone(),
            no_scan,
            one_file_system: options.one_file_system,
            fail_on_skipped: options.fail_on_skipped,
            with_atime,
            stdin,
            walk_options,
            hostname: options.hostname.clone(),
        },
        num_readers,
        event_sender,
        cleanup_handler.interrupted.clone(),
    )
    .await;

    // Flush repo and finalize pack saver
    tracing::info!(target: "snapshot", "Flushing and finalizing repository");
    let repo_stats = repo.flush_and_finalize_pack_saver().await.map_err(|e| {
        SnapshotError::SnapshotFailed(format!("failed to finalize snapshot: {}", e.inner()))
    })?;

    // Handle potential interruption or error
    let mut new_snapshot = match snapshot_result {
        Ok(s) => s,
        Err(e) => {
            if cleanup_handler.is_interrupted() {
                tracing::info!(target: "snapshot", "Snapshot interrupted by user");
                return Ok(SnapshotOutcome::Interrupted);
            }

            tracing::error!(target: "snapshot", "Snapshot archival failed: {e}");
            return Err(SnapshotError::SnapshotFailed(e.to_string()));
        }
    };

    let process_summary = SnapshotProcessSummary {
        processed_items_count: new_snapshot.summary.processed_items_count,
        processed_bytes: new_snapshot.summary.processed_bytes,
        diff_counts: new_snapshot.summary.diff_counts.clone(),
        skipped_items: new_snapshot.summary.skipped_items,
    };

    // Fill snapshot summary from repo stats
    new_snapshot.summary.raw_bytes = repo_stats.data.raw;
    new_snapshot.summary.encoded_bytes = repo_stats.data.encoded;
    new_snapshot.summary.meta_raw_bytes = repo_stats.meta.raw + repo_stats.ecc;
    new_snapshot.summary.meta_encoded_bytes = repo_stats.meta.encoded + repo_stats.ecc;
    new_snapshot.summary.total_raw_bytes =
        new_snapshot.summary.raw_bytes + new_snapshot.summary.meta_raw_bytes;
    new_snapshot.summary.total_encoded_bytes =
        new_snapshot.summary.encoded_bytes + new_snapshot.summary.meta_encoded_bytes;
    new_snapshot.summary.data_blobs = repo_stats.blobs;
    new_snapshot.summary.meta_blobs = repo_stats.meta_blobs;
    new_snapshot.summary.ecc_bytes = repo_stats.ecc;

    let should_save_snapshot = if !skip_if_unchanged {
        true
    } else if let Some(ref parent) = parent_snapshot_pair {
        parent.snapshot.tree != new_snapshot.tree
    } else {
        true
    };

    let completion = if should_save_snapshot {
        tracing::info!(target: "snapshot", "Saving new snapshot");
        let (new_snapshot_id, new_snapshot_size) = repo
            .save_file(
                &common::SaveID::CalculateID,
                serde_json::to_string(&new_snapshot)
                    .map_err(|e| SnapshotError::Repo(MapacheError::Serialization(e)))?
                    .as_bytes(),
                StorageHint {
                    is_metadata: true,
                    file_type: ContentIdType::Snapshot,
                },
                None,
            )
            .await?;
        tracing::info!(target: "snapshot", "Snapshot saved: {new_snapshot_id}");

        let meta_without_index_raw = new_snapshot.summary.meta_raw_bytes + new_snapshot_size.raw;
        let meta_without_index_encoded =
            new_snapshot.summary.meta_encoded_bytes + new_snapshot_size.encoded;

        // Add the size of the snapshot file and index for persistence
        new_snapshot.summary.meta_raw_bytes += new_snapshot_size.raw + repo_stats.index.raw;
        new_snapshot.summary.meta_encoded_bytes +=
            new_snapshot_size.encoded + repo_stats.index.encoded;
        new_snapshot.summary.total_raw_bytes =
            new_snapshot.summary.raw_bytes + new_snapshot.summary.meta_raw_bytes;
        new_snapshot.summary.total_encoded_bytes =
            new_snapshot.summary.encoded_bytes + new_snapshot.summary.meta_encoded_bytes;

        SnapshotOutcome::Saved(Box::new(SnapshotCompletion {
            snapshot_id: new_snapshot_id,
            summary: new_snapshot.summary.clone(),
            process_summary,
            meta_without_index_raw,
            meta_without_index_encoded,
            duration: start.elapsed(),
        }))
    } else {
        tracing::info!(target: "snapshot", "No changes detected. Snapshot skipped.");
        SnapshotOutcome::SkippedNoChanges
    };

    tracing::info!(target: "snapshot", "Snapshot command completed in {:?}", start.elapsed());
    vss_session.close(true).await;
    Ok(completion)
}

pub(crate) async fn resolve_parent_snapshot(
    repo: Arc<Repository>,
    no_parent: bool,
    parent: Option<UseSnapshot>,
) -> Result<Option<SnapshotPair>, SnapshotError> {
    if no_parent {
        return Ok(None);
    }
    let use_snapshot = parent.unwrap_or(UseSnapshot::Latest);
    match find_use_snapshot(repo, &use_snapshot).await {
        Ok(Some((id, snapshot))) => Ok(Some(SnapshotPair { id, snapshot })),
        Ok(None) => Ok(None),
        Err(e) => Err(SnapshotError::ParentNotFound(e.to_string())),
    }
}

fn show_cli_summary(completion: &SnapshotCompletion, dry_run: bool) {
    let summary = &completion.summary;
    let snapshot_id = &completion.snapshot_id;

    let title = if dry_run {
        "Snapshot (dry run)".bold().purple().to_string()
    } else {
        format!(
            "Snapshot {}",
            snapshot_id
                .to_short_hex(common::defaults::SHORT_SNAPSHOT_ID_LEN)
                .bold()
                .green()
        )
    };
    ui::cli::log!("{title}");

    let mut table = Table::new_with_alignments(vec![
        Alignment::Left,
        Alignment::Right,
        Alignment::Right,
        Alignment::Right,
        Alignment::Right,
    ]);
    table.set_show_rules(false);
    // A normal row (instead of headers) keeps every column aligned to its own
    // column alignment in this borderless table.
    table.add_row(vec![
        "Changes".bold().to_string(),
        "new".bold().green().to_string(),
        "changed".bold().yellow().to_string(),
        "deleted".bold().red().to_string(),
        "unchanged".bold().to_string(),
    ]);

    table.add_row(vec![
        "Files".bold().to_string(),
        summary.diff_counts.new_files.to_string(),
        summary.diff_counts.changed_files.to_string(),
        summary.diff_counts.deleted_files.to_string(),
        summary.diff_counts.unchanged_files.to_string(),
    ]);
    table.add_row(vec![
        "Dirs".bold().to_string(),
        summary.diff_counts.new_dirs.to_string(),
        summary.diff_counts.changed_dirs.to_string(),
        summary.diff_counts.deleted_dirs.to_string(),
        summary.diff_counts.unchanged_dirs.to_string(),
    ]);
    ui::cli::log!("{}", table.render());

    let mut data_table = Table::new_with_alignments(vec![
        Alignment::Left,
        Alignment::Right,
        Alignment::Right,
        Alignment::Right,
    ]);
    data_table.set_show_rules(false);
    data_table.add_row(vec![
        "Added".bold().to_string(),
        "Raw".bold().yellow().to_string(),
        "Compressed".bold().green().to_string(),
        "Ratio".bold().to_string(),
    ]);

    let ratio = |raw: u64, encoded: u64| utils::format_ratio(raw, encoded).dimmed().to_string();

    data_table.add_row(vec![
        "Data".bold().to_string(),
        utils::format_size_binary(summary.raw_bytes, 3)
            .yellow()
            .to_string(),
        utils::format_size_binary(summary.encoded_bytes, 3)
            .green()
            .to_string(),
        ratio(summary.raw_bytes, summary.encoded_bytes),
    ]);
    data_table.add_row(vec![
        "Metadata".bold().to_string(),
        utils::format_size_binary(summary.meta_raw_bytes, 3)
            .yellow()
            .to_string(),
        utils::format_size_binary(summary.meta_encoded_bytes, 3)
            .green()
            .to_string(),
        ratio(summary.meta_raw_bytes, summary.meta_encoded_bytes),
    ]);
    data_table.add_row(vec![
        "Total".bold().to_string(),
        utils::format_size_binary(summary.total_raw_bytes, 3)
            .bold()
            .yellow()
            .to_string(),
        utils::format_size_binary(summary.total_encoded_bytes, 3)
            .bold()
            .green()
            .to_string(),
        ratio(summary.total_raw_bytes, summary.total_encoded_bytes)
            .bold()
            .to_string(),
    ]);
    ui::cli::log!("{}", data_table.render());
}

fn parse_packers(s: &str) -> Result<usize, String> {
    parse_positive_usize(s).map_err(|e| e.replace("value", "packers"))
}

fn parse_readers(s: &str) -> Result<usize, String> {
    parse_positive_usize(s).map_err(|e| e.replace("value", "readers"))
}

/// Parses a human-readable size (e.g. `10MB`, `1GiB`) into bytes.
pub(crate) fn parse_size(s: &str) -> Result<u64, String> {
    utils::parse_bandwidth(s).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::Parser;

    #[derive(Parser, Debug)]
    #[command(no_binary_name = true)]
    struct SnapshotArgsParse {
        #[command(flatten)]
        args: CmdArgs,
    }

    #[test]
    fn packers_rejects_zero() {
        let err = SnapshotArgsParse::try_parse_from(["--packers", "0"])
            .expect_err("--packers 0 must be rejected");
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::ValueValidation,
            "unexpected error kind: {err}"
        );
    }

    #[test]
    fn readers_rejects_zero() {
        let err = SnapshotArgsParse::try_parse_from(["--readers", "0"])
            .expect_err("--readers 0 must be rejected");
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::ValueValidation,
            "unexpected error kind: {err}"
        );
    }

    #[test]
    fn readers_accepts_positive() {
        let parsed =
            SnapshotArgsParse::try_parse_from(["--readers", "8"]).expect("--readers 8 must parse");
        assert_eq!(parsed.args.num_readers, Some(8));
    }

    #[test]
    fn exclude_larger_than_parses_sizes() {
        let parsed = SnapshotArgsParse::try_parse_from(["--exclude-larger-than", "10MB"])
            .expect("--exclude-larger-than 10MB must parse");
        assert_eq!(parsed.args.exclude_larger_than, Some(10_000_000));

        let parsed = SnapshotArgsParse::try_parse_from(["--exclude-larger-than", "2M"])
            .expect("--exclude-larger-than 2M must parse");
        assert_eq!(parsed.args.exclude_larger_than, Some(2 * 1024 * 1024));
    }

    #[test]
    fn exclude_larger_than_rejects_garbage() {
        let err = SnapshotArgsParse::try_parse_from(["--exclude-larger-than", "notbytes"])
            .expect_err("invalid size must be rejected");
        assert_eq!(err.kind(), clap::error::ErrorKind::ValueValidation);
    }

    #[test]
    fn exclude_if_present_is_repeatable() {
        let parsed = SnapshotArgsParse::try_parse_from([
            "--exclude-if-present",
            "CACHEDIR.TAG",
            "--exclude-if-present",
            ".nobackup",
        ])
        .expect("repeated --exclude-if-present must parse");
        assert_eq!(
            parsed.args.exclude_if_present,
            Some(vec!["CACHEDIR.TAG".to_string(), ".nobackup".to_string()])
        );
    }

    #[test]
    fn host_flag_overrides_hostname() {
        let parsed = SnapshotArgsParse::try_parse_from(["--host", "my-host"])
            .expect("--host my-host must parse");
        assert_eq!(parsed.args.hostname, Some("my-host".to_string()));

        let options = SnapshotRunOptions::from(&parsed.args);
        assert_eq!(options.hostname, Some("my-host".to_string()));
    }

    #[test]
    fn exclude_caches_maps_to_cachedir_marker() {
        let parsed = SnapshotArgsParse::try_parse_from(["--exclude-caches"])
            .expect("--exclude-caches must parse");
        let options = SnapshotRunOptions::from(&parsed.args);
        assert_eq!(options.exclude_if_present, vec!["CACHEDIR.TAG".to_string()]);
    }
}
