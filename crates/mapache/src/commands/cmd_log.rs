use std::{fmt, io};

use clap::{ArgGroup, Args};
use serde::Serialize;

use crate::{
    backend::new_backend_with_prompt,
    commands::{GlobalArgs, ToExitCode, cleanup::CleanupHandler, parse_tags, with_repository_lock},
    common::{ContentIdType, defaults::SHORT_SNAPSHOT_ID_LEN, error::MapacheError},
    repository::{
        repo::REPO_DROPPED_EXTENSION,
        snapshot::{SnapshotEntry, SnapshotEntryList, SnapshotStream},
    },
    ui::{
        self,
        cli::{color::Colorize, log_snapshots_compact},
    },
    utils,
};

#[derive(Debug, thiserror::Error)]
pub enum LogError {
    #[error("snapshot not found: {0}")]
    SnapshotNotFound(String),
    #[error(transparent)]
    Repo(#[from] MapacheError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ToExitCode for LogError {
    fn to_exit_code(&self) -> i32 {
        match self {
            LogError::SnapshotNotFound(_) => 20,
            LogError::Repo(_) => 1,
            LogError::Io(_) => 4,
        }
    }
}

#[derive(Args, Debug, Clone)]
#[clap(
    about = "Show all snapshots present in the repository",
    long_about = "Show the list of snapshots in the repository.\n\n\
        By default only active snapshots are listed. Use --dropped to show only\n\
        dropped (forgotten) snapshots, --all for both, or pass a snapshot ID to\n\
        inspect a single snapshot in detail."
)]
#[clap(group = ArgGroup::new("filter").multiple(false))]
pub struct CmdArgs {
    /// Show a single snapshot with a given ID
    #[arg(value_parser, group = "filter")]
    pub snapshot: Option<String>,

    /// Show dropped snapshots only
    #[arg(long, value_parser, default_value_t = false, group = "filter")]
    pub dropped: bool,

    /// Show active and dropped snapshots
    #[arg(long, value_parser, default_value_t = false, group = "filter")]
    pub all: bool,

    /// Show a compact list of snapshots
    #[arg(short, long)]
    pub compact: bool,

    /// Only consider snapshots with tags: tag[,tag,...]
    #[arg(long = "tags", value_parser)]
    pub tags_str: Option<String>,

    /// Show only the last N snapshots
    #[arg(short = 'n', long = "last", value_parser = crate::commands::parse_positive_usize)]
    pub last: Option<usize>,
}

const LOG_MSG: &str = "log";

pub async fn run(global_args: &GlobalArgs, args: &CmdArgs) -> Result<(), LogError> {
    with_repository_lock(
        global_args.auth_file.as_ref(),
        global_args.password_command.as_deref(),
        global_args.key.as_ref(),
        new_backend_with_prompt(global_args.backend_options(false))
            .await
            .map_err(LogError::Repo)?,
        global_args.to_repo_config(),
        false,
        global_args.retry_lock_duration,
        global_args.no_lock,
        |repo, _secure_storage, lock_handle| async move {
            let cleanup_handler = CleanupHandler::new();
            cleanup_handler.add_lock(lock_handle);

            let show_active = args.all || !args.dropped;
            let show_dropped = args.all || args.dropped;

            let mut snapshots_sorted = match &args.snapshot {
                None => {
                    let mut snapshots = Vec::new();

                    if show_active {
                        let mut active_snapshots = SnapshotStream::new(repo.clone())
                            .await?
                            .collect_entries(true)
                            .await?;
                        snapshots.append(&mut active_snapshots);
                    }

                    if show_dropped {
                        let mut dropped_snapshots = SnapshotStream::dropped(repo.clone())
                            .await?
                            .collect_entries(false)
                            .await?;
                        snapshots.append(&mut dropped_snapshots);
                    }

                    snapshots
                }
                Some(prefix) => {
                    let (id, path) =
                        repo.find(ContentIdType::Snapshot, prefix)
                            .await
                            .map_err(|e| {
                                LogError::SnapshotNotFound(format!(
                                    "could not find snapshot {prefix}: {}",
                                    e.inner()
                                ))
                            })?;

                    let ext = path.extension().and_then(|s| s.to_str());
                    let active = match ext {
                        Some(REPO_DROPPED_EXTENSION) => false,
                        None => true,
                        _ => {
                            return Err(LogError::SnapshotNotFound(format!(
                                "unexpected file extension for snapshot {}",
                                id.to_short_hex(SHORT_SNAPSHOT_ID_LEN)
                            )));
                        }
                    };

                    let snapshot = repo.load_snapshot(&id, ext).await?;
                    vec![SnapshotEntry {
                        id,
                        snapshot,
                        active,
                    }]
                }
            };

            if let Some(tags_str) = &args.tags_str {
                let tags = parse_tags(Some(tags_str));
                snapshots_sorted.retain(|e| e.snapshot.has_tags(&tags));
            }
            snapshots_sorted
                .sort_unstable_by(|a, b| a.snapshot.timestamp.cmp(&b.snapshot.timestamp));

            if let Some(last) = args.last {
                let keep = snapshots_sorted.len().saturating_sub(last);
                snapshots_sorted.drain(..keep);
            }

            if snapshots_sorted.is_empty() {
                ui::cli::log!("No snapshots found");
                return Ok(());
            }

            if !global_args.json {
                ui::cli::log!();
                if args.compact {
                    log_snapshots_compact(&snapshots_sorted);
                } else {
                    log_snapshots_full(&snapshots_sorted);
                }

                let active_count = snapshots_sorted.iter().filter(|e| e.active).count();
                let dropped_count = snapshots_sorted.len() - active_count;
                let summary = if dropped_count > 0 {
                    format!(
                        "{} ({} active, {} dropped)",
                        utils::format_count(snapshots_sorted.len(), "snapshot", "snapshots"),
                        active_count,
                        dropped_count
                    )
                } else {
                    utils::format_count(snapshots_sorted.len(), "snapshot", "snapshots")
                };
                ui::cli::log!("{}", summary.bold());
            } else {
                ui::json::emit_static(
                    LOG_MSG,
                    &MsgSnapshots {
                        snapshots: snapshots_sorted,
                    },
                );
            }

            Ok(())
        },
    )
    .await
}

fn log_snapshots_full(snapshots: &SnapshotEntryList) {
    for (i, entry) in snapshots.iter().enumerate() {
        let id = &entry.id;
        let snapshot = &entry.snapshot;
        let active = entry.active;

        if i > 0 {
            ui::cli::log!();
        }

        if active {
            ui::cli::log!(
                "{} {}",
                "Snapshot".bold().cyan(),
                id.to_hex().bold().yellow()
            );
        } else {
            ui::cli::log!(
                "{} {}",
                "Snapshot".bold().cyan(),
                (id.to_hex() + " (dropped)").bold().dimmed()
            );
        }

        row(
            "Date",
            utils::pretty_print_timestamp(&snapshot.timestamp, None),
        );
        row(
            "Size",
            utils::format_size_binary(snapshot.summary.processed_bytes, 3),
        );
        row("Root", snapshot.root.display().to_string());

        if let Some(hostname) = &snapshot.hostname {
            row("Host", hostname);
        }

        if let Some(username) = &snapshot.username {
            row("User", username);
        }

        if !snapshot.tags.is_empty() {
            row(
                "Tags",
                snapshot
                    .tags
                    .iter()
                    .map(|s| s.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            );
        }

        ui::cli::log!();
        ui::cli::log!("{}", "Paths:".bold());
        for path in &snapshot.paths {
            // This should work, since all paths have the common root
            let relative_path = match path.strip_prefix(&snapshot.root) {
                Ok(p) => p.to_path_buf(),
                Err(_) => path.clone(),
            };
            ui::cli::log!("  {}", relative_path.display());
        }

        if let Some(description) = &snapshot.description {
            ui::cli::log!();
            ui::cli::log!("{}", description.dimmed());
        }
    }

    ui::cli::log!();
}

/// Width of the label column in the snapshot detail view.
const LABEL_WIDTH: usize = 26;

/// Prints an aligned `label  value` row. The label is padded before styling so
/// ANSI escapes do not count towards the column width.
fn row(label: &str, value: impl fmt::Display) {
    ui::cli::log!(
        "  {} {}",
        format!("{:<width$}", label, width = LABEL_WIDTH).dimmed(),
        value
    );
}

#[derive(Serialize)]
struct MsgSnapshots {
    snapshots: SnapshotEntryList,
}
