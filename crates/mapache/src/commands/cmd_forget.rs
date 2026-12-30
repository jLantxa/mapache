use std::{io, str::FromStr, sync::Arc};

use clap::{ArgGroup, Parser};
use serde::{Deserialize, Serialize};

use crate::{
    backend::new_backend_with_prompt,
    commands::{
        self, GlobalArgs, HookArgs, Merge, ToExitCode, cleanup::CleanupHandler, merge_opt,
        parse_tags, with_repository_lock,
    },
    common::{
        ContentIdType, ID,
        config::CommandHooks,
        defaults::DEFAULT_GC_TOLERANCE,
        defaults::SHORT_SNAPSHOT_ID_LEN,
        error::MapacheError,
        hooks, parallelism,
        time::{self, Duration},
    },
    repository::{
        repo::{REPO_DROPPED_EXTENSION, Repository},
        retention::{
            ForgetFilter, GroupBy, KeepReason, RetentionCount, RetentionOptions, RetentionRule,
            build_forget_plan,
        },
        snapshot::{SnapshotEntry, SnapshotEntryList, SnapshotStream},
    },
    ui::{
        self,
        cli::{color::Colorize, log_snapshots_table},
    },
    utils::{
        self,
        collections::{IdMap, IdSet},
    },
};

#[derive(Debug, thiserror::Error)]
pub enum ForgetError {
    #[error("failed to open repository: {0}")]
    RepoOpenFail(String),
    #[error("invalid retention rule: {0}")]
    InvalidRule(String),
    #[error("forget failed: {0}")]
    ForgetFailed(String),
    #[error("forget interrupted by user")]
    Interrupted,

    #[error(transparent)]
    Repo(#[from] MapacheError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ToExitCode for ForgetError {
    fn to_exit_code(&self) -> i32 {
        match self {
            ForgetError::RepoOpenFail(_) => 10,
            ForgetError::InvalidRule(_) => 20,
            ForgetError::ForgetFailed(_) => 30,
            ForgetError::Interrupted => 130,
            ForgetError::Repo(_) => 1,
            ForgetError::Io(_) => 4,
        }
    }
}

// Define argument groups for mutual exclusivity and multiple selection
#[derive(Parser, Debug, Clone, Serialize, Deserialize, Default)]
#[clap(group = ArgGroup::new("retention_rules").multiple(true))] // Allow multiple --keep-* rules
#[clap(
    about = "Remove snapshots from the repository",
    long_about = "Remove snapshots from the repository and apply retention policies. \
                  When applying retention rules, snapshots are kept as long as there is at \
                  least one rule that applies. Explicitly named snapshots are removed too, \
                  unless a retention rule keeps them."
)]
#[serde(default, deny_unknown_fields, rename_all = "kebab-case")]
pub struct CmdArgs {
    /// Forget specific snapshots by their IDs.  May be combined with
    /// `--keep-*` rules: keep rules take priority, so a named snapshot that
    /// is still covered by a retention rule is kept (and a warning is
    /// emitted).
    #[arg(value_parser, value_delimiter = ' ')]
    pub forget: Vec<String>,

    /// Delete the snapshot without staging.
    #[arg(long, value_parser)]
    pub force: bool,

    /// Only consider snapshots with any tag from the list: tag[,tag,...]
    #[arg(long = "tags", value_parser)]
    #[serde(rename = "tags", alias = "tags-str")]
    pub tags_str: Option<String>,

    /// Only consider snapshots from these hosts.
    #[arg(long = "host", value_parser)]
    #[serde(rename = "host", alias = "hosts")]
    pub hosts: Vec<String>,

    /// Apply retention rules independently per group. Comma-separated list of
    /// `host`, `paths`, and `tags`. Without this flag, rules apply to all
    /// in-scope snapshots together.
    #[arg(long = "group-by", value_delimiter = ',')]
    pub group_by: Vec<GroupBy>,

    /// Keep the last N snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_last: Option<RetentionCount>,

    /// Keep snapshots within a specified duration (e.g., '1d', '2w', '3m', '4y', '5h', '6s').
    #[arg(long, value_parser = utils::parse_duration_string, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_duration_opt")]
    pub keep_within: Option<Duration>,

    /// Keep N yearly snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_yearly: Option<RetentionCount>,

    /// Keep N monthly snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_monthly: Option<RetentionCount>,

    /// Keep N weekly snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_weekly: Option<RetentionCount>,

    /// Keep N daily snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_daily: Option<RetentionCount>,

    /// Keep N hourly snapshots. N must be greater than 0 or "all".
    #[arg(long, value_parser = RetentionCount::from_str, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_hourly: Option<RetentionCount>,

    /// Keep all snapshots with tags
    #[arg(long = "keep-tags", value_parser, group = "retention_rules")]
    #[serde(deserialize_with = "deserialize_retention_string_opt")]
    pub keep_tags: Option<String>,

    /// Always keep at least N snapshots (after applying retention rules).
    #[arg(long, value_parser = RetentionCount::from_str)]
    #[serde(deserialize_with = "deserialize_retention_opt")]
    pub keep_min: Option<RetentionCount>,

    /// Perform a dry run: show which snapshots would be removed without actually removing them.
    #[arg(long)]
    pub dry_run: bool,

    // -- Garbage collector --
    /// Run the garbage collector after this command
    #[arg(long = "clean")]
    #[serde(rename = "clean", alias = "run-gc")]
    pub run_gc: bool,

    /// Garbage tolerance. The percentage [0-100] of garbage to tolerate in a
    /// pack file before repacking.
    #[clap(short, long)]
    pub tolerance: Option<f32>,

    #[clap(flatten)]
    pub hook_args: HookArgs,
}

impl CmdArgs {
    pub(crate) fn template() -> Self {
        Self {
            forget: Vec::new(),
            force: false,
            tags_str: None,
            hosts: Vec::new(),
            group_by: Vec::new(),
            keep_last: RetentionCount::new(10),
            keep_within: None,
            keep_yearly: RetentionCount::new(1),
            keep_monthly: RetentionCount::new(6),
            keep_weekly: RetentionCount::new(4),
            keep_daily: RetentionCount::new(7),
            keep_hourly: None,
            keep_tags: Some("important,archive".to_string()),
            keep_min: None,
            dry_run: false,
            run_gc: false,
            tolerance: Some(0.0),
            hook_args: HookArgs::default(),
        }
    }
}

impl Merge for CmdArgs {
    fn merge(&mut self, other: Self) {
        if self.forget.is_empty() {
            self.forget = other.forget;
        }
        // skip: force
        merge_opt(&mut self.tags_str, other.tags_str);
        if self.hosts.is_empty() {
            self.hosts = other.hosts;
        }
        if self.group_by.is_empty() {
            self.group_by = other.group_by;
        }

        merge_opt(&mut self.keep_last, other.keep_last);
        merge_opt(&mut self.keep_within, other.keep_within);
        merge_opt(&mut self.keep_yearly, other.keep_yearly);
        merge_opt(&mut self.keep_monthly, other.keep_monthly);
        merge_opt(&mut self.keep_weekly, other.keep_weekly);
        merge_opt(&mut self.keep_daily, other.keep_daily);
        merge_opt(&mut self.keep_hourly, other.keep_hourly);
        merge_opt(&mut self.keep_tags, other.keep_tags);
        merge_opt(&mut self.keep_min, other.keep_min);

        // skip: dry_run
        // skip: run_gc
        merge_opt(&mut self.tolerance, other.tolerance);
    }
}

fn deserialize_retention_string_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<String>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = Option::<String>::deserialize(deserializer)?;
    Ok(opt.filter(|s| !s.eq_ignore_ascii_case("none")))
}

fn deserialize_duration_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<Duration>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    let opt = deserialize_retention_string_opt(deserializer)?;
    opt.map(|s| utils::parse_duration_string(&s).map_err(serde::de::Error::custom))
        .transpose()
}

fn deserialize_retention_opt<'de, D>(
    deserializer: D,
) -> std::result::Result<Option<RetentionCount>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RetentionValue {
        Number(usize),
        String(String),
    }

    let opt = Option::<RetentionValue>::deserialize(deserializer)?;
    match opt {
        Some(RetentionValue::Number(n)) => RetentionCount::new(n)
            .map(Some)
            .ok_or_else(|| serde::de::Error::custom("retention number must be greater than 0")),
        Some(RetentionValue::String(s)) if s.eq_ignore_ascii_case("none") => Ok(None),
        Some(RetentionValue::String(s)) => s
            .parse::<RetentionCount>()
            .map(Some)
            .map_err(serde::de::Error::custom),
        None => Ok(None),
    }
}

const FORGET_MSG: &str = "forget";

pub async fn run(
    global_args: &GlobalArgs,
    args: &CmdArgs,
    cmd_hooks: Option<&CommandHooks>,
) -> Result<(), ForgetError> {
    tracing::info!(target: "forget", "Starting forget command");

    let dry_run = args.dry_run;
    let run_gc = args.run_gc;
    let json_output = global_args.json;

    let repo_result = with_repository_lock(
        global_args.auth_file.as_ref(),
        global_args.password_command.as_deref(),
        global_args.key.as_ref(),
        new_backend_with_prompt(global_args.backend_options(dry_run)).await?,
        global_args.to_repo_config(),
        true,
        global_args.retry_lock_duration,
        global_args.no_lock,
        |repo, _secure_storage, lock_handle| async move {
            let repo = repo.clone();

            // Phase 1: forget
            let cleanup_handler = CleanupHandler::new();
            cleanup_handler.add_lock(lock_handle.clone());

            hooks::run_command_pre(
                cmd_hooks,
                "forget",
                &global_args.repo,
                args.hook_args.pre_hook.as_deref(),
                dry_run,
            )
            .await?;

            forget_phase(repo.clone(), args, json_output, &cleanup_handler).await?;
            drop(cleanup_handler);

            // Phase 2: optional post-forget GC, reusing the same repo/lock.
            if run_gc {
                tracing::info!(target: "forget", "Post-forget GC requested");
                if !json_output {
                    ui::cli::log!();
                    ui::cli::log!("{}", "Running garbage collector...".bold());
                }

                let gc_args = commands::cmd_clean::CmdArgs {
                    tolerance: args.tolerance.unwrap_or(DEFAULT_GC_TOLERANCE * 100.0),
                    dry_run,
                    no_repack: false,
                    hook_args: HookArgs::default(),
                };
                commands::cmd_clean::run_with_repo(json_output, &gc_args, repo, lock_handle)
                    .await
                    .map_err(|e| ForgetError::ForgetFailed(format!("gc failed: {e}")))?;
            }

            Ok(())
        },
    )
    .await;

    hooks::run_command_post(
        cmd_hooks,
        "forget",
        &global_args.repo,
        &repo_result,
        args.hook_args.post_hook.as_deref(),
        dry_run,
    )
    .await;

    repo_result
}

/// Forget phase: load snapshots, apply retention/forget rules, mark or delete
/// the removed ones, and print the result. Runs under the caller's
/// `CleanupHandler` so interrupts are detected at the end.
async fn forget_phase(
    repo: Arc<Repository>,
    args: &CmdArgs,
    json_output: bool,
    cleanup_handler: &CleanupHandler,
) -> Result<(), ForgetError> {
    let dry_run = args.dry_run;

    tracing::info!(target: "forget", "Loading snapshots");
    let mut snapshots_sorted: SnapshotEntryList = SnapshotStream::new(repo.clone())
        .await
        .map_err(|e| ForgetError::ForgetFailed(format!("failed to load snapshots: {}", e.inner())))?
        .collect_entries(true)
        .await?;

    // Retention rules from the CLI arguments, built by the same helper the TUI
    // retention form uses.
    let retention_rules = RetentionOptions {
        keep_last: args.keep_last,
        keep_within: args.keep_within,
        keep_yearly: args.keep_yearly,
        keep_monthly: args.keep_monthly,
        keep_weekly: args.keep_weekly,
        keep_daily: args.keep_daily,
        keep_hourly: args.keep_hourly,
        keep_tags: args.keep_tags.as_deref().map(|s| parse_tags(Some(s))),
    }
    .to_rules();

    if retention_rules.is_empty() && args.forget.is_empty() {
        return Err(ForgetError::InvalidRule(
            "at least one retention rule or explicit snapshot ID must be specified.".to_string(),
        ));
    }

    snapshots_sorted.sort_unstable_by(|a, b| a.snapshot.timestamp.cmp(&b.snapshot.timestamp));

    // Host/tag pre-filters. These are not retention rules: they remove
    // snapshots from consideration entirely.
    let filter = ForgetFilter {
        hosts: args.hosts.clone(),
        tags: args
            .tags_str
            .as_deref()
            .map(|s| parse_tags(Some(s)))
            .unwrap_or_default(),
    };

    tracing::info!(target: "forget", "Applying retention rules");
    // The single shared decision, also used by the TUI retention form.
    let plan = build_forget_plan(
        &snapshots_sorted.iter().collect::<Vec<_>>(),
        &filter,
        &args.group_by,
        &retention_rules,
        args.keep_min,
        time::now(),
    );

    // Human readable explanation of the keep/remove decision, per snapshot.
    let mut reasons: IdMap<ID, String> = IdMap::default();
    let mut policy: Vec<String> = Vec::new();
    // Snapshots named on the command line that a retention rule saved anyway.
    let mut retained_by_policy: Vec<(ID, String)> = Vec::new();

    let mut forget_ids: IdSet<ID> = IdSet::default();
    if !args.forget.is_empty() {
        tracing::info!(target: "forget", "Forgetting specific snapshots: {:?}", args.forget);
        use futures::{StreamExt, TryStreamExt, stream};
        let resolved_forgets: Vec<(&String, ID)> = stream::iter(&args.forget)
            .map(|prefix| {
                let repo = repo.clone();
                async move {
                    let (id, _) =
                        repo.find(ContentIdType::Snapshot, prefix)
                            .await
                            .map_err(|_e| {
                                ForgetError::ForgetFailed(format!("snapshot not found: {prefix}"))
                            })?;
                    Ok::<_, ForgetError>((prefix, id))
                }
            })
            .buffered(parallelism::plan().list_dir_concurrency)
            .try_collect()
            .await?;
        for (_, id) in &resolved_forgets {
            forget_ids.insert(*id);
        }
        // An explicitly named snapshot must survive the --host/--tags filters,
        // otherwise the command would silently no-op. Refuse to continue.
        for (prefix, id) in &resolved_forgets {
            if !plan.in_scope.contains(id) {
                return Err(ForgetError::ForgetFailed(format!(
                    "snapshot {prefix} is excluded by the given --host/--tags filters; nothing would be forgotten"
                )));
            }
        }
        policy.push(format!(
            "forget ({})",
            utils::format_count(forget_ids.len(), "snapshot", "snapshots")
        ));
    }

    policy.extend(retention_rules.iter().map(RetentionRule::label));
    if !args.group_by.is_empty() && !retention_rules.is_empty() {
        policy.push(format!(
            "group-by ({})",
            args.group_by
                .iter()
                .map(|dimension| dimension.name())
                .collect::<Vec<_>>()
                .join(",")
        ));
    }
    if let Some(min) = args.keep_min {
        policy.push(format!("min({min})"));
    }

    for entry in &snapshots_sorted {
        // Keep rules win over an explicit removal request.
        if let Some(rule_reasons) = plan.keep.get(&entry.id) {
            let label = rule_reasons
                .iter()
                .map(|&r| match r {
                    KeepReason::Rule(i) => retention_rules[i].name(),
                    KeepReason::KeepMin => "keep-min",
                })
                .collect::<Vec<_>>()
                .join(", ");
            if forget_ids.contains(&entry.id) {
                retained_by_policy.push((entry.id, label.clone()));
            }
            reasons.insert(entry.id, label);
        } else if forget_ids.contains(&entry.id) {
            reasons.insert(entry.id, "selected".to_string());
        } else if !plan.in_scope.contains(&entry.id) {
            // Excluded by the host/tag pre-filters: left untouched.
        } else if retention_rules.is_empty() {
            reasons.insert(entry.id, "not selected".to_string());
        } else {
            reasons.insert(entry.id, "no rule matched".to_string());
        }
    }

    let mut kept_snapshots = Vec::new();
    let mut removed_snapshots = Vec::new();
    for entry in snapshots_sorted.into_iter() {
        if !plan.in_scope.contains(&entry.id) {
            // Filtered out: never reported as kept or removed.
            continue;
        }
        // With no retention rules every in-scope snapshot is kept unless it was
        // named explicitly for removal.
        let kept = plan.keep.contains_key(&entry.id)
            || (retention_rules.is_empty() && !forget_ids.contains(&entry.id));
        if kept {
            kept_snapshots.push(entry);
        } else {
            removed_snapshots.push(entry);
        }
    }

    tracing::info!(target: "forget", "Kept {} snapshots, removed {} snapshots", kept_snapshots.len(), removed_snapshots.len());

    if !dry_run && !removed_snapshots.is_empty() {
        tracing::info!(target: "forget", "Updating repository (removing {} snapshots)", removed_snapshots.len());

        use futures::{StreamExt, TryStreamExt, stream};
        stream::iter(&removed_snapshots)
            .map(|entry| {
                let repo = repo.clone();
                let force = args.force;
                async move {
                    tracing::info!(target: "forget", "Removing snapshot {} ({:?}, tags={:?})", entry.id, entry.snapshot.timestamp, entry.snapshot.tags);
                    if force {
                        repo.delete_file(ContentIdType::Snapshot, &entry.id, None)
                            .await
                            .map_err(|e| {
                                ForgetError::ForgetFailed(format!(
                                    "failed to delete snapshot: {}",
                                    e.inner()
                                ))
                            })?;
                    } else {
                        repo.set_extension(
                            ContentIdType::Snapshot,
                            &entry.id,
                            Some(REPO_DROPPED_EXTENSION),
                        )
                        .await
                        .map_err(|e| {
                            ForgetError::ForgetFailed(format!(
                                "failed to mark snapshot for deletion: {}",
                                e.inner()
                            ))
                        })?;
                    }
                    Ok::<_, ForgetError>(())
                }
            })
            .buffered(parallelism::plan().sync_concurrency)
            .try_collect::<Vec<_>>()
            .await?;
    }

    if json_output {
        ui::json::emit_static(
            FORGET_MSG,
            &MsgForget {
                policy: &policy,
                kept: with_reasons(&kept_snapshots, &reasons),
                removed: with_reasons(&removed_snapshots, &reasons),
                groups: plan
                    .groups
                    .iter()
                    .map(|group| MsgForgetGroup {
                        label: &group.label,
                        in_scope: group.in_scope,
                        kept: group.kept,
                        removed: group.removed,
                    })
                    .collect(),
            },
        );
    } else {
        ui::cli::log!();
        if dry_run {
            ui::cli::log!("{}", "[DRY RUN]".bold().purple());
            ui::cli::log!();
        }

        if kept_snapshots.is_empty() && removed_snapshots.is_empty() {
            ui::cli::log!("No snapshots matched the given filters.");
        } else {
            ui::cli::log!("{} {}", "Policy:".bold(), policy.join(", "));
            ui::cli::log!();

            if !plan.groups.is_empty() {
                ui::cli::log!("{}", "Groups:".bold());
                for group in &plan.groups {
                    ui::cli::log!(
                        "  {} — {} in scope, {} kept, {} removed",
                        group.label,
                        group.in_scope,
                        group.kept,
                        group.removed
                    );
                }
                ui::cli::log!();
            }

            for (id, rules) in &retained_by_policy {
                ui::cli::warning!(
                    "snapshot {} was selected for removal but is retained by: {rules}",
                    id.to_short_hex(SHORT_SNAPSHOT_ID_LEN).bold().yellow()
                );
            }
            if !retained_by_policy.is_empty() {
                ui::cli::log!();
            }

            if !kept_snapshots.is_empty() {
                ui::cli::log!(
                    "{}",
                    format!("Snapshots to keep ({}):", kept_snapshots.len()).bold()
                );
                log_snapshots_table(&kept_snapshots, Some(&reasons));
            }

            if !removed_snapshots.is_empty() {
                ui::cli::log!(
                    "{}",
                    format!("Snapshots to remove ({}):", removed_snapshots.len()).bold()
                );
                log_snapshots_table(&removed_snapshots, Some(&reasons));
            }

            let count_str = utils::format_count(removed_snapshots.len(), "snapshot", "snapshots");
            if removed_snapshots.is_empty() {
                ui::cli::log!("Nothing to forget.");
            } else if dry_run {
                ui::cli::log!("This would remove {}.", count_str.bold());
            } else {
                ui::cli::log!("Removed {}.", count_str.bold());
                if args.force {
                    ui::cli::log!("Snapshots were deleted permanently.");
                } else {
                    ui::cli::log!(
                        "Snapshots were staged for deletion; restore them with {}.",
                        "mapache recall".bold()
                    );
                }
                if !args.run_gc {
                    ui::cli::log!(
                        "Run {} to reclaim the space they used.",
                        "mapache clean".bold()
                    );
                }
            }
        }
    }

    if cleanup_handler.is_interrupted() {
        tracing::info!(target: "forget", "Forget interrupted by user");
        return Err(ForgetError::Interrupted);
    }

    Ok(())
}

#[derive(Serialize)]
struct MsgForgetEntry<'a> {
    #[serde(flatten)]
    entry: &'a SnapshotEntry,
    reason: &'a str,
}

#[derive(Serialize)]
struct MsgForgetGroup<'a> {
    label: &'a str,
    in_scope: usize,
    kept: usize,
    removed: usize,
}

#[derive(Serialize)]
struct MsgForget<'a> {
    policy: &'a [String],
    kept: Vec<MsgForgetEntry<'a>>,
    removed: Vec<MsgForgetEntry<'a>>,
    groups: Vec<MsgForgetGroup<'a>>,
}

fn with_reasons<'a>(
    entries: &'a [SnapshotEntry],
    reasons: &'a IdMap<ID, String>,
) -> Vec<MsgForgetEntry<'a>> {
    entries
        .iter()
        .map(|entry| MsgForgetEntry {
            entry,
            reason: reasons.get(&entry.id).map(String::as_str).unwrap_or(""),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::common::config::load_config;
    use clap::Parser;

    const COUNT_FIELDS: [&str; 7] = [
        "keep-last",
        "keep-yearly",
        "keep-monthly",
        "keep-weekly",
        "keep-daily",
        "keep-hourly",
        "keep-min",
    ];

    #[test]
    fn config_none_disables_all_retention_options() {
        for value in ["None", "none", "NONE"] {
            let config = COUNT_FIELDS
                .iter()
                .copied()
                .chain(["keep-within", "keep-tags"])
                .map(|field| format!("{field} = \"{value}\"\n"))
                .collect::<String>();
            let file = tempfile::NamedTempFile::new().unwrap();
            std::fs::write(file.path(), format!("[forget]\n{config}")).unwrap();
            let args = load_config(&file.path().to_path_buf())
                .expect("None values must load")
                .forget
                .expect("forget section must be present");
            assert_eq!(
                serde_json::to_value(&args).unwrap(),
                serde_json::to_value(CmdArgs::default()).unwrap()
            );

            let mut cli = CmdArgs::try_parse_from(["forget", "--keep-last", "2"]).unwrap();
            cli.merge(args);
            assert_eq!(cli.keep_last, RetentionCount::new(2));
            assert_eq!(cli.keep_daily, None);
            assert_eq!(cli.keep_within, None);
            assert_eq!(cli.keep_tags, None);
            assert_eq!(cli.keep_min, None);
        }
    }

    #[test]
    fn config_retention_counts_preserve_validation() {
        for field in COUNT_FIELDS {
            for (value, expected) in [
                ("3", serde_json::json!(3)),
                ("\"3\"", serde_json::json!(3)),
                ("\"all\"", serde_json::json!("all")),
            ] {
                let args: CmdArgs =
                    toml::from_str(&format!("{field} = {value}")).expect("valid count must parse");
                assert_eq!(serde_json::to_value(args).unwrap()[field], expected);
            }
            for value in ["0", "-1", "\"0\"", "\"-1\"", "\"invalid\"", "false", "1.5"] {
                assert!(
                    toml::from_str::<CmdArgs>(&format!("{field} = {value}")).is_err(),
                    "{field} = {value} must be rejected"
                );
            }
        }
    }

    #[test]
    fn config_retention_duration_and_tags_preserve_values() {
        let args: CmdArgs = toml::from_str(
            "keep-within = \"2d\"\nkeep-tags = \"important,archive\"\nkeep-daily = \"None\"",
        )
        .unwrap();
        assert_eq!(args.keep_within, Some(Duration::from_secs(2 * 86_400)));
        assert_eq!(args.keep_tags.as_deref(), Some("important,archive"));
        assert_eq!(args.keep_daily, None);
        assert!(toml::from_str::<CmdArgs>("keep-within = \"invalid\"").is_err());

        let args: CmdArgs = toml::from_str("keep-tags = \"\"").unwrap();
        assert_eq!(args.keep_tags.as_deref(), Some(""));
    }

    // `--keep-last 0` must be rejected, exactly like the other `--keep-*` rules.
    // `KeepLast(0)` would keep zero snapshots and, with no `--keep-min`,
    // silently forget every snapshot in the repository.
    #[test]
    fn keep_last_rejects_zero() {
        let err = CmdArgs::try_parse_from(["forget", "--keep-last", "0"])
            .expect_err("--keep-last 0 must be rejected");
        assert_eq!(
            err.kind(),
            clap::error::ErrorKind::ValueValidation,
            "unexpected error kind: {err}"
        );
    }

    #[test]
    fn keep_last_rejects_negative() {
        assert!(
            CmdArgs::try_parse_from(["forget", "--keep-last", "-3"]).is_err(),
            "--keep-last -3 must be rejected"
        );
    }

    #[test]
    fn keep_last_accepts_all() {
        let args = CmdArgs::try_parse_from(["forget", "--keep-last", "all"])
            .expect("--keep-last all must parse");
        assert_eq!(args.keep_last, Some(RetentionCount::All));
    }

    #[test]
    fn group_by_parses_dimensions_and_rejects_unknown_ones() {
        let args = CmdArgs::try_parse_from([
            "forget",
            "--keep-last",
            "1",
            "--group-by",
            "host,paths,tags",
        ])
        .expect("--group-by must parse");
        assert_eq!(
            args.group_by,
            vec![GroupBy::Host, GroupBy::Paths, GroupBy::Tags]
        );

        assert!(
            CmdArgs::try_parse_from(["forget", "--keep-last", "1", "--group-by", "bogus"]).is_err(),
            "--group-by bogus must be rejected"
        );
    }
}
