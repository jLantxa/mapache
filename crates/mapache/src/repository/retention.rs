use std::{
    collections::{BTreeMap, BTreeSet, HashMap},
    fmt,
    hash::Hash,
    num::NonZeroUsize,
    path::PathBuf,
    str::FromStr,
};

use jiff::{
    Span, Timestamp,
    civil::DateTime as CivilDateTime,
    tz::{AmbiguousOffset, TimeZone},
};
use serde::{Deserialize, Serialize};

use crate::{
    common::{
        ID,
        time::{DateTime, Duration},
    },
    repository::snapshot::{Snapshot, SnapshotEntry},
    utils::{
        self,
        collections::{IdMap, IdSet},
    },
};

/// A positive retention count, or "all".
///
/// Keeping the two cases distinct avoids the `usize::MAX` sentinel that used to
/// leak into formatting and could be mistaken for a real count.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetentionCount {
    All,
    Limited(NonZeroUsize),
}

impl RetentionCount {
    /// `Some(Limited)` for a positive count, `None` for zero.
    pub const fn new(n: usize) -> Option<Self> {
        match NonZeroUsize::new(n) {
            Some(n) => Some(Self::Limited(n)),
            None => None,
        }
    }
}

impl fmt::Display for RetentionCount {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::All => f.write_str("all"),
            Self::Limited(n) => n.fmt(f),
        }
    }
}

impl FromStr for RetentionCount {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        if s.eq_ignore_ascii_case("all") {
            return Ok(Self::All);
        }

        match s.parse::<isize>() {
            Ok(n) => usize::try_from(n)
                .ok()
                .and_then(NonZeroUsize::new)
                .map(Self::Limited)
                .ok_or_else(|| "retention number must be greater than 0".to_string()),
            Err(_) => Err(format!("'{s}' is not a valid number")),
        }
    }
}

impl Serialize for RetentionCount {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        match self {
            Self::All => serializer.serialize_str("all"),
            Self::Limited(n) => serializer.serialize_u64(n.get() as u64),
        }
    }
}

// Snapshot retention rules.
// The rules are applied as a union. Snapshots are kept as long as there is at least
// one rule that applies. For example, KeepLast(4) will keep the last 4 snapshots
// (after applying filtering), but if the 5th snapshot has a tag contained in
// KeepTags(tags), the 5th snapshot is kept as well.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RetentionRule {
    /// Keep the last N snapshots.
    KeepLast(RetentionCount),
    /// Keep snapshots within a specified duration from the present.
    KeepWithin(Duration),
    /// Keep N yearly snapshots.
    KeepYearly(RetentionCount),
    /// Keep N monthly snapshots.
    KeepMonthly(RetentionCount),
    /// Keep N weekly snapshots.
    KeepWeekly(RetentionCount),
    /// Keep N daily snapshots.
    KeepDaily(RetentionCount),
    /// Keep N hourly snapshots.
    KeepHourly(RetentionCount),
    /// Keep snapshots with tag
    KeepTags(BTreeSet<String>),
}

impl RetentionRule {
    /// Bare rule name, used in the per-snapshot reason column.
    pub fn name(&self) -> &'static str {
        match self {
            RetentionRule::KeepLast(_) => "last",
            RetentionRule::KeepWithin(_) => "within",
            RetentionRule::KeepYearly(_) => "yearly",
            RetentionRule::KeepMonthly(_) => "monthly",
            RetentionRule::KeepWeekly(_) => "weekly",
            RetentionRule::KeepDaily(_) => "daily",
            RetentionRule::KeepHourly(_) => "hourly",
            RetentionRule::KeepTags(_) => "tags",
        }
    }

    /// Rule name including its parameter, used to describe the active policy.
    pub fn label(&self) -> String {
        let param = match self {
            RetentionRule::KeepLast(n)
            | RetentionRule::KeepYearly(n)
            | RetentionRule::KeepMonthly(n)
            | RetentionRule::KeepWeekly(n)
            | RetentionRule::KeepDaily(n)
            | RetentionRule::KeepHourly(n) => n.to_string(),
            RetentionRule::KeepWithin(d) => utils::pretty_print_duration_signed(*d, 2),
            RetentionRule::KeepTags(tags) => tags
                .iter()
                .map(String::as_str)
                .collect::<Vec<_>>()
                .join(","),
        };

        format!("{}({param})", self.name())
    }
}

/// The retention options a front end collected, before they become rules.
///
/// The CLI fills this from its parsed arguments and the TUI from its form, so
/// both build the rule list through one implementation and agree on ordering.
#[derive(Debug, Default, Clone)]
pub struct RetentionOptions {
    pub keep_last: Option<RetentionCount>,
    pub keep_within: Option<Duration>,
    pub keep_yearly: Option<RetentionCount>,
    pub keep_monthly: Option<RetentionCount>,
    pub keep_weekly: Option<RetentionCount>,
    pub keep_daily: Option<RetentionCount>,
    pub keep_hourly: Option<RetentionCount>,
    /// `Some(empty)` is kept as a (no-op) rule, matching `--keep-tags ''`; a
    /// front end with no tag rule at all passes `None`.
    pub keep_tags: Option<BTreeSet<String>>,
}

impl RetentionOptions {
    /// Every option that was set, as a rule.
    ///
    /// The order is fixed so the per-snapshot reason reported by
    /// [`apply_retention_rules_with_reasons`] does not depend on which front
    /// end collected the options.
    pub fn to_rules(&self) -> Vec<RetentionRule> {
        let mut rules = Vec::new();
        if let Some(n) = self.keep_last {
            rules.push(RetentionRule::KeepLast(n));
        }
        if let Some(d) = self.keep_within {
            rules.push(RetentionRule::KeepWithin(d));
        }
        if let Some(n) = self.keep_yearly {
            rules.push(RetentionRule::KeepYearly(n));
        }
        if let Some(n) = self.keep_monthly {
            rules.push(RetentionRule::KeepMonthly(n));
        }
        if let Some(n) = self.keep_weekly {
            rules.push(RetentionRule::KeepWeekly(n));
        }
        if let Some(n) = self.keep_daily {
            rules.push(RetentionRule::KeepDaily(n));
        }
        if let Some(n) = self.keep_hourly {
            rules.push(RetentionRule::KeepHourly(n));
        }

        if let Some(tags) = &self.keep_tags {
            rules.push(RetentionRule::KeepTags(tags.clone()));
        }
        rules
    }
}

/// Why a snapshot survived the retention policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum KeepReason {
    /// Index into the `rules` slice passed to [`apply_retention_rules_with_reasons`].
    Rule(usize),
    /// Kept only to satisfy `keep_min`.
    KeepMin,
}

/// Applies retention rules to a sorted list of snapshots and returns the IDs of snapshots to keep.
///
/// `snapshots_sorted`: A vector of (ID, Snapshot) tuples, sorted in ascending order by timestamp.
/// `rules`: A slice of `RetentionRule` to apply.
/// `now`: The current time to use for `KeepWithin` rules.
pub fn apply_retention_rules(
    snapshots_sorted: &[&SnapshotEntry],
    rules: &[RetentionRule],
    keep_min: Option<RetentionCount>,
    now: DateTime,
) -> IdSet<ID> {
    apply_retention_rules_with_reasons(snapshots_sorted, rules, keep_min, now)
        .into_keys()
        .collect()
}

/// Same as [`apply_retention_rules`], but also reports which rules kept each snapshot.
pub fn apply_retention_rules_with_reasons(
    snapshots_sorted: &[&SnapshotEntry],
    rules: &[RetentionRule],
    keep_min: Option<RetentionCount>,
    now: DateTime,
) -> IdMap<ID, Vec<KeepReason>> {
    let mut snapshots_to_keep: IdMap<ID, Vec<KeepReason>> = IdMap::default();

    // The local civil date and time zone of `now` are the reference for all
    // period cutoffs.
    let now_date = now.date();
    let timezone = now.time_zone().clone();

    // For a period rule "all" means "keep the latest snapshot of every period
    // present", which `keep_latest_per_period` produces when the cutoff is far
    // enough in the past to include every snapshot. Jiff's earliest timestamp is
    // used as that extreme minimum cutoff.
    let all_cutoff: DateTime = Timestamp::MIN.to_zoned_datetime(timezone.clone());

    // Returns `all_cutoff` for "all", otherwise calls `compute_cutoff()` with
    // the positive limit and falls back to `now` on `None`.
    fn period_cutoff(
        count: RetentionCount,
        all_cutoff: DateTime,
        now: DateTime,
        compute_cutoff: impl FnOnce(usize) -> Option<DateTime>,
    ) -> DateTime {
        match count {
            RetentionCount::All => all_cutoff,
            RetentionCount::Limited(n) => compute_cutoff(n.get()).unwrap_or(now),
        }
    }

    // Converts a local civil datetime to a zoned datetime, reproducing the
    // previous local-time behavior: an unambiguous or repeated (folded) local
    // time resolves to the earliest matching instant, while a nonexistent time
    // in a DST gap is retried one hour later and, as a last resort, interpreted
    // as UTC. Jiff's `Disambiguation::Compatible` shifts a gap by the actual
    // gap width, which differs from the "+1 hour" retry for sub-hour gaps.
    fn resolve_local(timezone: &TimeZone, dt: CivilDateTime) -> Option<DateTime> {
        let ambiguous = timezone.to_ambiguous_zoned_datetime(dt);
        if !matches!(ambiguous.offset(), AmbiguousOffset::Gap { .. }) {
            return ambiguous.earlier().ok();
        }

        let shifted = dt.checked_add(Duration::from_hours(1)).ok()?;
        let shifted = timezone.to_ambiguous_zoned_datetime(shifted);
        if matches!(shifted.offset(), AmbiguousOffset::Gap { .. }) {
            return dt
                .to_zoned_datetime(TimeZone::UTC)
                .ok()
                .map(|utc| utc.with_time_zone(timezone.clone()));
        }
        shifted.earlier().ok()
    }

    // Number of whole periods to go back from the current period. `None`
    // means the count cannot be represented and the cutoff falls back to
    // `now`.
    fn periods_back(n: usize) -> Option<i64> {
        i64::try_from(n.checked_sub(1)?).ok()
    }

    // Rules are applied sequentially, and the results are unioned.
    for (rule_index, rule) in rules.iter().enumerate() {
        let ids_to_keep = match rule {
            RetentionRule::KeepLast(count) => match count {
                // Keep the N most recent snapshots, leveraging the reverse
                // iterator on the sorted list.
                RetentionCount::Limited(n) => snapshots_sorted
                    .iter()
                    .rev()
                    .take(n.get())
                    .map(|e| e.id)
                    .collect(),
                RetentionCount::All => snapshots_sorted.iter().map(|e| e.id).collect(),
            },
            RetentionRule::KeepWithin(duration) => {
                // Keep all snapshots newer than the cutoff time (using the exact `now`).
                // A duration large enough to overflow the timestamp range means
                // "keep everything", like the `all` count.
                let cutoff_time = now.checked_sub(*duration).ok();
                snapshots_sorted
                    .iter()
                    .filter(|e| {
                        cutoff_time
                            .as_ref()
                            .is_none_or(|cutoff| &e.snapshot.timestamp >= cutoff)
                    })
                    .map(|e| e.id)
                    .collect()
            }
            RetentionRule::KeepYearly(n) => {
                // Cutoff is Jan 1st of the year (N-1) years ago at local midnight.
                let cutoff = period_cutoff(*n, all_cutoff.clone(), now.clone(), |n| {
                    let years_back = periods_back(n)?;
                    let target_date = now_date
                        .first_of_year()
                        .checked_sub(Span::new().years(years_back))
                        .ok()?;
                    resolve_local(&timezone, target_date.at(0, 0, 0, 0))
                });

                keep_latest_per_period(snapshots_sorted, |s| s.timestamp.year(), cutoff)
            }
            RetentionRule::KeepMonthly(n) => {
                // Cutoff is the 1st of the month N months ago at local midnight.
                let cutoff = period_cutoff(*n, all_cutoff.clone(), now.clone(), |n| {
                    let months_back = periods_back(n)?;
                    let target_date = now_date
                        .first_of_month()
                        .checked_sub(Span::new().months(months_back))
                        .ok()?;
                    resolve_local(&timezone, target_date.at(0, 0, 0, 0))
                });

                keep_latest_per_period(
                    snapshots_sorted,
                    |s| (s.timestamp.year(), s.timestamp.month()),
                    cutoff,
                )
            }
            RetentionRule::KeepWeekly(n) => {
                // Cutoff is the Monday 00:00 of the week N weeks ago (ISO 8601 start of week).
                let cutoff = period_cutoff(*n, all_cutoff.clone(), now.clone(), |n| {
                    let weeks_back = periods_back(n)?;
                    let target_monday_date = now_date
                        .iso_week_date()
                        .first_of_week()
                        .ok()?
                        .date()
                        .checked_sub(Span::new().weeks(weeks_back))
                        .ok()?;
                    resolve_local(&timezone, target_monday_date.at(0, 0, 0, 0))
                });

                keep_latest_per_period(
                    snapshots_sorted,
                    |s| {
                        (
                            s.timestamp.year(),
                            s.timestamp.date().iso_week_date().week(),
                        )
                    },
                    cutoff,
                )
            }
            RetentionRule::KeepDaily(n) => {
                // Calculate midnight of the current day for the anchor.
                let cutoff = period_cutoff(*n, all_cutoff.clone(), now.clone(), |n| {
                    let days_back = periods_back(n)?;
                    let now_midnight = resolve_local(&timezone, now_date.at(0, 0, 0, 0))?;
                    // Cutoff is midnight of the day N days ago.
                    let seconds = days_back.checked_mul(86_400)?;
                    now_midnight.checked_sub(Duration::from_secs(seconds)).ok()
                });

                keep_latest_per_period(snapshots_sorted, |s| s.timestamp.date(), cutoff)
            }
            RetentionRule::KeepHourly(n) => {
                let cutoff = period_cutoff(*n, all_cutoff.clone(), now.clone(), |n| {
                    let hours_back = periods_back(n)?;
                    // Truncate 'now' to the start of the current hour. The
                    // subsecond component is intentionally left unchanged, and
                    // a failed field update falls back to `now` as before.
                    let now_truncated = now
                        .with()
                        .minute(0)
                        .second(0)
                        .build()
                        .unwrap_or_else(|_| now.clone());
                    // Cutoff is the start of the hour N hours ago.
                    let seconds = hours_back.checked_mul(3_600)?;
                    now_truncated.checked_sub(Duration::from_secs(seconds)).ok()
                });

                keep_latest_per_period(
                    snapshots_sorted,
                    |s| (s.timestamp.date(), s.timestamp.hour()),
                    cutoff,
                )
            }
            RetentionRule::KeepTags(tags) => {
                // Keep all snapshots that match the required tags.
                snapshots_sorted
                    .iter()
                    .filter(|e| e.snapshot.has_tags(tags))
                    .map(|e| e.id)
                    .collect()
            }
        };

        // Combine the results: if any rule dictates a snapshot must be kept, it is kept.
        for id in ids_to_keep {
            snapshots_to_keep
                .entry(id)
                .or_default()
                .push(KeepReason::Rule(rule_index));
        }
    }

    // Ensure minimum number of snapshots are kept
    if let Some(min) = keep_min {
        let target = match min {
            RetentionCount::All => snapshots_sorted.len(),
            RetentionCount::Limited(n) => n.get().min(snapshots_sorted.len()),
        };
        if snapshots_to_keep.len() < target {
            for entry in snapshots_sorted.iter().rev() {
                if snapshots_to_keep.len() >= target {
                    break;
                }
                snapshots_to_keep
                    .entry(entry.id)
                    .or_insert_with(|| vec![KeepReason::KeepMin]);
            }
        }
    }

    snapshots_to_keep
}

/// Filters snapshots to only include those from the specified hosts.
/// Snapshots without a hostname are excluded when any host filter is active.
pub fn filter_snapshots_by_hosts<'a>(
    snapshots: impl Iterator<Item = &'a SnapshotEntry>,
    hosts: &[String],
) -> Vec<&'a SnapshotEntry> {
    if hosts.is_empty() {
        return snapshots.collect();
    }
    snapshots
        .filter(|e| {
            e.snapshot
                .hostname
                .as_ref()
                .is_some_and(|h| hosts.contains(h))
        })
        .collect()
}

/// A dimension used to partition snapshots before retention rules are applied.
///
/// Grouping makes each dimension an independent retention domain: `--keep-last
/// 1 --group-by host` keeps the newest snapshot for every host instead of the
/// newest snapshot overall. When no grouping is requested, rules apply to all
/// in-scope snapshots together.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum GroupBy {
    /// Partition by the snapshot's recorded hostname.
    Host,
    /// Partition by the snapshot's source paths.
    Paths,
    /// Partition by the snapshot's tags.
    Tags,
}

impl GroupBy {
    /// The canonical name used in configuration and output.
    pub fn name(self) -> &'static str {
        match self {
            GroupBy::Host => "host",
            GroupBy::Paths => "paths",
            GroupBy::Tags => "tags",
        }
    }
}

impl FromStr for GroupBy {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value.trim().to_ascii_lowercase().as_str() {
            "host" | "hostname" => Ok(GroupBy::Host),
            "path" | "paths" => Ok(GroupBy::Paths),
            "tag" | "tags" => Ok(GroupBy::Tags),
            other => Err(format!(
                "invalid group-by value '{other}' (expected host, paths, or tags)"
            )),
        }
    }
}

/// The value of one grouping dimension for a snapshot.
///
/// A typed key keeps dimensions from colliding (a host literally named `paths`
/// cannot be confused with the paths dimension) and gives deterministic ordering
/// for output.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum GroupValue {
    Host(Option<String>),
    Paths(Vec<PathBuf>),
    Tags(BTreeSet<String>),
}

fn group_key(entry: &SnapshotEntry, group_by: &[GroupBy]) -> Vec<GroupValue> {
    group_by
        .iter()
        .map(|dimension| match dimension {
            GroupBy::Host => GroupValue::Host(entry.snapshot.hostname.clone()),
            GroupBy::Paths => {
                let mut paths = entry.snapshot.paths.clone();
                paths.sort_unstable();
                paths.dedup();
                GroupValue::Paths(paths)
            }
            GroupBy::Tags => GroupValue::Tags(entry.snapshot.tags.clone()),
        })
        .collect()
}

fn format_group_key(key: &[GroupValue]) -> String {
    key.iter()
        .map(|value| match value {
            GroupValue::Host(Some(host)) => format!("host={host}"),
            GroupValue::Host(None) => "host=<none>".to_string(),
            GroupValue::Paths(paths) => {
                let joined = paths
                    .iter()
                    .map(|path| path.display().to_string())
                    .collect::<Vec<_>>()
                    .join(",");
                format!(
                    "paths={}",
                    if joined.is_empty() {
                        "<none>"
                    } else {
                        joined.as_str()
                    }
                )
            }
            GroupValue::Tags(tags) => {
                let joined = tags.iter().cloned().collect::<Vec<_>>().join(",");
                format!(
                    "tags={}",
                    if joined.is_empty() {
                        "<none>"
                    } else {
                        joined.as_str()
                    }
                )
            }
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Host and tag pre-filters applied before retention rules.
///
/// These are *not* retention rules: they remove snapshots from consideration
/// entirely. Snapshots excluded by a filter are neither kept nor removed.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ForgetFilter {
    /// Only consider snapshots from these hosts. Empty means "all hosts".
    pub hosts: Vec<String>,
    /// Only consider snapshots carrying all of these tags. Empty means "all".
    pub tags: BTreeSet<String>,
}

impl ForgetFilter {
    /// Whether this filter excludes nothing.
    pub fn is_empty(&self) -> bool {
        self.hosts.is_empty() && self.tags.is_empty()
    }
}

/// The outcome of applying a [`ForgetFilter`] and a set of retention rules.
///
/// Produced by [`build_forget_plan`], the single decision function shared by the
/// CLI (`mapache forget`) and the TUI retention form.
#[derive(Debug, Default)]
pub struct ForgetPlan {
    /// Snapshots that passed the pre-filters and are therefore governed by the
    /// retention rules.
    pub in_scope: IdSet<ID>,
    /// IDs of the snapshots kept by the retention rules, with the reason each
    /// one survived. Empty when no rules are given.
    pub keep: IdMap<ID, Vec<KeepReason>>,
    /// In-scope snapshots that no rule kept and that must therefore be removed.
    /// Empty when no rules are given.
    pub remove: IdSet<ID>,
    /// Per-group summary, in deterministic key order. Empty when no grouping is
    /// requested.
    pub groups: Vec<ForgetGroup>,
}

/// Counts for one retention group, used by front ends to explain the plan.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetGroup {
    /// Human-readable group key, e.g. `host=laptop, paths=/home`.
    pub label: String,
    /// Number of snapshots in this group that passed the pre-filters.
    pub in_scope: usize,
    /// Number of snapshots kept by the retention rules.
    pub kept: usize,
    /// Number of snapshots that no rule kept.
    pub removed: usize,
}

/// Applies host/tag pre-filters and retention rules to `snapshots`.
///
/// This is the single source of truth for the keep/remove decision shared by the
/// CLI `forget` command and the TUI retention form: given the same snapshots,
/// [`ForgetFilter`], `group_by`, rules, `keep_min` and `now`, both compute
/// exactly the same result.
///
/// When `group_by` is non-empty, in-scope snapshots are partitioned by the
/// requested dimensions and the rules (including `keep_min`) are applied to each
/// group independently. With an empty `group_by`, the rules apply to the whole
/// in-scope set, which preserves the historical behavior.
///
/// Snapshots excluded by the filters are left untouched: they appear in none of
/// [`ForgetPlan::in_scope`], [`ForgetPlan::keep`] or [`ForgetPlan::remove`].
/// When `rules` is empty nothing is removed by policy, so both `keep` and
/// `remove` are empty and every in-scope snapshot is implicitly kept.
pub fn build_forget_plan(
    snapshots: &[&SnapshotEntry],
    filter: &ForgetFilter,
    group_by: &[GroupBy],
    rules: &[RetentionRule],
    keep_min: Option<RetentionCount>,
    now: DateTime,
) -> ForgetPlan {
    let mut in_scope = filter_snapshots_by_hosts(snapshots.iter().copied(), &filter.hosts);
    if !filter.tags.is_empty() {
        in_scope.retain(|e| e.snapshot.has_tags(&filter.tags));
    }

    let in_scope_ids: IdSet<ID> = in_scope.iter().map(|e| e.id).collect();

    if rules.is_empty() {
        return ForgetPlan {
            in_scope: in_scope_ids,
            keep: IdMap::default(),
            remove: IdSet::default(),
            groups: Vec::new(),
        };
    }

    in_scope.sort_unstable_by(|a, b| a.snapshot.timestamp.cmp(&b.snapshot.timestamp));

    let mut groups = Vec::new();
    let keep = if group_by.is_empty() {
        apply_retention_rules_with_reasons(&in_scope, rules, keep_min, now)
    } else {
        let mut grouped: BTreeMap<Vec<GroupValue>, Vec<&SnapshotEntry>> = BTreeMap::new();
        for entry in &in_scope {
            grouped
                .entry(group_key(entry, group_by))
                .or_default()
                .push(entry);
        }

        let mut keep = IdMap::default();
        for (key, entries) in grouped {
            let group_keep =
                apply_retention_rules_with_reasons(&entries, rules, keep_min, now.clone());
            let group_ids: IdSet<ID> = entries.iter().map(|entry| entry.id).collect();
            let removed = group_ids
                .iter()
                .filter(|id| !group_keep.contains_key(id))
                .count();

            groups.push(ForgetGroup {
                label: format_group_key(&key),
                in_scope: entries.len(),
                kept: group_keep.len(),
                removed,
            });
            keep.extend(group_keep);
        }
        keep
    };

    let remove: IdSet<ID> = in_scope_ids
        .iter()
        .copied()
        .filter(|id| !keep.contains_key(id))
        .collect();

    ForgetPlan {
        in_scope: in_scope_ids,
        keep,
        remove,
        groups,
    }
}

/// Generic helper function to abstract the common logic for period-based retention.
///
/// It finds the latest snapshot for each unique period (defined by `key_extractor`)
/// and then keeps snapshots that are within the cutoff.
fn keep_latest_per_period<K, F>(
    snapshots_sorted: &[&SnapshotEntry],
    key_extractor: F,
    cut_off: DateTime,
) -> IdSet<ID>
where
    K: Eq + Hash,
    F: Fn(&Snapshot) -> K,
{
    let mut kept_periods: HashMap<K, ID> = HashMap::new();

    for entry in snapshots_sorted.iter().rev() {
        let key = key_extractor(&entry.snapshot);

        if entry.snapshot.timestamp >= cut_off {
            kept_periods.entry(key).or_insert(entry.id);
        }
    }

    kept_periods.values().copied().collect::<IdSet<ID>>()
}

#[cfg(test)]
mod tests {
    use std::{collections::HashSet, path::PathBuf};

    use super::*;
    use crate::{common::time, repository::snapshot::SnapshotEntryList};

    /// Test-only shorthand for a positive count.
    fn n(count: usize) -> RetentionCount {
        RetentionCount::new(count).unwrap()
    }

    /// Creates a mock snapshot ID from a u32 value in the hex string.
    fn create_id(val: u32) -> ID {
        // With this, we can create enumerated snapshot IDs without specifying all the ID bits.
        // Creates IDs like "0...00", "0...01", "0...0A", "0...0B", etc.
        let hex_str = format!("{:0>64X}", val);
        ID::from_hex(&hex_str).unwrap()
    }

    /// Whole-day duration as an exact 24-hour offset.
    fn days(n: i64) -> Duration {
        Duration::from_secs(n.checked_mul(86_400).unwrap())
    }

    /// Whole-hour duration as an exact 60-minute offset.
    fn hours(n: i64) -> Duration {
        Duration::from_secs(n.checked_mul(3_600).unwrap())
    }

    /// Creates a local zoned datetime from a ymd_hms tuple, adding an optional
    /// number of exact 24-hour days.
    fn create_datetime(ymd: (i32, u32, u32), hms: (u32, u32, u32), days_offset: i64) -> DateTime {
        let civil_dt = CivilDateTime::new(
            i16::try_from(ymd.0).unwrap(),
            i8::try_from(ymd.1).unwrap(),
            i8::try_from(ymd.2).unwrap(),
            i8::try_from(hms.0).unwrap(),
            i8::try_from(hms.1).unwrap(),
            i8::try_from(hms.2).unwrap(),
            0,
        )
        .unwrap();

        civil_dt
            .to_zoned_datetime(time::system_tz())
            .unwrap()
            .checked_add(days(days_offset))
            .unwrap()
    }

    /// Creates a standard mock snapshot (ID and Snapshot struct).
    fn create_snapshot(
        id_val: u32,
        timestamp: DateTime,
        tags: &[&str],
        hostname: Option<&str>,
    ) -> SnapshotEntry {
        let snapshot_id = create_id(id_val);
        SnapshotEntry {
            id: snapshot_id,
            snapshot: Snapshot {
                timestamp,
                parent: None,
                tree: snapshot_id,
                root: PathBuf::from("/"),
                paths: Vec::new(),
                tags: tags.iter().map(|s| s.to_string()).collect(),
                description: None,
                summary: Default::default(),
                hostname: hostname.map(|s| s.to_string()),
                username: None,
                version: None,
            },
            active: true,
        }
    }

    fn test_now() -> DateTime {
        // Base reference time for cutoffs: 2025-05-25 21:58:00 (Sunday)
        create_datetime((2025, 5, 25), (21, 58, 0), 0)
    }

    /// Helper: build a snapshot entry from compact arguments.
    fn snap(
        id: u32,
        ymd: (i32, u32, u32),
        hms: (u32, u32, u32),
        days_offset: i64,
        tags: &[&str],
        host: Option<&str>,
    ) -> SnapshotEntry {
        create_snapshot(id, create_datetime(ymd, hms, days_offset), tags, host)
    }

    /// Expanded mock dataset (~50 snapshots) for comprehensive retention testing.
    ///
    /// Reference time (`test_now()`): 2025-05-25 21:58:00 (Sunday).
    ///
    /// Coverage:
    /// - Years:  2021, 2022, 2023, 2024, 2025
    /// - Months: Jan-Dec 2023, Jan-Dec 2024, Jan-May 2025
    /// - Weeks:  weeks 15-21 of 2025 (multiple snapshots per week)
    /// - Days:   May 12-25 2025 (most days have a snapshot)
    /// - Hours:  last 6 hours of test_now()
    /// - Tags:   "release", "backup", "important", "archive"
    /// - Hosts:  "server", "laptop"
    fn create_mock_snapshots() -> SnapshotEntryList {
        let mut snapshots = vec![
            // ── 2021 ────────────────────────────────────────────
            snap(0, (2021, 12, 31), (23, 59, 59), 0, &["archive"], None),
            // ── 2022 ────────────────────────────────────────────
            snap(1, (2022, 1, 1), (0, 0, 0), 0, &["release"], Some("server")),
            snap(2, (2022, 6, 15), (12, 0, 0), 0, &[], None),
            // ── 2023 ────────────────────────────────────────────
            snap(3, (2023, 1, 1), (0, 0, 0), 0, &["release"], Some("server")),
            snap(4, (2023, 1, 15), (8, 0, 0), 0, &[], None),
            snap(5, (2023, 1, 31), (23, 59, 59), 0, &[], None),
            snap(6, (2023, 2, 15), (12, 0, 0), 0, &[], None),
            snap(7, (2023, 3, 10), (10, 0, 0), 0, &[], None),
            snap(8, (2023, 4, 1), (0, 0, 0), 0, &[], None),
            snap(9, (2023, 5, 20), (18, 0, 0), 0, &["backup"], None),
            snap(10, (2023, 6, 1), (0, 0, 0), 0, &[], None),
            snap(11, (2023, 7, 4), (12, 0, 0), 0, &[], None),
            snap(12, (2023, 8, 15), (6, 0, 0), 0, &[], None),
            snap(13, (2023, 9, 30), (23, 59, 59), 0, &[], None),
            snap(14, (2023, 10, 1), (0, 0, 0), 0, &[], None),
            snap(15, (2023, 11, 15), (12, 0, 0), 0, &[], None),
            snap(16, (2023, 12, 25), (0, 0, 0), 0, &[], None),
            snap(17, (2023, 12, 31), (23, 59, 59), 0, &[], None),
            // ── 2024 ────────────────────────────────────────────
            snap(18, (2024, 1, 1), (0, 0, 0), 0, &["release"], None),
            snap(19, (2024, 3, 15), (12, 0, 0), 0, &[], None),
            snap(20, (2024, 6, 1), (0, 0, 0), 0, &["backup"], None),
            snap(21, (2024, 9, 1), (0, 0, 0), 0, &[], None),
            snap(22, (2024, 12, 31), (23, 59, 59), 0, &[], None),
            // ── 2025 ────────────────────────────────────────────
            snap(23, (2025, 1, 1), (0, 0, 1), 0, &["release"], Some("laptop")),
            snap(24, (2025, 2, 1), (0, 0, 0), 0, &["backup"], None),
            snap(25, (2025, 3, 15), (12, 0, 0), 0, &[], None),
            snap(26, (2025, 4, 13), (23, 59, 59), 0, &[], None),
            snap(27, (2025, 4, 14), (0, 0, 1), 0, &[], None),
            snap(28, (2025, 4, 28), (10, 0, 0), 0, &[], None),
            snap(29, (2025, 5, 1), (12, 0, 0), 0, &["backup"], None),
            snap(30, (2025, 5, 5), (8, 0, 0), 0, &[], None),
            snap(31, (2025, 5, 7), (8, 0, 0), 0, &[], None),
            snap(32, (2025, 5, 8), (8, 0, 0), 0, &[], None),
            snap(33, (2025, 5, 12), (8, 0, 0), 0, &[], Some("server")),
            snap(34, (2025, 5, 13), (8, 0, 0), 0, &[], None),
            snap(35, (2025, 5, 14), (12, 0, 0), 0, &[], None),
            snap(
                36,
                (2025, 5, 15),
                (18, 0, 0),
                0,
                &["backup"],
                Some("laptop"),
            ),
            snap(37, (2025, 5, 18), (10, 0, 0), 0, &[], None),
            snap(38, (2025, 5, 19), (10, 0, 0), 0, &[], None),
            snap(39, (2025, 5, 20), (10, 0, 0), 0, &["important"], None),
            snap(40, (2025, 5, 21), (10, 0, 0), 0, &[], None),
            snap(41, (2025, 5, 22), (10, 0, 0), 0, &[], None),
            snap(42, (2025, 5, 23), (10, 0, 0), 0, &["important"], None),
            snap(43, (2025, 5, 24), (10, 0, 0), 0, &[], None),
            // Hourly: last 6 hours
            snap(44, (2025, 5, 25), (16, 0, 0), 0, &[], None),
            snap(45, (2025, 5, 25), (17, 0, 0), 0, &[], None),
            snap(46, (2025, 5, 25), (18, 0, 0), 0, &[], None),
            snap(47, (2025, 5, 25), (19, 0, 0), 0, &[], None),
            snap(48, (2025, 5, 25), (20, 0, 0), 0, &[], None),
            snap(49, (2025, 5, 25), (21, 0, 0), 0, &[], None),
        ];

        assert_no_duplicate_ids(&snapshots);

        snapshots.sort_by(|a, b| a.snapshot.timestamp.cmp(&b.snapshot.timestamp));

        snapshots
    }

    /// Assert that the snapshots don't have duplicate IDs
    fn assert_no_duplicate_ids(snapshots: &[SnapshotEntry]) {
        let count = snapshots.len();
        let unique_ids: HashSet<&ID> = snapshots.iter().map(|s| &s.id).collect();

        assert_eq!(
            unique_ids.len(),
            count,
            "Duplicate ID found in mock snapshots. Total snapshots: {}, unique IDs: {}",
            count,
            unique_ids.len()
        );
    }

    // Helper function to create the expected ID HashSet
    fn create_expected_ids(id_vals: &[u32]) -> IdSet<ID> {
        id_vals.iter().map(|&v| create_id(v)).collect()
    }

    #[test]
    fn test_retention_options_build_rules_in_stable_order() {
        let options = RetentionOptions {
            keep_last: Some(n(2)),
            keep_within: Some(days(7)),
            keep_yearly: Some(n(1)),
            keep_monthly: Some(n(2)),
            keep_weekly: Some(n(3)),
            keep_daily: Some(n(4)),
            keep_hourly: Some(n(5)),
            keep_tags: Some(["important".to_string()].into_iter().collect()),
        };
        assert_eq!(
            options.to_rules(),
            vec![
                RetentionRule::KeepLast(n(2)),
                RetentionRule::KeepWithin(days(7)),
                RetentionRule::KeepYearly(n(1)),
                RetentionRule::KeepMonthly(n(2)),
                RetentionRule::KeepWeekly(n(3)),
                RetentionRule::KeepDaily(n(4)),
                RetentionRule::KeepHourly(n(5)),
                RetentionRule::KeepTags(["important".to_string()].into_iter().collect()),
            ]
        );
    }

    #[test]
    fn test_keep_last() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepLast(n(4))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // Keeps the 4 most recent snapshots
        let expected_keep_ids = create_expected_ids(&[46, 47, 48, 49]);

        assert_eq!(kept_ids, expected_keep_ids);
    }

    #[test]
    fn test_reasons_report_every_matching_rule() {
        let snapshots = create_mock_snapshots();
        // Snapshot 0 is only reachable through its "archive" tag, snapshot 49 is
        // the most recent one and is therefore kept by KeepLast as well.
        let rules = vec![
            RetentionRule::KeepLast(n(1)),
            RetentionRule::KeepTags(BTreeSet::from(["archive".to_string()])),
        ];
        let reasons = apply_retention_rules_with_reasons(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        assert_eq!(reasons[&create_id(0)], vec![KeepReason::Rule(1)]);
        assert_eq!(reasons[&create_id(49)], vec![KeepReason::Rule(0)]);
        assert!(!reasons.contains_key(&create_id(20)));
    }

    #[test]
    fn test_reasons_report_keep_min() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepLast(n(1))];
        let reasons = apply_retention_rules_with_reasons(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(3)),
            test_now(),
        );

        assert_eq!(reasons.len(), 3);
        assert_eq!(reasons[&create_id(49)], vec![KeepReason::Rule(0)]);
        assert_eq!(reasons[&create_id(48)], vec![KeepReason::KeepMin]);
        assert_eq!(reasons[&create_id(47)], vec![KeepReason::KeepMin]);
    }

    #[test]
    fn test_rule_labels() {
        assert_eq!(RetentionRule::KeepLast(n(10)).label(), "last(10)");
        assert_eq!(RetentionRule::KeepLast(n(10)).name(), "last");
        assert_eq!(
            RetentionRule::KeepDaily(RetentionCount::All).label(),
            "daily(all)"
        );
        assert_eq!(
            RetentionRule::KeepTags(BTreeSet::from(["a".to_string(), "b".to_string()])).label(),
            "tags(a,b)"
        );
    }

    #[test]
    fn test_keep_yearly() {
        let snapshots = create_mock_snapshots();

        let rules = vec![RetentionRule::KeepYearly(n(5))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        let expected_ids = create_expected_ids(&[
            0,  // Latest in 2021
            2,  // Latest in 2022
            17, // Latest in 2023
            22, // Latest in 2024
            49, // Latest in 2025
        ]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_monthly() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepMonthly(n(5))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // Cutoff: 2025-01-01 00:00:00. Latest snapshot per month since then.
        let expected_ids = create_expected_ids(&[
            23, // Latest in Jan 2025
            24, // Latest in Feb 2025
            25, // Latest in Mar 2025
            28, // Latest in Apr 2025
            49, // Latest in May 2025
        ]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_weekly() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepWeekly(n(8))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // Cutoff: Monday of week 8 weeks before week 21 (2025-03-31).
        // Latest snapshot per ISO week within the window.
        let expected_ids = create_expected_ids(&[
            26, // Latest in Week 15 (Apr 7-13)
            27, // Latest in Week 16 (Apr 14-20)
            29, // Latest in Week 18 (Apr 28 - May 4)
            32, // Latest in Week 19 (May 5-11)
            37, // Latest in Week 20 (May 12-18)
            49, // Latest in Week 21 (May 19-25)
        ]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_daily() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepDaily(n(10))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // Cutoff: midnight of 10 days before test_now() = 2025-05-16 00:00:00.
        // Latest snapshot per calendar day since then.
        // Note: May 16 and May 17 have no snapshots, so only 8 days are represented.
        let expected_ids = create_expected_ids(&[
            37, // Latest on May 18
            38, // Latest on May 19
            39, // Latest on May 20
            40, // Latest on May 21
            41, // Latest on May 22
            42, // Latest on May 23
            43, // Latest on May 24
            49, // Latest on May 25 (21:00 — only the latest hour kept)
        ]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_within() {
        let snapshots = create_mock_snapshots();

        // Keep within 1 day: cutoff = test_now() - 1 day = 2025-05-24 21:58:00
        let rules = vec![RetentionRule::KeepWithin(days(1))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        let expected_ids = create_expected_ids(&[44, 45, 46, 47, 48, 49]);
        assert_eq!(kept_ids, expected_ids);

        // Keep within 30 days: cutoff = test_now() - 30 days = 2025-04-25 21:58:00
        let rules = vec![RetentionRule::KeepWithin(days(30))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        // All snapshots from Apr 28 onward
        let expected_ids = create_expected_ids(&[
            28, 29, 30, 31, 32, 33, 34, 35, 36, 37, 38, 39, 40, 41, 42, 43, 44, 45, 46, 47, 48, 49,
        ]);
        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_tags() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepTags(
            ["release"].into_iter().map(|s| s.to_string()).collect(),
        )];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        let expected_ids = create_expected_ids(&[1, 3, 18, 23]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_multiple_rules() {
        let snapshots = create_mock_snapshots();
        let rules = vec![
            RetentionRule::KeepLast(n(3)),    // Keeps {47, 48, 49}
            RetentionRule::KeepMonthly(n(5)), // Keeps {23, 24, 25, 28, 49}
            RetentionRule::KeepTags(["important"].into_iter().map(|s| s.to_string()).collect()), // Keeps {39, 42}
        ];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // Union: {23, 24, 25, 28, 39, 42, 47, 48, 49}
        let expected_ids = create_expected_ids(&[
            23, // KeepMonthly
            24, // KeepMonthly
            25, // KeepMonthly
            28, // KeepMonthly
            39, // KeepTags("important")
            42, // KeepTags("important")
            47, // KeepLast(3)
            48, // KeepLast(3)
            49, // KeepLast(3) + KeepMonthly
        ]);

        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_hourly() {
        let now = test_now();
        let snapshots = [
            create_snapshot(0, now.clone() - hours(5), &[], None),
            create_snapshot(1, now.clone() - hours(4), &[], None),
            create_snapshot(2, now.clone() - hours(3), &[], None),
            create_snapshot(3, now.clone() - hours(2), &[], None),
            create_snapshot(4, now.clone() - hours(1), &[], None),
            create_snapshot(5, now.clone(), &[], None),
        ];

        let rules = vec![RetentionRule::KeepHourly(n(3))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            now.clone(),
        );

        // Keeps the latest snapshot per hour for the last 3 hours
        let expected_ids = create_expected_ids(&[3, 4, 5]);
        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_filter_by_hosts() {
        let snapshots = [
            create_snapshot(0, test_now() - days(2), &[], Some("server-a")),
            create_snapshot(1, test_now() - days(1), &[], Some("server-b")),
            create_snapshot(2, test_now(), &[], Some("server-a")),
            create_snapshot(3, test_now() - hours(1), &[], None),
        ];

        let filtered = filter_snapshots_by_hosts(snapshots.iter(), &["server-a".to_string()]);
        assert_eq!(filtered.len(), 2);
        assert_eq!(filtered[0].id, create_id(0));
        assert_eq!(filtered[1].id, create_id(2));

        let filtered_multi = filter_snapshots_by_hosts(
            snapshots.iter(),
            &["server-a".to_string(), "server-b".to_string()],
        );
        assert_eq!(filtered_multi.len(), 3);

        let filtered_empty = filter_snapshots_by_hosts(snapshots.iter(), &[]);
        assert_eq!(filtered_empty.len(), 4);
    }

    #[test]
    fn test_build_forget_plan_no_filter_no_rules_keeps_all_in_scope() {
        let snapshots = create_mock_snapshots();
        let refs: Vec<_> = snapshots.iter().collect();
        let plan = build_forget_plan(&refs, &ForgetFilter::default(), &[], &[], None, test_now());

        assert_eq!(plan.in_scope.len(), snapshots.len());
        assert!(plan.keep.is_empty());
        assert!(plan.remove.is_empty());
    }

    #[test]
    fn test_build_forget_plan_applies_host_and_tag_filters() {
        let snapshots = [
            create_snapshot(0, test_now() - days(3), &["backup"], Some("server")),
            create_snapshot(1, test_now() - days(2), &["release"], Some("server")),
            create_snapshot(2, test_now() - days(1), &["backup"], Some("laptop")),
            create_snapshot(3, test_now(), &["backup"], None),
        ];
        let refs: Vec<_> = snapshots.iter().collect();

        let filter = ForgetFilter {
            hosts: vec!["server".to_string()],
            tags: ["backup".to_string()].into_iter().collect(),
        };
        let plan = build_forget_plan(
            &refs,
            &filter,
            &[],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );

        // Only snapshot 0 matches both the host and the tag filter.
        assert_eq!(plan.in_scope.len(), 1);
        assert!(plan.in_scope.contains(&create_id(0)));
        // KeepLast(1) keeps the only in-scope snapshot.
        assert!(plan.keep.contains_key(&create_id(0)));
        assert!(plan.remove.is_empty());
    }

    #[test]
    fn test_build_forget_plan_removes_out_of_scope_from_decision() {
        let snapshots = [
            create_snapshot(0, test_now() - days(2), &[], Some("server")),
            create_snapshot(1, test_now() - days(1), &[], Some("laptop")),
            create_snapshot(2, test_now(), &[], Some("server")),
        ];
        let refs: Vec<_> = snapshots.iter().collect();

        let filter = ForgetFilter {
            hosts: vec!["server".to_string()],
            tags: BTreeSet::new(),
        };
        let plan = build_forget_plan(
            &refs,
            &filter,
            &[],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );

        // Laptop snapshot is out of scope and untouched.
        assert!(!plan.in_scope.contains(&create_id(1)));
        assert!(!plan.keep.contains_key(&create_id(1)));
        assert!(!plan.remove.contains(&create_id(1)));
        // Newest server snapshot is kept, the older server one is removed.
        assert!(plan.keep.contains_key(&create_id(2)));
        assert!(plan.remove.contains(&create_id(0)));
    }

    #[test]
    fn test_group_by_host_applies_rules_per_host() {
        let snapshots = [
            create_snapshot(0, test_now() - days(2), &[], Some("server")),
            create_snapshot(1, test_now() - days(1), &[], Some("server")),
            create_snapshot(2, test_now() - days(2), &[], Some("laptop")),
            create_snapshot(3, test_now() - days(1), &[], Some("laptop")),
        ];
        let refs: Vec<_> = snapshots.iter().collect();

        // Without grouping, KeepLast(1) keeps a single snapshot overall.
        let global = build_forget_plan(
            &refs,
            &ForgetFilter::default(),
            &[],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );
        assert_eq!(global.keep.len(), 1);
        assert_eq!(global.remove.len(), 3);
        assert!(global.groups.is_empty());

        // Grouping by host keeps the newest snapshot of each host.
        let grouped = build_forget_plan(
            &refs,
            &ForgetFilter::default(),
            &[GroupBy::Host],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );
        assert_eq!(grouped.keep.len(), 2);
        assert!(grouped.keep.contains_key(&create_id(1)));
        assert!(grouped.keep.contains_key(&create_id(3)));
        assert_eq!(grouped.remove.len(), 2);
        assert!(grouped.remove.contains(&create_id(0)));
        assert!(grouped.remove.contains(&create_id(2)));
        assert_eq!(grouped.groups.len(), 2);
        assert_eq!(grouped.groups[0].label, "host=laptop");
        assert_eq!(grouped.groups[0].in_scope, 2);
        assert_eq!(grouped.groups[0].kept, 1);
        assert_eq!(grouped.groups[0].removed, 1);
    }

    #[test]
    fn test_group_by_multiple_dimensions() {
        let mut snapshots = [
            create_snapshot(0, test_now() - days(2), &["db"], Some("server")),
            create_snapshot(1, test_now() - days(1), &["db"], Some("server")),
            create_snapshot(2, test_now() - days(2), &["web"], Some("server")),
            create_snapshot(3, test_now() - days(1), &["web"], Some("server")),
            create_snapshot(4, test_now() - days(2), &["db"], Some("laptop")),
            create_snapshot(5, test_now() - days(1), &["db"], Some("laptop")),
        ];
        for entry in &mut snapshots {
            entry.snapshot.paths = vec![match entry.snapshot.hostname.as_deref() {
                Some("laptop") => PathBuf::from("/home"),
                _ => PathBuf::from("/srv"),
            }];
        }
        let refs: Vec<_> = snapshots.iter().collect();
        let plan = build_forget_plan(
            &refs,
            &ForgetFilter::default(),
            &[GroupBy::Host, GroupBy::Paths, GroupBy::Tags],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );

        assert_eq!(plan.keep.len(), 3);
        assert_eq!(plan.groups.len(), 3);
        assert!(
            plan.groups
                .iter()
                .any(|group| group.label == "host=laptop, paths=/home, tags=db")
        );
        assert!(
            plan.groups
                .iter()
                .any(|group| group.label == "host=server, paths=/srv, tags=db")
        );
        assert!(
            plan.groups
                .iter()
                .any(|group| group.label == "host=server, paths=/srv, tags=web")
        );
    }

    #[test]
    fn test_group_by_paths_ignores_order_and_duplicates() {
        let mut snapshots = [
            create_snapshot(0, test_now() - days(1), &[], Some("server")),
            create_snapshot(1, test_now(), &[], Some("server")),
        ];
        snapshots[0].snapshot.paths = vec![PathBuf::from("/home"), PathBuf::from("/etc")];
        snapshots[1].snapshot.paths = vec![
            PathBuf::from("/etc"),
            PathBuf::from("/home"),
            PathBuf::from("/home"),
        ];
        let refs: Vec<_> = snapshots.iter().collect();

        let plan = build_forget_plan(
            &refs,
            &ForgetFilter::default(),
            &[GroupBy::Paths],
            &[RetentionRule::KeepLast(n(1))],
            None,
            test_now(),
        );

        assert_eq!(plan.groups.len(), 1);
        assert_eq!(plan.groups[0].in_scope, 2);
        assert_eq!(plan.groups[0].kept, 1);
        assert_eq!(plan.groups[0].removed, 1);
        assert!(plan.keep.contains_key(&create_id(1)));
        assert!(plan.remove.contains(&create_id(0)));
    }

    #[test]
    fn test_group_by_keep_min_is_per_group() {
        let snapshots = [
            create_snapshot(0, test_now() - days(3), &[], Some("server")),
            create_snapshot(1, test_now() - days(2), &[], Some("server")),
            create_snapshot(2, test_now() - days(1), &[], Some("laptop")),
            create_snapshot(3, test_now(), &[], Some("laptop")),
        ];
        let refs: Vec<_> = snapshots.iter().collect();
        let plan = build_forget_plan(
            &refs,
            &ForgetFilter::default(),
            &[GroupBy::Host],
            &[RetentionRule::KeepLast(n(1))],
            Some(n(2)),
            test_now(),
        );

        // keep_min is applied to each group, so each host keeps both snapshots.
        assert_eq!(plan.keep.len(), 4);
        assert!(plan.remove.is_empty());
        assert_eq!(plan.groups.len(), 2);
        assert!(
            plan.groups
                .iter()
                .all(|group| group.kept == 2 && group.removed == 0)
        );
    }

    #[test]
    fn test_keep_min_override() {
        let snapshots = create_mock_snapshots();

        // KeepLast(2) would keep only {48, 49}
        let rules = vec![RetentionRule::KeepLast(n(2))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(5)),
            test_now(),
        );

        // With keep_min=5, should have 5 snapshots: {48, 49} + {47, 46, 45}
        assert_eq!(kept_ids.len(), 5);
        assert!(kept_ids.contains(&create_id(49)));
        assert!(kept_ids.contains(&create_id(48)));
        assert!(kept_ids.contains(&create_id(47)));
        assert!(kept_ids.contains(&create_id(46)));
        assert!(kept_ids.contains(&create_id(45)));
    }

    #[test]
    fn test_keep_min_no_override_when_enough() {
        let snapshots = create_mock_snapshots();

        // KeepLast(10) already keeps more than 5
        let rules = vec![RetentionRule::KeepLast(n(10))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(5)),
            test_now(),
        );

        // Should keep 10, not reduced to 5
        assert_eq!(kept_ids.len(), 10);
    }

    #[test]
    fn test_keep_yearly_all_keeps_latest_per_year() {
        // "all" must keep the latest snapshot of EVERY year present (deduping
        // within a year), not keep zero and not keep every snapshot.
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepYearly(RetentionCount::All)];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        let expected_ids = create_expected_ids(&[
            0,  // Latest in 2021
            2,  // Latest in 2022
            17, // Latest in 2023
            22, // Latest in 2024
            49, // Latest in 2025
        ]);
        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_period_rules_all_keep_every_isolated_period() {
        // Each snapshot is one year apart, so every one is alone in its own
        // year / month / week / day / hour bucket. With "all" every period rule
        // must therefore keep all of them.
        let now = test_now();
        let snapshots = [
            create_snapshot(0, now.clone() - days(365 * 4), &[], None),
            create_snapshot(1, now.clone() - days(365 * 3), &[], None),
            create_snapshot(2, now.clone() - days(365 * 2), &[], None),
            create_snapshot(3, now.clone() - days(365), &[], None),
            create_snapshot(4, now.clone(), &[], None),
        ];
        let all_ids = create_expected_ids(&[0, 1, 2, 3, 4]);

        for rule in [
            RetentionRule::KeepYearly(RetentionCount::All),
            RetentionRule::KeepMonthly(RetentionCount::All),
            RetentionRule::KeepWeekly(RetentionCount::All),
            RetentionRule::KeepDaily(RetentionCount::All),
            RetentionRule::KeepHourly(RetentionCount::All),
        ] {
            let kept_ids = apply_retention_rules(
                &snapshots.iter().collect::<Vec<_>>(),
                std::slice::from_ref(&rule),
                None,
                now.clone(),
            );
            assert_eq!(
                kept_ids, all_ids,
                "rule {rule:?} with \"all\" must keep every period"
            );
        }
    }

    #[test]
    fn test_keep_min_none() {
        let snapshots = create_mock_snapshots();

        let rules = vec![RetentionRule::KeepLast(n(2))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );

        // No minimum, so just KeepLast(2)
        assert_eq!(kept_ids.len(), 2);
    }

    #[test]
    fn test_keep_min_no_rules_match() {
        let snapshots = create_mock_snapshots();

        // No rules match any snapshot, keep_min=1
        let rules = vec![];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(1)),
            test_now(),
        );

        assert_eq!(
            kept_ids.len(),
            1,
            "keep_min=1 with no matching rules should keep 1 snapshot"
        );
        assert!(
            kept_ids.contains(&create_id(49)),
            "Should keep the newest snapshot"
        );
    }

    // ── Edge-case tests ─────────────────────────────────────────────

    #[test]
    fn test_empty_snapshot_list_with_keep_min() {
        let empty: Vec<&SnapshotEntry> = vec![];
        let rules = vec![RetentionRule::KeepLast(n(10))];
        let kept_ids = apply_retention_rules(&empty, &rules, Some(n(5)), test_now());
        // keep_min is capped to total count (0), so nothing is kept.
        assert!(kept_ids.is_empty());
    }

    #[test]
    fn test_keep_last_exceeds_count() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepLast(n(100))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        // KeepLast(100) with 50 snapshots keeps all 50.
        assert_eq!(kept_ids.len(), 50);
    }

    #[test]
    fn test_keep_min_exceeds_total() {
        let snapshots = create_mock_snapshots();
        // KeepLast(2) keeps 2, but keep_min=200 asks for more than total.
        let rules = vec![RetentionRule::KeepLast(n(2))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(200)),
            test_now(),
        );
        // keep_min is capped at total count (50).
        assert_eq!(kept_ids.len(), 50);
    }

    #[test]
    fn test_keep_min_with_period_rule() {
        let snapshots = create_mock_snapshots();
        // KeepMonthly(2) keeps {28, 49} (latest in Apr and May 2025).
        // keep_min=10 forces 10 total: the 2 from the rule + 8 more from the end.
        let rules = vec![RetentionRule::KeepMonthly(n(2))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            Some(n(10)),
            test_now(),
        );
        assert_eq!(kept_ids.len(), 10);
        // The 2 from KeepMonthly must be included.
        assert!(kept_ids.contains(&create_id(28)));
        assert!(kept_ids.contains(&create_id(49)));
    }

    #[test]
    fn test_keep_tags_multiple_tags() {
        let snapshots = create_mock_snapshots();
        // "release" tags: 1, 3, 18, 23
        // "important" tags: 39, 42
        // Union should keep all 6.
        let rules = vec![RetentionRule::KeepTags(
            ["release", "important"]
                .into_iter()
                .map(|s| s.to_string())
                .collect(),
        )];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        let expected_ids = create_expected_ids(&[1, 3, 18, 23, 39, 42]);
        assert_eq!(kept_ids, expected_ids);
    }

    #[test]
    fn test_keep_within_zero() {
        let snapshots = create_mock_snapshots();
        // KeepWithin(Duration::ZERO) keeps only snapshots >= now.
        // test_now() = 2025-05-25 21:58:00, and the latest snapshot is at 21:00.
        // No snapshot is >= now, so nothing is kept.
        let rules = vec![RetentionRule::KeepWithin(Duration::ZERO)];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        assert!(kept_ids.is_empty());
    }

    #[test]
    fn test_keep_within_all() {
        let snapshots = create_mock_snapshots();
        // KeepWithin(very large) keeps all snapshots.
        let rules = vec![RetentionRule::KeepWithin(days(99999))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        assert_eq!(kept_ids.len(), 50);
    }

    #[test]
    fn test_keep_within_overflow_keeps_all() {
        let snapshots = create_mock_snapshots();
        // `now - Duration::MAX` overflows the datetime range. The rule must
        // treat that as "keep everything" instead of panicking.
        let rules = vec![RetentionRule::KeepWithin(Duration::MAX)];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        assert_eq!(kept_ids.len(), 50);
    }

    #[test]
    fn test_year_boundary() {
        let now = test_now();
        // Two snapshots: one just before midnight Dec 31, one just after midnight Jan 1.
        let snapshots = [
            create_snapshot(
                0,
                create_datetime((2024, 12, 31), (23, 59, 59), 0),
                &[],
                None,
            ),
            create_snapshot(1, create_datetime((2025, 1, 1), (0, 0, 1), 0), &[], None),
        ];
        // KeepYearly(2) keeps the latest per year: both are in different years.
        let rules = vec![RetentionRule::KeepYearly(n(2))];
        let kept_ids =
            apply_retention_rules(&snapshots.iter().collect::<Vec<_>>(), &rules, None, now);
        assert_eq!(kept_ids, create_expected_ids(&[0, 1]));
    }

    #[test]
    fn test_month_boundary() {
        let now = test_now();
        // Two snapshots at the April/May boundary: just before and just after midnight.
        let snapshots = [
            create_snapshot(
                0,
                create_datetime((2025, 4, 30), (23, 59, 59), 0),
                &[],
                None,
            ),
            create_snapshot(1, create_datetime((2025, 5, 1), (0, 0, 1), 0), &[], None),
        ];
        // KeepMonthly(2) keeps the latest per month: both are in different months.
        let rules = vec![RetentionRule::KeepMonthly(n(2))];
        let kept_ids =
            apply_retention_rules(&snapshots.iter().collect::<Vec<_>>(), &rules, None, now);
        assert_eq!(kept_ids, create_expected_ids(&[0, 1]));
    }

    #[test]
    fn test_keep_last_one() {
        let snapshots = create_mock_snapshots();
        let rules = vec![RetentionRule::KeepLast(n(1))];
        let kept_ids = apply_retention_rules(
            &snapshots.iter().collect::<Vec<_>>(),
            &rules,
            None,
            test_now(),
        );
        // Exactly the newest snapshot.
        assert_eq!(kept_ids.len(), 1);
        assert!(kept_ids.contains(&create_id(49)));
    }
}
