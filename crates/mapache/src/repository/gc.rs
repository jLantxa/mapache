use std::{
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use futures::{StreamExt, TryStreamExt, stream};

use crate::{
    backend::WriteContents,
    common::{
        self, BlobType, ContentIdType, ID, SaveID,
        compression_policy::CompressionHint,
        defaults,
        error::{MapacheError, Result},
        parallelism,
    },
    fs::tree::Tree,
    repository::{
        loader,
        packer::Packer,
        repo::{REPO_DROPPED_EXTENSION, REPO_ECC_EXTENSION, REPO_TMP_EXTENSION, Repository},
        snapshot::SnapshotStream,
    },
    ui::events::{BackupEvent, Event, EventSender, GcEvent, GcTaskKind, emit_event},
    utils::{
        self,
        collections::{IdMap, IdSet},
        size,
    },
};

#[derive(Clone)]
struct GcReporter(EventSender);

impl GcReporter {
    fn start_task(&self, kind: GcTaskKind, total: Option<u64>) {
        (self.0)(Event::Gc(GcEvent::TaskProgress {
            kind,
            pos: 0,
            total,
        }));
    }

    fn update_task(&self, kind: GcTaskKind, pos: u64) {
        (self.0)(Event::Gc(GcEvent::TaskProgress {
            kind,
            pos,
            total: None,
        }));
    }

    fn finish_task(&self, kind: GcTaskKind) {
        (self.0)(Event::Gc(GcEvent::TaskFinished { kind }));
    }

    fn log(&self, msg: String) {
        (self.0)(Event::Gc(GcEvent::Log(msg)));
    }

    fn warning(&self, msg: String) {
        (self.0)(Event::Gc(GcEvent::Warning(msg)));
    }
}

/// The cleanup plan. This struct contains lists of items that are valid, unused or need some work.
/// A plan can be executed to complete the garbage collection process. Once executed, the plan
/// object is consumed and cannot be used again. This is an intended safety measure.
pub struct Plan {
    pub repo: Arc<Repository>,
    pub total_packs: usize,          // Total number of packs in the repository
    pub referenced_blobs: IdSet<ID>, // Blobs referenced by existing snapshots
    pub referenced_packs: IdSet<ID>, // Packs referenced by the referenced blobs
    pub unresolved_references: IdSet<ID>, // Referenced blobs missing from the index
    pub stale_index_packs: IdSet<ID>, // Index entries for missing, unreferenced packs
    pub obsolete_packs: IdSet<ID>, // Packs containing non-referenced blobs or are small/duplicate sources
    pub small_data_packs: IdSet<ID>, // Small data packs marked to be repacked (to merge)
    pub small_tree_packs: IdSet<ID>, // Small tree packs marked to be repacked (to merge)
    pub tolerated_packs: usize,    // Packs containing garbage, but keep due to tolerance
    pub unused_packs: IdSet<ID>,   // Packs not referenced by any snapshot or index
    pub index_ids: IdSet<ID>,      // Current index IDs
    pub object_dropped: Vec<PathBuf>, // Pre-collected .tmp/.dropped files in objects directory
    /// Referenced zero blobs: ID -> (raw length, packs holding a footer entry).
    pub zero_blobs: IdMap<ID, (u32, Vec<ID>)>,
    /// `true` for `repack`, whose contract is to re-encode with the current
    /// settings. `false` for `clean`, which reuses the already-verified encoded
    /// payload from the old pack to avoid recompression and re-encryption.
    pub reencode: bool,
    /// Flag that signals GC to abort at the next safe checkpoint. Checked
    /// between phases only, so an interrupted GC leaves on-disk state intact.
    pub shutdown_signal: Arc<AtomicBool>,
}

impl Plan {
    /// Number of small packs that will actually be repacked (groups of 2+ of the same type).
    pub fn actionable_small_packs(&self) -> usize {
        let data = if self.small_data_packs.len() > 1 {
            self.small_data_packs.len()
        } else {
            0
        };
        let tree = if self.small_tree_packs.len() > 1 {
            self.small_tree_packs.len()
        } else {
            0
        };
        data + tree
    }
}

/// Bails out if the shutdown signal has been raised.
fn check_shutdown(signal: &AtomicBool) -> Result<()> {
    if signal.load(Ordering::Relaxed) {
        return Err(MapacheError::Interrupted);
    }
    Ok(())
}

#[derive(Debug, Default)]
pub struct GcSizes {
    pub added_bytes: u64,
    pub deleted_bytes: u64,
    /// Number of referenced blobs re-encoded into new packs by the repack phase.
    pub repacked_blobs: usize,
}

/// Per-pack byte accounting gathered while scanning the index. `blob_type` is
/// the type of the first blob seen in the pack, which is enough to decide
/// whether a small pack should be merged into a data or tree pack.
#[derive(Debug, Default)]
struct PackStats {
    kept_bytes: u64,
    garbage_bytes: u64,
    has_garbage: bool,
    blob_type: Option<BlobType>,
}

/// Scan the repository and make a plan of what needs to be cleaned.
///
/// `shutdown_signal` is polled at safe checkpoints; if set, scanning aborts
/// without mutating any repository state. It is stored on the returned `Plan`
/// so subsequent execution can honour the same signal.
pub async fn scan(
    repo: Arc<Repository>,
    tolerance: f32,
    event_sender: EventSender,
    shutdown_signal: Arc<AtomicBool>,
) -> Result<Plan> {
    let reporter = GcReporter(event_sender);
    check_shutdown(&shutdown_signal)?;
    tracing::info!(target: "gc", "Starting garbage collection scan (tolerance={:.1}%)", tolerance * 100.0);
    let (referenced_blobs, referenced_packs, unresolved_references) =
        get_referenced_blobs_and_packs(repo.clone(), reporter.0.clone(), shutdown_signal.clone())
            .await?;

    let (all_packs, object_dropped) = repo.list_packs_and_dropped().await?;
    let num_total_packs = all_packs.len(); // Number of total packs in the repository

    // Partition in a single pass instead of cloning `all_packs` and retaining
    // twice, which would hold three copies of the pack set at once.
    let mut keep_packs = IdSet::default();
    let mut unused_packs = IdSet::default();
    for id in all_packs {
        if referenced_packs.contains(&id) {
            keep_packs.insert(id);
        } else {
            unused_packs.insert(id);
        }
    }
    tracing::debug!(target: "gc", "Found {} referenced packs and {} unused packs", keep_packs.len(), unused_packs.len());

    let mut plan = Plan {
        repo: repo.clone(),
        total_packs: num_total_packs,
        referenced_blobs,
        referenced_packs,
        unresolved_references,
        stale_index_packs: IdSet::default(),
        obsolete_packs: IdSet::default(),
        tolerated_packs: 0,
        unused_packs,
        index_ids: repo.index().ids(),
        small_data_packs: IdSet::default(),
        small_tree_packs: IdSet::default(),
        object_dropped,
        zero_blobs: IdMap::default(),
        reencode: false,
        shutdown_signal: shutdown_signal.clone(),
    };

    // Per-pack accounting for kept bytes, garbage bytes and blob type. A single
    // map serves all three queries, saving two hash tables and two of the three
    // hash lookups per indexed blob in the hot loop below.
    let mut pack_stats: IdMap<ID, PackStats> = IdMap::default();

    // Find obsolete packs and blobs in index
    reporter.start_task(GcTaskKind::FindingObsoleteBlobs, None);
    let mut obsolete_blobs_count = 0;

    let mut zero_blobs: IdMap<ID, (u32, Vec<ID>)> = IdMap::default();

    repo.index()
        .for_each_id(|id, locator| {
            // Zero blobs have no bytes in the pack data section, but their footer
            // entry is what lets `rebuild-index` recover them, so the pack that
            // holds it counts as referenced. The sentinel `ID::default()` (footer
            // pack unknown) is not a real pack and must never be scheduled.
            if locator.blob_type == BlobType::Zero {
                if plan.referenced_blobs.contains(id) {
                    let entry = zero_blobs
                        .entry(*id)
                        .or_insert_with(|| (locator.raw_length, Vec::new()));
                    if locator.pack_id != ID::default() {
                        entry.1.push(locator.pack_id);
                        pack_stats.entry(locator.pack_id).or_default();
                    }
                }
                return;
            }

            let stats = pack_stats.entry(locator.pack_id).or_default();
            stats.kept_bytes += locator.length as u64;
            if stats.blob_type.is_none() {
                stats.blob_type = Some(locator.blob_type);
            }

            if !plan.referenced_blobs.contains(id) {
                stats.garbage_bytes += locator.length as u64;
                stats.has_garbage = true;
                obsolete_blobs_count += 1;
                reporter.update_task(GcTaskKind::FindingObsoleteBlobs, obsolete_blobs_count);
            }
        })
        .await?;

    reporter.finish_task(GcTaskKind::FindingObsoleteBlobs);

    let mut missing_index_packs: Vec<ID> = pack_stats
        .keys()
        .filter(|pack_id| !keep_packs.contains(pack_id) && !plan.unused_packs.contains(pack_id))
        .copied()
        .collect();
    missing_index_packs.sort_unstable();
    let missing_snapshot_pack_count = missing_index_packs
        .iter()
        .filter(|pack_id| plan.referenced_packs.contains(pack_id))
        .count();
    if missing_snapshot_pack_count > 0 {
        let first_missing = missing_index_packs
            .iter()
            .find(|pack_id| plan.referenced_packs.contains(pack_id))
            .map(ID::to_hex)
            .unwrap_or_default();
        return Err(MapacheError::Integrity(format!(
            "{} snapshot-referenced pack files are missing from the repository; first missing pack: {first_missing}",
            missing_snapshot_pack_count
        )));
    }
    plan.stale_index_packs.extend(missing_index_packs);
    if !plan.stale_index_packs.is_empty() {
        let message = format!(
            "Found {} missing pack files referenced only by stale index entries; they will be removed from the index",
            plan.stale_index_packs.len()
        );
        tracing::warn!(target: "gc", "{message}");
        reporter.warning(message);
    }

    for (_, packs) in zero_blobs.values() {
        for pack_id in packs {
            if plan.unused_packs.remove(pack_id) {
                keep_packs.insert(*pack_id);
                plan.referenced_packs.insert(*pack_id);
            }
        }
    }
    plan.zero_blobs = zero_blobs;

    if tolerance == f32::INFINITY {
        reporter.log(format!(
            "Found {} obsolete blobs; repacking is disabled",
            obsolete_blobs_count
        ));
        return Ok(plan);
    }

    // Find small packs to repack
    let current_pack_size = repo.pack_size();
    let min_pack_size_factor = defaults::runtime().min_pack_size_factor;
    for (pack_id, stats) in &pack_stats {
        if plan.stale_index_packs.contains(pack_id) {
            continue;
        }
        if (stats.kept_bytes as f64 / current_pack_size as f64) < min_pack_size_factor as f64 {
            match stats.blob_type {
                Some(common::BlobType::Tree) => {
                    plan.small_tree_packs.insert(*pack_id);
                }
                _ => {
                    plan.small_data_packs.insert(*pack_id);
                }
            };
        }
    }

    let garbage_pack_count = pack_stats
        .iter()
        .filter(|(id, stats)| stats.has_garbage && !plan.stale_index_packs.contains(id))
        .count();
    tracing::debug!(target: "gc", "Found {} obsolete blobs in {} packs", obsolete_blobs_count, garbage_pack_count);
    reporter.log(format!(
        "Found {} obsolete blobs in {} packs",
        obsolete_blobs_count, garbage_pack_count
    ));

    // Check garbage levels
    reporter.start_task(
        GcTaskKind::CheckingGarbageLevels,
        Some(garbage_pack_count as u64),
    );
    let mut checked_packs_count = 0;
    for (pack_id, stats) in pack_stats.into_iter() {
        check_shutdown(&shutdown_signal)?;
        if !stats.has_garbage || plan.stale_index_packs.contains(&pack_id) {
            continue;
        }
        if (stats.garbage_bytes as f64 / current_pack_size as f64) > tolerance as f64 {
            tracing::trace!(target: "gc", "Pack {} is obsolete (garbage bytes: {})", pack_id.to_short_hex(8), stats.garbage_bytes);
            keep_packs.remove(&pack_id);
            plan.obsolete_packs.insert(pack_id);
        } else {
            plan.tolerated_packs += 1;
        }
        checked_packs_count += 1;
        reporter.update_task(GcTaskKind::CheckingGarbageLevels, checked_packs_count);
    }
    reporter.finish_task(GcTaskKind::CheckingGarbageLevels);

    // Detect packs whose footer lists the same blob ID more than once. A legacy
    // TOCTOU race in the blob save path could record one blob twice in a pack's
    // footer while the index kept a single reference, so the phantom entries
    // are invisible to the index-based scan above. Such packs must be repacked
    // to drop the duplicates.
    reporter.start_task(
        GcTaskKind::FindingDuplicateBlobs,
        Some(keep_packs.len() as u64),
    );
    check_shutdown(&shutdown_signal)?;
    let duplicate_packs = find_packs_with_duplicate_footers(
        repo.clone(),
        &keep_packs,
        &reporter,
        shutdown_signal.clone(),
    )
    .await?;
    for pack_id in &duplicate_packs {
        tracing::info!(
            target: "gc",
            "Pack {} has duplicate blob descriptors; scheduling repack",
            pack_id.to_short_hex(8)
        );
        keep_packs.remove(pack_id);
        plan.obsolete_packs.insert(*pack_id);
    }
    reporter.finish_task(GcTaskKind::FindingDuplicateBlobs);
    if !duplicate_packs.is_empty() {
        reporter.log(format!(
            "Found {} packs with duplicate blob descriptors; they will be repacked",
            duplicate_packs.len()
        ));
    }

    tracing::info!(target: "gc", "Scan completed: {} obsolete, {} small ({} data, {} tree), {} tolerated, {} unused packs", plan.obsolete_packs.len(), plan.small_data_packs.len() + plan.small_tree_packs.len(), plan.small_data_packs.len(), plan.small_tree_packs.len(), plan.tolerated_packs, plan.unused_packs.len());

    Ok(plan)
}

/// Re-encode every reachable blob using the repository's current configuration,
/// preserving content IDs and snapshot trees.
pub async fn repack_all(
    repo: Arc<Repository>,
    event_sender: EventSender,
    shutdown_signal: Arc<AtomicBool>,
) -> Result<GcSizes> {
    let reporter = GcReporter(event_sender.clone());
    check_shutdown(&shutdown_signal)?;

    let (referenced_blobs, referenced_packs, unresolved_references) =
        get_referenced_blobs_and_packs(repo.clone(), event_sender, shutdown_signal.clone()).await?;
    if !unresolved_references.is_empty() {
        return Err(MapacheError::Integrity(format!(
            "cannot repack while {} snapshot-referenced blobs are missing from the index",
            unresolved_references.len()
        )));
    }
    let (all_packs, object_dropped) = repo.list_packs_and_dropped().await?;

    let mut zero_blobs: IdMap<ID, (u32, Vec<ID>)> = IdMap::default();
    repo.index()
        .for_each_id(|id, locator| {
            if locator.blob_type == BlobType::Zero && referenced_blobs.contains(id) {
                let entry = zero_blobs
                    .entry(*id)
                    .or_insert_with(|| (locator.raw_length, Vec::new()));
                if locator.pack_id != ID::default() {
                    entry.1.push(locator.pack_id);
                }
            }
        })
        .await?;

    // Every referenced zero blob is re-emitted, so its old footer packs are
    // repacked rather than deleted as unused.
    let mut obsolete_packs = referenced_packs.clone();
    for (_, packs) in zero_blobs.values() {
        obsolete_packs.extend(packs.iter().filter(|p| all_packs.contains(*p)));
    }

    let mut unused_packs = all_packs.clone();
    unused_packs.retain(|id| !obsolete_packs.contains(id));

    reporter.log(format!(
        "Repacking {} referenced blobs from {} packs",
        referenced_blobs.len(),
        referenced_packs.len()
    ));

    Plan {
        repo: repo.clone(),
        total_packs: all_packs.len(),
        referenced_blobs,
        referenced_packs,
        unresolved_references,
        stale_index_packs: IdSet::default(),
        obsolete_packs,
        small_data_packs: IdSet::default(),
        small_tree_packs: IdSet::default(),
        tolerated_packs: 0,
        unused_packs,
        index_ids: repo.index().ids(),
        object_dropped,
        zero_blobs,
        reencode: true,
        shutdown_signal,
    }
    .execute(reporter.0)
    .await
}

/// Parses the footer of every candidate pack and returns the set of packs that
/// contain a descriptor whose selected indexed copy lives elsewhere, or that
/// list the same blob ID more than once in their own footer.
///
/// A legacy TOCTOU race in the blob save path could write the same blob into a
/// pack footer while the index kept a single reference to a copy in another
/// pack (or another offset in the same pack). That phantom descriptor is
/// invisible to the index-based scan, so the pack must be repacked to drop it.
async fn find_packs_with_duplicate_footers(
    repo: Arc<Repository>,
    pack_ids: &IdSet<ID>,
    reporter: &GcReporter,
    shutdown_signal: Arc<AtomicBool>,
) -> Result<IdSet<ID>> {
    let backend = repo.backend();
    let secure_storage = repo.secure_storage();
    let index = repo.index();
    let pos = Arc::new(AtomicU64::new(0));
    type SelectedCopies = IdMap<ID, Option<(ID, u32)>>;
    let selected = Arc::new(parking_lot::Mutex::new(SelectedCopies::default()));

    let duplicates: IdSet<ID> = futures::stream::iter(pack_ids.iter().copied())
        .map(|pack_id| {
            let repo = repo.clone();
            let backend = backend.clone();
            let secure_storage = secure_storage.clone();
            let index = index.clone();
            let selected = selected.clone();
            let reporter = reporter.clone();
            let pos = pos.clone();
            let shutdown_signal = shutdown_signal.clone();
            async move {
                check_shutdown(&shutdown_signal)?;
                let descriptors = Packer::parse_pack_footer(
                    repo.as_ref(),
                    backend.as_ref(),
                    secure_storage.as_ref(),
                    &pack_id,
                )
                .await
                .map_err(|e| {
                    MapacheError::Integrity(format!(
                        "failed to parse footer for pack {}: {}",
                        pack_id.to_hex(),
                        e.inner()
                    ))
                })?;

                let mut seen = IdSet::default();
                let mut has_phantom = false;
                for d in descriptors {
                    // Same ID twice in this pack's footer (identical descriptors,
                    // e.g. zero blobs that all share offset 0).
                    if seen.contains(&d.id) {
                        has_phantom = true;
                        break;
                    }
                    seen.insert(d.id);

                    // Lookups report zero blobs under the sentinel pack, and a
                    // spare zero footer entry costs no data bytes, so only data
                    // and tree descriptors can be cross-pack phantoms.
                    if d.blob_type == BlobType::Zero {
                        continue;
                    }

                    // Resolve the authoritative indexed copy (newest index
                    // entry wins, same as normal lookups). Cache per blob ID to
                    // avoid repeated cold-index loads across packs.
                    let location = {
                        let cached = selected.lock().get(&d.id).copied();
                        match cached {
                            Some(location) => location,
                            None => {
                                let location = index
                                    .get_checked(&d.id)
                                    .await?
                                    .map(|loc| (loc.pack_id, loc.offset));
                                selected.lock().insert(d.id, location);
                                location
                            }
                        }
                    };

                    // The authoritative indexed copy lives in another pack or at
                    // another offset — this descriptor is a phantom.
                    if let Some(location) = location
                        && location != (pack_id, d.offset)
                    {
                        has_phantom = true;
                        break;
                    }
                }
                let processed = pos.fetch_add(1, Ordering::Relaxed) + 1;
                reporter.update_task(GcTaskKind::FindingDuplicateBlobs, processed);
                Ok::<_, MapacheError>((pack_id, has_phantom))
            }
        })
        .buffer_unordered(parallelism::plan().gc_dup_scan_concurrency)
        .try_filter_map(|(pack_id, has_phantom)| async move {
            Ok(if has_phantom { Some(pack_id) } else { None })
        })
        .try_collect()
        .await?;

    Ok(duplicates)
}

/// Delete a set of objects from the repository in parallel, reporting
/// progress through the given reporter. Returns the total bytes freed.
async fn delete_objects(
    repo: &Repository,
    ids: &IdSet<ID>,
    content_type: ContentIdType,
    task_kind: GcTaskKind,
    label: &str,
    reporter: &GcReporter,
    concurrency: usize,
) -> Result<u64> {
    if ids.is_empty() {
        return Ok(0);
    }

    reporter.start_task(task_kind, Some(ids.len() as u64));
    let pos = Arc::new(std::sync::atomic::AtomicU64::new(0));

    let results = stream::iter(ids)
        .map(|id| {
            let r = reporter.clone();
            let pos = pos.clone();
            async move {
                let size = repo.delete_file(content_type, id, None).await;
                let current = pos.fetch_add(1, Ordering::Relaxed) + 1;
                r.update_task(task_kind, current);
                size.map_err(|e| {
                    MapacheError::Backend(format!("failed to delete {label} {id}: {e}"))
                })
            }
        })
        .buffer_unordered(concurrency)
        .fold((0u64, 0u64), |acc, res| async move {
            let (deleted_size, failures) = acc;
            match res {
                Ok(size) => (deleted_size + size, failures),
                Err(e) => {
                    tracing::error!(target: "gc", "{e}");
                    emit_event(
                        &reporter.0,
                        Event::Backup(BackupEvent::Error(format!("{e}"))),
                    );
                    (deleted_size, failures + 1)
                }
            }
        })
        .await;

    let (deleted_size, failures) = results;

    reporter.finish_task(task_kind);
    reporter.log(format!(
        "Deleted {} {label}s ({} failed)",
        pos.load(Ordering::Relaxed),
        failures
    ));

    if failures > 0 {
        return Err(MapacheError::Backend(format!(
            "{failures} of {} {label}s failed to delete",
            ids.len()
        )));
    }

    Ok(deleted_size)
}

impl Plan {
    /// Execute the plan, consuming it. Checks the shutdown signal between
    /// phases only, so on-disk state stays consistent on interruption.
    pub async fn execute(mut self, event_sender: EventSender) -> Result<GcSizes> {
        let reporter = GcReporter(event_sender);
        tracing::info!(target: "gc", "Executing garbage collection plan");
        let mut gc_sizes = GcSizes::default();
        let signal = self.shutdown_signal.clone();

        check_shutdown(&signal)?;
        // Delete all expired locks first. This operation is independent of all others,
        // as the expired locks are not useful anymore.
        gc_sizes.deleted_bytes += remove_expired_locks(&self.repo, reporter.0.clone()).await?;
        delete_dropped_files(
            &self.repo,
            Some(std::mem::take(&mut self.object_dropped)),
            reporter.0.clone(),
        )
        .await?;

        if !self.unresolved_references.is_empty() {
            let message = format!(
                "Skipping pack and index cleanup because {} snapshot-referenced blobs are missing from the index",
                self.unresolved_references.len()
            );
            tracing::warn!(target: "gc", "{message}");
            reporter.warning(message);
            return Ok(gc_sizes);
        }

        if self.small_data_packs.len() > 1 {
            tracing::debug!(target: "gc", "Marking {} small data packs as obsolete for repacking", self.small_data_packs.len());
            self.obsolete_packs.extend(self.small_data_packs.drain());
        }
        if self.small_tree_packs.len() > 1 {
            tracing::debug!(target: "gc", "Marking {} small tree packs as obsolete for repacking", self.small_tree_packs.len());
            self.obsolete_packs.extend(self.small_tree_packs.drain());
        }

        if let Some(pack_id) = self
            .unused_packs
            .iter()
            .find(|pack_id| self.referenced_packs.contains(pack_id))
        {
            return Err(MapacheError::Integrity(format!(
                "cannot delete snapshot-referenced pack {pack_id} as unused"
            )));
        }

        // Unused packs need no repacking, but must stay on disk until the
        // replacement index has been persisted and validated.
        self.obsolete_packs
            .retain(|id| !self.unused_packs.contains(id));

        // Safety checkpoint: no packs or indices have been deleted so far.
        // Below this, `repack`
        // mutates the in-memory index before the new packs are flushed, so
        // we let it run to completion (or abandon wholesale).
        check_shutdown(&signal)?;

        // Remove unused pack entries before deleting their files. When repacking
        // is needed, combine this rewrite with obsolete-pack cleanup.
        if !self.obsolete_packs.is_empty() {
            tracing::info!(target: "gc", "Repacking {} obsolete packs", self.obsolete_packs.len());
            self.repo.init_pack_saver(defaults::gc_repack_packers())?;

            // `repack` already rewrote the in-memory index. If it fails, stop
            // the pack-saver thread before returning: leaving it alive would
            // let it keep writing packs and mutating the index while a later
            // in-process run scans or deletes. Old index files and packs are
            // untouched, so the previous repository state remains authoritative.
            gc_sizes.repacked_blobs = match self.repack(reporter.0.clone()).await {
                Ok(repacked_blobs) => repacked_blobs,
                Err(error) => {
                    if let Err(shutdown_error) = self.repo.shutdown_pack_saver().await {
                        tracing::error!(
                            target: "gc",
                            "Failed to shut down pack saver after repack failure: {shutdown_error}"
                        );
                    }
                    // Drop the partially rewritten in-memory index: the old
                    // index files on disk still describe the complete
                    // repository, so reload them before returning. This keeps a
                    // retried in-process run from starting off a partially
                    // cleaned view.
                    if let Err(reload_error) = self.repo.reload_master_index().await {
                        tracing::error!(
                            target: "gc",
                            "Failed to reload master index after repack failure: {reload_error}"
                        );
                    }
                    return Err(error);
                }
            };

            // New index is now on disk; subsequent deletions are safe to
            // interrupt partway.
            let repo_stats = self.repo.flush_and_finalize_pack_saver().await?;

            gc_sizes.added_bytes += (repo_stats.data + repo_stats.meta + repo_stats.index).encoded;
            self.validate_repacked_index().await?;
            gc_sizes.deleted_bytes += self.delete_old_indices(reporter.0.clone()).await?;
            gc_sizes.deleted_bytes += self.delete_unused_packs(reporter.0.clone()).await?;
            gc_sizes.deleted_bytes += self.delete_obsolete_packs(reporter.0.clone()).await?;
        } else if !self.unused_packs.is_empty() || !self.stale_index_packs.is_empty() {
            let mut packs_to_remove = self.unused_packs.clone();
            packs_to_remove.extend(self.stale_index_packs.iter().copied());
            tracing::info!(target: "gc", "Cleaning index for {} unused or stale packs", packs_to_remove.len());
            self.repo
                .index()
                .cleanup(Some(&packs_to_remove), Some(&self.referenced_blobs))
                .await?;
            self.repo.index().persist(&self.repo).await?;
            self.validate_repacked_index().await?;
            gc_sizes.deleted_bytes += self.delete_old_indices(reporter.0.clone()).await?;
            gc_sizes.deleted_bytes += self.delete_unused_packs(reporter.0.clone()).await?;
        }

        tracing::info!(target: "gc", "Garbage collection execution finished");
        Ok(gc_sizes)
    }

    /// Delete packs that contain no referenced blobs.
    async fn delete_unused_packs(&self, event_sender: EventSender) -> Result<u64> {
        let r = GcReporter(event_sender);
        delete_objects(
            &self.repo,
            &self.unused_packs,
            ContentIdType::Pack,
            GcTaskKind::DeletingUnusedPacks,
            "unused pack",
            &r,
            parallelism::plan().gc_delete_concurrency,
        )
        .await
    }

    /// Repack referenced blobs from obsolete packs to new packs.
    /// This process inherently removes duplicates by using the MasterIndex merge logic.
    /// Returns the number of blobs re-encoded into new packs.
    async fn repack(&mut self, event_sender: EventSender) -> Result<usize> {
        // Select an indexed source in an obsolete pack only when no indexed
        // copy will remain in a retained pack.
        let mut repack_blob_packs: IdMap<ID, ID> = IdMap::default();
        let mut retained_blobs = IdSet::default();
        self.repo
            .index()
            .for_each_id(|id, locator| {
                if self.referenced_blobs.contains(id) && locator.blob_type != BlobType::Zero {
                    if self.obsolete_packs.contains(&locator.pack_id) {
                        repack_blob_packs.insert(*id, locator.pack_id);
                    } else if !self.unused_packs.contains(&locator.pack_id)
                        && !self.stale_index_packs.contains(&locator.pack_id)
                    {
                        retained_blobs.insert(*id);
                    }
                }
            })
            .await?;
        repack_blob_packs.retain(|id, _| !retained_blobs.contains(id));
        let blobs_to_repack = repack_blob_packs.len() as u64;

        // Remove unused and obsolete pack entries in one full index rewrite.
        // The authoritative entries for obsolete packs were captured above;
        // the saver can now add them back as new packs without treating them as
        // existing. The on-disk index is updated after repacking completes.
        let mut packs_to_remove = self.obsolete_packs.clone();
        packs_to_remove.extend(self.unused_packs.iter().copied());
        packs_to_remove.extend(self.stale_index_packs.iter().copied());
        self.repo
            .index()
            .cleanup(Some(&packs_to_remove), Some(&self.referenced_blobs))
            .await?;

        if !self.repo.index().index_mode().is_eager()
            && let Err(error) = self.repo.index().persist(&self.repo).await
        {
            return Err(error);
        }

        // Zero blobs are not repacked from pack data; give each one whose footer
        // entry is about to disappear (or is already gone) a fresh entry.
        let mut zero_resaved = 0usize;
        for (id, (raw_length, packs)) in &self.zero_blobs {
            if packs.iter().all(|p| self.obsolete_packs.contains(p)) {
                self.repo.resave_zero_blob(*id, *raw_length)?;
                zero_resaved += 1;
            }
        }
        if zero_resaved > 0 {
            tracing::info!(target: "gc", "Re-emitted footer entries for {} zero blobs", zero_resaved);
        }

        if blobs_to_repack == 0 {
            tracing::debug!(target: "gc", "No blobs to repack");
            return Ok(0);
        }

        let r = GcReporter(event_sender);
        r.start_task(GcTaskKind::RepackingBlobs, Some(blobs_to_repack));
        let pos = Arc::new(std::sync::atomic::AtomicU64::new(0));

        // Read obsolete-pack footers and stream only indexed authoritative
        // entries; no encoded blob payloads are accumulated in a batch.
        //
        // Segment reads are the biggest transient allocation, so their count is
        // also capped by a byte budget. Without it a high configured concurrency
        // multiplies whole merged segments and dominates peak RSS.
        let plan = parallelism::plan();
        let segment_window = plan.gc_segment_window;
        let encode_concurrency = plan.gc_repack_workers;
        let segment_budget =
            segment_window as u64 * defaults::runtime().restore_pack_segment_max_size;
        let mut pack_ids: Vec<ID> = self.obsolete_packs.iter().copied().collect();
        pack_ids.sort_unstable();
        tracing::info!(
            target: "gc",
            "Repacking referenced blobs from {} packs ({} encode workers, {} segment window, {} MiB segment budget)",
            pack_ids.len(),
            encode_concurrency,
            segment_window,
            segment_budget / size::MiB
        );
        let repack_blob_packs = Arc::new(parking_lot::Mutex::new(repack_blob_packs));

        // `repack` re-encodes with current settings by contract; `clean` reuses
        // the already-verified encoded payload to skip zstd + encryption again.
        let reencode = self.reencode;
        let secure_storage = self.repo.secure_storage();

        let loader = loader::BlobLoader::new(self.repo.clone());

        let repack_result = loader
            .load_referenced_from_packs_streaming(pack_ids, repack_blob_packs, segment_window)
            .map(|item| {
                let repo = self.repo.clone();
                let secure_storage = secure_storage.clone();
                let r = r.clone();
                let pos = pos.clone();
                let shutdown_signal = self.shutdown_signal.clone();

                async move {
                    // Check shutdown before writing so an interrupted run does
                    // not leave a partially written blob behind. Abandoning here
                    // leaves the on-disk index untouched; partial new packs
                    // become `unused_packs` on the next GC run.
                    check_shutdown(&shutdown_signal)?;

                    // Process blobs with bounded concurrency via a stream pipeline,
                    // so only a handful of data Vecs are in memory at any time.
                    // The concurrency limit also prevents exhausting the blocking
                    // thread pool (default 512), which would deadlock when
                    // LocalBackend::write calls spawn_blocking for file I/O.
                    let _write_permit = common::parallelism::acquire_write()
                        .await
                        .ok_or(MapacheError::Interrupted)?;
                    tokio::task::spawn_blocking(move || {
                        let item = item?;
                        // Decode in the blocking worker rather than in the
                        // loader stream, so zstd/AES work runs in parallel with
                        // re-encoding. Decoding also verifies the content ID
                        // before the payload is written again.
                        let decoded =
                            secure_storage.decode_blob(&item.encoded_data, item.compressed)?;
                        if item.blob_type != BlobType::Zero {
                            item.id.verify_content(&decoded)?;
                        }

                        let result = if reencode {
                            repo.encode_and_save_blob_with_hint_ordered(
                                item.blob_type,
                                WriteContents::Owned(decoded),
                                SaveID::WithID(item.id),
                                CompressionHint::Auto,
                                item.seq,
                            )
                        } else {
                            repo.save_encoded_blob(
                                item.id,
                                item.blob_type,
                                item.encoded_data,
                                item.raw_length,
                                item.compressed,
                                Some(item.seq),
                            )
                            .map(|_| item.id)
                        };
                        let current = pos.fetch_add(1, std::sync::atomic::Ordering::Relaxed) + 1;
                        r.update_task(GcTaskKind::RepackingBlobs, current);
                        result
                    })
                    .await
                    .map_err(|e| MapacheError::task_panicked("repack", e))?
                    .map_err(|e| MapacheError::Repo(format!("repack blob failed: {}", e)))?;
                    Ok::<(), MapacheError>(())
                }
            })
            // Physical order is guaranteed by the sequence handed to PackSaver,
            // not by completion order, so unordered consumption keeps full
            // throughput without making pack IDs depend on worker timing.
            .buffer_unordered(encode_concurrency)
            .try_for_each(|_| async { Ok(()) })
            .await;

        repack_result?;
        let repacked_blobs = pos.load(Ordering::Relaxed) as usize;
        if repacked_blobs as u64 != blobs_to_repack {
            return Err(MapacheError::Integrity(format!(
                "repack emitted {repacked_blobs} of {blobs_to_repack} selected blobs; preserving old packs and indices"
            )));
        }
        r.finish_task(GcTaskKind::RepackingBlobs);
        r.log(format!("Repacked {repacked_blobs} blobs"));
        Ok(repacked_blobs)
    }

    async fn validate_repacked_index(&mut self) -> Result<()> {
        let mut missing = self.referenced_blobs.clone();
        let mut retained_packs = IdSet::default();
        let existing_packs = self.repo.list_packs().await?;
        for index_id in self.repo.index().ids() {
            check_shutdown(&self.shutdown_signal)?;
            let index = self.repo.load_index(&index_id).await?;
            for pack in index.packs {
                if self.unused_packs.contains(&pack.id) || self.stale_index_packs.contains(&pack.id)
                {
                    return Err(MapacheError::Integrity(format!(
                        "final index still references pack {} scheduled for deletion; preserving old packs and indices",
                        pack.id
                    )));
                }
                if pack.id != ID::default() && !existing_packs.contains(&pack.id) {
                    return Err(MapacheError::Integrity(format!(
                        "final index references missing pack {}; preserving old packs and indices",
                        pack.id
                    )));
                }
                for blob in pack.blobs {
                    if pack.id == ID::default() && blob.blob_type != BlobType::Zero {
                        return Err(MapacheError::Integrity(format!(
                            "final index has no pack for blob {}; preserving old packs and indices",
                            blob.id
                        )));
                    }
                    missing.remove(&blob.id);
                }
                retained_packs.insert(pack.id);
            }
        }
        if !missing.is_empty() {
            return Err(MapacheError::Integrity(format!(
                "final index is missing {} referenced blobs; preserving old packs and indices",
                missing.len()
            )));
        }
        self.obsolete_packs
            .retain(|id| !retained_packs.contains(id));
        Ok(())
    }

    /// Delete old index files.
    /// This operation must be performed after the master index has been cleaned up
    /// and all referenced packs have been repacked.
    async fn delete_old_indices(&mut self, event_sender: EventSender) -> Result<u64> {
        let new_index_ids = self.repo.index().ids();
        self.index_ids.retain(|id| !new_index_ids.contains(id));

        let r = GcReporter(event_sender);
        delete_objects(
            &self.repo,
            &self.index_ids,
            ContentIdType::Index,
            GcTaskKind::DeletingOldIndices,
            "obsolete index file",
            &r,
            parallelism::plan().gc_delete_small_concurrency,
        )
        .await
    }

    /// Delete all pack files marked as obsolete.
    async fn delete_obsolete_packs(&self, event_sender: EventSender) -> Result<u64> {
        let r = GcReporter(event_sender);
        delete_objects(
            &self.repo,
            &self.obsolete_packs,
            ContentIdType::Pack,
            GcTaskKind::DeletingObsoletePacks,
            "obsolete pack",
            &r,
            parallelism::plan().gc_delete_small_concurrency,
        )
        .await
    }
}

/// Returns all blobs and packs referenced by all existing snapshots in the repository.
async fn get_referenced_blobs_and_packs(
    repo: Arc<Repository>,
    event_sender: EventSender,
    shutdown_signal: Arc<AtomicBool>,
) -> Result<(IdSet<ID>, IdSet<ID>, IdSet<ID>)> {
    let reporter = GcReporter(event_sender);
    let referenced_blobs = Arc::new(parking_lot::Mutex::new(IdSet::default()));

    // Budgets concurrent tree deserialization across *all* snapshots at once.
    //
    // A decoded `Tree` holds every `Node` in that directory subtree, and it is
    // resident alongside the encoded blob it was parsed from. Without a shared
    // budget the limit is GC_SNAPSHOT_CONCURRENCY x GC_TREE_FETCH_CONCURRENCY
    // (32) trees in flight, which multiplies peak memory by the snapshot count.
    //
    // GC_TREE_BUDGET is halved rather than collapsed to GC_TREE_FETCH_CONCURRENCY
    // on purpose: each slot is held across a backend round trip, so on a
    // latency-bound backend (network, or contended disk) a budget of 8 measurably
    // slows the reference-blob walk down relative to the previous 32. Halving
    // keeps half the memory win while retaining enough in-flight requests to
    // cover backend latency.
    let plan = parallelism::plan();
    let tree_budget = Arc::new(tokio::sync::Semaphore::new(plan.gc_tree_budget));

    let snapshot_stream = SnapshotStream::new(repo.clone()).await?;

    reporter.start_task(GcTaskKind::SearchingReferencedBlobs, None);

    snapshot_stream
        .map(|res| {
            let repo = repo.clone();
            let reporter = reporter.clone();
            let referenced_blobs = referenced_blobs.clone();
            let tree_budget = tree_budget.clone();
            let shutdown_signal = shutdown_signal.clone();

            async move {
                check_shutdown(&shutdown_signal)?;
                let (_snapshot_id, snapshot) = res?;
                let mut stack = vec![snapshot.tree];

                while !stack.is_empty() {
                    check_shutdown(&shutdown_signal)?;
                    let mut batch_seen = IdSet::default();
                    let to_fetch: Vec<_> = std::mem::take(&mut stack)
                        .into_iter()
                        .filter(|id| batch_seen.insert(*id))
                        .collect();
                    let mut fetch_stream = futures::stream::iter(to_fetch)
                        .map(|tree_id| {
                            let repo = repo.clone();
                            let reporter = reporter.clone();
                            let referenced_blobs = referenced_blobs.clone();
                            let tree_budget = tree_budget.clone();

                            async move {
                                // `referenced_blobs` doubles as the visited set
                                // for tree traversal: IDs are content addressed,
                                // so a tree ID that is already present has had its
                                // subtree walked by some other snapshot and can be
                                // skipped. Insert reports whether this is the
                                // first sighting, keeping the check atomic under
                                // the lock so concurrent snapshots walk a shared
                                // subtree once.
                                {
                                    let mut blobs = referenced_blobs.lock();
                                    if !blobs.insert(tree_id) {
                                        return Ok((None, None));
                                    }
                                    reporter.update_task(
                                        GcTaskKind::SearchingReferencedBlobs,
                                        blobs.len() as u64,
                                    );
                                }

                                // Hold a budget slot for as long as the decoded tree is
                                // resident. The permit is returned alongside the
                                // tree so the slot is released only after the
                                // caller has walked its nodes, which is what
                                // actually bounds peak memory.
                                let permit = tree_budget
                                    .acquire_owned()
                                    .await
                                    .map_err(|_| MapacheError::Interrupted)?;

                                let tree = Tree::load_from_repo(repo.as_ref(), &tree_id).await?;
                                Ok::<_, MapacheError>((Some((tree_id, tree)), Some(permit)))
                            }
                        })
                        .buffer_unordered(plan.gc_tree_fetch_concurrency);

                    while let Some(tree_res) = fetch_stream.next().await {
                        let (item, _permit) = tree_res?;
                        let (_tree_id, tree) = match item {
                            Some(t) => t,
                            None => continue,
                        };

                        // Batch the inserts for one tree into a single lock
                        // acquisition instead of contending per blob.
                        let mut blob_ids = Vec::new();
                        let mut seen = IdSet::default();
                        for node in tree.nodes {
                            if let Some(subtree_id) = node.tree {
                                stack.push(subtree_id);
                            }
                            for blob_id in node.blobs.into_iter().flatten() {
                                if seen.insert(blob_id) {
                                    blob_ids.push(blob_id);
                                }
                            }
                        }
                        if !blob_ids.is_empty() {
                            let reference_count = {
                                let mut ref_blobs = referenced_blobs.lock();
                                let mut inserted_any = false;
                                for blob_id in blob_ids {
                                    inserted_any |= ref_blobs.insert(blob_id);
                                }
                                if inserted_any {
                                    ref_blobs.len() as u64
                                } else {
                                    0
                                }
                            };
                            if reference_count > 0 {
                                reporter.update_task(
                                    GcTaskKind::SearchingReferencedBlobs,
                                    reference_count,
                                );
                            }
                        }
                    }
                }
                Ok::<(), MapacheError>(())
            }
        })
        .buffer_unordered(plan.gc_snapshot_concurrency)
        .try_collect::<Vec<_>>()
        .await?;

    reporter.finish_task(GcTaskKind::SearchingReferencedBlobs);

    let final_blobs = Arc::try_unwrap(referenced_blobs)
        .map_err(|_| {
            MapacheError::Internal(
                "internal error: could not unwrap referenced_blobs Arc".to_string(),
            )
        })?
        .into_inner();

    let mut final_packs = IdSet::default();
    let mut final_unresolved_references = IdSet::default();

    // Resolve referenced blob IDs to pack IDs by scanning indices. This is
    // sequential and avoids random lazy-index lookups per blob, which can
    // thrash cold/hot promotion under a small lazy budget.
    // Keep the last locator seen per ID (for_each_id visits hot indices then
    // cold indices in load order; within an index the newest entries win in the
    // same way as the previous per-ID lookup path).
    let mut seen_indexed: IdMap<ID, BlobType> = IdMap::default();
    let mut winner_pack: IdMap<ID, ID> = IdMap::default();
    repo.index()
        .for_each_id(|id, locator| {
            if final_blobs.contains(id) {
                seen_indexed.insert(*id, locator.blob_type);
                if locator.blob_type != BlobType::Zero {
                    winner_pack.insert(*id, locator.pack_id);
                } else {
                    winner_pack.remove(id);
                }
            }
        })
        .await?;

    for pack_id in winner_pack.values() {
        final_packs.insert(*pack_id);
    }

    // Referenced IDs not present in any index are unresolved.
    for id in final_blobs.iter() {
        if !seen_indexed.contains_key(id) {
            final_unresolved_references.insert(*id);
            reporter.warning(format!(
                "Snapshot-referenced blob {} is missing from the index",
                id.to_short_hex(8)
            ));
        }
    }

    reporter.log(format!(
        "Found {} referenced blobs and {} packs",
        final_blobs.len(),
        final_packs.len()
    ));

    Ok((final_blobs, final_packs, final_unresolved_references))
}

/// Remove all expired locks from the repository
async fn remove_expired_locks(repo: &Arc<Repository>, event_sender: EventSender) -> Result<u64> {
    let locks = repo.get_locks().await?;
    let mut size_freed = 0;
    let mut num_deleted_locks = 0;

    for lock in locks {
        if lock.is_stale() {
            size_freed += repo
                .delete_file(ContentIdType::Lock, lock.id(), None)
                .await?;
            num_deleted_locks += 1;
        }
    }

    (event_sender)(Event::Gc(GcEvent::Log(format!(
        "Deleted {}",
        utils::format_count(num_deleted_locks, "stale lock", "stale locks")
    ))));

    Ok(size_freed)
}

/// Remove all .tmp and .dropped files in the repository.
///
/// This function avoids a full recursive crawl by targeting only the specific
/// directories where temporary files are created (index, snapshots, keys, locks, and data fanout).
/// If `object_dropped` is provided, it skips scanning the object directories.
async fn delete_dropped_files(
    repo: &Arc<Repository>,
    object_dropped: Option<Vec<PathBuf>>,
    event_sender: EventSender,
) -> Result<()> {
    let target_dirs = vec![
        repo.snapshot_path().to_path_buf(),
        repo.index_path().to_path_buf(),
        repo.keys_path().to_path_buf(),
        repo.locks_path().to_path_buf(),
    ];

    let backend = repo.backend();

    // Use a stream with limited concurrency to avoid saturating the runtime
    // and preventing deadlocks in block_on contexts.
    let dropped_files: Vec<PathBuf> = stream::iter(target_dirs)
        .map(|dir| {
            let backend = backend.clone();
            async move {
                let mut found = Vec::new();
                match backend.list_dir(&dir).await {
                    Ok(entries) => {
                        for node in entries {
                            let entry = node.into_path();
                            if let Some(ext) = entry.extension() {
                                let ext_str = ext.to_string_lossy();
                                if ext_str == REPO_TMP_EXTENSION || ext_str == REPO_DROPPED_EXTENSION {
                                    found.push(entry);
                                } else if ext_str == REPO_ECC_EXTENSION {
                                    // Orphaned .ecc: base file doesn't exist.
                                    let base = entry.with_extension("");
                                    if !backend.path_exists(&base).await {
                                        found.push(entry);
                                    }
                                }
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(target: "gc", "Failed to list dropped files directory {:?}: {e}", dir);
                    }
                }
                Ok::<Vec<PathBuf>, MapacheError>(found)
            }
        })
        .buffer_unordered(parallelism::plan().gc_dropped_scan_concurrency)
        .try_collect::<Vec<Vec<PathBuf>>>()
        .await?
        .into_iter()
        .flatten()
        .chain(object_dropped.into_iter().flatten())
        .collect();

    // Delete found dropped files
    for path in dropped_files {
        if backend.remove(&path).await.is_err() {
            (event_sender)(Event::Gc(GcEvent::Warning(format!(
                "Could not remove dropped file {}",
                path.display()
            ))));
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::{
        backend::{
            StorageBackend, StorageHint,
            mock::{BackendOp, MockBackend, MockEffect},
        },
        common::{BlobType, defaults::TEST_REPO_CONFIG, time, traits::BlobSaver},
        fs::{
            node::{Node, NodeType},
            tree::Tree,
        },
        repository::{
            index::IndexMode,
            packer::PackedBlobDescriptor,
            repo::{Auth, THIS_REPOSITORY_VERSION},
            snapshot::Snapshot,
        },
        ui::events::noop_sender,
    };

    fn make_auth() -> Auth {
        Auth {
            username: "mapachito".to_string(),
            password: zeroize::Zeroizing::new("password".to_string()),
        }
    }

    async fn init_repo() -> Result<(Arc<Repository>, Arc<MockBackend>)> {
        let auth = make_auth();
        let backend = Arc::new(MockBackend::new());
        let backend_dyn: Arc<dyn StorageBackend> = backend.clone();
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend_dyn.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend_dyn, TEST_REPO_CONFIG).await?;
        Ok((repo, backend))
    }

    fn make_node(name: &str, blobs: Vec<ID>) -> Node {
        Node {
            name: name.to_string(),
            node_type: NodeType::File,
            blobs: Some(blobs),
            ..Default::default()
        }
    }

    async fn save_snapshot(repo: &Arc<Repository>, tree_id: ID) -> Result<()> {
        let snapshot = Snapshot {
            timestamp: time::now(),
            tree: tree_id,
            root: std::path::PathBuf::from("/"),
            paths: vec![std::path::PathBuf::from("/root")],
            ..Default::default()
        };
        let snapshot_bytes = serde_json::to_vec(&snapshot)?;
        let hint = StorageHint {
            file_type: ContentIdType::Snapshot,
            is_metadata: true,
        };
        repo.save_file(&SaveID::CalculateID, &snapshot_bytes, hint, None)
            .await?;
        repo.reload_master_index().await?;
        Ok(())
    }

    /// Writes a pack directly to the backend with the given (id, payload) pairs.
    /// Bypasses the repo save path so the caller controls the footer contents
    /// exactly (used to simulate legacy corrupt/duplicate footers). Returns the
    /// pack ID and its descriptors for index registration.
    async fn write_raw_pack(
        repo: &Arc<Repository>,
        blobs: Vec<(ID, &[u8])>,
    ) -> Result<(ID, Vec<PackedBlobDescriptor>)> {
        let secure_storage = repo.secure_storage();
        let compressed = true;
        let mut packer = Packer::new(1024, secure_storage)?;
        for (id, data) in blobs {
            let encoded = if compressed {
                repo.secure_storage().encode(data)?
            } else {
                repo.secure_storage().encrypt(data)?
            };
            packer.add_blob(id, BlobType::Data, &encoded, data.len() as u64, compressed)?;
        }
        let flushed = packer
            .finalize()?
            .ok_or_else(|| MapacheError::Internal("packer produced no pack".to_string()))?;
        let descriptors = flushed.descriptors.clone();
        repo.save_file(
            &SaveID::WithID(flushed.id),
            &flushed.data,
            StorageHint {
                file_type: ContentIdType::Pack,
                is_metadata: false,
            },
            None,
        )
        .await?;
        Ok((flushed.id, descriptors))
    }

    /// Packs whose footer contains the same blob ID twice (a legacy TOCTOU race
    /// produced these) must be detected and scheduled for repack.
    #[tokio::test]
    async fn test_scan_detects_duplicate_footer_entries() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        let id_a = ID::from_content(b"same blob content");
        let id_b = ID::from_content(b"other blob content");

        let (dup_pack, _) = write_raw_pack(&repo, vec![(id_a, b"aaa"), (id_a, b"aaa")]).await?;
        let (clean_pack, _) = write_raw_pack(&repo, vec![(id_a, b"aaa"), (id_b, b"bbb")]).await?;

        let shutdown = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let reporter = GcReporter(noop_sender());
        let candidates: IdSet<ID> = [dup_pack, clean_pack].into_iter().collect();
        let duplicates =
            find_packs_with_duplicate_footers(repo.clone(), &candidates, &reporter, shutdown)
                .await?;

        assert!(
            duplicates.contains(&dup_pack),
            "pack with duplicate descriptor was not detected"
        );
        assert!(
            !duplicates.contains(&clean_pack),
            "clean pack was wrongly flagged as duplicate"
        );

        // Cross-pack duplicate: index selects one copy as authoritative.
        // The other pack's descriptor is a phantom and should be repacked; the
        // pack holding the authoritative indexed copy must not be flagged.
        let shared = ID::from_content(b"shared");
        let (first_pack, descriptors) = write_raw_pack(&repo, vec![(shared, b"shared")]).await?;
        repo.index()
            .add_pack(&repo, &first_pack, descriptors)
            .await?;
        repo.index().persist(&repo).await?;
        let (second_pack, descriptors) = write_raw_pack(&repo, vec![(shared, b"shared")]).await?;
        repo.index()
            .add_pack(&repo, &second_pack, descriptors)
            .await?;
        repo.index().persist(&repo).await?;
        let selected = repo.index().get_checked(&shared).await?.unwrap().pack_id;
        let non_selected = if selected == first_pack {
            second_pack
        } else {
            first_pack
        };

        let duplicates = find_packs_with_duplicate_footers(
            repo.clone(),
            &[non_selected].into_iter().collect(),
            &reporter,
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        assert!(
            duplicates.contains(&non_selected),
            "a non-authoritative duplicate descriptor should be repacked"
        );

        let duplicates = find_packs_with_duplicate_footers(
            repo.clone(),
            &[selected].into_iter().collect(),
            &reporter,
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        assert!(
            duplicates.is_empty(),
            "the pack holding the authoritative indexed copy must not be repacked as phantom"
        );
        Ok(())
    }

    /// End-to-end: a referenced pack with duplicate footer descriptors is added
    /// to the GC plan's obsolete set so a run of `clean` repacks and repairs it.
    /// Also covers a cross-pack phantom where the authoritative copy is in a
    /// different retained pack: that authoritative pack must not be marked.
    #[tokio::test]
    async fn test_scan_marks_duplicate_pack_as_obsolete() -> Result<()> {
        let (repo, backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![make_node("a.txt", vec![blob_a])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // A legacy race also wrote blob A twice into a separate pack. Register
        // it in the index so it becomes a *referenced* pack whose footer still
        // contains the phantom duplicate descriptor.
        let (dup_pack, descriptors) =
            write_raw_pack(&repo, vec![(blob_a, b"aaaa"), (blob_a, b"aaaa")]).await?;
        repo.index().add_pack(&repo, &dup_pack, descriptors).await?;

        let no_repack_plan = super::scan(
            repo.clone(),
            crate::commands::cmd_clean::effective_tolerance(true, 0.0),
            noop_sender(),
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        assert!(no_repack_plan.obsolete_packs.is_empty());
        assert!(no_repack_plan.small_data_packs.is_empty());
        assert!(no_repack_plan.small_tree_packs.is_empty());
        let referenced_packs = no_repack_plan.referenced_packs.clone();
        backend.clear_history();
        let sizes = no_repack_plan.execute(noop_sender()).await?;
        assert_eq!(sizes.repacked_blobs, 0);
        let remaining_packs = repo.list_packs().await?;
        assert!(referenced_packs.is_subset(&remaining_packs));
        assert!(remaining_packs.contains(&dup_pack));
        assert!(backend.history().iter().all(|entry| {
            !matches!(&entry.op, BackendOp::Remove(path) if referenced_packs.iter().any(|id| repo.get_path(ContentIdType::Pack, id) == *path))
        }));
        repo.reload_master_index().await?;
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;

        eprintln!(
            "dup_pack={} referenced={} keep_contains={} unused_contains={} obsolete={:?} small_d={:?} small_t={:?}",
            dup_pack.to_hex(),
            plan.referenced_packs.contains(&dup_pack),
            (!plan.unused_packs.contains(&dup_pack)),
            plan.unused_packs.contains(&dup_pack),
            plan.obsolete_packs
                .iter()
                .map(|id| id.to_hex())
                .collect::<Vec<_>>(),
            plan.small_data_packs
                .iter()
                .map(|id| id.to_hex())
                .collect::<Vec<_>>(),
            plan.small_tree_packs
                .iter()
                .map(|id| id.to_hex())
                .collect::<Vec<_>>()
        );
        assert!(
            plan.obsolete_packs.contains(&dup_pack),
            "duplicate pack must be scheduled for repack"
        );

        Ok(())
    }

    /// Full clean cycle: after the phantom pack is marked obsolete, executing the
    /// plan repacks it and the phantom descriptor disappears from the footers
    /// while the authoritative blob copy keeps loading.
    #[tokio::test]
    async fn test_clean_execute_removes_phantom_descriptors() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbb"),
            SaveID::CalculateID,
        )?;
        let blob_c = ID::from_content(b"ccc");
        let blob_d = ID::from_content(b"ddd");
        let blob_e = ID::from_content(b"eee");
        let mut tree = Tree::new(vec![
            make_node("a.txt", vec![blob_a]),
            make_node("b.txt", vec![blob_b]),
            make_node("c.txt", vec![blob_c]),
            make_node("d.txt", vec![blob_d]),
            make_node("e.txt", vec![blob_e]),
        ]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // Legit copy of b + phantom copy of a in pack_p; authoritative a in pack_q.
        let (pack_p, desc_p) =
            write_raw_pack(&repo, vec![(blob_b, b"bbb"), (blob_a, b"aaa")]).await?;
        let (pack_q, desc_q) = write_raw_pack(&repo, vec![(blob_a, b"aaa")]).await?;
        repo.index().add_pack(&repo, &pack_p, desc_p).await?;
        repo.index().add_pack(&repo, &pack_q, desc_q).await?;
        repo.index().persist(&repo).await?;
        let (pack_r, desc_r) =
            write_raw_pack(&repo, vec![(blob_c, b"ccc"), (blob_d, b"ddd")]).await?;
        repo.index().add_pack(&repo, &pack_r, desc_r).await?;
        repo.index().persist(&repo).await?;
        let (pack_s, desc_s) =
            write_raw_pack(&repo, vec![(blob_c, b"ccc"), (blob_e, b"eee")]).await?;
        repo.index().add_pack(&repo, &pack_s, desc_s).await?;
        repo.index().persist(&repo).await?;
        repo.reload_master_index_with_mode(IndexMode::Lazy(1))
            .await?;

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;
        assert!(
            plan.obsolete_packs.contains(&pack_p) || plan.unused_packs.contains(&pack_p),
            "precondition: phantom pack must be scheduled for removal"
        );

        plan.execute(noop_sender()).await?;

        repo.reload_master_index_with_mode(IndexMode::Lazy(1))
            .await?;
        let remaining_packs = repo.list_packs().await?;
        repo.index()
            .for_each_id(|_, locator| {
                assert!(
                    locator.blob_type == BlobType::Zero
                        || remaining_packs.contains(&locator.pack_id),
                    "persisted index points to deleted pack {}",
                    locator.pack_id
                );
            })
            .await?;

        // The phantom pack must be gone.
        let packs = repo.list_packs().await?;
        assert!(!packs.contains(&pack_p), "phantom pack must be deleted");

        // Both blobs load correctly after the repack.
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbb");
        assert_eq!(repo.load_blob(&blob_c).await?, b"ccc");
        assert_eq!(repo.load_blob(&blob_d).await?, b"ddd");
        assert_eq!(repo.load_blob(&blob_e).await?, b"eee");

        // Across all remaining footers, `a` appears exactly once.
        let secure_storage = repo.secure_storage();
        let mut a_entries = 0usize;
        let mut c_entries = 0usize;
        for pack_id in packs {
            let descriptors = Packer::parse_pack_footer(
                repo.as_ref(),
                repo.backend().as_ref(),
                secure_storage.as_ref(),
                &pack_id,
            )
            .await?;
            a_entries += descriptors.iter().filter(|d| d.id == blob_a).count();
            c_entries += descriptors.iter().filter(|d| d.id == blob_c).count();
        }
        assert_eq!(
            a_entries, 1,
            "phantom descriptor must be removed after clean, found {a_entries}"
        );
        assert_eq!(
            c_entries, 1,
            "indexed duplicates must be removed in one clean"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_repack_preserves_sources_when_footer_omits_indexed_blob() -> Result<()> {
        let (repo, backend) = init_repo().await?;
        let blob_id = ID::from_content(b"missing");
        let other_id = ID::from_content(b"other");
        let (pack_id, mut descriptors) = write_raw_pack(&repo, vec![(other_id, b"other")]).await?;
        descriptors[0].id = blob_id;
        repo.index().add_pack(&repo, &pack_id, descriptors).await?;
        repo.init_pack_saver(2)?;
        let mut tree = Tree::new(vec![make_node("missing.txt", vec![blob_id])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        let unused_id = ID::from_content(b"unused");
        let (unused_pack, unused_descriptors) =
            write_raw_pack(&repo, vec![(unused_id, b"unused")]).await?;
        repo.index()
            .add_pack(&repo, &unused_pack, unused_descriptors)
            .await?;
        repo.index().persist(&repo).await?;
        let mut plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        plan.obsolete_packs.insert(pack_id);
        assert!(plan.unused_packs.contains(&unused_pack));
        let old_indices = repo.index().ids();
        backend.clear_history();
        let error = plan.execute(noop_sender()).await.unwrap_err();
        assert!(error.to_string().contains("selected blobs"), "{error}");
        assert!(repo.list_packs().await?.contains(&pack_id));
        assert!(repo.list_packs().await?.contains(&unused_pack));
        for index_id in old_indices {
            assert!(
                repo.backend()
                    .path_exists(&repo.get_path(ContentIdType::Index, &index_id))
                    .await
            );
        }
        assert!(
            backend
                .history()
                .iter()
                .all(|entry| !matches!(entry.op, BackendOp::Remove(_)))
        );
        // The failed repack must stop its pack saver; otherwise it could keep
        // writing packs behind a later in-process GC attempt.
        assert!(!repo.pack_saver_is_running());
        Ok(())
    }

    #[tokio::test]
    async fn test_final_index_retains_referenced_obsolete_pack() -> Result<()> {
        let (repo, backend) = init_repo().await?;
        let blob_id = ID::from_content(b"referenced");
        let (pack_id, descriptors) = write_raw_pack(&repo, vec![(blob_id, b"referenced")]).await?;
        repo.index().add_pack(&repo, &pack_id, descriptors).await?;
        repo.init_pack_saver(2)?;
        let mut tree = Tree::new(vec![make_node("file.txt", vec![blob_id])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        let mut plan = super::scan(
            repo.clone(),
            f32::INFINITY,
            noop_sender(),
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        plan.obsolete_packs.insert(pack_id);
        backend.clear_history();
        plan.validate_repacked_index().await?;
        assert!(!plan.obsolete_packs.contains(&pack_id));
        plan.delete_obsolete_packs(noop_sender()).await?;
        assert!(repo.list_packs().await?.contains(&pack_id));
        assert!(
            backend
                .history()
                .iter()
                .all(|entry| !matches!(entry.op, BackendOp::Remove(_)))
        );
        repo.reload_master_index_with_mode(IndexMode::Lazy(1))
            .await?;
        assert_eq!(repo.load_blob(&blob_id).await?, b"referenced");
        Tree::load_from_repo(repo.as_ref(), &tree_id).await?;
        Ok(())
    }

    #[tokio::test]
    async fn test_no_repack_rejects_unsafe_deletion_without_removing_files() -> Result<()> {
        for remove_source in [false, true] {
            let (repo, backend) = init_repo().await?;
            let blob_id = ID::from_content(b"referenced");
            let (pack_id, descriptors) =
                write_raw_pack(&repo, vec![(blob_id, b"referenced")]).await?;
            repo.index().add_pack(&repo, &pack_id, descriptors).await?;
            repo.init_pack_saver(2)?;
            let mut tree = Tree::new(vec![make_node("file.txt", vec![blob_id])]);
            let tree_id = tree
                .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
                .await?;
            repo.flush_and_finalize_pack_saver().await?;
            save_snapshot(&repo, tree_id).await?;
            let unused_id = ID::from_content(b"unused");
            let (unused_pack, descriptors) =
                write_raw_pack(&repo, vec![(unused_id, b"unused")]).await?;
            repo.index()
                .add_pack(&repo, &unused_pack, descriptors)
                .await?;
            repo.index().persist(&repo).await?;
            let old_indices = repo.index().ids();
            let mut plan = super::scan(
                repo.clone(),
                f32::INFINITY,
                noop_sender(),
                Arc::new(AtomicBool::new(false)),
            )
            .await?;
            if remove_source {
                backend
                    .remove(&repo.get_path(ContentIdType::Pack, &pack_id))
                    .await?;
            } else {
                plan.unused_packs.insert(pack_id);
            }
            backend.clear_history();
            let error = plan.execute(noop_sender()).await.unwrap_err();
            let expected = if remove_source {
                "missing pack"
            } else {
                "snapshot-referenced pack"
            };
            assert!(error.to_string().contains(expected), "{error}");
            assert!(repo.list_packs().await?.contains(&unused_pack));
            for index_id in old_indices {
                assert!(
                    backend
                        .path_exists(&repo.get_path(ContentIdType::Index, &index_id))
                        .await
                );
            }
            assert!(
                backend
                    .history()
                    .iter()
                    .all(|entry| !matches!(entry.op, BackendOp::Remove(_)))
            );
        }
        Ok(())
    }

    /// A failed old-index deletion must abort before any pack is deleted.
    ///
    /// The ordering is what makes cleanup crash/failure safe: as long as an old
    /// index file survives, the packs it points at must survive too. Otherwise
    /// the stale index would reference deleted packs on the next reload.
    #[tokio::test]
    async fn test_failed_index_delete_does_not_delete_packs() -> Result<()> {
        let (repo, backend) = init_repo().await?;

        // A snapshot-referenced pack.
        let blob_id = ID::from_content(b"referenced");
        let (pack_id, descriptors) = write_raw_pack(&repo, vec![(blob_id, b"referenced")]).await?;
        repo.index().add_pack(&repo, &pack_id, descriptors).await?;
        repo.init_pack_saver(2)?;
        let mut tree = Tree::new(vec![make_node("file.txt", vec![blob_id])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // An unused pack that a successful run would delete.
        let unused_id = ID::from_content(b"unused");
        let (unused_pack, descriptors) =
            write_raw_pack(&repo, vec![(unused_id, b"unused")]).await?;
        repo.index()
            .add_pack(&repo, &unused_pack, descriptors)
            .await?;
        repo.index().persist(&repo).await?;

        let old_index_paths: IdSet<PathBuf> = repo
            .index()
            .ids()
            .iter()
            .map(|id| repo.get_path(ContentIdType::Index, id))
            .collect();

        let mut plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(AtomicBool::new(false)),
        )
        .await?;
        // Force the repack branch even if the small-pack heuristics change.
        plan.obsolete_packs.insert(pack_id);
        assert!(plan.unused_packs.contains(&unused_pack));

        let old_index_paths = Arc::new(old_index_paths);
        backend.add_hook(Arc::new(move |op| {
            if let BackendOp::Remove(path) = op
                && old_index_paths.contains(path)
            {
                return MockEffect {
                    result_override: Some(Err(MapacheError::Backend(
                        "injected index delete failure".to_string(),
                    ))),
                    ..Default::default()
                };
            }
            MockEffect::default()
        }));
        backend.clear_history();

        let error = plan.execute(noop_sender()).await.unwrap_err();
        assert!(error.to_string().contains("obsolete index file"), "{error}");

        let remaining = repo.list_packs().await?;
        assert!(remaining.contains(&pack_id), "referenced pack was deleted");
        assert!(remaining.contains(&unused_pack), "unused pack was deleted");
        assert!(backend.history().iter().all(|entry| {
            !matches!(&entry.op, BackendOp::Remove(path)
                if path == &repo.get_path(ContentIdType::Pack, &pack_id)
                    || path == &repo.get_path(ContentIdType::Pack, &unused_pack))
        }));

        repo.reload_master_index().await?;
        assert_eq!(repo.load_blob(&blob_id).await?, b"referenced");
        Ok(())
    }

    /// Garbage collection: orphaned blobs removed, referenced blobs survive.
    ///
    /// Scenario: 3 data blobs saved, but only 1 is referenced by a snapshot.
    /// The 2 orphaned blobs must be deleted by GC.
    #[tokio::test]
    async fn test_garbage_collection_removes_orphaned_blobs() -> Result<()> {
        let (repo, backend) = init_repo().await?;

        // Pack 1: save A, B, C (no snapshot yet, so all three are in a pack but
        // unreferenced)
        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbbb"),
            SaveID::CalculateID,
        )?;
        let blob_c = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"cccc"),
            SaveID::CalculateID,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        // Pack 2: tree referencing only A → pack + snapshot make A reachable
        repo.init_pack_saver(2)?;
        let mut tree = Tree::new(vec![make_node("file_a.txt", vec![blob_a])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // Add an indexed pack with no snapshot references so this run has both
        // an obsolete pack to repack and an unused pack to remove.
        let unused_blob = ID::from_content(b"unused pack blob");
        let (unused_pack, unused_descriptors) =
            write_raw_pack(&repo, vec![(unused_blob, b"unused pack blob")]).await?;
        repo.index()
            .add_pack(&repo, &unused_pack, unused_descriptors)
            .await?;
        let obsolete_pack = repo
            .index()
            .get_checked(&blob_a)
            .await?
            .ok_or_else(|| MapacheError::NotFound("referenced blob not found".into()))?
            .pack_id;

        // Clear history before GC execution
        backend.clear_history();

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;

        assert!(plan.referenced_blobs.contains(&blob_a));
        assert!(!plan.referenced_blobs.contains(&blob_b));
        assert!(!plan.referenced_blobs.contains(&blob_c));
        assert!(plan.obsolete_packs.contains(&obsolete_pack));
        assert!(plan.unused_packs.contains(&unused_pack));

        let events = Arc::new(parking_lot::Mutex::new(Vec::new()));
        let events_for_sender = events.clone();
        let sender: EventSender = Arc::new(move |event| {
            events_for_sender.lock().push(event);
        });
        let gc_sizes = plan.execute(sender).await?;
        assert!(gc_sizes.deleted_bytes > 0);
        assert_eq!(gc_sizes.repacked_blobs, 1);

        // The obsolete pack held A, B and C, but only A is referenced: B and C
        // are garbage and are dropped with the old pack, not re-encoded. The
        // repack progress therefore advances exactly once, and its final count
        // is the value reported when the task finishes.
        let events = events.lock().clone();
        let mut repack_pos = 0;
        let mut repack_total = None;
        let mut repack_finished_at = None;
        for (index, event) in events.iter().enumerate() {
            let Event::Gc(event) = event else { continue };
            match event {
                GcEvent::TaskProgress {
                    kind: GcTaskKind::RepackingBlobs,
                    pos,
                    total,
                } => {
                    repack_pos = *pos;
                    if repack_total.is_none() {
                        repack_total = *total;
                    }
                }
                GcEvent::TaskFinished {
                    kind: GcTaskKind::RepackingBlobs,
                } => repack_finished_at = Some(index),
                _ => {}
            }
        }
        assert_eq!(repack_total, Some(1));
        assert_eq!(repack_pos, 1);
        let repack_finished_at = repack_finished_at.expect("repack task finished");
        assert!(
            events
                .iter()
                .skip(repack_finished_at + 1)
                .any(|event| matches!(event, Event::Gc(GcEvent::Log(_)))),
            "a log event should follow the repack task"
        );

        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert!(repo.load_blob(&blob_b).await.is_err());
        assert!(repo.load_blob(&blob_c).await.is_err());
        assert!(repo.load_blob(&unused_blob).await.is_err());

        // Spy: Verify that packs containing orphaned blobs were removed
        let history = backend.history();
        let removed_paths: Vec<PathBuf> = history
            .iter()
            .filter_map(|e| {
                if let BackendOp::Remove(path) = &e.op {
                    Some(path.clone())
                } else {
                    None
                }
            })
            .collect();

        // With init_pack_saver(2), blobs a, b, c were saved.
        // Pack 1: a, b, c.
        // Pack 2: tree (with a).
        // Blobs b and c are orphaned. They reside in Pack 1.
        // Pack 1 should be removed, Pack 2 should stay.

        let unused_pack_path = repo.get_path(ContentIdType::Pack, &unused_pack);
        let obsolete_pack_path = repo.get_path(ContentIdType::Pack, &obsolete_pack);
        assert!(removed_paths.contains(&unused_pack_path));
        assert!(removed_paths.contains(&obsolete_pack_path));

        Ok(())
    }

    /// GC with all blobs referenced — no garbage-based obsolete packs, no unused packs.
    ///
    /// Packs may still be repacked if they fall below the small-pack threshold,
    /// so deleted_bytes can be non-zero. What matters is that referenced blobs survive.
    #[tokio::test]
    async fn test_gc_no_garbage() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbbb"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![
            make_node("a.txt", vec![blob_a]),
            make_node("b.txt", vec![blob_b]),
        ]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;

        assert!(plan.referenced_blobs.contains(&blob_a));
        assert!(plan.referenced_blobs.contains(&blob_b));
        // No packs marked obsolete due to garbage
        assert!(
            plan.obsolete_packs.is_empty(),
            "no garbage-based obsolete packs"
        );
        // No completely unused packs
        assert!(plan.unused_packs.is_empty(), "no unused packs");

        let _gc_sizes = plan.execute(noop_sender()).await?;

        // Referenced blobs survive regardless of small-pack repacking
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbbb");

        Ok(())
    }

    /// GC with multiple snapshots — shared blobs survive.
    #[tokio::test]
    async fn test_gc_multiple_snapshots() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        // Pack 1: A, B + tree1 + snapshot1
        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbbb"),
            SaveID::CalculateID,
        )?;
        let mut tree1 = Tree::new(vec![
            make_node("a.txt", vec![blob_a]),
            make_node("b.txt", vec![blob_b]),
        ]);
        let tree1_id = tree1
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree1_id).await?;

        // Pack 2: C + tree2 + snapshot2
        repo.init_pack_saver(2)?;
        let blob_c = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"cccc"),
            SaveID::CalculateID,
        )?;
        let blob_d = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"dddd"),
            SaveID::CalculateID,
        )?;
        let mut tree2 = Tree::new(vec![
            make_node("b.txt", vec![blob_b]), // shares blob_b with snapshot1
            make_node("c.txt", vec![blob_c]),
        ]);
        let tree2_id = tree2
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree2_id).await?;

        // blob_d is orphaned (not referenced by any snapshot)
        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;

        assert!(plan.referenced_blobs.contains(&blob_a));
        assert!(plan.referenced_blobs.contains(&blob_b));
        assert!(plan.referenced_blobs.contains(&blob_c));
        assert!(!plan.referenced_blobs.contains(&blob_d));

        let gc_sizes = plan.execute(noop_sender()).await?;
        assert!(gc_sizes.deleted_bytes > 0);

        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbbb");
        assert_eq!(repo.load_blob(&blob_c).await?, b"cccc");
        assert!(repo.load_blob(&blob_d).await.is_err());

        Ok(())
    }

    /// When the shutdown signal is set before scanning starts, `scan` must
    /// abort with an "interrupted" error and must not mutate repository
    /// state.
    #[tokio::test]
    async fn test_scan_aborts_on_shutdown_signal() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"data"),
            SaveID::CalculateID,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        let signal = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let err = match super::scan(repo.clone(), 0.0, noop_sender(), signal.clone()).await {
            Ok(_) => panic!("scan should fail when interrupted"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, MapacheError::Interrupted),
            "expected Interrupted, got: {err}"
        );

        // The blob written before the scan is still there; scan is read-only.
        assert_eq!(repo.load_blob(&blob).await?, b"data");

        Ok(())
    }

    #[tokio::test]
    async fn test_gc_prunes_unreferenced_missing_pack_from_index() -> Result<()> {
        let (repo, backend) = init_repo().await?;

        repo.init_pack_saver(1)?;
        let blob = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"indexed blob"),
            SaveID::CalculateID,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        let locator = repo
            .index()
            .get_checked(&blob)
            .await?
            .ok_or_else(|| MapacheError::NotFound("test blob not found".into()))?;
        let missing_pack_path = repo.get_path(ContentIdType::Pack, &locator.pack_id);
        backend.remove(&missing_pack_path).await?;

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;
        assert!(plan.stale_index_packs.contains(&locator.pack_id));
        assert!(!plan.obsolete_packs.contains(&locator.pack_id));

        plan.execute(noop_sender()).await?;
        assert!(repo.index().get_checked(&blob).await?.is_none());

        Ok(())
    }

    #[tokio::test]
    async fn test_scan_rejects_missing_snapshot_referenced_pack() -> Result<()> {
        let (repo, backend) = init_repo().await?;

        repo.init_pack_saver(1)?;
        let blob = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"snapshot referenced blob"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![make_node("file.txt", vec![blob])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        let locator = repo
            .index()
            .get_checked(&blob)
            .await?
            .ok_or_else(|| MapacheError::NotFound("test blob not found".into()))?;
        let missing_pack_path = repo.get_path(ContentIdType::Pack, &locator.pack_id);
        backend.remove(&missing_pack_path).await?;

        let error = match super::scan(
            repo,
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        {
            Ok(_) => {
                return Err(MapacheError::Internal(
                    "scan accepted a missing snapshot-referenced pack".into(),
                ));
            }
            Err(error) => error,
        };
        assert!(
            matches!(error, MapacheError::Integrity(message) if message.contains("snapshot-referenced") && message.contains(&locator.pack_id.to_hex()))
        );

        Ok(())
    }

    /// When the shutdown signal is set after a plan is built, `execute` must
    /// abort at the next safe checkpoint. The on-disk repository must remain
    /// in a state where every referenced blob can still be loaded.
    #[tokio::test]
    async fn test_execute_aborts_on_shutdown_signal() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbbb"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![make_node("a.txt", vec![blob_a, blob_b])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // Build a plan with no shutdown signal.
        let signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let plan = super::scan(repo.clone(), 0.0, noop_sender(), signal.clone()).await?;

        // Now set the signal so `execute` aborts at the first checkpoint
        // (after `delete_unused_packs`, before `repack`).
        signal.store(true, std::sync::atomic::Ordering::SeqCst);

        let err = match plan.execute(noop_sender()).await {
            Ok(_) => panic!("execute should fail when interrupted"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, MapacheError::Interrupted),
            "expected Interrupted, got: {err}"
        );

        // All referenced blobs must still be loadable after interruption.
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbbb");

        Ok(())
    }

    /// Interrupting a repack after the in-memory index has been rewritten must
    /// leave every referenced blob resolvable on disk. A lazy index persists
    /// the rewritten (obsolete-pack-free) index before repacking, so the old
    /// index files and their packs are what keeps the repository intact until
    /// the repack completes and flushes the new index.
    #[tokio::test]
    async fn test_repack_aborts_after_index_cleanup_and_preserves_blobs() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        let blob_a = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"aaaa"),
            SaveID::CalculateID,
        )?;
        let blob_b = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"bbbb"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![make_node("a.txt", vec![blob_a, blob_b])]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // Exercise the path that persists the rewritten index before repacking.
        repo.index().set_index_mode(IndexMode::Lazy(1));

        let signal = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let signal_for_sender = signal.clone();
        let sender: EventSender = Arc::new(move |event| {
            if matches!(
                event,
                Event::Gc(GcEvent::TaskProgress {
                    kind: GcTaskKind::RepackingBlobs,
                    ..
                })
            ) {
                signal_for_sender.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        });

        let err = match super::repack_all(repo.clone(), sender, signal).await {
            Ok(_) => panic!("repack should fail when interrupted"),
            Err(e) => e,
        };
        assert!(
            matches!(&err, MapacheError::Interrupted),
            "expected Interrupted, got: {err}"
        );

        // The failed run must also restore the in-memory index so a retry in
        // the same process does not start from a partially cleaned view.
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbbb");

        // The on-disk index (old files plus any pre-repack rewrite) must still
        // resolve every referenced blob.
        repo.reload_master_index().await?;
        assert_eq!(repo.load_blob(&blob_a).await?, b"aaaa");
        assert_eq!(repo.load_blob(&blob_b).await?, b"bbbb");

        Ok(())
    }

    /// Zero blobs are real blobs: they get a footer entry in a real pack and an
    /// index entry, only their data section is empty. So the GC must treat them
    /// like any other blob and drop the unreferenced ones from the index.
    ///
    /// The index attributes zero blobs to the sentinel pack ID, so they are
    /// never covered by `obsolete_packs`; the only thing that can make one
    /// garbage is having no referrer left. Checked in both directions:
    /// referenced survives a full clean, unreferenced is pruned afterwards.
    #[tokio::test]
    async fn test_zero_blob_pruned_only_when_unreferenced() -> Result<()> {
        let (repo, _backend) = init_repo().await?;

        repo.init_pack_saver(2)?;
        // BlobType::Zero is what the processor tags all-zero content with.
        let zero_id = repo.encode_and_save_blob(
            BlobType::Zero,
            WriteContents::Borrowed(&[0u8; 4096]),
            SaveID::CalculateID,
        )?;
        let data_id = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(b"payload"),
            SaveID::CalculateID,
        )?;
        let mut tree = Tree::new(vec![
            make_node("zeros.bin", vec![zero_id]),
            make_node("data.txt", vec![data_id]),
        ]);
        let tree_id = tree
            .save_to_store(repo.clone() as Arc<dyn BlobSaver>)
            .await?;
        repo.flush_and_finalize_pack_saver().await?;
        save_snapshot(&repo, tree_id).await?;

        // --- Direction 1: referenced zero blob must survive a clean. ---
        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;
        plan.execute(noop_sender()).await?;

        assert!(
            repo.index().contains_exact(&zero_id).await?,
            "referenced zero blob must survive the clean"
        );
        assert_eq!(
            repo.load_blob(&zero_id).await?,
            vec![0u8; 4096],
            "referenced zero blob must still load"
        );
        assert_eq!(repo.load_blob(&data_id).await?, b"payload");

        // --- Direction 2: once nothing references it, it must be pruned. ---
        for snap_id in repo.list_snapshot_ids().await? {
            repo.remove_snapshot(&snap_id).await?;
        }
        repo.reload_master_index().await?;

        let plan = super::scan(
            repo.clone(),
            0.0,
            noop_sender(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await?;
        plan.execute(noop_sender()).await?;

        assert!(
            !repo.index().contains_exact(&zero_id).await?,
            "unreferenced zero blob must be pruned from the index"
        );
        assert!(
            !repo.index().contains_exact(&data_id).await?,
            "unreferenced data blob must be pruned from the index too"
        );

        Ok(())
    }
}
