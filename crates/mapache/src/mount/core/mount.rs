#[cfg(any(unix, windows, test))]
use std::collections::VecDeque;
use std::{path::Path, sync::Arc, time::SystemTime};

use futures::StreamExt;
use parking_lot::{Mutex, RwLock};

use crate::{
    common::{
        ID,
        error::{MapacheError, Result},
        time::DateTime,
        traits::BlobLoader,
    },
    fs::node::NodeType,
    repository::{
        repo::Repository,
        snapshot::{Snapshot, SnapshotStream},
    },
    ui, utils,
};

#[cfg(any(unix, windows, test))]
use super::FsNode;
use super::{BlobCache, FileAttr, FileKind, Ino, NodeKind, Stash, TreeCache, node_to_fileattr};

/// Bound cached offsets to roughly 8 MiB of prefix entries plus per-file overhead.
const MAX_BLOB_PREFIX_CACHE_WEIGHT: u64 = 1 << 20;

fn new_blob_prefix_cache() -> Mutex<utils::collections::Lru<Ino, Option<Arc<Vec<u64>>>>> {
    Mutex::new(utils::collections::Lru::with_max_weight(
        MAX_BLOB_PREFIX_CACHE_WEIGHT,
    ))
}

pub struct MountOptions {
    #[cfg(unix)]
    #[allow(dead_code)]
    pub allow_other: bool,
    pub metadata_only: bool,
    pub data_cache_size: u64,
    pub created_time: DateTime,
}

/// A slice of a cached blob that contributes to a file read.
pub(crate) struct ReadPart {
    pub data: Arc<Vec<u8>>,
    pub start: usize,
    pub end: usize,
}

/// Platform-neutral state of a mounted repository or bundle. The FUSE and
/// WinFsp adapters implement their OS interfaces on top of this core.
pub(crate) struct MountCore<L: BlobLoader + ?Sized> {
    repo: Option<Arc<Repository>>,
    stash: RwLock<Stash>,
    tree_cache: TreeCache<L>,
    blob_cache: BlobCache<L>,
    blob_prefixes: Mutex<utils::collections::Lru<Ino, Option<Arc<Vec<u64>>>>>,
    metadata_only: bool,
    rt_handle: tokio::runtime::Handle,
    archive_root_tree: Option<ID>,
}

impl<L: BlobLoader + ?Sized> MountCore<L> {
    pub(crate) fn new(
        loader: Arc<L>,
        repo: Option<Arc<Repository>>,
        archive_root_tree: Option<ID>,
        options: &MountOptions,
    ) -> Result<Self> {
        let stash = Stash::new(SystemTime::try_from(&options.created_time)?);
        Ok(Self {
            repo,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 512),
            blob_cache: BlobCache::new(loader, options.data_cache_size),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: options.metadata_only,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree,
        })
    }

    pub(crate) fn rt_handle(&self) -> &tokio::runtime::Handle {
        &self.rt_handle
    }

    pub(crate) fn metadata_only(&self) -> bool {
        self.metadata_only
    }

    /// Populates the initial directory structure once the mount is live.
    pub(crate) async fn init_snapshot_tree(&self) {
        if let Some(root_tree_id) = self.archive_root_tree {
            // For archives, we mount the tree directly at the root
            tracing::debug!(target: "mount", "Mounting archive root tree: {}", root_tree_id.to_short_hex(8));
            let mut stash = self.stash.write();
            stash.upgrade_root_to_lazy_dir(root_tree_id, Path::new("/").to_path_buf());
            return;
        }

        // For repositories, we use the standard snapshots structure
        if let Some(repo) = &self.repo {
            tracing::debug!(target: "mount", "Loading snapshots");
            let mut snapshots: Vec<(ID, Snapshot)> = Vec::new();
            match SnapshotStream::new(repo.clone()).await {
                Ok(mut stream) => {
                    while let Some(res) = stream.next().await {
                        match res {
                            Ok(pair) => snapshots.push(pair),
                            Err(e) => ui::cli::error!("Failed to load snapshot: {}", e),
                        }
                    }
                }
                Err(e) => {
                    ui::cli::error!("Failed to read snapshots: {}", e.to_string());
                }
            };
            snapshots.sort_unstable_by(|(_, a), (_, b)| a.timestamp.cmp(&b.timestamp));

            let mut stash = self.stash.write();

            // snapshots
            let snapshots_ino = stash.add_dir(Ino::ROOT, String::from("snapshots"));

            // ids
            let ids_ino = stash.add_dir(snapshots_ino, String::from("ids"));

            for (id, snapshot) in &snapshots {
                stash.add_snapshot_dir(ids_ino, id.to_hex(), snapshot.tree, snapshot.root.clone());
            }

            // by_date
            let by_date_ino = stash.add_dir(snapshots_ino, String::from("by_date"));
            for (id, snapshot) in &snapshots {
                let name = snapshot_date_name(&snapshot.timestamp, id);
                let target = format!("../ids/{}", id.to_hex());
                stash.add_symlink(by_date_ino, name.clone(), target);
            }

            if !snapshots.is_empty() {
                let (latest_id, latest_snapshot) = snapshots
                    .last()
                    .expect("snapshots is non-empty (guarded by is_empty check)")
                    .clone();
                stash.add_symlink(ids_ino, String::from("latest"), latest_id.to_hex());
                let by_date_name = snapshot_date_name(&latest_snapshot.timestamp, &latest_id);
                stash.add_symlink(by_date_ino, String::from("latest"), by_date_name);
            }
        }
    }

    pub(crate) fn get_attr(&self, ino: Ino) -> Option<FileAttr> {
        self.stash.read().get_attr(ino)
    }

    pub(crate) fn get_attr_by_name(&self, parent: Ino, name: &str) -> Option<FileAttr> {
        self.stash.read().get_attr_by_name(parent, name)
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) fn get_node(&self, ino: Ino) -> Option<FsNode> {
        self.stash.read().get_node(ino).cloned()
    }

    #[cfg(unix)]
    pub(crate) fn read_dir(
        &self,
        ino: Ino,
        offset: u64,
        visit: impl FnMut(FileAttr, &str, u64) -> bool,
    ) {
        self.stash.read().read_dir(ino, offset, visit)
    }

    #[cfg(windows)]
    pub(crate) fn visit_children_after(
        &self,
        ino: Ino,
        marker: Option<&str>,
        visit: impl FnMut(FileAttr, &str) -> bool,
    ) {
        self.stash.read().visit_children_after(ino, marker, visit)
    }

    pub(crate) fn read_link(&self, ino: Ino) -> Option<String> {
        self.stash.read().read_link(ino)
    }

    /// Synchronously resolves a symlink target to the target node kind.
    /// Returns `None` when resolution needs loading an unloaded lazy directory
    /// or when the target cannot be resolved from in-memory state.
    #[cfg(any(windows, test))]
    fn symlink_target_kind_sync(&self, ino: Ino, target: &str) -> Option<FileKind> {
        let (root, mut current, components, _) = self.symlink_target_components(ino, target)?;
        let mut followed_links = 0usize;
        let mut pending: VecDeque<String> = components;
        while let Some(component) = pending.pop_front() {
            match component.as_str() {
                "." => {}
                ".." => {
                    let (parent, is_dir) = {
                        let stash = self.stash.read();
                        let node = stash.get_node(current)?;
                        (
                            node.parent,
                            matches!(node.kind, NodeKind::Dir { .. } | NodeKind::LazyDir { .. }),
                        )
                    };

                    if current == root || !is_dir {
                        return None;
                    }
                    current = parent;
                }
                _ => {
                    let (child_kind, child_ino, child_target, child_is_lazy) = {
                        let stash = self.stash.read();
                        let node = stash.get_node(current)?;
                        match &node.kind {
                            NodeKind::Dir { .. } => {}
                            // Needs async load; let the caller fall back.
                            NodeKind::LazyDir { .. } => return None,
                            _ => return None,
                        }
                        let child = stash.get_attr_by_name(current, &component)?;
                        let child_node = stash.get_node(child.ino)?;
                        let (child_target, child_is_lazy) = match &child_node.kind {
                            NodeKind::Symlink { target } => (Some(target.clone()), false),
                            NodeKind::LazyDir { .. } => (None, true),
                            _ => (None, false),
                        };
                        (child.kind, child.ino, child_target, child_is_lazy)
                    };

                    let is_final = pending.is_empty();
                    if child_kind == FileKind::Symlink {
                        followed_links += 1;
                        if followed_links > 40 {
                            return None;
                        }
                        let target = child_target?;
                        let (link_root, start, mut target_components, _) =
                            self.symlink_target_components(child_ino, &target)?;
                        if link_root != root {
                            return None;
                        }
                        target_components.append(&mut pending);
                        pending = target_components;
                        current = start;
                        continue;
                    }

                    if !is_final {
                        if child_is_lazy {
                            return None;
                        }
                        if child_kind != FileKind::Directory {
                            return None;
                        }
                    }
                    current = child_ino;
                }
            }
        }
        self.stash.read().get_attr(current).map(|a| a.kind)
    }

    /// Resolves a symlink target synchronously when the path stays within
    /// already-loaded stash nodes. Returns `None` when loading a lazy directory
    /// is required, so callers can fall back to the async walker.
    #[cfg(any(unix, windows, test))]
    fn resolve_symlink_target_sync(&self, ino: Ino, target: &str) -> Option<Option<String>> {
        let (root, mut current, components, parent_components) =
            self.symlink_target_components(ino, target)?;
        let mut followed_links = 0usize;
        let mut pending: VecDeque<String> = components;

        while let Some(component) = pending.pop_front() {
            match component.as_str() {
                "." => {}
                ".." => {
                    let (parent, is_dir) = {
                        let stash = self.stash.read();
                        let node = stash.get_node(current)?;
                        (
                            node.parent,
                            matches!(node.kind, NodeKind::Dir { .. } | NodeKind::LazyDir { .. }),
                        )
                    };
                    if current == root || !is_dir {
                        return Some(None);
                    }
                    current = parent;
                }
                _ => {
                    let (child_kind, child_ino, child_target) = {
                        let stash = self.stash.read();
                        let node = stash.get_node(current)?;
                        match &node.kind {
                            NodeKind::Dir { .. } => {}
                            NodeKind::LazyDir { .. } => return None,
                            _ => return Some(None),
                        }
                        let Some(child) = stash.get_attr_by_name(current, &component) else {
                            return Some(None);
                        };
                        let child_node = stash.get_node(child.ino)?;
                        let child_target = match &child_node.kind {
                            NodeKind::Symlink { target } => Some(target.clone()),
                            _ => None,
                        };
                        (child.kind, child.ino, child_target)
                    };

                    let is_final = pending.is_empty();
                    if child_kind == FileKind::Symlink && !is_final {
                        followed_links += 1;
                        if followed_links > 40 {
                            return Some(None);
                        }
                        let Some(target) = child_target else {
                            return Some(None);
                        };
                        let (link_root, start, mut target_components, _) =
                            self.symlink_target_components(child_ino, &target)?;
                        if link_root != root {
                            return Some(None);
                        }
                        target_components.append(&mut pending);
                        pending = target_components;
                        current = start;
                        continue;
                    }

                    if !pending.is_empty() && child_kind != FileKind::Directory {
                        return Some(None);
                    }
                    current = child_ino;
                }
            }
        }

        if !is_absolute_symlink_target(target) {
            return Some(Some(target.replace('\\', "/")));
        }

        let target_components = self.stash.read().path_components_from(root, current)?;
        let common = parent_components
            .iter()
            .zip(&target_components)
            .take_while(|(left, right)| left == right)
            .count();
        let mut relative = vec![".."; parent_components.len() - common];
        relative.extend(target_components.iter().skip(common).map(String::as_str));
        if relative.is_empty() {
            Some(Some(".".to_string()))
        } else {
            Some(Some(relative.join("/")))
        }
    }

    #[cfg(any(unix, windows, test))]
    pub(crate) async fn resolve_symlink_target(
        &self,
        ino: Ino,
        target: &str,
    ) -> Result<Option<String>> {
        if let Some(resolved) = self.resolve_symlink_target_sync(ino, target) {
            return Ok(resolved);
        }

        let Some((root, start, components, parent_components)) =
            self.symlink_target_components(ino, target)
        else {
            return Ok(None);
        };
        let Some(target_ino) = self
            .walk_snapshot_path(root, start, components, false)
            .await?
        else {
            return Ok(None);
        };
        if !is_absolute_symlink_target(target) {
            return Ok(Some(target.replace('\\', "/")));
        }
        let Some(target_components) = self.stash.read().path_components_from(root, target_ino)
        else {
            return Ok(None);
        };
        let common = parent_components
            .iter()
            .zip(&target_components)
            .take_while(|(left, right)| left == right)
            .count();
        let mut relative = vec![".."; parent_components.len() - common];
        relative.extend(target_components.iter().skip(common).map(String::as_str));
        if relative.is_empty() {
            Ok(Some(".".to_string()))
        } else {
            Ok(Some(relative.join("/")))
        }
    }
    /// Resolves a symlink target and reports whether it points to a directory.
    ///
    /// This first tries a synchronous walk over already-loaded nodes, which
    /// covers mount-generated symlinks (`ids/latest`, `by_date/*`) without
    /// blocking on async tree loads. It falls back to the async walker only when
    /// the target crosses an unloaded lazy directory (symlinks inside snapshots).
    #[cfg(any(windows, test))]
    pub(crate) async fn symlink_target_is_directory(&self, ino: Ino) -> Result<bool> {
        let Some(target) = self.read_link(ino) else {
            return Ok(false);
        };
        if let Some(kind) = self.symlink_target_kind_sync(ino, &target) {
            return Ok(matches!(kind, FileKind::Directory));
        }
        let Some((root, start, components, _)) = self.symlink_target_components(ino, &target)
        else {
            return Ok(false);
        };
        let Some(target_ino) = self
            .walk_snapshot_path(root, start, components, true)
            .await?
        else {
            return Ok(false);
        };
        Ok(self.get_node(target_ino).is_some_and(|node| {
            matches!(node.kind, NodeKind::Dir { .. } | NodeKind::LazyDir { .. })
        }))
    }

    #[cfg(any(unix, windows, test))]
    fn symlink_target_components(
        &self,
        ino: Ino,
        target: &str,
    ) -> Option<(Ino, Ino, VecDeque<String>, Vec<String>)> {
        if target.is_empty() {
            return None;
        }
        let stash = self.stash.read();
        let (root, source_root) = stash.snapshot_root_info(ino)?;
        let link_node = stash.get_node(ino)?;
        let parent_components = stash.path_components_from(root, link_node.parent)?;
        let (start, components) = if is_absolute_symlink_target(target) {
            let relative = Path::new(target).strip_prefix(&source_root).ok()?;
            (root, path_components(relative)?)
        } else {
            (
                link_node.parent,
                target
                    .split(['/', '\\'])
                    .filter(|component| !component.is_empty())
                    .map(str::to_string)
                    .collect(),
            )
        };
        Some((root, start, components.into(), parent_components))
    }

    #[cfg(any(unix, windows, test))]
    async fn walk_snapshot_path(
        &self,
        root: Ino,
        mut current: Ino,
        mut pending: VecDeque<String>,
        follow_final: bool,
    ) -> Result<Option<Ino>> {
        let mut followed_links = 0;
        while let Some(component) = pending.pop_front() {
            match component.as_str() {
                "." => {}
                ".." => {
                    if current == root
                        || !self.get_node(current).is_some_and(|node| {
                            matches!(node.kind, NodeKind::Dir { .. } | NodeKind::LazyDir { .. })
                        })
                    {
                        return Ok(None);
                    }
                    let Some(node) = self.get_node(current) else {
                        return Ok(None);
                    };
                    current = node.parent;
                }
                _ => {
                    if !self.get_node(current).is_some_and(|node| {
                        matches!(node.kind, NodeKind::Dir { .. } | NodeKind::LazyDir { .. })
                    }) {
                        return Ok(None);
                    }
                    self.ensure_loaded(current).await?;
                    let Some(child) = self.get_attr_by_name(current, &component) else {
                        return Ok(None);
                    };
                    if child.kind == FileKind::Symlink && (follow_final || !pending.is_empty()) {
                        followed_links += 1;
                        if followed_links > 40 {
                            return Ok(None);
                        }
                        let Some(target) = self.read_link(child.ino) else {
                            return Ok(None);
                        };
                        let Some((link_root, start, mut target_components, _)) =
                            self.symlink_target_components(child.ino, &target)
                        else {
                            return Ok(None);
                        };
                        if link_root != root {
                            return Ok(None);
                        }
                        target_components.append(&mut pending);
                        pending = target_components;
                        current = start;
                    } else {
                        if !pending.is_empty() && child.kind != FileKind::Directory {
                            return Ok(None);
                        }
                        current = child.ino;
                    }
                }
            }
        }
        Ok(Some(current))
    }

    /// Loads the tree behind a lazy directory and indexes its children.
    pub(crate) async fn ensure_loaded(&self, ino: Ino) -> Result<()> {
        let (tree_id, parent_crtime) = {
            let stash = self.stash.read();
            let node = match stash.get_node(ino) {
                Some(n) => n,
                None => return Ok(()),
            };
            match &node.kind {
                NodeKind::LazyDir { tree_id } => (*tree_id, node.attr.crtime),
                _ => return Ok(()),
            }
        };

        let tree = self.tree_cache.load(&tree_id).await?;

        let mut children_nodes = Vec::new();
        {
            let mut stash = self.stash.write();
            // Check again after lock
            if let Some(node) = stash.get_node(ino)
                && let NodeKind::LazyDir { .. } = &node.kind
            {
                for n in &tree.nodes {
                    let child_ino = stash.next_ino();
                    let attr = node_to_fileattr(child_ino, parent_crtime, n);
                    let kind = match n.node_type {
                        NodeType::Directory => {
                            let Some(tree_id) = n.tree else {
                                tracing::error!(target: "mount", "Directory node '{}' is missing tree ID -- skipping", n.name);
                                continue;
                            };
                            NodeKind::LazyDir { tree_id }
                        }
                        NodeType::Symlink => NodeKind::Symlink {
                            target: n
                                .symlink_info
                                .as_ref()
                                .map(|i| i.target_path.to_string_lossy().to_string())
                                .unwrap_or_default(),
                        },
                        _ => NodeKind::File {
                            blobs: n.blobs.clone().unwrap_or_default(),
                        },
                    };
                    children_nodes.push((n.name.clone(), kind, attr));
                }
                stash.upgrade_lazy_dir(ino, children_nodes);
            }
        }
        Ok(())
    }

    /// Resolves a path (with `\` or `/` separators), loading any lazy
    /// directories encountered along the way. Returns `None` if a component
    /// does not exist.
    #[cfg(any(windows, test))]
    pub(crate) async fn ensure_loaded_by_path(&self, path: &str) -> Result<Option<Ino>> {
        let mut ino = Ino::ROOT;
        for component in path.split(['\\', '/']).filter(|s| !s.is_empty()) {
            let next = {
                let stash = self.stash.read();
                match stash.get_node(ino).map(|n| &n.kind) {
                    Some(NodeKind::Dir { .. }) => {
                        stash.get_attr_by_name(ino, component).map(|a| a.ino)
                    }
                    _ => None,
                }
            };

            ino = if let Some(child) = next {
                child
            } else if self
                .stash
                .read()
                .get_node(ino)
                .is_some_and(|n| matches!(n.kind, NodeKind::LazyDir { .. }))
            {
                self.ensure_loaded(ino).await?;
                match self.stash.read().get_attr_by_name(ino, component) {
                    Some(attr) => attr.ino,
                    None => return Ok(None),
                }
            } else {
                return Ok(None);
            };
        }
        Ok(Some(ino))
    }

    /// Reads `size` bytes at `offset`, returning the cached blob slices that
    /// cover the range in order. The FUSE adapter hands these to the kernel
    /// with `ReplyData::data_vectored`; WinFsp copies them into its buffer.
    pub(crate) async fn read_parts(
        &self,
        ino: Ino,
        offset: u64,
        size: u32,
    ) -> Result<Vec<ReadPart>> {
        let blobs = {
            let stash = self.stash.read();
            match stash.get_node(ino) {
                Some(n) => match &n.kind {
                    NodeKind::File { blobs } => blobs.clone(),
                    _ => return Err(MapacheError::Internal("not a file".to_string())),
                },
                None => return Err(MapacheError::NotFound("not found".to_string())),
            }
        };

        let mut parts = Vec::new();
        let mut file_pos: u64 = 0;
        let mut remaining_size = size;
        let mut current_offset = offset;

        // Resolve blob lengths from the loader's index (no decryption), so
        // blobs entirely before `offset` can be skipped without loading
        // them. Without the known lengths, reading at `offset` would have
        // to decrypt every blob from the start of the file — O(n) per read.
        let cached_prefix = { self.blob_prefixes.lock().record_hit(&ino) };
        let known_prefix = if let Some(prefix) = cached_prefix {
            prefix.as_ref().clone()
        } else {
            let mut prefix = Vec::with_capacity(blobs.len() + 1);
            prefix.push(0u64);
            let mut all_known = true;
            for blob_id in &blobs {
                match self.blob_cache.blob_len(blob_id).await? {
                    Some(len) => {
                        let next = prefix
                            .last()
                            .copied()
                            .unwrap_or_default()
                            .saturating_add(len);
                        prefix.push(next);
                    }
                    None => {
                        all_known = false;
                        break;
                    }
                }
            }
            let computed = all_known.then(|| Arc::new(prefix));
            let weight = computed
                .as_ref()
                .map_or(16, |prefix| prefix.len() as u64 + 16);
            if weight <= MAX_BLOB_PREFIX_CACHE_WEIGHT {
                self.blob_prefixes
                    .lock()
                    .insert(ino, Arc::new(computed.clone()), weight);
            }
            computed
        };

        if let Some(prefix) = known_prefix {
            // Binary search for the first blob that can intersect the
            // requested range, using the cached cumulative file offsets.
            let start_blob = prefix
                .partition_point(|&start| start <= offset)
                .saturating_sub(1);
            file_pos = prefix[start_blob];

            for (index, blob_id) in blobs.iter().enumerate().skip(start_blob) {
                if remaining_size == 0 {
                    break;
                }
                let blob_len = prefix[index + 1] - prefix[index];
                let blob_end = file_pos + blob_len;
                if blob_end <= current_offset {
                    file_pos += blob_len;
                    continue;
                }

                let blob_data = self.blob_cache.load(blob_id).await?;
                let start_in_blob = current_offset.saturating_sub(file_pos) as usize;
                let bytes_available = blob_data.len().saturating_sub(start_in_blob);
                let bytes_to_read = bytes_available.min(remaining_size as usize);

                if bytes_to_read > 0 {
                    parts.push(ReadPart {
                        data: blob_data,
                        start: start_in_blob,
                        end: start_in_blob + bytes_to_read,
                    });
                    remaining_size -= bytes_to_read as u32;
                    current_offset += bytes_to_read as u64;
                }
                file_pos += blob_len;
            }
        } else {
            // Fallback for loaders without index-based length resolution:
            // the original scan that loads every blob.
            for blob_id in &blobs {
                if remaining_size == 0 {
                    break;
                }

                let blob_data = self.blob_cache.load(blob_id).await?;
                let blob_len = blob_data.len() as u64;
                let blob_end = file_pos + blob_len;

                if blob_end <= current_offset {
                    file_pos += blob_len;
                    continue;
                }

                let start_in_blob = current_offset.saturating_sub(file_pos) as usize;
                let bytes_available = (blob_len as usize).saturating_sub(start_in_blob);
                let bytes_to_read = bytes_available.min(remaining_size as usize);

                if bytes_to_read > 0 {
                    parts.push(ReadPart {
                        data: blob_data,
                        start: start_in_blob,
                        end: start_in_blob + bytes_to_read,
                    });
                    remaining_size -= bytes_to_read as u32;
                    current_offset += bytes_to_read as u64;
                }
                file_pos += blob_len;
            }
        }

        Ok(parts)
    }
}

fn snapshot_date_name(timestamp: &DateTime, id: &ID) -> String {
    let timestamp = utils::pretty_print_timestamp(timestamp, Some("%Y-%m-%d %H:%M:%S %:z"));
    #[cfg(windows)]
    let timestamp = timestamp.replace(':', "-");
    format!("{timestamp} - {}", id.to_short_hex(4))
}

#[cfg(any(unix, windows, test))]
fn is_absolute_symlink_target(target: &str) -> bool {
    let bytes = target.as_bytes();
    (bytes.len() >= 3
        && bytes[0].is_ascii_alphabetic()
        && bytes[1] == b':'
        && matches!(bytes[2], b'\\' | b'/'))
        || target.starts_with('/')
        || target.starts_with("\\\\")
        || (cfg!(windows) && target.starts_with('\\'))
}

#[cfg(any(unix, windows, test))]
fn path_components(path: &Path) -> Option<Vec<String>> {
    let mut components = Vec::new();
    for component in path.components() {
        match component {
            std::path::Component::Normal(component) => {
                components.push(component.to_string_lossy().into_owned())
            }
            std::path::Component::CurDir => components.push(".".to_string()),
            std::path::Component::ParentDir => components.push("..".to_string()),
            std::path::Component::Prefix(_) | std::path::Component::RootDir => return None,
        }
    }
    Some(components)
}

#[cfg(test)]
mod tests {
    use std::{
        collections::HashMap,
        sync::atomic::{AtomicUsize, Ordering},
    };

    use async_trait::async_trait;

    use super::*;
    use crate::mount::core::stash::simple_attr;

    struct MockLoader {
        blobs: HashMap<ID, Vec<u8>>,
        with_lengths: bool,
        length_calls: AtomicUsize,
    }

    #[async_trait]
    impl BlobLoader for MockLoader {
        async fn load_blob(&self, id: &ID) -> Result<Vec<u8>> {
            self.blobs
                .get(id)
                .cloned()
                .ok_or_else(|| MapacheError::NotFound("blob not found".to_string()))
        }

        async fn blob_len(&self, id: &ID) -> Result<Option<u64>> {
            self.length_calls.fetch_add(1, Ordering::Relaxed);
            if self.with_lengths {
                Ok(self.blobs.get(id).map(|b| b.len() as u64))
            } else {
                Ok(None)
            }
        }
    }

    fn make_core(loader: Arc<MockLoader>, blobs: Vec<ID>) -> (MountCore<MockLoader>, Ino) {
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let ino = stash.next_ino();
        let size = blobs
            .iter()
            .map(|id| loader.blobs[id].len() as u64)
            .sum::<u64>();
        let attr = simple_attr(ino, FileKind::RegularFile, size, SystemTime::UNIX_EPOCH);
        stash.upgrade_lazy_dir(
            Ino::ROOT,
            vec![("file".to_string(), NodeKind::File { blobs }, attr)],
        );

        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };
        (core, ino)
    }

    fn parts_bytes(parts: &[ReadPart]) -> Vec<u8> {
        parts
            .iter()
            .flat_map(|part| part.data[part.start..part.end].iter().copied())
            .collect()
    }

    fn loader_with_lengths(with_lengths: bool) -> (Arc<MockLoader>, Vec<ID>, Vec<u8>) {
        let chunks: [&[u8]; 3] = [b"abcde", b"fghij", b"klmno"];
        let mut blobs = HashMap::new();
        let mut ids = Vec::new();
        for chunk in chunks {
            let id = ID::from_content(chunk);
            blobs.insert(id, chunk.to_vec());
            ids.push(id);
        }
        let expected = chunks.concat();
        (
            Arc::new(MockLoader {
                blobs,
                with_lengths,
                length_calls: AtomicUsize::new(0),
            }),
            ids,
            expected,
        )
    }

    #[tokio::test]
    async fn read_parts_spans_blob_boundaries() {
        for with_lengths in [true, false] {
            let (loader, blobs, expected) = loader_with_lengths(with_lengths);
            let (core, ino) = make_core(loader.clone(), blobs);

            let parts = core.read_parts(ino, 3, 9).await.unwrap();
            assert_eq!(
                parts.iter().map(|p| p.end - p.start).collect::<Vec<_>>(),
                [2, 5, 2],
                "known_lengths={with_lengths}"
            );
            assert_eq!(parts_bytes(&parts), &expected[3..12]);
            assert_eq!(
                loader.length_calls.load(Ordering::Relaxed),
                if with_lengths { 3 } else { 1 }
            );

            let parts = core.read_parts(ino, 12, 10).await.unwrap();
            assert_eq!(parts_bytes(&parts), &expected[12..]);
            assert_eq!(
                loader.length_calls.load(Ordering::Relaxed),
                if with_lengths { 3 } else { 1 }
            );

            let parts = core
                .read_parts(ino, 0, expected.len() as u32)
                .await
                .unwrap();
            assert_eq!(parts_bytes(&parts), expected);
        }
    }

    #[tokio::test]
    async fn read_parts_beyond_eof_is_empty() {
        for with_lengths in [true, false] {
            let (loader, blobs, _) = loader_with_lengths(with_lengths);
            let (core, ino) = make_core(loader, blobs);

            assert!(core.read_parts(ino, 15, 100).await.unwrap().is_empty());
            assert!(core.read_parts(ino, 100, 100).await.unwrap().is_empty());
            assert!(core.read_parts(ino, 0, 0).await.unwrap().is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_do_not_interfere() {
        let (loader, blobs, expected) = loader_with_lengths(true);
        let (core, ino) = make_core(loader, blobs);
        let core = Arc::new(core);

        let ranges = [
            (0u64, 4u32),
            (3, 9),
            (5, 5),
            (7, 5),
            (10, 5),
            (12, 3),
            (0, 15),
        ];
        let mut tasks = Vec::new();
        for (offset, size) in ranges {
            let core = Arc::clone(&core);
            tasks.push(tokio::spawn(async move {
                let parts = core.read_parts(ino, offset, size).await.unwrap();
                (offset as usize, size as usize, parts_bytes(&parts))
            }));
        }

        for task in tasks {
            let (offset, size, bytes) = task.await.unwrap();
            let end = (offset + size).min(expected.len());
            assert_eq!(
                bytes,
                &expected[offset..end],
                "offset={offset}, size={size}"
            );
        }
    }

    #[tokio::test]
    async fn ensure_loaded_by_path_loads_lazy_directories() {
        use crate::fs::tree::Tree;

        struct TreeLoader {
            trees: HashMap<ID, Vec<u8>>,
        }

        #[async_trait]
        impl BlobLoader for TreeLoader {
            async fn load_blob(&self, id: &ID) -> Result<Vec<u8>> {
                self.trees
                    .get(id)
                    .cloned()
                    .ok_or_else(|| MapacheError::NotFound("tree not found".to_string()))
            }
        }

        let tree_id = ID::from_content(b"root-tree");
        let sub_id = ID::from_content(b"sub-tree");
        let file_id = ID::from_content(b"file-blob");
        let mut trees = HashMap::new();
        trees.insert(
            tree_id,
            serde_json::to_vec(&Tree {
                nodes: vec![crate::fs::node::Node {
                    name: "sub".to_string(),
                    node_type: NodeType::Directory,
                    tree: Some(sub_id),
                    ..Default::default()
                }],
            })
            .unwrap(),
        );
        trees.insert(
            sub_id,
            serde_json::to_vec(&Tree {
                nodes: vec![crate::fs::node::Node {
                    name: "file.txt".to_string(),
                    node_type: NodeType::File,
                    metadata: crate::fs::node::Metadata {
                        size: 5,
                        ..Default::default()
                    },
                    blobs: Some(vec![file_id]),
                    ..Default::default()
                }],
            })
            .unwrap(),
        );
        trees.insert(file_id, b"hello".to_vec());

        let loader = Arc::new(TreeLoader { trees });
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        stash.upgrade_root_to_lazy_dir(tree_id, Path::new("/").to_path_buf());
        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };

        let ino = core
            .ensure_loaded_by_path("\\sub\\file.txt")
            .await
            .unwrap()
            .unwrap();
        let attr = core.get_attr(ino).unwrap();
        assert_eq!(attr.kind, FileKind::RegularFile);
        assert_eq!(attr.size, 5);

        let parts = core.read_parts(ino, 0, 5).await.unwrap();
        assert_eq!(parts_bytes(&parts), b"hello");
        assert_eq!(
            core.ensure_loaded_by_path("\\sub\\missing").await.unwrap(),
            None
        );
    }

    #[tokio::test]
    async fn symlink_target_directory_follows_relative_link_chains() {
        let (loader, _, _) = loader_with_lengths(true);
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let dirs_ino = stash.add_dir(Ino::ROOT, "dirs".to_string());
        let target_ino = stash.add_dir(dirs_ino, "target".to_string());
        let file_ino = stash.next_ino();
        stash.upgrade_lazy_dir(
            target_ino,
            vec![(
                "file.txt".to_string(),
                NodeKind::File { blobs: Vec::new() },
                simple_attr(file_ino, FileKind::RegularFile, 0, SystemTime::UNIX_EPOCH),
            )],
        );
        let aliases_ino = stash.add_dir(Ino::ROOT, "aliases".to_string());
        let target_link_ino = stash.add_symlink(
            aliases_ino,
            "target".to_string(),
            "../dirs/target".to_string(),
        );
        let absolute_link_ino = stash.add_symlink(
            aliases_ino,
            "absolute".to_string(),
            "/dirs/target".to_string(),
        );
        let chain_link_ino =
            stash.add_symlink(aliases_ino, "chain".to_string(), "target".to_string());
        let file_link_ino = stash.add_symlink(
            aliases_ino,
            "file".to_string(),
            "../dirs/target/file.txt".to_string(),
        );
        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };

        assert!(
            core.symlink_target_is_directory(target_link_ino)
                .await
                .unwrap()
        );
        assert!(
            core.symlink_target_is_directory(absolute_link_ino)
                .await
                .unwrap()
        );
        assert!(
            core.symlink_target_is_directory(chain_link_ino)
                .await
                .unwrap()
        );
        assert!(
            !core
                .symlink_target_is_directory(file_link_ino)
                .await
                .unwrap()
        );
        assert_eq!(
            core.get_node(target_ino).map(|node| node.parent),
            Some(dirs_ino)
        );
    }

    #[tokio::test]
    async fn absolute_targets_follow_symlinks_before_parent_components() {
        let (loader, _, _) = loader_with_lengths(true);
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let sub_ino = stash.add_dir(Ino::ROOT, "sub".to_string());
        let other_ino = stash.add_dir(Ino::ROOT, "other".to_string());
        stash.add_dir(other_ino, "deep".to_string());
        stash.add_symlink(sub_ino, "dirlink".to_string(), "../other/deep".to_string());
        let absolute_link_ino = stash.add_symlink(
            Ino::ROOT,
            "absolute".to_string(),
            "/sub/dirlink/..".to_string(),
        );
        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };

        assert_eq!(
            core.resolve_symlink_target(absolute_link_ino, "/sub/dirlink/..")
                .await
                .unwrap()
                .as_deref(),
            Some("other")
        );
    }

    #[tokio::test]
    async fn symlink_targets_are_confined_to_their_snapshot() {
        let (loader, _, _) = loader_with_lengths(true);
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let snapshots_ino = stash.add_dir(Ino::ROOT, "snapshots".to_string());
        let ids_ino = stash.add_dir(snapshots_ino, "ids".to_string());
        let snapshot_ino = stash.add_snapshot_dir(
            ids_ino,
            "snapshot-id".to_string(),
            ID::from_content(b"snapshot-tree"),
            Path::new("/snapshot/root").to_path_buf(),
        );

        let target_ino = stash.next_ino();
        let in_snapshot_link = stash.next_ino();
        let outside_link = stash.next_ino();
        let missing_link = stash.next_ino();
        let escaping_link = stash.next_ino();
        stash.upgrade_lazy_dir(
            snapshot_ino,
            vec![
                (
                    "target.txt".to_string(),
                    NodeKind::File { blobs: Vec::new() },
                    simple_attr(target_ino, FileKind::RegularFile, 0, SystemTime::UNIX_EPOCH),
                ),
                (
                    "absolute-in".to_string(),
                    NodeKind::Symlink {
                        target: "/snapshot/root/target.txt".to_string(),
                    },
                    simple_attr(
                        in_snapshot_link,
                        FileKind::Symlink,
                        0,
                        SystemTime::UNIX_EPOCH,
                    ),
                ),
                (
                    "absolute-out".to_string(),
                    NodeKind::Symlink {
                        target: "/outside/target.txt".to_string(),
                    },
                    simple_attr(outside_link, FileKind::Symlink, 0, SystemTime::UNIX_EPOCH),
                ),
                (
                    "absolute-missing".to_string(),
                    NodeKind::Symlink {
                        target: "/snapshot/root/missing.txt".to_string(),
                    },
                    simple_attr(missing_link, FileKind::Symlink, 0, SystemTime::UNIX_EPOCH),
                ),
                (
                    "relative-escape".to_string(),
                    NodeKind::Symlink {
                        target: "../../outside/target.txt".to_string(),
                    },
                    simple_attr(escaping_link, FileKind::Symlink, 0, SystemTime::UNIX_EPOCH),
                ),
            ],
        );
        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };

        assert_eq!(
            core.resolve_symlink_target(in_snapshot_link, "/snapshot/root/target.txt")
                .await
                .unwrap()
                .as_deref(),
            Some("target.txt")
        );
        for (ino, target) in [
            (outside_link, "/outside/target.txt"),
            (missing_link, "/snapshot/root/missing.txt"),
            (escaping_link, "../../outside/target.txt"),
        ] {
            assert_eq!(
                core.resolve_symlink_target(ino, target).await.unwrap(),
                None
            );
        }
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_and_unc_absolute_symlinks_map_into_the_snapshot() {
        let (loader, _, _) = loader_with_lengths(true);
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let snapshots_ino = stash.add_dir(Ino::ROOT, "snapshots".to_string());
        let ids_ino = stash.add_dir(snapshots_ino, "ids".to_string());

        let mut add_snapshot = |name: &str, source_root: &str, target: &str| {
            let snapshot_ino = stash.add_snapshot_dir(
                ids_ino,
                name.to_string(),
                ID::from_content(name.as_bytes()),
                Path::new(source_root).to_path_buf(),
            );
            let target_ino = stash.next_ino();
            stash.upgrade_lazy_dir(
                snapshot_ino,
                vec![(
                    "target.txt".to_string(),
                    NodeKind::File { blobs: Vec::new() },
                    simple_attr(target_ino, FileKind::RegularFile, 0, SystemTime::UNIX_EPOCH),
                )],
            );
            stash.add_symlink(snapshot_ino, "link".to_string(), target.to_string())
        };
        let drive_link = add_snapshot("drive", r"C:\snapshot\root", r"C:\snapshot\root\target.txt");
        let unc_link = add_snapshot(
            "unc",
            r"\\server\share\snapshot",
            r"\\server\share\snapshot\target.txt",
        );
        drop(add_snapshot);

        let core = MountCore {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            blob_prefixes: new_blob_prefix_cache(),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
        };

        assert_eq!(
            core.resolve_symlink_target(drive_link, r"C:\snapshot\root\target.txt")
                .await
                .unwrap()
                .as_deref(),
            Some("target.txt")
        );
        assert_eq!(
            core.resolve_symlink_target(unc_link, r"\\server\share\snapshot\target.txt")
                .await
                .unwrap()
                .as_deref(),
            Some("target.txt")
        );
    }
}
