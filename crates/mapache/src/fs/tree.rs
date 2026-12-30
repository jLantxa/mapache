use std::{
    cmp::Ordering,
    collections::HashSet,
    path::{Path, PathBuf},
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering as AtomicOrdering},
    },
    task::{Context as TaskContext, Poll},
};

use futures::future::BoxFuture;
use futures::{Stream, StreamExt, stream};
use serde::{Deserialize, Serialize};
use tokio::{
    io::{AsyncRead, ReadBuf},
    sync::{Semaphore, oneshot},
};

use crate::{
    backend::WriteContents,
    common::error::{MapacheError, Result},
    common::{BlobType, ID, SaveID, parallelism, traits::BlobSaver},
    fs::{
        calculate_lcp,
        filesystem::fill_device_id,
        filter::{PathFilter, WalkOptions},
        get_absolute_normalized_path, get_intermediate_paths,
        node::Node,
        vss,
    },
    repository::repo::Repository,
    ui::events::{BackupEvent, Event, EventSender, emit_event},
};

#[derive(Debug, Default, Clone, Serialize)]
pub struct Tree {
    pub nodes: Vec<Node>,
}

impl<'de> Deserialize<'de> for Tree {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        #[derive(Deserialize, Default)]
        #[serde(default)]
        struct RawTree {
            nodes: Vec<Node>,
        }

        let raw = RawTree::deserialize(deserializer)?;
        validate_tree_nodes(&raw.nodes).map_err(serde::de::Error::custom)?;
        Ok(Self { nodes: raw.nodes })
    }
}

fn validate_tree_nodes(nodes: &[Node]) -> Result<()> {
    let mut names = HashSet::with_capacity(nodes.len());
    for node in nodes {
        if Path::new(&node.name).is_absolute() {
            return Err(MapacheError::Integrity(format!(
                "tree node path cannot be absolute: {:?}",
                node.name
            )));
        }
        let mut components = Path::new(&node.name).components();
        let is_one_normal_component = matches!(
            components.next(),
            Some(std::path::Component::Normal(component))
                if component == std::ffi::OsStr::new(&node.name)
        ) && components.next().is_none();
        if !is_one_normal_component {
            return Err(MapacheError::Integrity(format!(
                "Path traversal or invalid tree node name: {:?}",
                node.name
            )));
        }
        if !names.insert(node.name.as_str()) {
            return Err(MapacheError::Integrity(format!(
                "duplicate tree node name: {:?}",
                node.name
            )));
        }
        if node.tree.is_some() && !node.is_dir() {
            return Err(MapacheError::Integrity(format!(
                "non-directory tree node {:?} has a subtree",
                node.name
            )));
        }
    }
    Ok(())
}

impl Tree {
    pub fn new(nodes: Vec<Node>) -> Self {
        Self { nodes }
    }

    pub async fn save_to_store(&mut self, blob_saver: Arc<dyn BlobSaver>) -> Result<ID> {
        validate_tree_nodes(&self.nodes)?;
        let mut owned = std::mem::take(self);

        let (tree_id, owned_back) = tokio::task::spawn_blocking(move || {
            owned.nodes.sort_unstable_by(|a, b| a.name.cmp(&b.name));
            let bytes = serde_json::to_vec(&owned).map_err(MapacheError::Serialization)?;

            let id = blob_saver.save_blob(
                BlobType::Tree,
                WriteContents::Owned(bytes),
                SaveID::CalculateID,
            )?;

            Ok::<_, MapacheError>((id, owned))
        })
        .await
        .map_err(|e| MapacheError::Internal(format!("tree serialization panicked: {}", e)))??;

        *self = owned_back;
        Ok(tree_id)
    }

    pub async fn load_from_repo(repo: &Repository, root_id: &ID) -> Result<Tree> {
        let tree_object = repo.load_blob(root_id).await?;
        let id = *root_id;
        // Tree JSON parsing can be expensive for large directories; keep it off
        // the async worker (and UI) thread.
        tokio::task::spawn_blocking(move || {
            serde_json::from_slice(&tree_object).map_err(|e| {
                MapacheError::Format(format!("failed to deserialize tree with ID {id}: {e}"))
            })
        })
        .await
        .map_err(|e| MapacheError::Internal(format!("tree deserialization panicked: {e}")))?
    }
}

/// Represents a file system node along with additional information needed for streaming.
#[derive(Debug, Clone)]
pub struct StreamNode {
    pub node: Node,
    /// The number of children this node has that will be yielded by the stream.
    pub num_children: usize,
}

pub type StreamNodeInfo = (PathBuf, Result<StreamNode>);

/// Internal traversal state for FSNodeStream.
struct FSNodeState {
    /// Stack stores (shared_parent_path, entry_name, maybe_node) to avoid duplicating parent PathBufs.
    /// `maybe_node` is `Option<Result<Node>>`: `Some(Ok)` for pre-stated entries,
    /// `Some(Err)` for entries that failed to stat during the scan (yielded as
    /// per-path errors so the omission is surfaced to the user), `None` if the
    /// entry must be stated lazily.
    stack: Vec<(Arc<PathBuf>, std::ffi::OsString, Option<Result<Node>>)>,
    intermediate_paths: Vec<(PathBuf, usize, Option<Node>)>,
    filter: Arc<PathFilter>,
    walk_options: WalkOptions,
    with_atime: bool,
    one_file_system: bool,
    skipped_items: Option<Arc<AtomicU64>>,
    scan_progress: Option<ScanProgress>,
}

struct ScanProgress {
    event_sender: EventSender,
    total_items: u64,
    total_bytes: u64,
}

impl ScanProgress {
    fn new(event_sender: EventSender) -> Self {
        emit_event(&event_sender, Event::Backup(BackupEvent::ScanStarted));
        Self {
            event_sender,
            total_items: 0,
            total_bytes: 0,
        }
    }

    fn record(&mut self, node: &Node) {
        let size = if node.is_file() {
            node.metadata.size
        } else {
            0
        };
        self.total_items += 1;
        self.total_bytes += size;
        emit_event(
            &self.event_sender,
            Event::Backup(BackupEvent::ScanProgress {
                items: 1,
                bytes: size,
            }),
        );
    }
}

impl Drop for ScanProgress {
    fn drop(&mut self) {
        emit_event(
            &self.event_sender,
            Event::Backup(BackupEvent::ScanFinished {
                total_items: self.total_items,
                total_bytes: self.total_bytes,
            }),
        );
    }
}

/// A depth‑first pre‑order filesystem stream.
///
/// Items are produced in lexicographical order of their full paths.
/// The root path is not emitted.
pub struct FSNodeStream {
    inner: Pin<Box<dyn Stream<Item = Result<StreamNodeInfo>> + Send>>,
}

impl FSNodeStream {
    pub async fn from_paths(
        paths: Vec<PathBuf>,
        exclude_paths: Vec<PathBuf>,
        with_atime: bool,
    ) -> Result<Self> {
        Self::from_paths_inner(
            paths,
            exclude_paths,
            with_atime,
            false,
            None,
            WalkOptions::default(),
            None,
        )
        .await
    }

    pub(crate) async fn from_paths_tracking_skips(
        paths: Vec<PathBuf>,
        exclude_paths: Vec<PathBuf>,
        with_atime: bool,
        one_file_system: bool,
        skipped_items: Arc<AtomicU64>,
        walk_options: WalkOptions,
    ) -> Result<Self> {
        Self::from_paths_inner(
            paths,
            exclude_paths,
            with_atime,
            one_file_system,
            Some(skipped_items),
            walk_options,
            None,
        )
        .await
    }

    pub(crate) async fn from_paths_with_progress(
        paths: Vec<PathBuf>,
        exclude_paths: Vec<PathBuf>,
        with_atime: bool,
        event_sender: EventSender,
    ) -> Result<Self> {
        Self::from_paths_inner(
            paths,
            exclude_paths,
            with_atime,
            false,
            None,
            WalkOptions::default(),
            Some(ScanProgress::new(event_sender)),
        )
        .await
    }

    async fn from_paths_inner(
        paths: Vec<PathBuf>,
        exclude_paths: Vec<PathBuf>,
        with_atime: bool,
        one_file_system: bool,
        skipped_items: Option<Arc<AtomicU64>>,
        walk_options: WalkOptions,
        scan_progress: Option<ScanProgress>,
    ) -> Result<Self> {
        tracing::debug!(target: "fs", "Creating FSNodeStream from paths: {:?} (excludes: {:?}, with_atime: {})", paths, exclude_paths, with_atime);
        let mut exclude_paths = exclude_paths;
        exclude_paths.sort_unstable();
        let filter = Arc::new(PathFilter::new(None, Some(exclude_paths.clone())));

        let allowed_paths: Vec<(PathBuf, Node)> = {
            let filter = filter.clone();
            tokio::task::spawn_blocking(move || {
                use rayon::prelude::*;
                paths
                    .into_par_iter()
                    .map(|path| {
                        let path = get_absolute_normalized_path(&path)?;
                        if !filter.allow(&path) {
                            return Ok(None);
                        }
                        let mut node = Node::from_path_sync(&path, with_atime)?;
                        if one_file_system {
                            fill_device_id(&mut node.metadata.dev, &path);
                        }
                        Ok(Some((path, node)))
                    })
                    .collect::<Result<Vec<_>>>()
                    .map(|nodes| nodes.into_iter().flatten().collect())
            })
            .await
            .map_err(|e| MapacheError::Internal(format!("path statting panicked: {}", e)))??
        };

        if one_file_system
            && allowed_paths
                .iter()
                .any(|(_, node)| node.metadata.dev.is_none())
        {
            return Err(MapacheError::Config(
                "--one-file-system requires filesystem device IDs, which are unavailable for one or more source paths".to_string(),
            ));
        }

        let mut allowed_paths = allowed_paths;

        // Drop oversized source entries (regular files larger than the
        // configured limit) and record them so `--fail-on-skipped` can report
        // the omission.
        if walk_options.exclude_larger_than.is_some() {
            let mut dropped = 0u64;
            allowed_paths.retain(|(_, node)| {
                if walk_options.exceeds_size_limit(node) {
                    dropped += 1;
                    false
                } else {
                    true
                }
            });
            if dropped > 0
                && let Some(skipped) = &skipped_items
            {
                skipped.fetch_add(dropped, AtomicOrdering::Relaxed);
            }
        }

        let raw_paths: Vec<PathBuf> = allowed_paths.iter().map(|(p, _)| p.clone()).collect();
        let common_root = calculate_lcp(&raw_paths, false);
        let (_, intermediate_map) = get_intermediate_paths(&common_root, &raw_paths);

        let mut intermediate_paths: Vec<(PathBuf, usize, Option<Node>)> = intermediate_map
            .into_iter()
            .filter(|(p, _)| filter.allow(p))
            .map(|(p, n)| (p, n, None))
            .collect();

        // Reverse-sorted, because we pop from the end.
        allowed_paths.sort_unstable_by(|(a, _), (b, _)| b.cmp(a));
        intermediate_paths.sort_unstable_by(|(a, _, _), (b, _, _)| b.cmp(a));

        let mut stack = Vec::with_capacity(allowed_paths.len());
        for (p, node) in allowed_paths {
            let parent = Arc::new(p.parent().unwrap_or_else(|| Path::new("")).to_path_buf());
            let name = p.file_name().unwrap_or_default().to_os_string();
            stack.push((parent, name, Some(Ok(node))));
        }

        let state = FSNodeState {
            stack,
            intermediate_paths,
            filter,
            walk_options,
            with_atime,
            one_file_system,
            skipped_items,
            scan_progress,
        };

        Ok(Self {
            inner: Self::make_inner_stream(state),
        })
    }

    fn make_inner_stream(
        state: FSNodeState,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamNodeInfo>> + Send>> {
        stream::try_unfold(state, |mut state| async move {
            while state.intermediate_paths.last().is_some() || state.stack.last().is_some() {
                let take_intermediate = match (state.intermediate_paths.last(), state.stack.last()) {
                    (None, None) => {
                        return Ok(Some((
                            (
                                PathBuf::new(),
                                Err(MapacheError::Internal(
                                    "both intermediate_paths and stack are empty".to_string(),
                                )),
                            ),
                            state,
                        )));
                    }
                    (Some(_), None) => true,
                    (None, Some(_)) => false,
                    (Some((ip, _, _)), Some((parent, name, _))) => {
                        ip < &parent.join(name)
                    }
                };

                if take_intermediate {
                    let (path, num_children, maybe_node) = state.intermediate_paths.pop().expect("intermediate_paths is non-empty (checked via take_intermediate)");
                    if state.filter.allow(&path) {
                        tracing::trace!(target: "fs", "Emitting intermediate path: {:?} (children={})", path, num_children);
                        let with_atime = state.with_atime;
                        let node_res = if let Some(n) = maybe_node {
                            Ok(n)
                        } else {
                            let node_path = path.clone();
                            tokio::task::spawn_blocking(move || {
                                Node::from_path_sync(&node_path, with_atime)
                            })
                            .await
                            .map_err(|e| MapacheError::Internal(format!("node creation panicked: {e}")))?
                        };

                        return Ok(Some((match node_res {
                            Ok(mut node) => {
                                if state.one_file_system {
                                    fill_device_id(&mut node.metadata.dev, &path);
                                }
                                (path, Ok(StreamNode { node, num_children }))
                            }
                            Err(e) => (path, Err(e)),
                        }, state)));
                    }
                    continue;
                }

                let (parent, name, maybe_node) = state.stack.pop().expect("stack is non-empty (checked via take_intermediate)");
                let path = parent.join(name);
                if !state.filter.allow(&path) {
                    tracing::trace!(target: "fs", "Path excluded by filter: {:?}", path);
                    continue;
                }

                tracing::trace!(target: "fs", "Processing path: {:?}", path);
                let with_atime = state.with_atime;
                let node = match maybe_node {
                    Some(Ok(n)) => n,
                    Some(Err(e)) => {
                        // The entry failed to stat during the scan. Yield it as a
                        // per-path error instead of silently dropping it, so the
                        // consumer surfaces a visible warning for the omission.
                        return Ok(Some(((path, Err(e)), state)));
                    }
                    None => {
                        let node_path = path.clone();
                        let node_res = tokio::task::spawn_blocking(move || {
                            Node::from_path_sync(&node_path, with_atime)
                        })
                        .await
                        .map_err(|e| MapacheError::Internal(format!("node creation panicked: {e}")))?;
                        match node_res {
                            Ok(n) => n,
                            Err(e) => return Ok(Some(((path, Err(e)), state))),
                        }
                    }
                };

                if let Some(scan_progress) = &mut state.scan_progress {
                    scan_progress.record(&node);
                }

                let mut num_children = 0;

                if node.is_dir() {
                    let filter = state.filter.clone();
                    let walk_options = state.walk_options.clone();
                    let path_clone = path.clone();
                    let with_atime = state.with_atime;
                    let one_file_system = state.one_file_system;
                    let parent_device = node.metadata.dev;

                    tracing::trace!(target: "fs", "Scanning directory: {:?}", path);
                    let children_res = tokio::task::spawn_blocking(move || {
                        use rayon::prelude::*;

                        // Enumerate the shadow copy when a VSS session is
                        // active; child paths are joined in the original path
                        // space and translate again at their own syscalls.
                        let read_dir_path = vss::translate(&path_clone);
                        let entries = std::fs::read_dir(&*read_dir_path)?
                            .map(|entry| entry.map(|entry| entry.file_name()))
                            .collect::<std::io::Result<Vec<_>>>()?;

                        // Stat children in parallel. A single child that fails to
                        // stat (e.g. permission denied) is kept as a per-path
                        // error and yielded further down so the consumer can warn
                        // the user, instead of dropping the whole directory or
                        // silently omitting the child from the snapshot.
                        let mut children: Vec<(std::ffi::OsString, Result<Node>)> = entries
                            .into_par_iter()
                            .filter_map(|name| {
                                let child_path = path_clone.join(&name);
                                filter.allow(&child_path).then_some((name, child_path))
                            })
                            .map(|(name, child_path)| {
                                let mut child_res = Node::from_path_sync(&child_path, with_atime);
                                // Only directories need a device ID: files and
                                // symlinks always live on their parent's
                                // volume, so `crosses_filesystem_boundary`
                                // treats their missing ID as staying put.
                                if one_file_system
                                    && let Ok(child) = &mut child_res
                                    && child.is_dir()
                                {
                                    fill_device_id(&mut child.metadata.dev, &child_path);
                                }
                                (name, child_res)
                            })
                            .collect();

                        if one_file_system {
                            children.retain(|(_, child_res)| match child_res {
                                Ok(child) => {
                                    !crosses_filesystem_boundary(parent_device, child.metadata.dev)
                                }
                                Err(_) => true,
                            });
                        }

                        // Apply `--exclude-if-present` / `--exclude-larger-than`.
                        let skipped = walk_options.filter_children(&mut children);

                        children.sort_unstable_by(|(a_name, _), (b_name, _)| a_name.cmp(b_name));
                        Ok::<_, MapacheError>((children, skipped))
                    })
                    .await
                    .map_err(|e| MapacheError::Internal(format!("directory scanning panicked: {}", e)))?;

                    match children_res {
                        Ok((children, skipped)) => {
                            if skipped > 0
                                && let Some(skipped_items) = &state.skipped_items
                            {
                                skipped_items.fetch_add(skipped, AtomicOrdering::Relaxed);
                            }
                            // Only successfully stated children count towards the
                            // tree's expected size; failed ones are yielded as
                            // per-path errors and skipped by the consumer, so they
                            // never reach the tree serializer.
                            num_children = children
                                .iter()
                                .filter(|(_, child_res)| child_res.is_ok())
                                .count();
                            tracing::trace!(target: "fs", "Directory {:?} scanned: {} children ({} failed to stat)", path, num_children, children.len() - num_children);
                            // Yield the directory node NOW.
                            if !children.is_empty() {
                                let shared_parent = Arc::new(path.clone());
                                // Push children to the stack in reverse order (stack
                                // pops in forward order). Stat failures keep their
                                // error payload so they surface as per-path errors.
                                for (child_name, child_res) in children.into_iter().rev() {
                                    state
                                        .stack
                                        .push((shared_parent.clone(), child_name, Some(child_res)));
                                }
                            }

                            return Ok(Some((
                                (path, Ok(StreamNode { node, num_children })),
                                state,
                            )));
                        }
                        Err(e) => {
                            // The whole directory could not be read. Record it as
                            // empty (single item, never a duplicate Ok+Err path)
                            // so the snapshot degrades gracefully instead of
                            // aborting on one unreadable directory.
                            tracing::warn!(target: "fs", "Failed to scan directory {:?}: {}", path, e);
                            if let Some(skipped_items) = &state.skipped_items {
                                skipped_items.fetch_add(1, AtomicOrdering::Relaxed);
                            }
                            return Ok(Some((
                                (path, Ok(StreamNode { node, num_children: 0 })),
                                state,
                            )));
                        }
                    }
                }

                return Ok(Some(((path, Ok(StreamNode { node, num_children })), state)));
            }
            Ok(None)
        })
        .boxed()
    }
}

impl Stream for FSNodeStream {
    type Item = Result<StreamNodeInfo>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

pub(crate) fn crosses_filesystem_boundary(
    parent_device: Option<u64>,
    child_device: Option<u64>,
) -> bool {
    matches!((parent_device, child_device), (Some(parent), Some(child)) if parent != child)
}

#[cfg(test)]
mod filesystem_boundary_tests {
    use super::crosses_filesystem_boundary;

    #[test]
    fn detects_only_known_different_devices() {
        assert!(crosses_filesystem_boundary(Some(1), Some(2)));
        assert!(!crosses_filesystem_boundary(Some(1), Some(1)));
        assert!(!crosses_filesystem_boundary(None, Some(2)));
        assert!(!crosses_filesystem_boundary(Some(1), None));
    }
}

/// How to interpret top-level names of a serialized tree on Windows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SerializedPathMode {
    /// Keep drive letters as logical names relative to the snapshot root.
    /// This is what restore, filters and tree rewriting expect.
    Relative,
    /// Rebuild single-letter names as `X:\` so paths match the absolute ones
    /// produced by `FSNodeStream` when diffing a parent snapshot.
    Filesystem,
}

/// Rebuilds a path from a serialized node name.
fn join_serialized_path(parent: &Path, name: &str, mode: SerializedPathMode) -> PathBuf {
    #[cfg(windows)]
    if mode == SerializedPathMode::Filesystem
        && parent.as_os_str().is_empty()
        && name.len() == 1
        && name.chars().next().is_some_and(|c| c.is_ascii_alphabetic())
    {
        return PathBuf::from(format!("{}:\\", name));
    }
    #[cfg(not(windows))]
    let _ = mode;
    parent.join(name)
}

type PrefetchedTree = Option<oneshot::Receiver<Result<Tree>>>;
type SerializedNodeEntry = (Arc<PathBuf>, Node, PrefetchedTree);
type SerializedTreeEntry = (Arc<PathBuf>, ID, PrefetchedTree);

/// Starts a bounded subtree prefetch. Returns `None` when all prefetch slots
/// are busy, in which case the caller loads the tree on demand instead.
fn try_spawn_tree_load(
    repo: &Arc<Repository>,
    tree_id: ID,
    prefetch: &Arc<Semaphore>,
) -> Option<oneshot::Receiver<Result<Tree>>> {
    let permit = prefetch.clone().try_acquire_owned().ok()?;
    let (tx, rx) = oneshot::channel();
    let repo = repo.clone();
    tokio::spawn(async move {
        let _permit = permit;
        let _ = tx.send(Tree::load_from_repo(&repo, &tree_id).await);
    });
    Some(rx)
}

async fn resolve_tree_load(
    repo: &Arc<Repository>,
    tree_id: ID,
    prefetch: &Arc<Semaphore>,
    pending: Option<oneshot::Receiver<Result<Tree>>>,
) -> Result<Tree> {
    match pending {
        Some(rx) => rx
            .await
            .map_err(|e| MapacheError::Internal(format!("tree load task failed: {e}")))?,
        None => {
            let _permit = prefetch.clone().acquire_owned().await.map_err(|e| {
                MapacheError::Internal(format!("tree prefetch semaphore closed: {e}"))
            })?;
            Tree::load_from_repo(repo, &tree_id).await
        }
    }
}

/// A depth‑first pre‑order stream of serialized nodes from the repository.
pub struct SerializedNodeStream {
    inner: Pin<Box<dyn Stream<Item = Result<StreamNodeInfo>> + Send>>,
}

struct SerializedNodeState {
    repo: Arc<Repository>,
    /// Stack stores (shared_parent_path, Node, pending subtree load) to avoid
    /// duplicating parent PathBufs and to overlap subtree I/O with emission.
    stack: Vec<SerializedNodeEntry>,
    filter: Arc<PathFilter>,
    path_mode: SerializedPathMode,
    prefetch: Arc<Semaphore>,
}

impl SerializedNodeStream {
    pub async fn new(
        repo: Arc<Repository>,
        root_id: Option<ID>,
        base_path: PathBuf,
        include: Option<Vec<PathBuf>>,
        exclude: Option<Vec<PathBuf>>,
    ) -> Result<Self> {
        Self::new_with_mode(
            repo,
            root_id,
            base_path,
            include,
            exclude,
            SerializedPathMode::Relative,
        )
        .await
    }

    /// Builds a stream whose top-level Windows drive names are absolute paths.
    /// Only callers diffing against `FSNodeStream` need this mode.
    pub(crate) async fn new_with_mode(
        repo: Arc<Repository>,
        root_id: Option<ID>,
        base_path: PathBuf,
        include: Option<Vec<PathBuf>>,
        exclude: Option<Vec<PathBuf>>,
        path_mode: SerializedPathMode,
    ) -> Result<Self> {
        let filter = Arc::new(PathFilter::new(include, exclude));
        let prefetch = Arc::new(Semaphore::new(parallelism::plan().tree_stream_prefetch));
        let mut stack: Vec<SerializedNodeEntry> = Vec::new();

        if let Some(id) = root_id {
            let tree = Tree::load_from_repo(&repo, &id)
                .await
                .map_err(|e| MapacheError::Repo(format!("failed to load root tree {id}: {e}")))?;

            let parent = Arc::new(base_path);
            for node in tree.nodes.into_iter().rev() {
                let path = join_serialized_path(&parent, &node.name, path_mode);
                if filter.allow(&path) {
                    let pending = node
                        .tree
                        .filter(|_| !node.is_symlink())
                        .and_then(|tree_id| try_spawn_tree_load(&repo, tree_id, &prefetch));
                    stack.push((parent.clone(), node, pending));
                }
            }
        }

        let state = SerializedNodeState {
            repo,
            stack,
            filter,
            path_mode,
            prefetch,
        };

        Ok(Self {
            inner: Self::make_inner_stream(state),
        })
    }

    fn make_inner_stream(
        state: SerializedNodeState,
    ) -> Pin<Box<dyn Stream<Item = Result<StreamNodeInfo>> + Send>> {
        stream::try_unfold(state, |mut state| async move {
            while let Some((parent, node, pending)) = state.stack.pop() {
                let path = join_serialized_path(&parent, &node.name, state.path_mode);
                if !state.filter.allow(&path) {
                    continue;
                }

                let mut num_children = 0;
                // A symlink node is a leaf: its stored subtree (if any) must not
                // be re-emitted, otherwise restore would write through the
                // restored symlink and potentially escape the target root.
                if let Some(subtree_id) = node.tree
                    && !node.is_symlink()
                {
                    let subtree =
                        resolve_tree_load(&state.repo, subtree_id, &state.prefetch, pending)
                            .await?;

                    let shared_parent = Arc::new(path.clone());
                    for subnode in subtree.nodes.into_iter().rev() {
                        if state.filter.allow(&shared_parent.join(&subnode.name)) {
                            let child_pending = subnode
                                .tree
                                .filter(|_| !subnode.is_symlink())
                                .and_then(|tree_id| {
                                    try_spawn_tree_load(&state.repo, tree_id, &state.prefetch)
                                });
                            state
                                .stack
                                .push((shared_parent.clone(), subnode, child_pending));
                            num_children += 1;
                        }
                    }
                }

                return Ok(Some(((path, Ok(StreamNode { node, num_children })), state)));
            }
            Ok(None)
        })
        .boxed()
    }
}

impl Stream for SerializedNodeStream {
    type Item = Result<StreamNodeInfo>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        Pin::new(&mut self.inner).poll_next(cx)
    }
}

/// A depth‑first pre‑order stream of node differences.
pub struct NodeDiffStream<P, I>
where
    P: Stream<Item = Result<StreamNodeInfo>>,
    I: Stream<Item = Result<StreamNodeInfo>>,
{
    prev: futures::stream::Peekable<Pin<Box<P>>>,
    next: futures::stream::Peekable<Pin<Box<I>>>,
}

impl<P, I> NodeDiffStream<P, I>
where
    P: Stream<Item = Result<StreamNodeInfo>>,
    I: Stream<Item = Result<StreamNodeInfo>>,
{
    pub fn new(prev: P, next: I) -> Self {
        Self {
            prev: Box::pin(prev).peekable(),
            next: Box::pin(next).peekable(),
        }
    }

    fn with_ctx(err: MapacheError, msg: &'static str) -> MapacheError {
        let msg = format!("{}: {err}", msg);
        match err {
            MapacheError::Internal(_) => MapacheError::Internal(msg),
            other => other,
        }
    }
}

impl<P, I> Stream for NodeDiffStream<P, I>
where
    P: Stream<Item = Result<StreamNodeInfo>>,
    I: Stream<Item = Result<StreamNodeInfo>>,
{
    type Item = Result<DiffTuple>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        let this = self.as_mut().get_mut();

        // Poll both sides before returning Pending so that I/O on the slower
        // stream overlaps with the other one instead of running in lockstep.
        // A ready error is propagated without waiting for the other side.
        let p_peek = Pin::new(&mut this.prev).poll_peek(cx);
        let n_peek = Pin::new(&mut this.next).poll_peek(cx);
        let (p_peek, n_peek) = match (p_peek, n_peek) {
            (Poll::Ready(p), Poll::Ready(n)) => (p, n),
            (Poll::Ready(p_err @ Some(Err(_))), Poll::Pending) => (p_err, None),
            (Poll::Pending, Poll::Ready(n_err @ Some(Err(_)))) => (None, n_err),
            _ => return Poll::Pending,
        };

        enum PeekState {
            End,
            Err,
            Ok,
        }
        enum Comparison {
            Less,
            Equal,
            Greater,
            NotApplicable,
        }
        let peek_state = |peek: Option<&Result<StreamNodeInfo>>| match peek {
            None => PeekState::End,
            Some(Err(_)) => PeekState::Err,
            Some(Ok(_)) => PeekState::Ok,
        };
        let (p_state, n_state) = (peek_state(p_peek), peek_state(n_peek));
        let comparison = match (p_peek, n_peek) {
            (Some(Ok((path_p, _))), Some(Ok((path_n, _)))) => match path_p.cmp(path_n) {
                Ordering::Less => Comparison::Less,
                Ordering::Equal => Comparison::Equal,
                Ordering::Greater => Comparison::Greater,
            },
            _ => Comparison::NotApplicable,
        };

        match (p_state, n_state, comparison) {
            (PeekState::End, PeekState::End, _) => Poll::Ready(None),

            // prev errored: consume it and return error
            (PeekState::Err, _, _) => {
                let item = futures::ready!(Pin::new(&mut this.prev).poll_next(cx));
                let err = match item {
                    Some(Err(e)) => e,
                    _ => {
                        return Poll::Ready(Some(Err(MapacheError::Internal(
                            "stream state inconsistency in 'previous' stream".to_string(),
                        ))));
                    }
                };
                Poll::Ready(Some(Err(Self::with_ctx(err, "error in 'previous' stream"))))
            }

            // next errored: consume it and return error
            (_, PeekState::Err, _) => {
                let item = futures::ready!(Pin::new(&mut this.next).poll_next(cx));
                let err = match item {
                    Some(Err(e)) => e,
                    _ => {
                        return Poll::Ready(Some(Err(MapacheError::Internal(
                            "stream state inconsistency in 'next' stream".to_string(),
                        ))));
                    }
                };
                Poll::Ready(Some(Err(Self::with_ctx(err, "error in 'next' stream"))))
            }

            // both Ok: compare paths
            (PeekState::Ok, PeekState::Ok, comparison) => match comparison {
                Comparison::Less => {
                    let item = futures::ready!(Pin::new(&mut this.prev).poll_next(cx));
                    let (path, node_res) = match item {
                        Some(Ok(t)) => t,
                        _ => {
                            return Poll::Ready(Some(Err(MapacheError::Internal(
                                "stream state inconsistency in 'previous' stream".to_string(),
                            ))));
                        }
                    };
                    Poll::Ready(Some(Ok((path, Some(node_res), None, NodeDiff::Deleted))))
                }
                Comparison::Greater => {
                    let item = futures::ready!(Pin::new(&mut this.next).poll_next(cx));
                    let (path, node_res) = match item {
                        Some(Ok(t)) => t,
                        _ => {
                            return Poll::Ready(Some(Err(MapacheError::Internal(
                                "stream state inconsistency in 'next' stream".to_string(),
                            ))));
                        }
                    };
                    Poll::Ready(Some(Ok((path, None, Some(node_res), NodeDiff::New))))
                }
                Comparison::Equal => {
                    let p_item = futures::ready!(Pin::new(&mut this.prev).poll_next(cx));
                    let n_item = futures::ready!(Pin::new(&mut this.next).poll_next(cx));

                    let (path, node_p_res) = match p_item {
                        Some(Ok(t)) => t,
                        _ => {
                            return Poll::Ready(Some(Err(MapacheError::Internal(
                                "stream state inconsistency in 'previous' stream".to_string(),
                            ))));
                        }
                    };
                    let (_, node_n_res) = match n_item {
                        Some(Ok(t)) => t,
                        _ => {
                            return Poll::Ready(Some(Err(MapacheError::Internal(
                                "stream state inconsistency in 'next' stream".to_string(),
                            ))));
                        }
                    };

                    let diff = match (&node_p_res, &node_n_res) {
                        (Ok(node_p), Ok(node_n)) => {
                            if node_p.node.is_modified_hint(&node_n.node) {
                                NodeDiff::Changed
                            } else {
                                NodeDiff::Unchanged
                            }
                        }
                        _ => NodeDiff::Changed,
                    };

                    Poll::Ready(Some(Ok((path, Some(node_p_res), Some(node_n_res), diff))))
                }
                Comparison::NotApplicable => Poll::Ready(Some(Err(MapacheError::Internal(
                    "stream state inconsistency while comparing 'previous' and 'next'".to_string(),
                )))),
            },

            // only prev left
            (PeekState::Ok, PeekState::End, _) => {
                let item = futures::ready!(Pin::new(&mut this.prev).poll_next(cx));
                let (path, node_res) = match item {
                    Some(Ok(t)) => t,
                    _ => {
                        return Poll::Ready(Some(Err(MapacheError::Internal(
                            "stream state inconsistency in 'previous' stream".to_string(),
                        ))));
                    }
                };
                Poll::Ready(Some(Ok((path, Some(node_res), None, NodeDiff::Deleted))))
            }

            // only next left
            (PeekState::End, PeekState::Ok, _) => {
                let item = futures::ready!(Pin::new(&mut this.next).poll_next(cx));
                let (path, node_res) = match item {
                    Some(Ok(t)) => t,
                    _ => {
                        return Poll::Ready(Some(Err(MapacheError::Internal(
                            "stream state inconsistency in 'next' stream".to_string(),
                        ))));
                    }
                };
                Poll::Ready(Some(Ok((path, None, Some(node_res), NodeDiff::New))))
            }
        }
    }
}

pub type DiffTuple = (
    PathBuf,
    Option<Result<StreamNode>>,
    Option<Result<StreamNode>>,
    NodeDiff,
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeDiff {
    New,
    Deleted,
    Changed,
    Unchanged,
}

/// Convenience factory: returns a lazy diff stream from two tree IDs.
///
/// The caller can consume it lazily (streaming, O(1) memory)
/// or collect it into a `Vec` when random access is needed.
pub async fn create_diff_stream(
    repo: Arc<Repository>,
    src_tree: ID,
    tgt_tree: ID,
) -> Result<NodeDiffStream<SerializedNodeStream, SerializedNodeStream>> {
    let src =
        SerializedNodeStream::new(repo.clone(), Some(src_tree), PathBuf::new(), None, None).await?;
    let tgt = SerializedNodeStream::new(repo, Some(tgt_tree), PathBuf::new(), None, None).await?;
    Ok(NodeDiffStream::new(src, tgt))
}

/// The internal state of the serialized tree stream.
struct SerializedTreeState {
    repo: Arc<Repository>,
    stack: Vec<SerializedTreeEntry>,
    filter: Arc<PathFilter>,
    prefetch: Arc<Semaphore>,
}

type SerializedTreeStreamInner = Pin<Box<dyn Stream<Item = Result<(PathBuf, Tree)>> + Send>>;
type PendingLoad = Option<BoxFuture<'static, Result<(usize, Vec<u8>)>>>;

/// A depth‑first pre‑order stream of serialized trees.
pub struct SerializedTreeStream {
    inner: SerializedTreeStreamInner,
}

impl SerializedTreeStream {
    pub async fn new(
        repo: Arc<Repository>,
        root_id: &ID,
        base_path: PathBuf,
        include: Option<Vec<PathBuf>>,
        exclude: Option<Vec<PathBuf>>,
    ) -> Result<Self> {
        let filter = Arc::new(PathFilter::new(include, exclude));
        let prefetch = Arc::new(Semaphore::new(parallelism::plan().tree_stream_prefetch));
        let root_path = Arc::new(base_path);
        let pending = try_spawn_tree_load(&repo, *root_id, &prefetch);
        let stack = vec![(root_path, *root_id, pending)];

        let state = SerializedTreeState {
            repo,
            stack,
            filter,
            prefetch,
        };

        Ok(Self {
            inner: Self::make_inner_stream(state),
        })
    }

    fn make_inner_stream(state: SerializedTreeState) -> SerializedTreeStreamInner {
        stream::try_unfold(state, |mut state| async move {
            while let Some((current_path, tree_id, pending)) = state.stack.pop() {
                // Skip if filter doesn't allow this branch
                if !state.filter.allow(&current_path) {
                    continue;
                }

                // Load (or await the prefetched) tree from the repository.
                let tree =
                    resolve_tree_load(&state.repo, tree_id, &state.prefetch, pending).await?;

                // Push children (dirs only) to the stack in reverse order,
                // starting their prefetch if a slot is available. This ensures
                // lexicographical pre-order traversal.
                let shared_parent = Arc::new((*current_path).clone());
                for node in tree.nodes.iter().rev() {
                    if node.is_dir()
                        && let Some(subtree_id) = &node.tree
                    {
                        let child_path = shared_parent.join(&node.name);

                        if state.filter.allow(&child_path) {
                            let child_pending =
                                try_spawn_tree_load(&state.repo, *subtree_id, &state.prefetch);
                            state
                                .stack
                                .push((Arc::new(child_path), *subtree_id, child_pending));
                        }
                    }
                }

                return Ok(Some((((*current_path).clone(), tree), state)));
            }
            Ok(None)
        })
        .boxed()
    }
}

impl Stream for SerializedTreeStream {
    type Item = Result<(PathBuf, Tree)>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Option<Self::Item>> {
        self.inner.poll_next_unpin(cx)
    }
}

/// A streaming reader over a node’s serialized data from the repository.
pub struct SerializedNodeDataReader {
    repo: Arc<Repository>,

    blob_ids: Vec<ID>,

    /// Total length at the start of each blob
    blob_prefix: Vec<u64>,
    total_length: u64,

    /// Global position across the whole virtual file.
    pos: u64,

    /// Cache of the currently loaded blob.
    current_blob_idx: usize,
    current_blob: Vec<u8>,
    pending_load: PendingLoad,
}

impl SerializedNodeDataReader {
    pub async fn new(repo: Arc<Repository>, node: &Node) -> Result<Self> {
        let blobs = node
            .blobs
            .as_ref()
            .ok_or_else(|| MapacheError::Integrity("node has no blobs".to_string()))?;
        let index = repo.index();
        let mut prefix = vec![0];
        let mut acc = 0u64;

        for id in blobs {
            let entry = index.get(id).await?.ok_or(MapacheError::NotInIndex(*id))?;
            acc += entry.raw_length as u64;
            prefix.push(acc);
        }

        Ok(Self {
            repo,
            blob_ids: blobs.clone(),
            blob_prefix: prefix,
            total_length: acc,
            pos: 0,
            current_blob_idx: usize::MAX,
            current_blob: Vec::new(),
            pending_load: None,
        })
    }

    fn blob_at(&self, pos: u64) -> usize {
        match self.blob_prefix.binary_search(&pos) {
            Ok(i) => i,
            Err(0) => 0,
            Err(i) => i - 1,
        }
    }
}

impl AsyncRead for SerializedNodeDataReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.pos >= self.total_length || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }

        let target_idx = self.blob_at(self.pos);

        if self.current_blob_idx != target_idx {
            if self.pending_load.is_none() {
                let repo = self.repo.clone();
                let blob_id = self.blob_ids[target_idx];
                self.pending_load = Some(Box::pin(async move {
                    let data = repo.load_blob(&blob_id).await?;
                    Ok((target_idx, data))
                }));
            }

            if let Some(ref mut fut) = self.pending_load {
                match fut.as_mut().poll(cx) {
                    Poll::Ready(Ok((idx, data))) => {
                        self.current_blob = data;
                        self.current_blob_idx = idx;
                        self.pending_load = None;
                    }
                    Poll::Ready(Err(e)) => {
                        return Poll::Ready(Err(std::io::Error::other(e)));
                    }
                    Poll::Pending => return Poll::Pending,
                }
            }
        }

        let blob_start = self.blob_prefix[self.current_blob_idx];
        let offset = (self.pos - blob_start) as usize;
        let to_copy = (self.current_blob.len() - offset).min(buf.remaining());

        buf.put_slice(&self.current_blob[offset..offset + to_copy]);
        self.pos += to_copy as u64;

        Poll::Ready(Ok(()))
    }
}

pub async fn find_serialized_node(
    repo: &Repository,
    base_tree_id: &ID,
    path: &Path,
) -> Result<Option<Node>> {
    if path.as_os_str().is_empty() {
        return Ok(None);
    }

    let mut current_tree_id: ID = *base_tree_id;
    let mut components = path.components().peekable();

    while let Some(component) = components.next() {
        let name = component.as_os_str().to_str().ok_or_else(|| {
            MapacheError::Format(format!(
                "path component contains invalid UTF-8: {component:?}"
            ))
        })?;

        let tree = Tree::load_from_repo(repo, &current_tree_id).await?;

        match tree.nodes.binary_search_by(|n| n.name.as_str().cmp(name)) {
            Ok(idx) => {
                let node = &tree.nodes[idx];
                if components.peek().is_none() {
                    return Ok(Some(node.clone()));
                } else {
                    current_tree_id = node.tree.ok_or_else(|| {
                        MapacheError::Integrity(format!(
                            "path component '{name}' is not a directory in tree {current_tree_id}"
                        ))
                    })?;
                }
            }
            Err(_) => return Ok(None),
        }
    }

    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::path::{Path, PathBuf};

    use futures::StreamExt; // for collect(), boxed_local()

    use crate::{common::error::Result, fs::scanner, ui::events::noop_sender};
    use tempfile::tempdir;

    use super::*;

    // Create a filesystem tree for testing. root should be the path to a temporary folder
    fn create_tree(root: &Path) -> Result<()> {
        // dir_a
        // |____ dir0
        // |____ dir1
        // |____ dir2
        // |      |____ file1
        // |____ file0
        //
        // dir_b
        // |____ file2

        std::fs::create_dir_all(root.join("dir_a").join("dir0"))?;
        std::fs::create_dir_all(root.join("dir_a").join("dir1"))?;
        std::fs::File::create(root.join("dir_a").join("file0"))?;
        std::fs::create_dir_all(root.join("dir_a").join("dir2"))?;
        std::fs::File::create(root.join("dir_a").join("dir2").join("file1"))?;
        std::fs::create_dir(root.join("dir_b"))?;
        std::fs::File::create(root.join("dir_b").join("file2"))?;

        Ok(())
    }

    #[test]
    fn test_scanner_counts_items_and_bytes() -> Result<()> {
        let temp_dir = tempdir()?;
        let root = temp_dir.path();
        create_tree(root)?;
        std::fs::write(root.join("dir_a/file0"), b"abc")?;
        std::fs::write(root.join("dir_b/file2"), b"12345")?;

        for one_file_system in [false, true] {
            for exclude in [false, true] {
                let excluded_paths = if exclude {
                    vec![root.join("dir_a")]
                } else {
                    Vec::new()
                };
                let stats = scanner::scan_directories(
                    &[root.to_path_buf()],
                    Arc::new(PathFilter::new(None, Some(excluded_paths))),
                    &WalkOptions::default(),
                    one_file_system,
                    &noop_sender(),
                    || false,
                );

                let expected_items = if exclude { 3 } else { 9 };
                assert_eq!(stats.total_items, expected_items);
                assert_eq!(stats.total_bytes, if exclude { 5 } else { 8 });
            }
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_fs_node_stream_progress_counts_source_items_only() -> Result<()> {
        let temp_dir = tempdir()?;
        let root = temp_dir.path();
        create_tree(root)?;
        std::fs::write(root.join("dir_a/file0"), b"abc")?;
        std::fs::write(root.join("dir_b/file2"), b"12345")?;

        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let events_for_sender = events.clone();
        let event_sender: EventSender = Arc::new(move |event| {
            events_for_sender.lock().unwrap().push(event);
        });
        let fs_stream = FSNodeStream::from_paths_with_progress(
            vec![root.join("dir_a/file0"), root.join("dir_b/file2")],
            Vec::new(),
            false,
            event_sender,
        )
        .await?;
        let nodes: Vec<_> = fs_stream.collect().await;
        assert!(nodes.iter().all(Result::is_ok));

        let events = events.lock().unwrap();
        assert!(matches!(
            events.first(),
            Some(Event::Backup(BackupEvent::ScanStarted))
        ));

        let progress_totals = events
            .iter()
            .filter_map(|event| match event {
                Event::Backup(BackupEvent::ScanProgress { items, bytes }) => Some((*items, *bytes)),
                _ => None,
            })
            .fold((0, 0), |(items, bytes), (item_delta, byte_delta)| {
                (items + item_delta, bytes + byte_delta)
            });
        let finished_totals = events
            .iter()
            .find_map(|event| match event {
                Event::Backup(BackupEvent::ScanFinished {
                    total_items,
                    total_bytes,
                }) => Some((*total_items, *total_bytes)),
                _ => None,
            })
            .expect("scan should finish");

        assert_eq!(progress_totals, (2, 8));
        assert_eq!(finished_totals, progress_totals);
        Ok(())
    }

    #[test]
    fn tree_deserialization_rejects_path_traversal_names() {
        for name in ["../escape", "dir/file", "/absolute", ""] {
            let encoded = serde_json::json!({
                "nodes": [{ "name": name }]
            });
            let result = serde_json::from_value::<Tree>(encoded);
            assert!(result.is_err(), "accepted unsafe tree node name {name:?}");
        }
    }

    #[cfg(windows)]
    #[test]
    fn serialized_drive_names_are_relative_unless_matching_filesystem_paths() {
        // Snapshots spanning several drives store the drive letters as
        // single-component names under an empty root. Restore keeps them
        // relative to the target; only parent diffing needs `X:\` to match
        // the absolute paths produced by FSNodeStream.
        assert_eq!(
            join_serialized_path(Path::new(""), "C", SerializedPathMode::Relative),
            PathBuf::from("C")
        );
        assert_eq!(
            join_serialized_path(Path::new(""), "C", SerializedPathMode::Filesystem),
            PathBuf::from(r"C:\")
        );
        assert_eq!(
            join_serialized_path(Path::new(""), "d", SerializedPathMode::Filesystem),
            PathBuf::from(r"d:\")
        );
        // Only single letters under the empty root are drive prefixes.
        assert_eq!(
            join_serialized_path(Path::new(""), "CD", SerializedPathMode::Filesystem),
            PathBuf::from("CD")
        );
        assert_eq!(
            join_serialized_path(Path::new(r"C:\"), "Users", SerializedPathMode::Filesystem),
            PathBuf::from(r"C:\Users")
        );
    }

    #[tokio::test]
    async fn test_fs_node_stream_with_root() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        let nodes: Vec<Result<(PathBuf, Result<StreamNode>)>> =
            FSNodeStream::from_paths(vec![tmp_path.join("dir_a")], Vec::new(), false)
                .await?
                .collect()
                .await;

        assert_eq!(nodes.len(), 6);
        assert_eq!(nodes[0].as_ref().unwrap().0, tmp_path.join("dir_a"));
        assert!(nodes[0].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[1].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir0")
        );
        assert!(nodes[1].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[2].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir1")
        );
        assert!(nodes[2].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[3].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2")
        );
        assert!(nodes[3].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[4].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2").join("file1")
        );
        assert!(nodes[4].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[5].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("file0")
        );
        assert!(nodes[5].as_ref().unwrap().1.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn test_fs_node_stream_with_many_roots() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        let nodes: Vec<Result<(PathBuf, Result<StreamNode>)>> = FSNodeStream::from_paths(
            vec![tmp_path.join("dir_a"), tmp_path.join("dir_b")],
            Vec::new(),
            false,
        )
        .await?
        .collect()
        .await;

        assert_eq!(nodes.len(), 8);
        assert_eq!(nodes[0].as_ref().unwrap().0, tmp_path.join("dir_a"));
        assert!(nodes[0].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[1].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir0")
        );
        assert!(nodes[1].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[2].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir1")
        );
        assert!(nodes[2].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[3].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2")
        );
        assert!(nodes[3].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[4].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2").join("file1")
        );
        assert!(nodes[4].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[5].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("file0")
        );
        assert!(nodes[5].as_ref().unwrap().1.is_ok());
        assert_eq!(nodes[6].as_ref().unwrap().0, tmp_path.join("dir_b"));
        assert!(nodes[6].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[7].as_ref().unwrap().0,
            tmp_path.join("dir_b").join("file2")
        );
        assert!(nodes[7].as_ref().unwrap().1.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn test_fs_node_stream_with_intermediate_paths() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        let nodes: Vec<Result<(PathBuf, Result<StreamNode>)>> = FSNodeStream::from_paths(
            vec![
                tmp_path.join("dir_a").join("file0"),
                tmp_path.join("dir_a").join("dir2").join("file1"),
            ],
            Vec::new(),
            false,
        )
        .await?
        .collect()
        .await;

        assert_eq!(nodes.len(), 3);
        assert_eq!(
            nodes[0].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2")
        );
        assert!(nodes[0].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[1].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2").join("file1")
        );
        assert!(nodes[1].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[2].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("file0")
        );
        assert!(nodes[2].as_ref().unwrap().1.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn test_diff_different_trees() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        // Box the streams so they satisfy NodeDiffStream's `Unpin` bounds.
        let dir_a = FSNodeStream::from_paths(vec![tmp_path.join("dir_a")], Vec::new(), false)
            .await?
            .boxed_local();

        let dir_b = FSNodeStream::from_paths(vec![tmp_path.join("dir_b")], Vec::new(), false)
            .await?
            .boxed_local();

        let diffs: Vec<Result<DiffTuple>> = NodeDiffStream::new(dir_a, dir_b).collect().await;

        assert_eq!(diffs.len(), 8);
        assert_eq!(diffs[0].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[1].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[2].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[3].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[4].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[5].as_ref().unwrap().3, NodeDiff::Deleted);
        assert_eq!(diffs[6].as_ref().unwrap().3, NodeDiff::New);
        assert_eq!(diffs[7].as_ref().unwrap().3, NodeDiff::New);

        Ok(())
    }

    #[tokio::test]
    async fn test_diff_same_tree() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        let dir_a1 = FSNodeStream::from_paths(vec![tmp_path.join("dir_a")], Vec::new(), false)
            .await?
            .boxed_local();

        let dir_a2 = FSNodeStream::from_paths(vec![tmp_path.join("dir_a")], Vec::new(), false)
            .await?
            .boxed_local();

        let diffs: Vec<Result<DiffTuple>> = NodeDiffStream::new(dir_a1, dir_a2).collect().await;

        assert_eq!(diffs.len(), 6);
        assert_eq!(diffs[0].as_ref().unwrap().3, NodeDiff::Unchanged);
        assert_eq!(diffs[1].as_ref().unwrap().3, NodeDiff::Unchanged);
        assert_eq!(diffs[2].as_ref().unwrap().3, NodeDiff::Unchanged);
        assert_eq!(diffs[3].as_ref().unwrap().3, NodeDiff::Unchanged);
        assert_eq!(diffs[4].as_ref().unwrap().3, NodeDiff::Unchanged);
        assert_eq!(diffs[5].as_ref().unwrap().3, NodeDiff::Unchanged);

        Ok(())
    }

    #[tokio::test]
    async fn test_diff_polls_both_streams_while_one_is_pending() {
        use std::sync::{
            Arc,
            atomic::{AtomicUsize, Ordering as AtomicOrdering},
        };

        let next_polls = Arc::new(AtomicUsize::new(0));
        let polls = next_polls.clone();
        let next = futures::stream::poll_fn(move |_cx| {
            polls.fetch_add(1, AtomicOrdering::SeqCst);
            Poll::Ready(Some(Ok((
                PathBuf::from("a"),
                Ok(StreamNode {
                    node: Node::default(),
                    num_children: 0,
                }),
            ))))
        });
        let prev = futures::stream::poll_fn(|cx| {
            cx.waker().wake_by_ref();
            Poll::<Option<Result<StreamNodeInfo>>>::Pending
        });

        let mut diff = NodeDiffStream::new(prev, next);
        assert!(futures::poll!(diff.next()).is_pending());
        assert!(next_polls.load(AtomicOrdering::SeqCst) >= 1);
    }

    #[tokio::test]
    async fn test_fs_node_stream_with_exclude_paths() -> Result<()> {
        let temp_dir = tempdir()?;
        let tmp_path = temp_dir.path();
        create_tree(tmp_path)?;

        let nodes: Vec<Result<(PathBuf, Result<StreamNode>)>> = FSNodeStream::from_paths(
            vec![tmp_path.join("dir_a"), tmp_path.join("dir_b")],
            vec![tmp_path.join("dir_b")],
            false,
        )
        .await?
        .collect()
        .await;

        assert_eq!(nodes.len(), 6);
        assert_eq!(nodes[0].as_ref().unwrap().0, tmp_path.join("dir_a"));
        assert!(nodes[0].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[1].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir0")
        );
        assert!(nodes[1].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[2].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir1")
        );
        assert!(nodes[2].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[3].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2")
        );
        assert!(nodes[3].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[4].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("dir2").join("file1")
        );
        assert!(nodes[4].as_ref().unwrap().1.is_ok());
        assert_eq!(
            nodes[5].as_ref().unwrap().0,
            tmp_path.join("dir_a").join("file0")
        );
        assert!(nodes[5].as_ref().unwrap().1.is_ok());

        Ok(())
    }
}
