use std::{
    ffi::OsStr,
    io::IoSlice,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::SystemTime,
};

use fuser::{
    Config, Errno, FileHandle, Filesystem, FopenFlags, Generation, INodeNo, KernelConfig,
    LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry, ReplyOpen,
    Request, SessionACL,
};
use futures::StreamExt;
use parking_lot::RwLock;

use crate::{
    common::{
        ID,
        error::{MapacheError, Result},
        time::DateTime,
        traits::BlobLoader,
    },
    fs::node::NodeType,
    mount::fuse::{
        cache::{BlobCache, TreeCache},
        stash::{NodeKind, Stash, TTL, node_to_fileattr},
    },
    repository::{
        repo::Repository,
        snapshot::{Snapshot, SnapshotStream},
    },
    ui, utils,
};

/// A virtual filesystem that uses FUSE to mount the repository snapshots
/// in a mountpoint in the host OS.
pub struct MapacheFS<L: BlobLoader + ?Sized> {
    repo: Option<Arc<Repository>>, // Optional, for repo-specific features like snapshots
    stash: RwLock<Stash>,
    tree_cache: TreeCache<L>,
    blob_cache: BlobCache<L>,
    metadata_only: bool, // Do not load file contents.
    rt_handle: tokio::runtime::Handle,
    archive_root_tree: Option<ID>, // For archive mounting
    /// Set once fuser calls `init`, meaning the mount is live. Used to avoid
    /// unmounting an unrelated filesystem when `fuser::mount` fails before the
    /// mount is established.
    initialized: Arc<AtomicBool>,
}

pub struct MountOptions {
    pub allow_other: bool,
    pub metadata_only: bool,
    pub data_cache_size: u64,
    pub created_time: DateTime,
}

/// A slice of a cached blob that contributes to a file read.
struct ReadPart {
    data: Arc<Vec<u8>>,
    start: usize,
    end: usize,
}

impl MapacheFS<dyn BlobLoader> {
    /// Mounts a `BlobLoader` in `mountpoint`
    pub fn mount<L>(
        loader: Arc<L>,
        repo: Option<Arc<Repository>>,
        archive_root_tree: Option<ID>,
        mountpoint: &Path,
        options: MountOptions,
    ) -> Result<()>
    where
        L: BlobLoader + ?Sized + 'static,
    {
        tracing::info!(target: "fuse", "Mounting loader at {:?}", mountpoint);

        let stash = Stash::new(SystemTime::try_from(&options.created_time)?);
        let rt_handle = tokio::runtime::Handle::current();

        let tree_cache = TreeCache::new(loader.clone(), 512);
        let blob_cache = BlobCache::new(loader.clone(), options.data_cache_size);
        let initialized = Arc::new(AtomicBool::new(false));

        let filesystem: MapacheFS<L> = MapacheFS {
            repo,
            stash: RwLock::new(stash),
            tree_cache,
            blob_cache,
            metadata_only: options.metadata_only,
            rt_handle,
            archive_root_tree,
            initialized: Arc::clone(&initialized),
        };

        let mut config = Config::default();
        config.mount_options = vec![
            MountOption::RO,
            MountOption::CUSTOM("nodev".to_string()),
            MountOption::CUSTOM("nosuid".to_string()),
            MountOption::CUSTOM("noexec".to_string()),
        ];
        config.acl = if options.allow_other {
            SessionACL::All
        } else {
            SessionACL::Owner
        };
        // The handlers below call `rt_handle.block_on`, so the runtime captured
        // by `mount` must be multi-threaded when `n_threads` is above one. All
        // mount entry points run on the CLI's `new_multi_thread` runtime.
        //
        // Multiple event loops are only supported on Linux and macOS.
        #[cfg(any(target_os = "linux", target_os = "macos"))]
        {
            config.n_threads = Some(crate::common::parallelism::plan().fuse_threads);
        }
        #[cfg(not(any(target_os = "linux", target_os = "macos")))]
        {
            config.n_threads = Some(1);
        }
        tracing::debug!(
            target: "fuse",
            "Using {:?} FUSE event loop(s)",
            config.n_threads
        );
        config.clone_fd = false;

        tracing::debug!(target: "fuse", "Starting FUSE session at {:?}", mountpoint);
        if let Err(e) = fuser::mount(filesystem, mountpoint, &config) {
            // `fuser::mount` also fails before establishing the mount. Only try to
            // unmount if fuser got as far as calling `init`; otherwise `umount`
            // could unmount an unrelated filesystem already at this path.
            if initialized.load(Ordering::SeqCst)
                && let Err(unmount_err) = Self::unmount(mountpoint)
            {
                tracing::warn!(target: "fuse", "Failed to unmount after mount error: {unmount_err}");
            }
            return Err(MapacheError::Fuse(format!("{e}")));
        }

        Ok(())
    }

    /// Unmounts the filesystem from `mountpoint`
    pub fn unmount(mountpoint: &Path) -> Result<()> {
        tracing::info!(target: "fuse", "Unmounting {:?}", mountpoint);
        #[cfg(target_os = "linux")]
        let mut cmd = if std::path::Path::new("/usr/bin/fusermount").exists() {
            std::process::Command::new("/usr/bin/fusermount")
        } else if std::path::Path::new("/usr/bin/fusermount3").exists() {
            std::process::Command::new("/usr/bin/fusermount3")
        } else {
            std::process::Command::new("fusermount")
        };
        #[cfg(target_os = "linux")]
        cmd.arg("-u");

        #[cfg(target_os = "macos")]
        let mut cmd = std::process::Command::new("/usr/sbin/umount");

        let output = cmd.arg(mountpoint).output().map_err(|e| {
            MapacheError::Fuse(format!("failed to unmount {}: {e}", mountpoint.display()))
        })?;

        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);
            return Err(MapacheError::Fuse(format!(
                "failed to unmount {}: {}",
                mountpoint.display(),
                stderr.trim()
            )));
        }

        Ok(())
    }
}

impl<L: BlobLoader + ?Sized> MapacheFS<L> {
    async fn ensure_loaded(&self, ino: INodeNo) -> Result<()> {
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
                                tracing::error!(target: "fuse", "Directory node '{}' is missing tree ID -- skipping", n.name);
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

    /// Reads `size` bytes at `offset`, returning the cached blob slices that
    /// cover the range in order. The caller can hand these to the kernel with
    /// `ReplyData::data_vectored` without joining them into one buffer.
    async fn read_parts(&self, ino: INodeNo, offset: u64, size: u32) -> Result<Vec<ReadPart>> {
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
        let known_lengths = {
            let mut lens = Vec::with_capacity(blobs.len());
            let mut all_known = true;
            for blob_id in &blobs {
                match self.blob_cache.blob_len(blob_id).await? {
                    Some(len) => lens.push(len),
                    None => {
                        all_known = false;
                        break;
                    }
                }
            }
            if all_known { Some(lens) } else { None }
        };

        if let Some(lengths) = known_lengths {
            // Binary search for the first blob that can intersect the
            // requested range, using cumulative file offsets.
            let mut prefix = Vec::with_capacity(lengths.len() + 1);
            prefix.push(0u64);
            for len in &lengths {
                prefix.push(prefix[prefix.len() - 1].saturating_add(*len));
            }
            let start_blob = prefix
                .partition_point(|&start| start <= offset)
                .saturating_sub(1);
            file_pos = prefix[start_blob];

            for (blob_id, blob_len) in blobs.iter().zip(lengths.iter()).skip(start_blob) {
                if remaining_size == 0 {
                    break;
                }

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

impl<L: BlobLoader + ?Sized + 'static> Filesystem for MapacheFS<L> {
    fn init(
        &mut self,
        _req: &Request,
        _config: &mut KernelConfig,
    ) -> std::result::Result<(), std::io::Error> {
        // fuser asks Linux for FUSE_ASYNC_DIO and FUSE_SETXATTR_EXT by
        // default. We leave those defaults alone: this mount is read-only and
        // `read()` is stateless (it replies by offset), so large direct reads
        // arriving together or out of order are safe. If a future change adds
        // write state, opt out with `_config.remove_capabilities(
        // InitFlags::FUSE_ASYNC_DIO)`.
        tracing::debug!(target: "fuse", "FUSE filesystem initialized");
        self.initialized.store(true, Ordering::SeqCst);
        self.rt_handle.block_on(async {
            if let Some(root_tree_id) = self.archive_root_tree {
                // For archives, we mount the tree directly at the root
                tracing::debug!(target: "fuse", "Mounting archive root tree: {}", root_tree_id.to_short_hex(8));
                let mut stash = self.stash.write();
                stash.upgrade_root_to_lazy_dir(root_tree_id);
                return;
            }

            // For repositories, we use the standard snapshots structure
            if let Some(repo) = &self.repo {
                tracing::debug!(target: "fuse", "Loading snapshots for FUSE mount");
                const DATE_FORMAT_STR: &str = "%Y-%m-%d %H:%M:%S %:z";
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
                let snapshots_ino = stash.add_dir(INodeNo::ROOT, String::from("snapshots"));

                // ids
                let ids_ino = stash.add_dir(snapshots_ino, String::from("ids"));

                for (id, snapshot) in &snapshots {
                    stash.add_snapshot_dir(ids_ino, id.to_hex(), snapshot.tree);
                }

                // by_date
                let by_date_ino = stash.add_dir(snapshots_ino, String::from("by_date"));
                for (id, snapshot) in &snapshots {
                    let name = format!(
                        "{} - {}",
                        utils::pretty_print_timestamp(&snapshot.timestamp, Some(DATE_FORMAT_STR)),
                        id.to_short_hex(4)
                    );
                    let target = format!("../ids/{}", id.to_hex());
                    stash.add_symlink(by_date_ino, name.clone(), target);
                }

                if !snapshots.is_empty() {
                    let (latest_id, latest_snapshot) = snapshots.last().expect("snapshots is non-empty (guarded by is_empty check)").clone();
                    stash.add_symlink(ids_ino, String::from("latest"), latest_id.to_hex());
                    let by_date_name = format!(
                        "{} - {}",
                        utils::pretty_print_timestamp(
                            &latest_snapshot.timestamp,
                            Some(DATE_FORMAT_STR)
                        ),
                        latest_id.to_short_hex(4)
                    );
                    stash.add_symlink(by_date_ino, String::from("latest"), by_date_name);
                }
            }
        });

        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let name_str = name.to_string_lossy().to_string();
        tracing::debug!(target: "fuse", "LOOKUP parent={}, name={}", parent.0, name_str);

        if let Some(attr) = self.stash.read().get_attr_by_name(parent, &name_str) {
            return reply.entry(&TTL, &attr, Generation(0));
        }

        let result: std::result::Result<Option<fuser::FileAttr>, MapacheError> =
            self.rt_handle.block_on(async {
                self.ensure_loaded(parent).await?;
                Ok(self.stash.read().get_attr_by_name(parent, &name_str))
            });

        match result {
            Ok(Some(attr)) => reply.entry(&TTL, &attr, Generation(0)),
            _ => {
                tracing::debug!(target: "fuse", "LOOKUP failed: not found");
                reply.error(Errno::ENOENT)
            }
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        tracing::trace!(target: "fuse", "GETATTR ino={}", ino.0);
        match self.stash.read().get_attr(ino) {
            None => reply.error(Errno::ENOENT),
            Some(attr) => reply.attr(&TTL, &attr),
        }
    }

    fn readdir(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        mut reply: ReplyDirectory,
    ) {
        tracing::debug!(target: "fuse", "READDIR ino={}, offset={}", ino.0, offset);
        let entries = self.rt_handle.block_on(async {
            if let Err(e) = self.ensure_loaded(ino).await {
                tracing::error!(target: "fuse", "Failed to load directory {}: {}", ino.0, e);
                return None;
            }
            Some(self.stash.read().read_dir(ino, offset))
        });

        let entries = match entries {
            Some(entries) => entries,
            None => {
                reply.error(Errno::EIO);
                return;
            }
        };

        for (i, (child_ino, file_type, name)) in entries.into_iter().enumerate() {
            let next_offset = offset + (i as u64) + 1;
            if reply.add(child_ino, next_offset, file_type, name) {
                break;
            }
        }
        reply.ok();
    }

    fn open(
        &self,
        _req: &Request,
        ino: INodeNo,
        _flags: OpenFlags,
        _kill_suid_gid: bool,
        reply: ReplyOpen,
    ) {
        tracing::debug!(target: "fuse", "OPEN ino={}", ino.0);
        // `kill_suid_gid` only matters for writes; this mount is read-only.
        match self.stash.read().get_attr(ino) {
            Some(attr) if attr.kind == fuser::FileType::RegularFile => {
                if self.metadata_only {
                    reply.error(Errno::EACCES);
                } else {
                    reply.opened(FileHandle(ino.into()), FopenFlags::empty());
                }
            }
            Some(_) => reply.error(Errno::EACCES),
            None => reply.error(Errno::ENOENT),
        }
    }

    fn read(
        &self,
        _req: &Request,
        ino: INodeNo,
        _fh: FileHandle,
        offset: u64,
        size: u32,
        _flags: OpenFlags,
        _lock_owner: Option<LockOwner>,
        reply: ReplyData,
    ) {
        tracing::trace!(target: "fuse", "READ ino={}, offset={}, size={}", ino.0, offset, size);
        if self.metadata_only {
            return reply.error(Errno::EACCES);
        }

        let result = self.rt_handle.block_on(self.read_parts(ino, offset, size));

        match result {
            Ok(parts) => {
                // Hand the kernel one iovec per blob instead of copying every
                // blob slice into a single buffer. `parts` keeps the cached
                // blobs alive until the synchronous reply has been written.
                let slices: Vec<IoSlice<'_>> = parts
                    .iter()
                    .map(|part| IoSlice::new(&part.data[part.start..part.end]))
                    .collect();
                reply.data_vectored(&slices);
            }
            Err(e) => {
                if matches!(e, MapacheError::NotFound(_))
                    || e.to_string().eq_ignore_ascii_case("not found")
                {
                    reply.error(Errno::ENOENT);
                } else {
                    ui::cli::error!("Failed to read data for ino {}: {}", ino, e.to_string());
                    reply.error(Errno::EIO);
                }
            }
        }
    }

    fn readlink(&self, _req: &Request, ino: INodeNo, reply: ReplyData) {
        tracing::debug!(target: "fuse", "READLINK ino={}", ino.0);
        match self.stash.read().read_link(ino) {
            Some(target) => reply.data(target.as_bytes()),
            None => reply.error(Errno::ENOENT),
        };
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use async_trait::async_trait;

    use super::*;
    use crate::mount::fuse::stash::simple_attr;

    struct MockLoader {
        blobs: HashMap<ID, Vec<u8>>,
        with_lengths: bool,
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
            if self.with_lengths {
                Ok(self.blobs.get(id).map(|b| b.len() as u64))
            } else {
                Ok(None)
            }
        }
    }

    fn make_fs(loader: Arc<MockLoader>, blobs: Vec<ID>) -> (MapacheFS<MockLoader>, INodeNo) {
        let mut stash = Stash::new(SystemTime::UNIX_EPOCH);
        let ino = stash.next_ino();
        let size = blobs
            .iter()
            .map(|id| loader.blobs[id].len() as u64)
            .sum::<u64>();
        let attr = simple_attr(
            ino,
            fuser::FileType::RegularFile,
            size,
            SystemTime::UNIX_EPOCH,
        );
        stash.upgrade_lazy_dir(
            INodeNo::ROOT,
            vec![("file".to_string(), NodeKind::File { blobs }, attr)],
        );

        let fs = MapacheFS {
            repo: None,
            stash: RwLock::new(stash),
            tree_cache: TreeCache::new(loader.clone(), 16),
            blob_cache: BlobCache::new(loader, 1 << 20),
            metadata_only: false,
            rt_handle: tokio::runtime::Handle::current(),
            archive_root_tree: None,
            initialized: Arc::new(AtomicBool::new(false)),
        };
        (fs, ino)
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
            }),
            ids,
            expected,
        )
    }

    #[tokio::test]
    async fn read_parts_spans_blob_boundaries() {
        for with_lengths in [true, false] {
            let (loader, blobs, expected) = loader_with_lengths(with_lengths);
            let (fs, ino) = make_fs(loader, blobs);

            let parts = fs.read_parts(ino, 3, 9).await.unwrap();
            assert_eq!(
                parts.iter().map(|p| p.end - p.start).collect::<Vec<_>>(),
                [2, 5, 2],
                "known_lengths={with_lengths}"
            );
            assert_eq!(parts_bytes(&parts), &expected[3..12]);

            let parts = fs.read_parts(ino, 12, 10).await.unwrap();
            assert_eq!(parts_bytes(&parts), &expected[12..]);

            let parts = fs.read_parts(ino, 0, expected.len() as u32).await.unwrap();
            assert_eq!(parts_bytes(&parts), expected);
        }
    }

    #[tokio::test]
    async fn read_parts_beyond_eof_is_empty() {
        for with_lengths in [true, false] {
            let (loader, blobs, _) = loader_with_lengths(with_lengths);
            let (fs, ino) = make_fs(loader, blobs);

            assert!(fs.read_parts(ino, 15, 100).await.unwrap().is_empty());
            assert!(fs.read_parts(ino, 100, 100).await.unwrap().is_empty());
            assert!(fs.read_parts(ino, 0, 0).await.unwrap().is_empty());
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_reads_do_not_interfere() {
        let (loader, blobs, expected) = loader_with_lengths(true);
        let (fs, ino) = make_fs(loader, blobs);
        let fs = Arc::new(fs);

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
            let fs = Arc::clone(&fs);
            tasks.push(tokio::spawn(async move {
                let parts = fs.read_parts(ino, offset, size).await.unwrap();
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
}
