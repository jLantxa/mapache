use std::{
    ffi::OsStr,
    io::IoSlice,
    path::Path,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use fuser::{
    Config, Errno, FileAttr, FileHandle, FileType, Filesystem, FopenFlags, Generation, INodeNo,
    KernelConfig, LockOwner, MountOption, OpenFlags, ReplyAttr, ReplyData, ReplyDirectory,
    ReplyEntry, ReplyOpen, Request, SessionACL,
};

use crate::{
    common::{
        ID,
        error::{MapacheError, Result},
        traits::BlobLoader,
    },
    mount::core::{FileKind, Ino, MountCore, TTL},
    repository::repo::Repository,
    ui,
};

pub use crate::mount::core::MountOptions;

fn to_file_type(kind: FileKind) -> FileType {
    match kind {
        FileKind::RegularFile => FileType::RegularFile,
        FileKind::Directory => FileType::Directory,
        FileKind::Symlink => FileType::Symlink,
        FileKind::BlockDevice => FileType::BlockDevice,
        FileKind::CharDevice => FileType::CharDevice,
        FileKind::NamedPipe => FileType::NamedPipe,
        FileKind::Socket => FileType::Socket,
    }
}

fn to_fuse_attr(attr: crate::mount::core::FileAttr) -> FileAttr {
    FileAttr {
        ino: INodeNo(attr.ino.0),
        size: attr.size,
        blocks: attr.blocks,
        atime: attr.atime,
        mtime: attr.mtime,
        ctime: attr.ctime,
        crtime: attr.crtime,
        kind: to_file_type(attr.kind),
        perm: attr.perm,
        nlink: attr.nlink,
        uid: attr.uid,
        gid: attr.gid,
        rdev: attr.rdev,
        flags: 0,
        blksize: attr.blksize,
    }
}

/// A virtual filesystem that uses FUSE to mount the repository snapshots
/// in a mountpoint in the host OS.
pub struct MapacheFS<L: BlobLoader + ?Sized> {
    core: Arc<MountCore<L>>,
    /// Set once fuser calls `init`, meaning the mount is live. Used to avoid
    /// unmounting an unrelated filesystem when `fuser::mount` fails before the
    /// mount is established.
    initialized: Arc<AtomicBool>,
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

        let core = Arc::new(MountCore::new(loader, repo, archive_root_tree, &options)?);
        let initialized = Arc::new(AtomicBool::new(false));

        let filesystem: MapacheFS<L> = MapacheFS {
            core,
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
        self.core
            .rt_handle()
            .block_on(self.core.init_snapshot_tree());

        Ok(())
    }

    fn lookup(&self, _req: &Request, parent: INodeNo, name: &OsStr, reply: ReplyEntry) {
        let name_str = name.to_string_lossy().to_string();
        tracing::debug!(target: "fuse", "LOOKUP parent={}, name={}", parent.0, name_str);
        let parent = Ino(parent.0);

        if let Some(attr) = self.core.get_attr_by_name(parent, &name_str) {
            return reply.entry(&TTL, &to_fuse_attr(attr), Generation(0));
        }

        let result = self.core.rt_handle().block_on(async {
            self.core.ensure_loaded(parent).await?;
            Ok::<_, MapacheError>(self.core.get_attr_by_name(parent, &name_str))
        });

        match result {
            Ok(Some(attr)) => reply.entry(&TTL, &to_fuse_attr(attr), Generation(0)),
            Ok(None) => {
                tracing::debug!(target: "fuse", "LOOKUP failed: not found");
                reply.error(Errno::ENOENT)
            }
            Err(error) => {
                tracing::error!(target: "fuse", "Failed to load directory {}: {}", parent.0, error);
                reply.error(Errno::EIO);
            }
        }
    }

    fn getattr(&self, _req: &Request, ino: INodeNo, _fh: Option<FileHandle>, reply: ReplyAttr) {
        tracing::trace!(target: "fuse", "GETATTR ino={}", ino.0);
        match self.core.get_attr(Ino(ino.0)) {
            None => reply.error(Errno::ENOENT),
            Some(attr) => reply.attr(&TTL, &to_fuse_attr(attr)),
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
        let ino = Ino(ino.0);
        let entries = self.core.rt_handle().block_on(async {
            if let Err(e) = self.core.ensure_loaded(ino).await {
                tracing::error!(target: "fuse", "Failed to load directory {}: {}", ino.0, e);
                return None;
            }
            Some(self.core.read_dir(ino, offset))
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
            if reply.add(
                INodeNo(child_ino.0),
                next_offset,
                to_file_type(file_type),
                name,
            ) {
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
        match self.core.get_attr(Ino(ino.0)) {
            Some(attr) if attr.kind == FileKind::RegularFile => {
                if self.core.metadata_only() {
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
        if self.core.metadata_only() {
            return reply.error(Errno::EACCES);
        }

        let result = self
            .core
            .rt_handle()
            .block_on(self.core.read_parts(Ino(ino.0), offset, size));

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
        let ino = Ino(ino.0);
        let Some(target) = self.core.read_link(ino) else {
            reply.error(Errno::ENOENT);
            return;
        };
        match self
            .core
            .rt_handle()
            .block_on(self.core.resolve_symlink_target(ino, &target))
        {
            Ok(Some(resolved_target)) => reply.data(resolved_target.as_bytes()),
            Ok(None) => reply.error(Errno::ENOENT),
            Err(error) => {
                tracing::error!(target: "fuse", "Failed to resolve symlink {}: {}", ino.0, error);
                reply.error(Errno::EIO);
            }
        }
    }
}
