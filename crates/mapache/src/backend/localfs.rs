use std::{
    collections::HashSet,
    io::{self, SeekFrom},
    path::{Component, Path, PathBuf},
    sync::Mutex,
};

use async_trait::async_trait;
use tokio::io::{AsyncReadExt, AsyncSeekExt};

use crate::{
    backend::{BackendNode, Handle, NodeAttr, StorageBackend, WriteContents},
    common::error::{MapacheError, Result},
    repository::repo::REPO_TMP_EXTENSION,
};

/// A local file system backend.
///
/// This backend stores repository data directly on the host's disk. It implements
/// specific logic to handle cross-platform permission differences and ensures
/// "Atomic" writes by using temporary files and renames.
#[derive(Default)]
pub struct LocalFS {
    base_path: PathBuf,
    validated_dirs: parking_lot::Mutex<HashSet<PathBuf>>,
    /// Canonical base path, resolved once the repository directory exists.
    /// `None` also covers a missing base, so `init` can retry after creating it.
    resolved_base: Mutex<Option<PathBuf>>,
}

impl LocalFS {
    /// Creates a new `LocalFS` instance anchored at the given `base_path`.
    pub fn new(base_path: PathBuf) -> Self {
        Self {
            base_path,
            validated_dirs: parking_lot::Mutex::new(HashSet::new()),
            resolved_base: Mutex::new(None),
        }
    }

    fn invalidate_validated_prefixes(&self, path: &Path) {
        let target = self.base_path().join(path);
        self.validated_dirs
            .lock()
            .retain(|cached| !cached.starts_with(&target));
    }

    fn base_path(&self) -> PathBuf {
        let mut resolved = self
            .resolved_base
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(path) = resolved.as_ref() {
            return path.clone();
        }
        match std::fs::canonicalize(&self.base_path) {
            Ok(path) => {
                *resolved = Some(path.clone());
                path
            }
            // The base may not exist yet during `init`; try again on the next call.
            Err(_) => self.base_path.clone(),
        }
    }

    /// Resolves a repository-relative path, rejecting symlinks in every component.
    async fn full_path(&self, path: &Path) -> Result<PathBuf> {
        super::join_base_path(&self.base_path, path)?;

        let mut current = self.base_path();
        if path.as_os_str().is_empty() || path == Path::new(".") {
            return Ok(current);
        }
        if let Some(parent) = path.parent() {
            for component in parent.components() {
                current.push(component);
                if self.validated_dirs.lock().contains(&current) {
                    continue;
                }
                match tokio::fs::symlink_metadata(&current).await {
                    Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {
                        self.validated_dirs.lock().insert(current.clone());
                    }
                    Ok(_) => {
                        return Err(MapacheError::Backend(format!(
                            "repository path '{}' traverses a symlink or a non-directory",
                            path.display()
                        )));
                    }
                    // Missing parents are fine; keep building the final path.
                    Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                    Err(error) => {
                        return Err(MapacheError::Backend(format!(
                            "failed to inspect repository path '{}': {error}",
                            path.display()
                        )));
                    }
                }
            }
        }

        let file_name = path.file_name().ok_or_else(|| {
            MapacheError::Backend(format!(
                "repository path '{}' has no filename",
                path.display()
            ))
        })?;
        let full_path = current.join(file_name);
        if let Ok(metadata) = tokio::fs::symlink_metadata(&full_path).await
            && metadata.file_type().is_symlink()
        {
            return Err(MapacheError::Backend(format!(
                "repository path '{}' is a symlink",
                path.display()
            )));
        }

        Ok(full_path)
    }

    #[inline(always)]
    async fn exists_exact(&self, path: &Path) -> bool {
        tokio::fs::symlink_metadata(path).await.is_ok()
    }

    /// Safely sets or unsets the read-only flag on a file.
    ///
    /// This is used to make repository files immutable after they are written,
    /// protecting them from accidental modification. On Windows, this is also
    /// required before a file can be overwritten or renamed.
    async fn set_readonly_status(&self, path: &Path, readonly: bool) -> Result<()> {
        let full_path = self.full_path(path).await?;

        // If unsetting read-only and file doesn't exist, just return Ok
        let metadata = match tokio::fs::symlink_metadata(&full_path).await {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !readonly => return Ok(()),
            Err(e) => {
                return Err(MapacheError::Backend(format!(
                    "failed to retrieve metadata for permission change: {}: {}",
                    full_path.display(),
                    e
                )));
            }
        };
        if metadata.file_type().is_symlink() {
            return Ok(());
        }

        let mut perms = metadata.permissions();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            use crate::backend::set_readonly_mode;

            let mode = set_readonly_mode(perms.mode(), readonly, metadata.is_dir());
            perms.set_mode(mode);
        }

        #[cfg(windows)]
        {
            perms.set_readonly(readonly);
        }

        tokio::fs::set_permissions(&full_path, perms)
            .await
            .map_err(|e| {
                MapacheError::Backend(format!(
                    "failed to set permissions (readonly={}) on {}: {}",
                    readonly,
                    full_path.display(),
                    e
                ))
            })
    }

    /// Internal synchronous version of set_readonly_status for use in blocking tasks.
    fn set_readonly_status_internal(full_path: &Path, readonly: bool) -> std::io::Result<()> {
        let metadata = match std::fs::symlink_metadata(full_path) {
            Ok(m) => m,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && !readonly => return Ok(()),
            Err(e) => return Err(e),
        };
        if metadata.file_type().is_symlink() {
            return Ok(());
        }

        let mut perms = metadata.permissions();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;

            use crate::backend::set_readonly_mode;

            let mode = set_readonly_mode(perms.mode(), readonly, metadata.is_dir());
            perms.set_mode(mode);
        }

        #[cfg(windows)]
        {
            perms.set_readonly(readonly);
        }

        std::fs::set_permissions(full_path, perms)
    }

    /// Appends a unique temporary suffix while preserving the `.tmp` extension.
    fn tmp_path(path: &Path) -> PathBuf {
        let mut os = path.as_os_str().to_os_string();
        os.push(format!(
            ".{:032x}.{REPO_TMP_EXTENSION}",
            rand::random::<u128>()
        ));
        PathBuf::from(os)
    }

    fn safe_parent_and_name(base: &Path, relative: &Path) -> io::Result<(PathBuf, PathBuf)> {
        if relative
            .components()
            .any(|component| !matches!(component, Component::Normal(_)))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "repository path must contain only normal relative components",
            ));
        }
        let file_name = relative.file_name().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "repository path has no filename",
            )
        })?;
        std::fs::create_dir_all(base)?;
        let mut parent = std::fs::canonicalize(base)?;

        if let Some(relative_parent) = relative.parent() {
            for component in relative_parent.components() {
                let Component::Normal(name) = component else {
                    return Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "repository parent path must contain only normal components",
                    ));
                };
                parent.push(name);
                match std::fs::symlink_metadata(&parent) {
                    Ok(metadata) if metadata.is_dir() && !metadata.file_type().is_symlink() => {}
                    Ok(_) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidInput,
                            "repository parent is not a real directory",
                        ));
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {
                        // Another writer may create this directory between the
                        // `symlink_metadata` call above and this one (e.g.
                        // concurrent sync copies of files sharing a parent).
                        // Windows reports that race as `ERROR_ALREADY_EXISTS`
                        // (os error 183), so treat it as success and validate
                        // the entry below instead.
                        if let Err(error) = std::fs::create_dir(&parent)
                            && error.kind() != io::ErrorKind::AlreadyExists
                        {
                            return Err(error);
                        }
                        let metadata = std::fs::symlink_metadata(&parent)?;
                        if !metadata.is_dir() || metadata.file_type().is_symlink() {
                            return Err(io::Error::new(
                                io::ErrorKind::InvalidInput,
                                "repository parent is not a real directory",
                            ));
                        }
                    }
                    Err(error) => return Err(error),
                }
            }
        }

        Ok((parent, PathBuf::from(file_name)))
    }

    /// Persists the rename into the parent directory so the new entry survives
    /// a crash or power loss. Best-effort duplicates are handled by callers.
    fn sync_parent_dir(full_path: &Path) -> std::io::Result<()> {
        let parent = match full_path.parent() {
            Some(p) if !p.as_os_str().is_empty() => p,
            _ => return Ok(()),
        };
        #[cfg(windows)]
        {
            use std::os::windows::fs::OpenOptionsExt;
            const FILE_FLAG_BACKUP_SEMANTICS: u32 = 0x02000000;
            std::fs::OpenOptions::new()
                .write(true)
                .custom_flags(FILE_FLAG_BACKUP_SEMANTICS)
                .open(parent)?
                .sync_all()
        }
        #[cfg(not(windows))]
        {
            std::fs::File::open(parent)?.sync_all()
        }
    }
}

#[async_trait]
impl StorageBackend for LocalFS {
    async fn create(&self) -> Result<()> {
        tokio::fs::create_dir_all(&self.base_path)
            .await
            .map_err(|e| {
                MapacheError::Backend(format!(
                    "could not create repository backend root at {}: {}",
                    self.base_path.display(),
                    e
                ))
            })?;

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            tokio::fs::set_permissions(&self.base_path, std::fs::Permissions::from_mode(0o700))
                .await?;
        }
        Ok(())
    }

    async fn read(&self, handle: &Handle, offset: isize, length: usize) -> Result<Vec<u8>> {
        let path = handle.path;
        let full_path = self.full_path(path).await?;
        tracing::trace!(target: "backend", "LocalFS: read {:?} (offset={}, length={})", path, offset, length);

        let mut file = tokio::fs::File::open(&full_path).await.map_err(|e| {
            MapacheError::Backend(format!(
                "could not open file for reading: '{}': {}",
                path.display(),
                e
            ))
        })?;

        let metadata = file.metadata().await.map_err(|e| {
            MapacheError::Backend(format!(
                "could not get metadata for size calculation: '{}': {}",
                path.display(),
                e
            ))
        })?;
        let file_size = metadata.len();

        let start_position = super::resolve_read_offset(file_size, offset);

        file.seek(SeekFrom::Start(start_position))
            .await
            .map_err(|e| {
                MapacheError::Backend(format!(
                    "could not seek to {} in '{}': {}",
                    start_position,
                    path.display(),
                    e
                ))
            })?;

        let bytes_remaining: usize = file_size.saturating_sub(start_position) as usize;
        let read_length: usize = match length {
            0 => bytes_remaining,
            _ => std::cmp::min(length, bytes_remaining),
        };

        let mut data = vec![0u8; read_length];
        file.read_exact(&mut data).await.map_err(|e| {
            MapacheError::Backend(format!(
                "could not read {} bytes from '{}': {}",
                read_length,
                path.display(),
                e
            ))
        })?;

        Ok(data)
    }

    async fn write(&self, handle: &Handle, contents: WriteContents<'_>) -> Result<()> {
        let path = handle.path.to_path_buf();
        let path_for_write = path.clone();
        let full_base_path = self.base_path.clone();
        let data = contents.into_owned();
        tracing::trace!(target: "backend", "LocalFS: write {:?} ({} bytes)", path, data.len());

        self.invalidate_validated_prefixes(&path);
        let task_result = tokio::task::spawn_blocking(move || {
            let write_result = (|| -> io::Result<()> {
                use std::io::Write;
                let (parent, file_name) =
                    Self::safe_parent_and_name(&full_base_path, &path_for_write)?;
                let full_path = parent.join(file_name);
                let full_tmp_path = Self::tmp_path(&full_path);
                let mut file = std::fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .open(&full_tmp_path)?;
                file.write_all(&data)?;
                file.sync_all()?;

                if let Err(e) = Self::set_readonly_status_internal(&full_path, false) {
                    tracing::warn!(target: "backend", "LocalFS: failed to unlock {:?} before rename: {e}", full_path);
                }

                std::fs::rename(&full_tmp_path, &full_path).inspect_err(|_| {
                    let _ = std::fs::remove_file(&full_tmp_path);
                })?;

                Self::sync_parent_dir(&full_path)?;
                Self::set_readonly_status_internal(&full_path, true)?;
                Ok(())
            })();

            write_result.map_err(MapacheError::Io)
        })
        .await;
        self.invalidate_validated_prefixes(&path);
        task_result.map_err(|e| MapacheError::Backend(format!("blocking task failed: {}", e)))?
    }

    async fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        let fullpath_from = self.full_path(from).await?;
        let fullpath_to = self.full_path(to).await?;
        tracing::debug!(target: "backend", "LocalFS: rename {:?} -> {:?}", from, to);
        self.invalidate_validated_prefixes(from);
        self.invalidate_validated_prefixes(to);

        // On Windows, the source must be writable to be renamed/moved
        if let Err(e) = self.set_readonly_status(from, false).await {
            tracing::warn!(target: "backend", "LocalFS: failed to unlock source {:?} before rename: {e}", from);
        }
        // The destination must also be writable if it exists and we want to overwrite it
        if let Err(e) = self.set_readonly_status(to, false).await {
            tracing::warn!(target: "backend", "LocalFS: failed to unlock destination {:?} before rename: {e}", to);
        }

        let result = async {
            tokio::fs::rename(&fullpath_from, &fullpath_to)
                .await
                .map_err(|e| {
                MapacheError::Backend(format!(
                    "could not rename '{}' to '{}' in local backend: {}",
                    from.display(),
                    to.display(),
                    e
                ))
                })?;

            // Persist the rename so it survives a crash before the content write.
            if let Err(e) = Self::sync_parent_dir(&fullpath_to) {
                return Err(MapacheError::Io(e));
            }

            // Repository files are generally treated as immutable once written
            if let Err(e) = self.set_readonly_status(to, true).await {
                tracing::warn!(target: "backend", "LocalFS: failed to lock destination {:?} after rename: {e}", to);
            }

            Ok(())
        }
        .await;
        self.invalidate_validated_prefixes(from);
        self.invalidate_validated_prefixes(to);
        result
    }

    async fn create_dir(&self, path: &Path) -> Result<()> {
        let full_path = self.full_path(path).await?;
        tracing::debug!(target: "backend", "LocalFS: create_dir {:?}", path);
        self.invalidate_validated_prefixes(path);
        let result = async {
            tokio::fs::create_dir_all(&full_path).await?;

            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                tokio::fs::set_permissions(&full_path, std::fs::Permissions::from_mode(0o700))
                    .await?;
            }
            Ok(())
        }
        .await;
        self.invalidate_validated_prefixes(path);
        result
    }

    async fn remove(&self, path: &Path) -> Result<()> {
        let full_path = self.full_path(path).await?;
        tracing::debug!(target: "backend", "LocalFS: remove {:?}", path);
        self.invalidate_validated_prefixes(path);

        let result = match tokio::fs::symlink_metadata(&full_path).await {
            Ok(metadata) => {
                // Unlock file so it can actually be deleted
                if let Err(e) = self.set_readonly_status(path, false).await {
                    tracing::warn!(target: "backend", "LocalFS: failed to unlock {:?} before remove: {e}", path);
                }

                if metadata.is_dir() {
                    tokio::fs::remove_dir_all(&full_path).await.map_err(|e| {
                        MapacheError::Backend(format!(
                            "could not remove directory '{}' recursively: {}",
                            path.display(),
                            e
                        ))
                    })
                } else {
                    tokio::fs::remove_file(&full_path).await.map_err(|e| {
                        MapacheError::Backend(format!(
                            "could not remove file '{}': {}",
                            path.display(),
                            e
                        ))
                    })
                }
            }
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
            Err(e) => Err(MapacheError::Backend(format!(
                "failed to determine type of path '{}' for removal: {}",
                path.display(),
                e
            ))),
        };
        self.invalidate_validated_prefixes(path);
        result
    }

    async fn path_exists(&self, path: &Path) -> bool {
        let Ok(full_path) = self.full_path(path).await else {
            return false;
        };
        self.exists_exact(&full_path).await
    }

    async fn list_dir(&self, path: &Path) -> Result<Vec<BackendNode>> {
        let full_path = self.full_path(path).await?;
        let base = self.base_path();
        let mut nodes = Vec::new();
        tracing::debug!(target: "backend", "LocalFS: list_dir {:?}", path);

        let mut read_dir = tokio::fs::read_dir(&full_path).await.map_err(|e| {
            MapacheError::Backend(format!(
                "could not list contents of directory '{}': {}",
                path.display(),
                e
            ))
        })?;

        while let Some(entry) = read_dir.next_entry().await.map_err(|e| {
            MapacheError::Backend(format!(
                "failed while iterating directory '{}': {}",
                path.display(),
                e
            ))
        })? {
            let entry_path = entry.path();
            let metadata = entry.metadata().await.map_err(|e| {
                MapacheError::Backend(format!(
                    "could not get metadata for '{}': {}",
                    entry_path.display(),
                    e
                ))
            })?;
            let file_type = metadata.file_type();

            // Symlinks and special files are not repository entries. DirEntry::metadata
            // does not follow symlinks, so this keeps the containment checks intact.
            if !file_type.is_file() && !file_type.is_dir() {
                continue;
            }

            // Strip the base_path to keep paths relative to the repo root
            let relative = entry_path
                .strip_prefix(&base)
                .map(Path::to_path_buf)
                .map_err(|_| {
                    MapacheError::Backend("found entry outside of repository base path".into())
                })?;

            nodes.push(super::classify_backend_node(
                relative,
                file_type.is_file(),
                metadata.len(),
            ));
        }

        Ok(nodes)
    }

    async fn is_file(&self, path: &Path) -> bool {
        let Ok(full_path) = self.full_path(path).await else {
            return false;
        };
        match tokio::fs::symlink_metadata(&full_path).await {
            Ok(meta) => meta.is_file(),
            Err(_) => false,
        }
    }

    async fn is_dir(&self, path: &Path) -> bool {
        let Ok(full_path) = self.full_path(path).await else {
            return false;
        };
        match tokio::fs::symlink_metadata(&full_path).await {
            Ok(meta) => meta.is_dir(),
            Err(_) => false,
        }
    }

    async fn lstat(&self, path: &Path) -> Result<NodeAttr> {
        let full_path = self.full_path(path).await?;
        let meta = tokio::fs::symlink_metadata(&full_path).await.map_err(|e| {
            MapacheError::Backend(format!("lstat failed for {}: {}", path.display(), e))
        })?;

        let (perm, uid, gid) = {
            #[cfg(unix)]
            {
                use std::os::unix::fs::{MetadataExt, PermissionsExt};
                (
                    Some(meta.permissions().mode()),
                    Some(meta.uid()),
                    Some(meta.gid()),
                )
            }
            #[cfg(not(unix))]
            {
                (None, None, None)
            }
        };

        Ok(NodeAttr {
            size: Some(meta.len()),
            uid,
            gid,
            perm,
            atime: meta.accessed().ok(),
            mtime: meta.modified().ok(),
        })
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::*;
    use crate::backend::BackendUrl;

    #[test]
    fn test_local_backend_url() {
        assert_eq!(
            BackendUrl::from("/home/target").unwrap(),
            BackendUrl::Local(PathBuf::from("/home/target"))
        );
        assert_eq!(
            BackendUrl::from("base/dir").unwrap(),
            BackendUrl::Local(PathBuf::from("base/dir"))
        );
        assert_eq!(
            BackendUrl::from("dir").unwrap(),
            BackendUrl::Local(PathBuf::from("dir"))
        );
        assert_eq!(
            BackendUrl::from(".").unwrap(),
            BackendUrl::Local(PathBuf::from("."))
        );

        // Standard absolute file URLs
        #[cfg(not(windows))]
        assert_eq!(
            BackendUrl::from("file:///home/target").unwrap(),
            BackendUrl::Local(PathBuf::from("/home/target"))
        );

        #[cfg(windows)]
        assert_eq!(
            BackendUrl::from("file:///C:/path/to/repo").unwrap(),
            BackendUrl::Local(PathBuf::from("C:\\path\\to\\repo"))
        );
    }

    #[tokio::test]
    async fn test_local_fs() -> Result<()> {
        let temp_dir = tempdir()?;
        let local_fs = LocalFS::new(temp_dir.path().to_path_buf());

        let write_handle = Handle::new(Path::new("file.txt"));
        local_fs
            .write(&write_handle, WriteContents::Borrowed(b"Mapachito"))
            .await?;
        let read_content = local_fs.read(&write_handle, 0, 0).await?;

        assert!(local_fs.path_exists(write_handle.path).await);
        assert_eq!(read_content, b"Mapachito");

        let dir0 = Path::new("dir0");
        let intermediate = dir0.join("intermediate");
        let dir1 = intermediate.join("dir1");
        local_fs.create_dir(&dir1).await?;
        assert!(local_fs.path_exists(dir0).await);
        assert!(local_fs.path_exists(&dir1).await);

        local_fs.remove(dir0).await?;
        assert!(!local_fs.path_exists(dir0).await);

        // Read range test
        let seek_handle = Handle::new(Path::new("seek.txt"));
        local_fs
            .write(
                &seek_handle,
                WriteContents::Borrowed(b"I am just looking for a word in this sentence."),
            )
            .await?;
        let range_str = local_fs.read(&seek_handle, 10, 7).await?;
        assert_eq!(range_str, b"looking");

        Ok(())
    }

    #[tokio::test]
    async fn test_local_fs_write_creates_missing_base_and_parents() -> Result<()> {
        let temp_dir = tempdir()?;
        let base_path = temp_dir.path().join("missing").join("repo");
        let local_fs = LocalFS::new(base_path.clone());
        let handle = Handle::new(Path::new("objects/packs/object.pack"));

        local_fs
            .write(&handle, WriteContents::Borrowed(b"stored"))
            .await?;

        assert_eq!(std::fs::read(base_path.join(handle.path))?, b"stored");
        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_local_fs_listing_skips_symlinks() -> Result<()> {
        use std::os::unix::fs::symlink;

        let temp_dir = tempdir()?;
        let outside = temp_dir.path().join("outside");
        std::fs::create_dir(&outside)?;
        std::fs::write(outside.join("secret.tmp"), b"do not delete")?;
        let base = temp_dir.path().join("repo");
        std::fs::create_dir(&base)?;
        std::fs::create_dir(base.join("entries"))?;
        symlink(&outside, base.join("entries/link"))?;

        let local_fs = LocalFS::new(base);
        let nodes = local_fs.list_dir(Path::new("entries")).await?;
        assert!(nodes.is_empty());
        let recursive = local_fs.list_dir_recursive(Path::new("entries")).await?;
        assert!(recursive.is_empty());

        Ok(())
    }

    /// Concurrent writers targeting files under the same not-yet-existing
    /// parent must not fail when they race to create it. On Windows the loser
    /// of that race reported `ERROR_ALREADY_EXISTS` (os error 183).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn test_local_fs_concurrent_writes_share_new_parent() -> Result<()> {
        let temp_dir = tempdir()?;
        let local_fs = std::sync::Arc::new(LocalFS::new(temp_dir.path().to_path_buf()));

        for round in 0..8u32 {
            let parent = PathBuf::from("objects").join(format!("{round:02x}"));
            let mut tasks = Vec::new();
            for i in 0..16u32 {
                let local_fs = local_fs.clone();
                let path = parent.join(format!("{i:08x}.pack"));
                tasks.push(tokio::spawn(async move {
                    let handle = Handle::new(&path);
                    local_fs
                        .write(&handle, WriteContents::Borrowed(b"stored"))
                        .await
                }));
            }
            // `sync` also copies the directory node while files under it are
            // being written, so both creation paths race each other.
            for _ in 0..4 {
                let local_fs = local_fs.clone();
                let dir = parent.clone();
                tasks.push(tokio::spawn(async move { local_fs.create_dir(&dir).await }));
            }
            for task in tasks {
                task.await.expect("writer task panicked")?;
            }
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_local_fs_readonly() -> Result<()> {
        let temp_dir = tempdir()?;
        let local_fs = LocalFS::new(temp_dir.path().to_path_buf());

        let write_handle = Handle::new(Path::new("readonly_file.txt"));
        local_fs
            .write(&write_handle, WriteContents::Borrowed(b"Immutable data"))
            .await?;

        let full_path = temp_dir.path().join("readonly_file.txt");
        let metadata = std::fs::metadata(&full_path)?;
        let perms = metadata.permissions();

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Should be 0o400 (readonly)
            assert_eq!(perms.mode() & 0o777, 0o400);
        }

        #[cfg(windows)]
        {
            assert!(perms.readonly());
        }

        // Test that we can overwrite it (it should unlock and then relock)
        local_fs
            .write(&write_handle, WriteContents::Borrowed(b"New data"))
            .await?;

        let metadata = std::fs::metadata(&full_path)?;
        let perms = metadata.permissions();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(perms.mode() & 0o777, 0o400);
        }
        #[cfg(windows)]
        {
            assert!(perms.readonly());
        }

        // Test removal (it should unlock and then delete)
        local_fs.remove(Path::new("readonly_file.txt")).await?;
        assert!(!local_fs.path_exists(Path::new("readonly_file.txt")).await);

        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_local_fs_write_does_not_follow_symlinks() -> Result<()> {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let repo_dir = tempdir()?;
        let outside_dir = tempdir()?;
        let temp_target = outside_dir.path().join("temp-target");
        let destination_target = outside_dir.path().join("destination-target");
        std::fs::write(&temp_target, b"keep temp target")?;
        std::fs::write(&destination_target, b"keep destination target")?;
        std::fs::set_permissions(&destination_target, std::fs::Permissions::from_mode(0o600))?;

        symlink(&temp_target, repo_dir.path().join("temp.txt.tmp"))?;
        symlink(&destination_target, repo_dir.path().join("destination.txt"))?;

        let local_fs = LocalFS::new(repo_dir.path().to_path_buf());
        local_fs
            .write(
                &Handle::new(Path::new("temp.txt")),
                WriteContents::Borrowed(b"new temp content"),
            )
            .await?;
        local_fs
            .write(
                &Handle::new(Path::new("destination.txt")),
                WriteContents::Borrowed(b"new destination content"),
            )
            .await?;

        assert_eq!(std::fs::read(&temp_target)?, b"keep temp target");
        assert_eq!(
            std::fs::read(&destination_target)?,
            b"keep destination target"
        );
        assert_eq!(
            std::fs::metadata(&destination_target)?.permissions().mode() & 0o777,
            0o600
        );
        assert_eq!(
            std::fs::read(repo_dir.path().join("temp.txt"))?,
            b"new temp content"
        );
        assert_eq!(
            std::fs::read(repo_dir.path().join("destination.txt"))?,
            b"new destination content"
        );

        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_local_fs_write_rejects_symlinked_parent() -> Result<()> {
        use std::os::unix::fs::symlink;

        let repo_dir = tempdir()?;
        let outside_dir = tempdir()?;
        symlink(outside_dir.path(), repo_dir.path().join("objects"))?;

        let local_fs = LocalFS::new(repo_dir.path().to_path_buf());
        assert!(
            local_fs
                .write(
                    &Handle::new(Path::new("objects/backup.pack")),
                    WriteContents::Borrowed(b"must stay inside the repository"),
                )
                .await
                .is_err()
        );
        assert!(!outside_dir.path().join("backup.pack").exists());

        Ok(())
    }

    #[tokio::test]
    async fn test_local_fs_remove_invalidates_cached_prefixes() -> Result<()> {
        let repo_dir = tempdir()?;
        std::fs::create_dir_all(repo_dir.path().join("objects/sub"))?;
        std::fs::write(repo_dir.path().join("objects/sub/file"), b"inside")?;

        let objects_dir = std::fs::canonicalize(repo_dir.path())?.join("objects");
        let local_fs = LocalFS::new(repo_dir.path().to_path_buf());
        let path = Path::new("objects/sub/file");
        local_fs.read(&Handle::new(path), 0, 0).await?;
        assert!(local_fs.validated_dirs.lock().contains(&objects_dir));

        local_fs.remove(Path::new("objects")).await?;
        assert!(
            local_fs
                .validated_dirs
                .lock()
                .iter()
                .all(|cached| !cached.starts_with(&objects_dir))
        );

        Ok(())
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn test_local_fs_remove_invalidates_cached_parent_validation() -> Result<()> {
        use std::os::unix::fs::symlink;

        let repo_dir = tempdir()?;
        let outside_dir = tempdir()?;
        std::fs::create_dir_all(repo_dir.path().join("objects/sub"))?;
        std::fs::write(repo_dir.path().join("objects/sub/file"), b"inside")?;
        std::fs::create_dir_all(outside_dir.path().join("sub"))?;
        std::fs::write(outside_dir.path().join("sub/file"), b"outside")?;

        let local_fs = LocalFS::new(repo_dir.path().to_path_buf());
        let path = Path::new("objects/sub/file");
        assert_eq!(local_fs.read(&Handle::new(path), 0, 0).await?, b"inside");
        assert!(
            local_fs
                .validated_dirs
                .lock()
                .contains(&repo_dir.path().join("objects"))
        );

        local_fs.remove(Path::new("objects")).await?;
        symlink(outside_dir.path(), repo_dir.path().join("objects"))?;
        assert!(local_fs.read(&Handle::new(path), 0, 0).await.is_err());

        Ok(())
    }
}
