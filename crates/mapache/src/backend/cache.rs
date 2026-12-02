use std::{
    collections::HashMap,
    io,
    path::{Path, PathBuf},
    sync::Arc,
    time::{Duration, Instant},
};

use async_trait::async_trait;
use parking_lot::Mutex;
use tokio::sync::Notify;

use crate::{
    backend::{BackendNode, Handle, NodeAttr, StorageBackend, WriteContents, localfs::LocalFS},
    common::{
        ContentIdType, ID,
        defaults::APP_NAME,
        error::{MapacheError, Result},
        global::BASE_DIRS,
    },
};

/// Represents the state of a file in the download queue.
#[derive(Debug, Clone, PartialEq, Eq)]
enum DownloadState {
    /// The file is currently being downloaded. The u32 tracks the attempt number.
    Downloading(u32),
    /// The file is being removed. Readers wait for this state to clear so they
    /// cannot download the old object and resurrect it in the cache afterwards.
    Removing,
    /// The download has failed. Stores the error message, time of failure,
    /// and how many times it has been attempted. After a cooldown period,
    /// retries are allowed up to `MAX_CACHE_RETRIES` to avoid infinite loops
    /// for permanently broken files.
    Failed(String, Instant, u32),
}

/// How long to wait before retrying a failed download.
const FAILED_COOLDOWN: Duration = Duration::from_secs(60);
/// Maximum number of retries before giving up permanently.
const MAX_CACHE_RETRIES: u32 = 3;
/// After max retries, how long before the permanent failure expires and a
/// fresh attempt is allowed (useful for long-running processes like mount).
const FAILED_EXPIRY: Duration = Duration::from_secs(30 * 60);

/// A cache wrapper for backends. This backend caches selected files from the repository
/// into a local cache folder to speed up reading and reduce download operations.
pub struct CacheBackend {
    backend: Arc<dyn StorageBackend>,
    cache: LocalFS,
    download_queue: Mutex<HashMap<PathBuf, DownloadState>>,
    download_notify: Notify,
}

fn is_not_found(error: &MapacheError) -> bool {
    match error {
        MapacheError::NotFound(_) => true,
        MapacheError::Io(e) => e.kind() == io::ErrorKind::NotFound,
        _ => false,
    }
}

fn is_integrity(error: &MapacheError) -> bool {
    matches!(error, MapacheError::Integrity(_))
}

impl CacheBackend {
    /// Creates a new `CacheBackend` in `path` wrapping the `backend`.
    pub fn new(path: PathBuf, backend: Arc<dyn StorageBackend>) -> Self {
        let cache = LocalFS::new(path);
        Self {
            backend,
            cache,
            download_queue: Mutex::new(HashMap::new()),
            download_notify: Notify::new(),
        }
    }

    pub fn default_dir() -> PathBuf {
        BASE_DIRS.cache_dir().join(APP_NAME)
    }

    /// Returns true if the storage handle is eligible for caching.
    /// This function decides what files must be cached.
    fn should_cache(handle: &Handle) -> bool {
        // Files with any extension are never cached.
        if handle.path.extension().is_some() {
            return false;
        }

        // No caching without a storage hint.
        let hint = match &handle.hint {
            Some(h) => h,
            None => return false,
        };

        // Cache is allowed only for specific ContentIdTypes and conditions.
        match hint.file_type {
            ContentIdType::Snapshot | ContentIdType::Index => true,
            ContentIdType::Pack => hint.is_metadata, // Only cache tree/metadata packs
            _ => false, // All other types (Key, Data, etc.) are excluded
        }
    }

    fn slice_cached_data(data: &[u8], offset: isize, length: usize) -> Vec<u8> {
        let start = crate::backend::resolve_read_offset(data.len() as u64, offset) as usize;
        if start >= data.len() {
            return Vec::new();
        }
        let end = if length == 0 {
            data.len()
        } else {
            start.saturating_add(length).min(data.len())
        };
        data[start..end].to_vec()
    }

    fn expected_content_id(handle: &Handle) -> Option<ID> {
        let hint = handle.hint.as_ref()?;
        if !matches!(
            hint.file_type,
            ContentIdType::Pack
                | ContentIdType::Snapshot
                | ContentIdType::Index
                | ContentIdType::Key
        ) {
            return None;
        }

        let name = handle.path.file_name()?.to_str()?;
        ID::from_hex(name).ok()
    }

    fn verify_cached_data(handle: &Handle, data: &[u8]) -> Result<()> {
        if let Some(id) = Self::expected_content_id(handle) {
            id.verify_content(data)?;
        }
        Ok(())
    }

    async fn read_verified_from_backend(
        &self,
        handle: &Handle<'_>,
        offset: isize,
        length: usize,
    ) -> Result<Vec<u8>> {
        if Self::expected_content_id(handle).is_some() {
            let data = self.backend.read(&Handle::new(handle.path), 0, 0).await?;
            Self::verify_cached_data(handle, &data)?;
            Ok(Self::slice_cached_data(&data, offset, length))
        } else {
            self.backend.read(handle, offset, length).await
        }
    }

    /// Claims paths and waits for any in-flight downloads to finish.
    async fn claim_paths_for_removal(&self, paths: &[&Path]) {
        loop {
            let notified = self.download_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let claimed = {
                let mut queue = self.download_queue.lock();
                if paths.iter().any(|path| {
                    matches!(
                        queue.get(*path),
                        Some(DownloadState::Downloading(_)) | Some(DownloadState::Removing)
                    )
                }) {
                    false
                } else {
                    for path in paths {
                        queue.insert((*path).to_path_buf(), DownloadState::Removing);
                    }
                    true
                }
            };

            if claimed {
                return;
            }
            notified.await;
        }
    }

    fn release_paths(&self, paths: &[&Path]) {
        {
            let mut queue = self.download_queue.lock();
            for path in paths {
                queue.remove(*path);
            }
        }
        self.download_notify.notify_waiters();
    }

    fn release_paths_with_state(&self, states: Vec<(PathBuf, DownloadState)>) {
        {
            let mut queue = self.download_queue.lock();
            for (path, state) in states {
                queue.insert(path, state);
            }
        }
        self.download_notify.notify_waiters();
    }

    /// Downloads a complete file into the local cache and returns its bytes.
    ///
    /// The returned bytes come from the primary backend. Returning them directly
    /// avoids a post-download cache read race where a concurrent invalidation can
    /// remove the just-written cache entry before the reader consumes it.
    async fn cache_file(&self, handle: &Handle<'_>) -> Result<Vec<u8>> {
        let path = handle.path;
        let path_buf = path.to_path_buf();

        tracing::debug!(target: "cache", "Caching file {:?}", path);

        // Wait until we can claim this file for download, or learn the outcome
        // of the in-flight attempt. `enable()` closes the check-then-await race:
        // a notification sent between `enable()` and `await` is stored as a
        // permit, so no waiter is left hanging.
        let mut force_redownload = false;
        loop {
            let notified = self.download_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let (claimable, failure): (bool, Option<String>) = {
                let mut queue = self.download_queue.lock();
                match queue.get(&path_buf) {
                    Some(DownloadState::Downloading(_)) | Some(DownloadState::Removing) => {
                        (false, None)
                    }
                    Some(DownloadState::Failed(msg, since, attempts)) => {
                        if *attempts >= MAX_CACHE_RETRIES {
                            if since.elapsed() >= FAILED_EXPIRY {
                                // Permanent failure expired: allow a fresh attempt.
                                tracing::debug!(target: "cache",
                                    "Retrying cached file {:?} after permanent failure expiry",
                                    path);
                                queue.insert(path_buf.clone(), DownloadState::Downloading(1));
                                force_redownload = true;
                                (true, None)
                            } else {
                                (false, Some(msg.clone()))
                            }
                        } else if since.elapsed() >= FAILED_COOLDOWN {
                            // Cooldown expired: allow a retry.
                            let next = *attempts + 1;
                            tracing::debug!(target: "cache",
                                "Retrying cached file {:?} after cooldown (attempt {}/{})",
                                path, next, MAX_CACHE_RETRIES);
                            queue.insert(path_buf.clone(), DownloadState::Downloading(next));
                            (true, None)
                        } else {
                            (false, Some(msg.clone()))
                        }
                    }
                    None => {
                        queue.insert(path_buf.clone(), DownloadState::Downloading(1));
                        (true, None)
                    }
                }
            };

            // Fail fast: a previous attempt already failed, so re-downloading
            // would only repeat the failure for every concurrent caller.
            if let Some(msg) = failure {
                return Err(MapacheError::Backend(format!(
                    "failed to cache file {:?}: {}",
                    path, msg
                )));
            }

            if !claimable {
                notified.await;
                continue;
            }
            break;
        }

        if force_redownload
            && let Err(e) = self.cache.remove(path).await
            && !is_not_found(&e)
        {
            tracing::warn!(target: "cache",
                    "Failed to remove stale cache entry {:?} before retry, keeping cache unavailable: {}",
                    path, e);
            let mut queue = self.download_queue.lock();
            queue.insert(
                path_buf.clone(),
                DownloadState::Failed(
                    format!(
                        "stale cache entry {:?} could not be removed before retry: {}",
                        path, e
                    ),
                    Instant::now(),
                    MAX_CACHE_RETRIES,
                ),
            );
            drop(queue);
            self.download_notify.notify_waiters();
            return Err(e);
        }

        // After claiming, check if another caller completed the download while
        // we were waiting to claim. Serve from cache when available; if the cache
        // read fails or content is invalid, fall through and re-download so
        // poisoned/partial entries are self-healed.
        let backend_handle = Handle::new(path);

        // After claiming, check if another caller completed the download while
        // we were waiting to claim. Serve from cache when available; if the cache
        // read fails or content is invalid, fall through and re-download so
        // poisoned/partial entries are self-healed.
        if self.cache.path_exists(path).await {
            match self.cache.read(&backend_handle, 0, 0).await {
                Ok(data) => match Self::verify_cached_data(handle, &data) {
                    Ok(_) => {
                        let mut queue = self.download_queue.lock();
                        queue.remove(&path_buf);
                        drop(queue);
                        self.download_notify.notify_waiters();
                        return Ok(data);
                    }
                    Err(e) => {
                        tracing::warn!(target: "cache",
                            "Invalid existing cache entry {:?}, re-downloading: {}",
                            path, e);
                        let _ = self.cache.remove(path).await;
                    }
                },
                Err(e) => {
                    tracing::warn!(target: "cache",
                        "Failed to read existing cache entry {:?}, re-downloading: {}",
                        path, e);
                    let _ = self.cache.remove(path).await;
                }
            }
        }

        let data = match self.backend.read(&backend_handle, 0, 0).await {
            Ok(data) => data,
            Err(e) => {
                let mut queue = self.download_queue.lock();
                let attempts = queue
                    .get(&path_buf)
                    .and_then(|s| match s {
                        DownloadState::Downloading(n) => Some(*n),
                        _ => None,
                    })
                    .unwrap_or(1);
                tracing::error!(target: "cache",
                    "Failed to cache file {:?} (attempt {}/{}): {}",
                    path, attempts, MAX_CACHE_RETRIES, e);
                queue.insert(
                    path_buf.clone(),
                    DownloadState::Failed(e.to_string(), Instant::now(), attempts),
                );
                drop(queue);
                self.download_notify.notify_waiters();
                return Err(e);
            }
        };

        if let Err(e) = Self::verify_cached_data(handle, &data) {
            let mut queue = self.download_queue.lock();
            let attempts = queue
                .get(&path_buf)
                .and_then(|s| match s {
                    DownloadState::Downloading(n) => Some(*n),
                    _ => None,
                })
                .unwrap_or(1);
            if is_integrity(&e) {
                tracing::error!(target: "cache",
                    "Backend data for {:?} failed content verification (attempt {}/{}): {}",
                    path, attempts, MAX_CACHE_RETRIES, e);
            } else {
                tracing::warn!(target: "cache",
                    "Downloaded data for {:?} failed content verification (attempt {}/{}): {}",
                    path, attempts, MAX_CACHE_RETRIES, e);
            }
            queue.insert(
                path_buf.clone(),
                DownloadState::Failed(e.to_string(), Instant::now(), attempts),
            );
            drop(queue);
            self.download_notify.notify_waiters();
            return Err(e);
        }

        let cache_write_result: Result<()> = async {
            if let Some(parent) = path.parent() {
                self.cache.create_dir(parent).await?;
            }
            self.cache
                .write(handle, WriteContents::Borrowed(data.as_ref()))
                .await?;
            Ok(())
        }
        .await;

        {
            let mut queue = self.download_queue.lock();
            queue.remove(&path_buf);
        }
        self.download_notify.notify_waiters();

        match cache_write_result {
            Ok(_) => {
                tracing::debug!(target: "cache", "File {:?} cached successfully", path);
            }
            Err(e) => {
                tracing::warn!(target: "cache",
                    "Downloaded {:?} but failed to write cache entry; serving from backend data: {}",
                    path, e);
            }
        }

        Ok(data)
    }
}

#[async_trait]
impl StorageBackend for CacheBackend {
    async fn path_exists(&self, path: &Path) -> bool {
        self.backend.path_exists(path).await
    }

    async fn is_file(&self, path: &Path) -> bool {
        self.backend.is_file(path).await
    }

    async fn is_dir(&self, path: &Path) -> bool {
        self.backend.is_dir(path).await
    }

    async fn create(&self) -> Result<()> {
        self.cache.create().await?;
        self.backend.create().await?;
        Ok(())
    }

    async fn list_dir(&self, path: &Path) -> Result<Vec<BackendNode>> {
        self.backend.list_dir(path).await
    }

    async fn lstat(&self, path: &Path) -> Result<NodeAttr> {
        self.backend.lstat(path).await
    }

    fn is_dry_run(&self) -> bool {
        self.backend.is_dry_run()
    }

    async fn read(&self, handle: &Handle, offset: isize, length: usize) -> Result<Vec<u8>> {
        if !Self::should_cache(handle) {
            // If the handle is not eligible for caching, read directly from the primary.
            return self.backend.read(handle, offset, length).await;
        }

        loop {
            let notified = self.download_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let queue_state = {
                let queue = self.download_queue.lock();
                queue.get(handle.path).cloned()
            };

            match queue_state {
                Some(DownloadState::Removing) => {
                    notified.await;
                    continue;
                }
                Some(DownloadState::Failed(msg, since, attempts))
                    if attempts >= MAX_CACHE_RETRIES && since.elapsed() < FAILED_EXPIRY =>
                {
                    tracing::warn!(target: "cache",
                        "Cache unavailable for {:?}, reading from backend: {}",
                        handle.path, msg);
                    return self.backend.read(handle, offset, length).await;
                }
                Some(DownloadState::Failed(msg, since, attempts))
                    if attempts >= MAX_CACHE_RETRIES =>
                {
                    // Expired permanent/stale failure: try to remove any suspect
                    // cache entry before allowing normal read/populate flow.
                    match self.cache.remove(handle.path).await {
                        Ok(_) => {}
                        Err(e) if is_not_found(&e) => {}
                        Err(e) => {
                            tracing::warn!(target: "cache",
                                "Cache unavailable for {:?}, stale entry cannot be removed: {}",
                                handle.path, e);
                            {
                                let mut queue = self.download_queue.lock();
                                queue.insert(
                                    handle.path.to_path_buf(),
                                    DownloadState::Failed(msg, since, attempts),
                                );
                            }
                            self.download_notify.notify_waiters();
                            return self.backend.read(handle, offset, length).await;
                        }
                    }
                    {
                        let mut queue = self.download_queue.lock();
                        if matches!(
                            queue.get(handle.path),
                            Some(DownloadState::Failed(_, _, a)) if *a >= MAX_CACHE_RETRIES
                        ) {
                            queue.remove(handle.path);
                        }
                    }
                    self.download_notify.notify_waiters();
                    continue;
                }
                _ => {}
            }

            match self.cache.read(handle, offset, length).await {
                Ok(data) => {
                    let verify_result = if offset == 0 && length == 0 {
                        Self::verify_cached_data(handle, &data)
                    } else {
                        self.cache
                            .read(&Handle::new(handle.path), 0, 0)
                            .await
                            .and_then(|full| Self::verify_cached_data(handle, &full))
                    };

                    match verify_result {
                        Ok(_) => {
                            tracing::trace!(target: "cache", "Cache HIT: {:?}", handle.path);
                            return Ok(data);
                        }
                        Err(e) => {
                            if is_integrity(&e) {
                                tracing::warn!(target: "cache",
                                    "Invalid cache entry {:?}, invalidating and reading from backend: {}",
                                    handle.path, e);
                            } else {
                                tracing::warn!(target: "cache",
                                    "Cache entry verification failed for {:?}, invalidating and reading from backend: {}",
                                    handle.path, e);
                            }
                            if let Err(remove_err) = self.cache.remove(handle.path).await
                                && !is_not_found(&remove_err)
                            {
                                tracing::warn!(target: "cache",
                                    "Failed to invalidate invalid cache entry {:?}: {}",
                                    handle.path, remove_err);
                            }
                            return self
                                .read_verified_from_backend(handle, offset, length)
                                .await;
                        }
                    }
                }
                Err(e) if is_not_found(&e) => {
                    tracing::debug!(target: "cache", "Cache MISS: {:?}", handle.path);
                    match self.cache_file(handle).await {
                        Ok(data) => return Ok(Self::slice_cached_data(&data, offset, length)),
                        Err(cache_err) => {
                            if is_integrity(&cache_err) {
                                tracing::warn!(target: "cache",
                                    "Cached/backend data integrity check failed for {:?}: {}",
                                    handle.path, cache_err);
                                return self
                                    .read_verified_from_backend(handle, offset, length)
                                    .await;
                            }
                            tracing::warn!(target: "cache",
                                "Cache populate failed for {:?}, reading from backend: {}",
                                handle.path, cache_err);
                            return self
                                .read_verified_from_backend(handle, offset, length)
                                .await;
                        }
                    }
                }
                Err(e) => {
                    tracing::warn!(target: "cache",
                        "Failed to read cache entry {:?}, invalidating and re-downloading: {}",
                        handle.path, e);
                    if let Err(remove_err) = self.cache.remove(handle.path).await
                        && !is_not_found(&remove_err)
                    {
                        tracing::warn!(target: "cache",
                            "Failed to invalidate unreadable cache entry {:?}, reading from backend: {}",
                            handle.path, remove_err);
                        return self
                            .read_verified_from_backend(handle, offset, length)
                            .await;
                    }
                    match self.cache_file(handle).await {
                        Ok(data) => return Ok(Self::slice_cached_data(&data, offset, length)),
                        Err(cache_err) => {
                            if is_integrity(&cache_err) {
                                return self
                                    .read_verified_from_backend(handle, offset, length)
                                    .await;
                            }
                            tracing::warn!(target: "cache",
                                "Cache re-download failed for {:?}, reading from backend: {}",
                                handle.path, cache_err);
                            return self
                                .read_verified_from_backend(handle, offset, length)
                                .await;
                        }
                    }
                }
            }
        }
    }

    async fn write(&self, handle: &Handle, contents: WriteContents<'_>) -> Result<()> {
        tracing::trace!(target: "cache", "Cache: write {:?}", handle.path);
        if Self::should_cache(handle) {
            // Write to the primary backend with a reference to avoid moving ownership yet
            self.backend
                .write(handle, WriteContents::Borrowed(contents.as_ref()))
                .await?;

            // Then move ownership to the cache write. Cache write failures are not
            // fatal: the backend already has the authoritative copy. If the cache
            // cannot be updated, invalidate it so stale bytes are never served.
            let cache_write_result: Result<()> = async {
                if let Some(parent) = handle.path.parent() {
                    self.cache.create_dir(parent).await?;
                }
                self.cache.write(handle, contents).await
            }
            .await;

            if let Err(e) = cache_write_result {
                tracing::warn!(target: "cache",
                    "Failed to write cache entry {:?}, invalidating stale cache: {}",
                    handle.path, e);
                match self.cache.remove(handle.path).await {
                    Ok(_) => {}
                    Err(remove_err) if is_not_found(&remove_err) => {}
                    Err(remove_err) => {
                        tracing::warn!(target: "cache",
                            "Failed to invalidate stale cache entry {:?} after write failure: {}",
                            handle.path, remove_err);
                        let mut queue = self.download_queue.lock();
                        if matches!(
                            queue.get(handle.path),
                            Some(DownloadState::Downloading(_)) | Some(DownloadState::Removing)
                        ) {
                            tracing::warn!(target: "cache",
                                "Cache entry {:?} has an active owner; skipping stale-failure marker after write invalidation failure",
                                handle.path);
                        } else {
                            queue.insert(
                                handle.path.to_path_buf(),
                                DownloadState::Failed(
                                    format!(
                                        "stale cache invalidation failed after write failure: {}",
                                        remove_err
                                    ),
                                    Instant::now(),
                                    MAX_CACHE_RETRIES,
                                ),
                            );
                            drop(queue);
                            self.download_notify.notify_waiters();
                        }
                    }
                }
            }
        } else {
            // No caching, just pass the data through
            self.backend.write(handle, contents).await?;
        }

        Ok(())
    }

    async fn rename(&self, from: &Path, to: &Path) -> Result<()> {
        tracing::debug!(target: "cache", "Cache: rename {:?} -> {:?}", from, to);
        let paths = [from, to];
        // Claim both paths so readers cannot repopulate the cache mid-rename.
        self.claim_paths_for_removal(&paths).await;

        let mut invalidation_failures: Vec<(PathBuf, String)> = Vec::new();
        let result: Result<()> = async {
            self.backend.rename(from, to).await?;

            // Invalidate both entries: either side may hold stale bytes.
            for path in paths {
                match self.cache.remove(path).await {
                    Ok(_) => {}
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => {
                        tracing::warn!(target: "cache",
                            "Failed to invalidate cache entry {:?} after rename: {}", path, e);
                        invalidation_failures.push(((*path).to_path_buf(), e.to_string()));
                    }
                }
            }

            if invalidation_failures.is_empty() {
                Ok(())
            } else {
                let details = invalidation_failures
                    .iter()
                    .map(|(path, err)| format!("{:?}: {}", path, err))
                    .collect::<Vec<_>>()
                    .join("; ");
                tracing::warn!(target: "cache",
                    "Backend renamed {:?} -> {:?}, but stale cache invalidation failed: {}",
                    from, to, details);
                Ok(())
            }
        }
        .await;

        if invalidation_failures.is_empty() {
            self.release_paths(&paths);
        } else {
            // Paths whose cache invalidation failed must stay blocked: serving them
            // could return stale bytes after the backend rename succeeded. Reads
            // will fall back to the backend and warn.
            let states = invalidation_failures
                .into_iter()
                .map(|(path, err)| {
                    (
                        path,
                        DownloadState::Failed(
                            format!(
                                "stale cache invalidation failed after rename {:?} -> {:?}: {}",
                                from, to, err
                            ),
                            Instant::now(),
                            MAX_CACHE_RETRIES,
                        ),
                    )
                })
                .collect::<Vec<_>>();
            self.release_paths_with_state(states);

            // Paths invalidated successfully no longer have cache files; clear their
            // Removing claim so readers can re-download.
            {
                let mut queue = self.download_queue.lock();
                for path in paths {
                    let path: &Path = path;
                    if matches!(queue.get(path), Some(DownloadState::Removing)) {
                        queue.remove(path);
                    }
                }
            }
            self.download_notify.notify_waiters();
        }

        result
    }

    async fn create_dir(&self, path: &Path) -> Result<()> {
        self.backend.create_dir(path).await
    }

    async fn remove(&self, file_path: &Path) -> Result<()> {
        tracing::debug!(target: "cache", "Cache: remove {:?}", file_path);

        // Later readers must wait for the removal instead of re-downloading.
        let paths = [file_path];
        self.claim_paths_for_removal(&paths).await;

        let mut cache_remove_failed: Option<String> = None;
        let result: Result<()> = async {
            if let Err(e) = self.cache.remove(file_path).await
                && !is_not_found(&e)
            {
                tracing::warn!(target: "cache",
                    "Failed to remove cache entry {:?}, continuing with backend remove: {}",
                    file_path, e);
                cache_remove_failed = Some(e.to_string());
            }
            self.backend.remove(file_path).await?;
            Ok(())
        }
        .await;

        match (&result, cache_remove_failed) {
            (Ok(_), Some(err)) => {
                // Backend object is gone; keep cache unavailable so stale bytes
                // cannot be served if the local cache file could not be deleted.
                self.release_paths_with_state(vec![(
                    file_path.to_path_buf(),
                    DownloadState::Failed(
                        format!(
                            "stale cache entry {:?} could not be removed after backend delete: {}",
                            file_path, err
                        ),
                        Instant::now(),
                        MAX_CACHE_RETRIES,
                    ),
                )]);
            }
            _ => self.release_paths(&paths),
        }

        result
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use futures::future::join_all;

    use super::*;
    use crate::backend::{
        ContentIdType, StorageHint,
        mock::{BackendOp, MockBackend, MockEffect},
    };

    #[tokio::test]
    async fn test_cache_coalescing() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("cacheable_file", b"data".to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));

        // Inject delay in backend read
        mock.add_hook(Arc::new(|op| {
            if let BackendOp::Read { .. } = op {
                return MockEffect {
                    delay: Some(Duration::from_millis(100)),
                    ..Default::default()
                };
            }
            MockEffect::default()
        }));

        // Fire 5 concurrent reads
        let mut tasks = Vec::new();
        for _ in 0..5 {
            let cache_clone = cache.clone();
            tasks.push(tokio::spawn(async move {
                let handle = Handle {
                    path: Path::new("cacheable_file"),
                    hint: Some(StorageHint {
                        file_type: ContentIdType::Snapshot,
                        is_metadata: true,
                    }),
                };
                cache_clone.read(&handle, 0, 0).await
            }));
        }

        join_all(tasks).await;

        // Verify only 1 backend read happened
        let history = mock.history();
        let read_ops = history
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(
            read_ops, 1,
            "Expected only 1 backend read, found {}",
            read_ops
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_failed_download_fails_fast() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("failing_file", b"data".to_vec());

        mock.add_hook(Arc::new(|op| {
            if let BackendOp::Read { path, .. } = op
                && path == Path::new("failing_file")
            {
                return MockEffect {
                    result_override: Some(Err(MapacheError::Backend("injected failure".into()))),
                    ..Default::default()
                };
            }
            MockEffect::default()
        }));

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));

        let handle = Handle {
            path: Path::new("failing_file"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        // Backend read fails; cache should warn/fall back, so backend error propagates.
        assert!(cache.read(&handle, 0, 0).await.is_err());
        for _ in 0..3 {
            assert!(cache.read(&handle, 0, 0).await.is_err());
        }

        let read_ops = mock
            .history()
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(
            read_ops, 5,
            "cache failures should not block backend reads; got {read_ops} backend reads"
        );

        // Once backend recovers, reads succeed.
        mock.clear_hooks();
        mock.put_file("failing_file", b"data".to_vec());
        assert!(cache.read(&handle, 0, 0).await.is_ok());

        Ok(())
    }

    #[tokio::test]
    async fn test_cache_hit_after_miss() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("my_file", b"cached data".to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));

        let handle = Handle {
            path: Path::new("my_file"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        // First read: cache miss, backend is read
        let data = cache.read(&handle, 0, 0).await?;
        assert_eq!(data, b"cached data");

        let reads_after_first = mock
            .history()
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(reads_after_first, 1);

        // Second read: cache hit, no additional backend read
        let data2 = cache.read(&handle, 0, 0).await?;
        assert_eq!(data2, b"cached data");

        let reads_after_second = mock
            .history()
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(reads_after_second, 1);

        Ok(())
    }

    #[tokio::test]
    async fn test_write_through() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));

        let handle = Handle {
            path: Path::new("write_file"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        let data = b"hello world";
        cache.write(&handle, WriteContents::Borrowed(data)).await?;

        // Verify data was written to the backend
        let backend_data = mock.get_file("write_file").unwrap();
        assert_eq!(backend_data, data);

        // Verify data was also written to the cache
        let cached = cache.cache.read(&handle, 0, 0).await?;
        assert_eq!(cached, data);

        Ok(())
    }

    #[tokio::test]
    async fn test_rename_invalidates_cached_destination() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("to", b"old destination".to_vec());
        mock.put_file("tmp", b"repaired destination".to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let handle = Handle {
            path: Path::new("to"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        assert_eq!(cache.read(&handle, 0, 0).await?, b"old destination");

        // ECC repair renames a hint-less temp file over a cached object.
        cache.rename(Path::new("tmp"), Path::new("to")).await?;
        assert!(!cache.cache.path_exists(Path::new("to")).await);
        assert_eq!(cache.read(&handle, 0, 0).await?, b"repaired destination");

        Ok(())
    }

    #[tokio::test]
    async fn test_rename_cache_invalidation_failure_falls_back_to_backend() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("to", b"old destination".to_vec());
        mock.put_file("tmp", b"repaired destination".to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let handle = Handle {
            path: Path::new("to"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        assert_eq!(cache.read(&handle, 0, 0).await?, b"old destination");

        // Make cache invalidation fail for the destination after backend rename succeeds.
        // Removing an entry requires write permission on the cache root.
        #[cfg(unix)]
        let cache_root = temp_dir.path().to_path_buf();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cache_root, std::fs::Permissions::from_mode(0o555))?;
        }

        cache
            .rename(Path::new("tmp"), Path::new("to"))
            .await
            .expect("rename should not fail due to cache invalidation");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cache_root, std::fs::Permissions::from_mode(0o755))?;
        }

        // The backend already renamed; cache must not serve stale bytes.
        let data = cache.read(&handle, 0, 0).await?;
        assert_eq!(data, b"repaired destination");

        // Recovery: clear failure state and remove the poisoned cache entry, then
        // the read should self-heal from backend/cache normally.
        {
            let mut queue = cache.download_queue.lock();
            queue.remove(Path::new("to"));
        }
        let stale_cache_path = temp_dir.path().join("to");
        if stale_cache_path.exists() {
            #[cfg(unix)]
            {
                use std::os::unix::fs::PermissionsExt;
                if let Ok(meta) = std::fs::metadata(&stale_cache_path) {
                    let mut perms = meta.permissions();
                    perms.set_mode(0o644);
                    let _ = std::fs::set_permissions(&stale_cache_path, perms);
                }
            }
            let _ = std::fs::remove_file(&stale_cache_path);
        }
        assert_eq!(cache.read(&handle, 0, 0).await?, b"repaired destination");

        Ok(())
    }

    #[tokio::test]
    async fn test_unreadable_cache_entry_is_self_healed() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("corrupt", b"good data".to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let handle = Handle {
            path: Path::new("corrupt"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        assert_eq!(cache.read(&handle, 0, 0).await?, b"good data");

        // Make the cached file unreadable. Cache files are readonly; chmod first.
        let cache_path = temp_dir.path().join("corrupt");
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&cache_path, std::fs::Permissions::from_mode(0o000))?;
        }
        #[cfg(not(unix))]
        {
            // On Windows, permission-based unreadability is unreliable in CI.
            // Replacing the file with a directory makes reads fail deterministically.
            let mut perms = std::fs::metadata(&cache_path)?.permissions();
            perms.set_readonly(false);
            std::fs::set_permissions(&cache_path, perms)?;
            std::fs::remove_file(&cache_path)?;
            std::fs::create_dir(&cache_path)?;
        }

        let data = cache.read(&handle, 0, 0).await?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            // Best-effort cleanup so tempdir drop works on all platforms.
            let _ = std::fs::set_permissions(&cache_path, std::fs::Permissions::from_mode(0o644));
        }
        #[cfg(not(unix))]
        {
            if cache_path.is_dir() {
                let _ = std::fs::remove_dir(&cache_path);
            } else if cache_path.exists() {
                let mut perms = std::fs::metadata(&cache_path)
                    .map(|m| m.permissions())
                    .unwrap_or_else(|_| std::fs::metadata(temp_dir.path()).unwrap().permissions());
                perms.set_readonly(false);
                let _ = std::fs::set_permissions(&cache_path, perms);
                let _ = std::fs::remove_file(&cache_path);
            }
        }
        assert_eq!(data, b"good data");

        let read_ops = mock
            .history()
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(
            read_ops, 2,
            "unreadable cache entry should trigger a re-download"
        );

        Ok(())
    }

    #[tokio::test]
    async fn test_content_id_mismatch_in_cache_is_self_healed() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        let good = b"good data";
        let id = ID::from_content(good);
        let name = id.to_hex();
        mock.put_file(name.clone(), good.to_vec());

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let handle = Handle {
            path: Path::new(&name),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        assert_eq!(cache.read(&handle, 0, 0).await?, good);

        let cache_path = temp_dir.path().join(&name);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = std::fs::metadata(&cache_path)?.permissions();
            perms.set_mode(0o644);
            std::fs::set_permissions(&cache_path, perms)?;
        }
        #[cfg(not(unix))]
        {
            let mut perms = std::fs::metadata(&cache_path)?.permissions();
            perms.set_readonly(false);
            std::fs::set_permissions(&cache_path, perms)?;
        }
        std::fs::write(&cache_path, b"tampered data")?;

        let data = cache.read(&handle, 0, 0).await?;
        #[cfg(not(unix))]
        {
            if let Ok(meta) = std::fs::metadata(&cache_path) {
                let mut perms = meta.permissions();
                perms.set_readonly(false);
                let _ = std::fs::set_permissions(&cache_path, perms);
            }
        }
        assert_eq!(data, good);

        let read_ops = mock
            .history()
            .iter()
            .filter(|e| matches!(e.op, BackendOp::Read { .. }))
            .count();
        assert_eq!(read_ops, 2, "content mismatch should trigger a re-download");

        Ok(())
    }

    #[tokio::test]
    async fn test_backend_content_id_mismatch_is_fatal() -> Result<()> {
        let good = b"good data";
        let id = ID::from_content(good);
        let name = id.to_hex();
        let bad = b"tampered backend data".to_vec();

        let mock = Arc::new(MockBackend::new());
        mock.put_file(name.clone(), bad);

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let handle = Handle {
            path: Path::new(&name),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        let err = cache
            .read(&handle, 0, 0)
            .await
            .expect_err("backend integrity mismatch must be fatal");
        assert!(matches!(err, MapacheError::Integrity(_)));
        assert!(!cache.cache.path_exists(Path::new(&name)).await);

        Ok(())
    }

    #[tokio::test]
    async fn test_cache_miss_returns_downloaded_data_after_invalidation() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("racy_read", b"fresh data".to_vec());
        mock.add_hook(Arc::new(|op| match op {
            BackendOp::Read { path, .. } if path == Path::new("racy_read") => MockEffect {
                delay: Some(Duration::from_millis(100)),
                ..Default::default()
            },
            _ => MockEffect::default(),
        }));

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));
        let _handle = Handle {
            path: Path::new("racy_read"),
            hint: Some(StorageHint {
                file_type: ContentIdType::Snapshot,
                is_metadata: true,
            }),
        };

        let reader = {
            let cache = cache.clone();
            tokio::spawn(async move {
                cache
                    .read(
                        &Handle {
                            path: Path::new("racy_read"),
                            hint: Some(StorageHint {
                                file_type: ContentIdType::Snapshot,
                                is_metadata: true,
                            }),
                        },
                        0,
                        0,
                    )
                    .await
            })
        };

        // Wait until the reader has claimed the download.
        let downloading = async {
            loop {
                if matches!(
                    cache.download_queue.lock().get(Path::new("racy_read")),
                    Some(DownloadState::Downloading(_))
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(2), downloading)
            .await
            .expect("reader did not start downloading");

        // Simulate a concurrent invalidation/removal that deletes the just-written
        // cache file before the reader serves bytes. The reader must still return
        // the data it downloaded.
        let _ = cache.cache.remove(Path::new("racy_read")).await;

        let data = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("reader hung")
            .expect("reader task panicked")?;
        assert_eq!(data, b"fresh data");

        Ok(())
    }

    #[tokio::test]
    async fn test_remove_blocks_new_downloads() -> Result<()> {
        let mock = Arc::new(MockBackend::new());
        mock.put_file("racy", b"old bytes".to_vec());

        // Hold both operations briefly to overlap the removal with a reader
        // that starts after the removal guard has been claimed.
        mock.add_hook(Arc::new(|op| match op {
            BackendOp::Read { path, .. } if path == Path::new("racy") => MockEffect {
                delay: Some(Duration::from_millis(100)),
                ..Default::default()
            },
            BackendOp::Remove(path) if path == Path::new("racy") => MockEffect {
                delay: Some(Duration::from_millis(100)),
                ..Default::default()
            },
            _ => MockEffect::default(),
        }));

        let temp_dir = tempfile::tempdir()?;
        let cache = Arc::new(CacheBackend::new(
            temp_dir.path().to_path_buf(),
            mock.clone(),
        ));

        let remover = {
            let cache = cache.clone();
            tokio::spawn(async move { cache.remove(Path::new("racy")).await })
        };

        let guard_claimed = async {
            loop {
                if matches!(
                    cache.download_queue.lock().get(Path::new("racy")),
                    Some(DownloadState::Removing)
                ) {
                    break;
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::time::timeout(Duration::from_secs(2), guard_claimed)
            .await
            .expect("removal guard was not claimed");

        let reader = {
            let cache = cache.clone();
            tokio::spawn(async move {
                cache
                    .read(
                        &Handle {
                            path: Path::new("racy"),
                            hint: Some(StorageHint {
                                file_type: ContentIdType::Snapshot,
                                is_metadata: true,
                            }),
                        },
                        0,
                        0,
                    )
                    .await
            })
        };

        tokio::task::yield_now().await;
        assert!(!reader.is_finished(), "reader must wait for the removal");

        remover.await.expect("remover task panicked")?;
        let read_result = tokio::time::timeout(Duration::from_secs(2), reader)
            .await
            .expect("reader hung after removal")
            .expect("reader task panicked");

        assert!(
            read_result.is_err(),
            "a reader must not resurrect a removed object in the cache"
        );
        assert!(!mock.path_exists(Path::new("racy")).await);
        assert!(!cache.cache.path_exists(Path::new("racy")).await);

        Ok(())
    }
}
