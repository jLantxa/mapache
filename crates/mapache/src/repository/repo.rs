use std::{
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
};

use async_trait::async_trait;
use futures::{StreamExt, TryStreamExt, stream};
use serde::de::DeserializeOwned;
use zeroize::Zeroizing;

use crate::{
    backend::{
        Handle, StorageBackend, StorageHint, WriteContents, cache::CacheBackend, dry::DryBackend,
    },
    commands::Compression,
    common::{
        self, BlobType, ContentIdType, ID, SaveID,
        compression_policy::{CompressionHint, CompressionPolicy},
        error::{MapacheError, Result},
        parallelism,
        time::Duration,
        traits::{BlobLoader, BlobSaver},
    },
    ecc,
    fs::node::Node,
    repository::{
        index::{self, ColdIndexLoader, Index, IndexFile, IndexMode, MasterIndex},
        keys::{self, KeyManager},
        lock::{Lock, LockHandle},
        manifest::{EccConfig, Manifest},
        packer::{PackSaver, PackSaverRequest},
        snapshot::Snapshot,
        storage::{EncodingContext, SecureStorage},
    },
    ui::{self},
    utils::collections::IdSet,
};

pub const THIS_REPOSITORY_VERSION: u32 = 2;

pub const OBJECTS_DIR: &str = "objects";
pub const SNAPSHOTS_DIR: &str = "snapshots";
pub const INDEX_DIR: &str = "index";
pub const MANIFEST_PATH: &str = "manifest";
pub const KEYS_DIR: &str = "keys";
pub const LOCKS_DIR: &str = "locks";

pub(crate) const REPO_TMP_EXTENSION: &str = "tmp";
pub(crate) const REPO_DROPPED_EXTENSION: &str = "dropped";
pub(crate) const REPO_ECC_EXTENSION: &str = "ecc";

pub(crate) type OpenResult = (Arc<Repository>, Arc<SecureStorage>);
pub(crate) type OpenWithLockResult = (Arc<Repository>, Arc<SecureStorage>, LockHandle);

const OBJECTS_DIR_FANOUT: usize = 2;

/// A pair of sizes representing raw and encoded (compressed/encrypted) bytes.
#[derive(Debug, Default, Copy, Clone)]
pub struct SizePair {
    /// Original size of the data.
    pub raw: u64,
    /// Size of the data after encoding.
    pub encoded: u64,
}

impl SizePair {
    pub fn new(raw: u64, encoded: u64) -> Self {
        Self { raw, encoded }
    }

    pub fn zero() -> Self {
        Self { raw: 0, encoded: 0 }
    }
}

impl std::ops::Add for SizePair {
    type Output = SizePair;
    #[inline]
    fn add(self, rhs: SizePair) -> SizePair {
        SizePair {
            raw: self.raw + rhs.raw,
            encoded: self.encoded + rhs.encoded,
        }
    }
}

impl std::ops::AddAssign for SizePair {
    #[inline]
    fn add_assign(&mut self, rhs: SizePair) {
        self.raw += rhs.raw;
        self.encoded += rhs.encoded;
    }
}

/// Authentication credentials of a user.
#[derive(Debug)]
pub struct Auth {
    pub username: String,
    pub password: Zeroizing<String>,
}

/// Configuration options for a repository.
#[derive(Debug, Clone)]
pub struct RepoConfig {
    /// Maximum size of a pack file in bytes.
    pub pack_size: u64,
    /// Whether to use the local metadata cache.
    pub use_cache: bool,
    /// Compression level to use for new data.
    pub(crate) compression: Compression,
    /// Index loading mode: eager (all in RAM) or lazy (hot + cold).
    pub index_mode: IndexMode,
    /// Per-file compression heuristic for new data (skip/force patterns, probe).
    pub(crate) compress_policy: CompressionPolicy,
}

/// Thread-safe statistics for a repository.
#[derive(Debug, Default)]
pub struct RepoStats {
    pub raw_bytes: AtomicU64,
    pub encoded_bytes: AtomicU64,
    pub data_blobs: AtomicU64,

    pub meta_raw_bytes: AtomicU64,
    pub meta_encoded_bytes: AtomicU64,
    pub meta_blobs: AtomicU64,

    pub index_raw_bytes: AtomicU64,
    pub index_meta_bytes: AtomicU64,

    pub ecc_bytes: AtomicU64,
}

/// A snapshot of repository statistics at a point in time.
#[derive(Debug, Clone, Copy, Default)]
pub struct RepoStatsSnapshot {
    pub data: SizePair,
    pub meta: SizePair,
    pub total: SizePair,
    pub blobs: u64,
    pub meta_blobs: u64,
    pub index: SizePair,
    pub ecc: u64,
}

impl RepoStats {
    pub fn reset(&self) {
        self.raw_bytes.store(0, Ordering::Relaxed);
        self.encoded_bytes.store(0, Ordering::Relaxed);
        self.data_blobs.store(0, Ordering::Relaxed);
        self.meta_raw_bytes.store(0, Ordering::Relaxed);
        self.meta_encoded_bytes.store(0, Ordering::Relaxed);
        self.meta_blobs.store(0, Ordering::Relaxed);
        self.index_raw_bytes.store(0, Ordering::Relaxed);
        self.index_meta_bytes.store(0, Ordering::Relaxed);
        self.ecc_bytes.store(0, Ordering::Relaxed);
    }

    pub fn snapshot(&self) -> RepoStatsSnapshot {
        let rb = self.raw_bytes.load(Ordering::Relaxed);
        let eb = self.encoded_bytes.load(Ordering::Relaxed);
        let mrb = self.meta_raw_bytes.load(Ordering::Relaxed);
        let meb = self.meta_encoded_bytes.load(Ordering::Relaxed);
        let blobs = self.data_blobs.load(Ordering::Relaxed);
        let meta_blobs = self.meta_blobs.load(Ordering::Relaxed);
        let index_raw = self.index_raw_bytes.load(Ordering::Relaxed);
        let index_meta = self.index_meta_bytes.load(Ordering::Relaxed);
        let ecc = self.ecc_bytes.load(Ordering::Relaxed);

        RepoStatsSnapshot {
            data: SizePair::new(rb, eb),
            meta: SizePair::new(mrb, meb),
            total: SizePair::new(rb + mrb, eb + meb),
            blobs,
            meta_blobs,
            index: SizePair::new(index_raw, index_meta),
            ecc,
        }
    }
}

/// The Repository struct is the central entry point for all repository operations.
///
/// It manages the lifecycle of a repository, including:
/// - Authentication and key management through [SecureStorage].
/// - High-level I/O operations for snapshots, trees, and blobs.
/// - Data packing and indexing to optimize storage and retrieval.
/// - Concurrency control via repository locks.
///
/// A Repository instance is usually obtained by calling [Repository::try_open_with_lock]
/// or [Repository::try_open_unlocked].
pub struct Repository {
    manifest: Manifest,

    // Storage
    backend: Arc<dyn StorageBackend>,
    secure_storage: Arc<SecureStorage>,

    /// Compression preset for new blobs (None = store blobs uncompressed).
    compression: Compression,

    /// Per-file compression heuristic for new blobs.
    compress_policy: CompressionPolicy,

    // Paths
    objects_path: PathBuf,
    snapshot_path: PathBuf,
    index_path: PathBuf,
    keys_path: PathBuf,
    locks_path: PathBuf,

    master_index: Arc<MasterIndex>,
    index_reload_lock: Arc<tokio::sync::Mutex<()>>,

    // Packing
    max_packer_size: u64,
    pack_saver_tx: parking_lot::RwLock<Option<crossbeam_channel::Sender<PackSaverRequest>>>,
    pack_saver_handle: parking_lot::RwLock<Option<std::thread::JoinHandle<Result<()>>>>,

    // Stats
    pub(super) stats: RepoStats,
}

impl BlobSaver for Repository {
    fn save_blob(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
    ) -> Result<ID> {
        self.encode_and_save_blob(blob_type, data, save_id)
    }

    fn compression_policy(&self) -> &CompressionPolicy {
        &self.compress_policy
    }

    fn is_compressible(&self, sample: &[u8]) -> bool {
        self.secure_storage.is_compressible(sample)
    }

    fn probe_compression_hint(&self, sample: &[u8]) -> Option<CompressionHint> {
        if matches!(self.compression, Compression::None) || !self.compress_policy.probe {
            return None;
        }
        Some(if self.is_compressible(sample) {
            CompressionHint::Compress
        } else {
            CompressionHint::Store
        })
    }

    fn save_blob_with_hint(
        &self,
        hint: CompressionHint,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
    ) -> Result<ID> {
        self.encode_and_save_blob_with_hint(blob_type, data, save_id, hint)
    }
}

#[async_trait]
impl BlobLoader for Repository {
    async fn load_blob(&self, id: &ID) -> Result<Vec<u8>> {
        self.load_blob(id).await
    }

    async fn blob_len(&self, id: &ID) -> Result<Option<u64>> {
        Ok(self
            .master_index
            .get(id)
            .await?
            .map(|locator| locator.raw_length as u64))
    }
}

#[async_trait]
impl ColdIndexLoader for Repository {
    async fn load_index(&self, file_id: &ID) -> Result<Index> {
        self.load_index_from_file(*file_id).await
    }
}

impl Repository {
    /// Create and initialize a new repository
    pub async fn init(
        repo_version: u32,
        auth: &Auth,
        keyfile_path: Option<&PathBuf>,
        backend: Arc<dyn StorageBackend>,
        ecc_config: Option<EccConfig>,
        calibrate_kdf: bool,
    ) -> Result<Manifest> {
        if repo_version != THIS_REPOSITORY_VERSION {
            return Err(MapacheError::Repo(format!(
                "unsupported repository format version '{repo_version}'"
            )));
        }

        tracing::info!(target: "repo", "Checking for existing repository");
        if backend.path_exists(Path::new(MANIFEST_PATH)).await {
            tracing::error!(target: "repo", "Repository already exists");
            return Err(MapacheError::RepoAlreadyExists);
        }

        backend
            .create()
            .await
            .inspect_err(
                |e| tracing::error!(target: "repo", "Failed to create root directory: {e}"),
            )
            .map_err(|e| MapacheError::Backend(format!("could not create root directory: {e}")))?;
        tracing::debug!(target: "repo", "Root directory created");

        let keys_path = PathBuf::from(KEYS_DIR);
        backend.create_dir(&keys_path).await?;
        tracing::debug!(target: "repo", "Keys directory created");

        // Create new key
        tracing::info!(target: "repo", "Generating master key and keyfile");
        let master_key = KeyManager::generate_new_master_key();
        let keyfile = KeyManager::generate_key_file(auth, &master_key, calibrate_kdf)
            .inspect_err(|e| tracing::error!(target: "repo", "Key generation failed: {e}"))
            .map_err(|e| MapacheError::Crypto(format!("could not generate key: {e}")))?;
        tracing::info!(
            target: "repo",
            "Keyfile generated (kdf algorithm: {})",
            keyfile.get("kdf").and_then(|k| k.get("algorithm")).and_then(|a| a.as_str()).unwrap_or("argon2id")
        );
        let secure_storage = Arc::new(
            SecureStorage::new()
                .with_compression(Compression::Fast.to_level())
                .with_key(&master_key)?,
        );

        let keyfile_json = serde_json::to_string_pretty(&keyfile)?;
        let keyfile_json = secure_storage.compress(keyfile_json.as_bytes())?;
        let keyfile_id = ID::from_content(&keyfile_json);
        match keyfile_path {
            Some(p) => {
                std::fs::write(p, &keyfile_json)
                    .inspect_err(|e| tracing::error!(target: "repo", "Failed to write keyfile to '{}': {e}", p.display()))
                    ?;
                tracing::info!(target: "repo", "Keyfile written to {}", p.display());
            }
            None => {
                let p = keys_path.join(keyfile_id.to_hex());
                let handle = Handle::new_with_hint(&p, ContentIdType::Key, true);
                backend
                    .write(&handle, WriteContents::Owned(keyfile_json))
                    .await
                    .inspect_err(
                        |e| tracing::error!(target: "repo", "Failed to write keyfile to backend: {e}"),
                    )?;
                tracing::info!(target: "repo", "Keyfile written to backend: {}", p.display());
            }
        }

        // Init repository structure
        let objects_path = PathBuf::from(OBJECTS_DIR);
        let snapshot_path = PathBuf::from(SNAPSHOTS_DIR);
        let index_path = PathBuf::from(INDEX_DIR);
        let locks_path = PathBuf::from(LOCKS_DIR);

        // Save new manifest
        tracing::info!(target: "repo", "Creating manifest v{THIS_REPOSITORY_VERSION}");
        let manifest = match ecc_config {
            Some(ecc) => Manifest::new_with_ecc(THIS_REPOSITORY_VERSION, ecc),
            None => Manifest::new(THIS_REPOSITORY_VERSION),
        };

        let manifest_path = Path::new(MANIFEST_PATH);
        let manifest_bytes = serde_json::to_string_pretty(&manifest)?.into_bytes();
        let encoded_manifest = secure_storage.encode(&manifest_bytes)?;
        backend
            .write(
                &Handle::new(manifest_path),
                WriteContents::Owned(encoded_manifest),
            )
            .await
            .inspect_err(|e| tracing::error!(target: "repo", "Failed to write manifest: {e}"))?;

        backend.create_dir(&objects_path).await?;
        let num_folders: usize = 1 << (4 * OBJECTS_DIR_FANOUT);
        for n in 0x00..num_folders {
            backend
                .create_dir(&objects_path.join(format!("{n:0>OBJECTS_DIR_FANOUT$x}")))
                .await?;
        }
        tracing::debug!(target: "repo", "Objects directory with {num_folders} fanout folders created");

        backend.create_dir(&snapshot_path).await?;
        backend.create_dir(&index_path).await?;
        backend.create_dir(&locks_path).await?;
        tracing::info!(target: "repo", "Repository structure created");

        Ok(manifest)
    }

    /// Try to open a repository and acquire a lock.
    pub async fn try_open_with_lock(
        auth: &Auth,
        key_file_path: Option<&PathBuf>,
        backend: Arc<dyn StorageBackend>,
        config: RepoConfig,
        exclusive_lock: bool,
        retry_duration: Option<Duration>,
    ) -> Result<OpenWithLockResult> {
        let dry_run = backend.is_dry_run();
        let (repo, secure_storage) =
            Self::try_open_unlocked(auth, key_file_path, backend, config).await?;

        tracing::info!(target: "repo", "Acquiring lock (exclusive={exclusive_lock})");
        let lock = repo
            .try_acquire_lock_with_retry(exclusive_lock, retry_duration)
            .await?;
        tracing::info!(target: "repo", "Lock acquired");

        let lock_handle = LockHandle::new(repo.clone(), lock, !dry_run);

        Ok((repo, secure_storage, lock_handle))
    }

    /// Try to open a repository without acquiring a lock.
    pub async fn try_open_unlocked(
        auth: &Auth,
        key_file_path: Option<&PathBuf>,
        backend: Arc<dyn StorageBackend>,
        config: RepoConfig,
    ) -> Result<OpenResult> {
        tracing::info!(target: "repo", "Opening repository");
        let key_manager = KeyManager::new(backend.clone());

        let (_key_id, master_key) = key_manager.retrieve_master_key(auth, key_file_path).await?;
        tracing::info!(target: "repo", "Master key retrieved");

        let secure_storage = Arc::new(
            SecureStorage::new()
                .with_compression(config.compression.to_level())
                .with_key(&master_key)?,
        );

        let repo = Repository::open(backend, secure_storage.clone(), config.clone()).await?;
        tracing::info!(target: "repo", "Repository opened");

        let version = repo.manifest().version();
        tracing::info!(target: "repo", "Repository version: {version}");
        if version != THIS_REPOSITORY_VERSION {
            return Err(MapacheError::Repo(format!(
                "unsupported repository format version '{version}' (expected '{}')",
                THIS_REPOSITORY_VERSION
            )));
        }

        repo.manifest().validate_algorithms()?;

        tracing::info!(target: "repo", "Nonce position: end");
        Ok((repo, secure_storage))
    }

    /// Open an existing repository from a directory
    async fn open(
        backend: Arc<dyn StorageBackend>,
        secure_storage: Arc<SecureStorage>,
        config: RepoConfig,
    ) -> Result<Arc<Self>> {
        let manifest = Self::load_manifest(secure_storage.clone(), backend.clone()).await?;

        // If use cache, wrap the backend in a cache
        let backend = match config.use_cache {
            true => {
                let repo_id = manifest.id().to_hex();
                let cache_dir = CacheBackend::default_dir().join(repo_id);
                Arc::new(CacheBackend::new(cache_dir.to_owned(), backend.clone()))
            }
            false => backend,
        };

        let master_index = Arc::new(MasterIndex::new(config.index_mode));

        let repo = Repository {
            manifest,
            backend,
            objects_path: PathBuf::from(OBJECTS_DIR),
            snapshot_path: PathBuf::from(SNAPSHOTS_DIR),
            index_path: PathBuf::from(INDEX_DIR),
            keys_path: PathBuf::from(KEYS_DIR),
            locks_path: PathBuf::from(LOCKS_DIR),
            secure_storage,
            max_packer_size: config.pack_size,
            compression: config.compression,
            compress_policy: config.compress_policy,
            master_index,
            index_reload_lock: Arc::new(tokio::sync::Mutex::new(())),
            pack_saver_tx: parking_lot::RwLock::new(None),
            pack_saver_handle: parking_lot::RwLock::new(None),
            stats: RepoStats::default(),
        };

        let repo = Arc::new(repo);
        repo.master_index.set_loader(repo.clone());

        Ok(repo)
    }

    /// Returns a reference to the repo manifest.
    pub fn manifest(&self) -> &Manifest {
        &self.manifest
    }

    /// Saves the manifest to the backend.
    pub async fn save_manifest(&self, manifest: &Manifest) -> Result<()> {
        let manifest_bytes = serde_json::to_string_pretty(manifest)?.into_bytes();
        let encoded = self.secure_storage.encode(&manifest_bytes)?;

        let tmp = Path::new("manifest.tmp");
        self.backend
            .write(&Handle::new(tmp), WriteContents::Owned(encoded))
            .await
            .map_err(|e| MapacheError::Repo(format!("failed to save manifest: {e}")))?;
        self.backend
            .rename(tmp, Path::new(MANIFEST_PATH))
            .await
            .map_err(|e| MapacheError::Repo(format!("failed to rename manifest: {e}")))?;

        Ok(())
    }

    /// Returns the format version of the repository that was opened.
    pub fn repo_version(&self) -> u32 {
        self.manifest.version()
    }

    /// Get the repository backend
    pub fn backend(&self) -> Arc<dyn StorageBackend> {
        self.backend.clone()
    }

    pub(crate) async fn for_dry_run(&self) -> Result<Arc<Self>> {
        Self::open(
            Arc::new(DryBackend::new(self.backend())),
            self.secure_storage(),
            RepoConfig {
                pack_size: self.max_packer_size,
                use_cache: false,
                compression: self.compression,
                index_mode: self.master_index.index_mode(),
                compress_policy: self.compress_policy.clone(),
            },
        )
        .await
    }

    /// Get the secure storage
    pub fn secure_storage(&self) -> Arc<SecureStorage> {
        self.secure_storage.clone()
    }

    /// Returns a repository handle with a different compression preset.
    ///
    /// The backend, cipher and master index are shared with `self`; only the
    /// compression preset (and the zstd level used to encode new blobs) differ.
    /// This lets a single snapshot override the repository-wide default without
    /// reopening the repository.
    pub(crate) fn with_compression(&self, compression: Compression) -> Result<Arc<Self>> {
        let secure_storage = Arc::new(
            self.secure_storage
                .with_compression_level(compression.to_level()),
        );

        Ok(Arc::new(Self {
            manifest: self.manifest.clone(),
            backend: self.backend.clone(),
            secure_storage,
            compression,
            compress_policy: self.compress_policy.clone(),
            objects_path: self.objects_path.clone(),
            snapshot_path: self.snapshot_path.clone(),
            index_path: self.index_path.clone(),
            keys_path: self.keys_path.clone(),
            master_index: self.master_index.clone(),
            index_reload_lock: self.index_reload_lock.clone(),
            locks_path: self.locks_path.clone(),
            max_packer_size: self.max_packer_size,
            pack_saver_tx: parking_lot::RwLock::new(None),
            pack_saver_handle: parking_lot::RwLock::new(None),
            stats: RepoStats::default(),
        }))
    }

    /// Decides whether a blob should be compressed.
    ///
    /// A `Store` hint and a `--compression none` preset disable compression;
    /// `Auto` and `Compress` fall back to the content probe.
    fn should_compress_blob(&self, hint: CompressionHint, data: &[u8]) -> bool {
        if matches!(self.compression, Compression::None) {
            return false;
        }
        self.compress_policy
            .should_compress(hint, data, |s| self.is_compressible(s))
    }

    /// Writes a new pack footer entry for an already indexed zero blob,
    /// bypassing deduplication. Used by GC before deleting the old entry's pack.
    pub fn resave_zero_blob(&self, id: ID, raw_length: u32) -> Result<()> {
        let tx = self
            .pack_saver_tx
            .read()
            .as_ref()
            .ok_or_else(|| MapacheError::Repo("packer is stopped or not initialized".to_string()))?
            .clone();

        tx.send(PackSaverRequest::SaveBlob {
            id,
            blob_type: BlobType::Zero,
            data: Vec::new(),
            raw_length: raw_length as u64,
            compressed: false,
            seq: None,
        })
        .map_err(|e| MapacheError::Repo(format!("packer channel closed: {e}")))
    }

    /// Saves a blob whose encoded payload is already available, without
    /// decoding, compressing or encrypting it again.
    ///
    /// Used by `clean`: the GC loader has already decoded the payload to verify
    /// its content ID, so re-encoding it with unchanged settings would produce
    /// byte-identical bytes and only waste CPU. Compressible blobs keep their
    /// original `compressed` flag from the source pack descriptor.
    pub fn save_encoded_blob(
        &self,
        id: ID,
        blob_type: BlobType,
        encoded_data: Vec<u8>,
        raw_length: u64,
        compressed: bool,
        seq: Option<u64>,
    ) -> Result<ID> {
        if !self.master_index.add_pending_blob(id) {
            return Ok(id);
        }

        let result =
            self.enqueue_encoded_blob(id, blob_type, encoded_data, raw_length, compressed, seq);
        if result.is_err() {
            self.master_index.remove_pending_blob(&id);
        }
        result
    }

    /// Encodes and saves a blob in the repository. This blob can be packed with other blobs in a pack file.
    /// Returns the ID of the saved blob.
    ///
    /// NOTE: This is a synchronous, CPU-intensive operation (hashing and encryption).
    /// If called from an async context, it should be wrapped in `tokio::task::spawn_blocking`.
    pub fn encode_and_save_blob(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
    ) -> Result<ID> {
        self.encode_and_save_blob_with_hint(blob_type, data, save_id, CompressionHint::Compress)
    }

    /// Like [`Self::encode_and_save_blob`], but honours a per-blob compression
    /// hint (used to skip zstd on already-compressed data and to store raw when
    /// compression does not pay off).
    pub fn encode_and_save_blob_with_hint(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
        hint: CompressionHint,
    ) -> Result<ID> {
        self.save_encoded_blob_with_hint(blob_type, data, save_id, hint, None)
    }

    /// Like [`Self::encode_and_save_blob_with_hint`], but attaches the GC
    /// repack sequence so `PackSaver` preserves physical blob order.
    pub fn encode_and_save_blob_with_hint_ordered(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
        hint: CompressionHint,
        seq: u64,
    ) -> Result<ID> {
        self.save_encoded_blob_with_hint(blob_type, data, save_id, hint, Some(seq))
    }

    fn save_encoded_blob_with_hint(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        save_id: SaveID,
        hint: CompressionHint,
        seq: Option<u64>,
    ) -> Result<ID> {
        let id = match save_id {
            SaveID::CalculateID => ID::from_content(&data),
            SaveID::WithID(id) => id,
        };

        // Atomically claim this blob. If it's already pending (another thread
        // is encoding the same content) or already in the index, skip.
        //
        // This MUST happen before any encoding or channel send, so that the
        // claim is the only decision point. Claiming later — after the blob is
        // already on its way to the packer — would let two threads encoding the
        // same content both send it, producing duplicate footer entries for one
        // blob while the index keeps a single entry.
        if !self.master_index.add_pending_blob(id) {
            return Ok(id);
        }

        // From this point on the blob is claimed as pending. Every failure must
        // release the claim, otherwise a retry of the same content would be
        // silently skipped (`add_pending_blob` returns false) and the blob would
        // never reach a pack even though callers got a success ID.
        let result = self.encode_and_enqueue_blob(blob_type, data, id, hint, seq);
        if result.is_err() {
            self.master_index.remove_pending_blob(&id);
        }
        result
    }

    /// Encodes an already-claimed blob and hands it to the packer.
    ///
    /// The caller must have claimed `id` via `add_pending_blob` and is
    /// responsible for releasing the claim if this method fails.
    fn encode_and_enqueue_blob(
        &self,
        blob_type: BlobType,
        data: WriteContents<'_>,
        id: ID,
        hint: CompressionHint,
        seq: Option<u64>,
    ) -> Result<ID> {
        // Zero blobs use a footer descriptor without occupying pack data bytes.
        if blob_type == BlobType::Zero {
            let raw_length = u32::try_from(data.len()).map_err(|_| {
                MapacheError::Integrity(format!(
                    "zero blob raw size ({}) exceeds u32::MAX",
                    data.len()
                ))
            })? as u64;

            let tx = {
                let tx_guard = self.pack_saver_tx.read();
                tx_guard
                    .as_ref()
                    .ok_or_else(|| {
                        MapacheError::Repo("packer is stopped or not initialized".to_string())
                    })?
                    .clone()
            };

            tx.send(PackSaverRequest::SaveBlob {
                id,
                blob_type,
                data: Vec::new(),
                raw_length,
                compressed: false,
                seq,
            })
            .map_err(|e| MapacheError::Repo(format!("packer channel closed: {e}")))?;

            return Ok(id);
        }

        let raw_length = data.len() as u64;

        // Decide per blob whether to run zstd. A `--compression none` preset and
        // a `Store` hint win outright; `Auto`/`Compress` fall back to the content
        // heuristic.
        let want_compress = self.should_compress_blob(hint, data.as_ref());

        let mut encoded_data = if want_compress {
            self.secure_storage.encode(&data)?
        } else {
            self.secure_storage.encrypt(&data)?
        };

        // Raw-store fallback: if compression did not pay off, store the plain
        // (encrypted) bytes instead of a larger zstd frame.
        let mut compressed = want_compress;
        if want_compress && encoded_data.len() >= data.len() {
            encoded_data = self.secure_storage.encrypt(&data)?;
            compressed = false;
        }

        self.enqueue_encoded_blob(id, blob_type, encoded_data, raw_length, compressed, seq)
    }

    /// Hands an already-encoded blob to the packer. The caller must have
    /// claimed `id` via `add_pending_blob`.
    fn enqueue_encoded_blob(
        &self,
        id: ID,
        blob_type: BlobType,
        encoded_data: Vec<u8>,
        raw_length: u64,
        compressed: bool,
        seq: Option<u64>,
    ) -> Result<ID> {
        let tx = {
            let tx_guard = self.pack_saver_tx.read();
            tx_guard
                .as_ref()
                .ok_or_else(|| {
                    MapacheError::Repo("packer is stopped or not initialized".to_string())
                })?
                .clone()
        };

        tx.send(PackSaverRequest::SaveBlob {
            id,
            blob_type,
            data: encoded_data,
            raw_length,
            compressed,
            seq,
        })
        .map_err(|e| MapacheError::Repo(format!("packer channel closed: {e}")))?;

        Ok(id)
    }

    /// Loads a blob from the repository.
    pub async fn load_blob(&self, id: &ID) -> Result<Vec<u8>> {
        let locator = self
            .master_index
            .get(id)
            .await?
            .ok_or(MapacheError::NotInIndex(*id))?;
        if locator.blob_type == BlobType::Zero {
            // Zero blobs are only ever produced at chunk granularity, so the
            // claimed length is bounded by MAX_CHUNK_SIZE. A larger claim is a
            // corrupt or tampered index and must not drive a giant allocation.
            if locator.raw_length as u64 > common::defaults::MAX_ZERO_BLOB_RAW_LENGTH {
                return Err(MapacheError::Integrity(format!(
                    "zero blob {id} in pack {} claims {} bytes, exceeding the limit {}",
                    locator.pack_id.to_short_hex(8),
                    locator.raw_length,
                    common::defaults::MAX_ZERO_BLOB_RAW_LENGTH
                )));
            }
            let zero_data = vec![0u8; locator.raw_length as usize];
            id.verify_content(&zero_data)?;
            return Ok(zero_data);
        }
        let data = self
            .load_from_pack(
                &locator.pack_id,
                locator.blob_type,
                locator.offset,
                locator.length,
                locator.compressed,
            )
            .await?;
        id.verify_content(&data)?;
        Ok(data)
    }

    /// Load a single index file from disk by its ID.
    async fn load_index_from_file(&self, file_id: ID) -> Result<Index> {
        let path = self.get_path(ContentIdType::Index, &file_id);
        let index_data = self
            .backend
            .read(
                &Handle::new_with_hint(&path, ContentIdType::Index, true),
                0,
                0,
            )
            .await?;

        let secure_storage = self.secure_storage.clone();

        tokio::task::spawn_blocking(move || {
            file_id.verify_content(&index_data)?;
            let decoded = secure_storage.decode(&index_data)?;
            let index_file = index::IndexFile::deserialize(&decoded).map_err(|e| {
                MapacheError::Format(format!(
                    "failed to load index file {}: {e}",
                    file_id.to_short_hex(4)
                ))
            })?;
            Ok(Index::from_index_file(index_file, file_id))
        })
        .await
        .map_err(|e| MapacheError::task_panicked("index loading", e))?
    }

    /// Returns true if the given file type supports ECC sidecars.
    fn supports_ecc(file_type: ContentIdType) -> bool {
        matches!(
            file_type,
            ContentIdType::Pack | ContentIdType::Index | ContentIdType::Snapshot
        )
    }

    /// Saves a file to the repository
    pub async fn save_file(
        &self,
        id: &SaveID,
        data: &[u8],
        hint: StorageHint,
        with_extension: Option<&str>,
    ) -> Result<(ID, SizePair)> {
        let file_type = hint.file_type;

        let raw_size = data.len() as u64;
        let (encoded_data, encoded_size) = match file_type {
            ContentIdType::Pack => (None, raw_size),
            ContentIdType::Key => {
                let compressed_data = self.secure_storage.compress(data)?;
                let size = compressed_data.len() as u64;
                (Some(compressed_data), size)
            }
            _ => {
                let encoded_data = self.secure_storage.encode(data)?;
                let size = encoded_data.len() as u64;
                (Some(encoded_data), size)
            }
        };

        let bytes_to_write = encoded_data.as_deref().unwrap_or(data);

        // Assign ID after (potentially) encoding
        let id = match id {
            SaveID::CalculateID => &ID::from_content(bytes_to_write),
            SaveID::WithID(id) => id,
        };

        let path = self
            .get_path(file_type, id)
            .with_extension(with_extension.unwrap_or_default());
        let handle = Handle {
            path: &path,
            hint: Some(hint),
        };

        // Compute ECC sidecar before moving encoded_data.
        // Run ECC encoding on a blocking thread to avoid stalling the async runtime.
        let ecc_payload = if Self::supports_ecc(file_type) {
            if let Some(ecc_config) = self.manifest.ecc() {
                let k = ecc_config.data_shards as usize;
                let p = ecc_config.parity_shards as usize;
                let data_for_ecc = bytes_to_write.to_vec();
                let raw_ecc =
                    tokio::task::spawn_blocking(move || ecc::ecc_encode(&data_for_ecc, k, p))
                        .await
                        .map_err(|e| {
                            MapacheError::Internal(format!("ECC encode task failed: {e}"))
                        })?
                        .map_err(|e| MapacheError::Internal(format!("ECC encode failed: {e}")))?;

                if raw_ecc.is_empty() {
                    None
                } else {
                    let encoded_ecc = self.secure_storage.encode(&raw_ecc)?;
                    Some((raw_ecc.len() as u64, encoded_ecc))
                }
            } else {
                None
            }
        } else {
            None
        };

        let cow_data = match encoded_data {
            Some(d) => WriteContents::Owned(d),
            None => WriteContents::Borrowed(data),
        };

        if matches!(
            file_type,
            ContentIdType::Snapshot
                | ContentIdType::Index
                | ContentIdType::Key
                | ContentIdType::Lock
        ) {
            tracing::info!(target: "repo", "Saving {file_type} to {}", path.display());
        }

        self.backend.write(&handle, cow_data).await?;

        // Write ECC sidecar when ECC is enabled.
        if let Some((_raw_len, encoded_ecc)) = ecc_payload {
            let ecc_path = path.with_extension(REPO_ECC_EXTENSION);
            let ecc_handle = Handle {
                path: &ecc_path,
                hint: Some(hint),
            };
            let ecc_encoded_len = encoded_ecc.len() as u64;
            self.backend
                .write(&ecc_handle, WriteContents::Owned(encoded_ecc))
                .await?;
            self.stats
                .ecc_bytes
                .fetch_add(ecc_encoded_len, Ordering::Relaxed);
        }

        Ok((*id, SizePair::new(raw_size, encoded_size)))
    }

    /// Loads a file from the repository
    pub async fn load_file(
        &self,
        id: &ID,
        hint: StorageHint,
        with_extension: Option<&str>,
    ) -> Result<Vec<u8>> {
        let path = self
            .get_path(hint.file_type, id)
            .with_extension(with_extension.unwrap_or_default());
        let file_type = hint.file_type;
        let handle = Handle {
            path: &path,
            hint: Some(hint),
        };
        let data = self.backend.read(&handle, 0, 0).await?;

        if matches!(
            file_type,
            ContentIdType::Pack
                | ContentIdType::Index
                | ContentIdType::Snapshot
                | ContentIdType::Key
        ) {
            id.verify_content(&data)?;
        }

        match file_type {
            ContentIdType::Pack => Ok(data),
            ContentIdType::Key => self
                .secure_storage
                .decompress_with_limit(&data, keys::MAX_KEYFILE_SIZE),
            _ => self.secure_storage.decode_owned(data),
        }
    }

    /// Loads a file and deserializes its content.
    async fn load_deserialized<T: DeserializeOwned>(
        &self,
        id: &ID,
        file_type: ContentIdType,
        extension: Option<&str>,
    ) -> Result<T> {
        let data = self
            .load_file(
                id,
                StorageHint {
                    file_type,
                    is_metadata: true,
                },
                extension,
            )
            .await?;
        serde_json::from_slice(&data)
            .map_err(|e| MapacheError::Format(format!("failed to deserialize {file_type}: {e}")))
    }

    /// Deletes a file from the repository
    pub async fn delete_file(
        &self,
        file_type: ContentIdType,
        id: &ID,
        with_extension: Option<&str>,
    ) -> Result<u64> {
        let path = self
            .get_path(file_type, id)
            .with_extension(with_extension.unwrap_or_default());
        tracing::info!(target: "repo", "Deleting {file_type} at {}", path.display());
        let size = self.backend.lstat(&path).await?.size;
        self.backend.remove(&path).await?;

        // Also delete .ecc sidecar if it exists (best-effort). Repositories
        // without ECC enabled never write sidecars, so skip the probe entirely.
        if Self::supports_ecc(file_type) && self.manifest.ecc().is_some() {
            let ecc_path = path.with_extension(REPO_ECC_EXTENSION);
            if self.backend.path_exists(&ecc_path).await
                && let Err(e) = self.backend.remove(&ecc_path).await
            {
                tracing::warn!(target: "repo", "Failed to delete ECC sidecar {}: {e}", ecc_path.display());
            }
        }

        Ok(size.unwrap_or(0))
    }

    /// Drop a file by renaming it to `.dropped` for atomic cleanup.
    /// GC will remove `.dropped` files later.
    pub async fn drop_file(&self, file_type: ContentIdType, id: &ID) -> Result<u64> {
        let path = self.get_path(file_type, id);
        let dropped_path = path.with_extension(REPO_DROPPED_EXTENSION);
        tracing::info!(target: "repo", "Dropping {file_type} {}", path.display());

        let size = self.backend.lstat(&path).await?.size;
        self.backend.rename(&path, &dropped_path).await?;

        // Also drop .ecc sidecar if it exists (best-effort).
        if Self::supports_ecc(file_type) && self.manifest.ecc().is_some() {
            let ecc_path = path.with_extension(REPO_ECC_EXTENSION);
            if self.backend.path_exists(&ecc_path).await {
                let ecc_dropped = ecc_path.with_extension(REPO_DROPPED_EXTENSION);
                if let Err(e) = self.backend.rename(&ecc_path, &ecc_dropped).await {
                    tracing::warn!(target: "repo", "Failed to drop ECC sidecar {}: {e}", ecc_path.display());
                }
            }
        }

        Ok(size.unwrap_or(0))
    }

    /// Clean up all `.dropped` files for a given file type.
    pub async fn clean_dropped(&self, file_type: ContentIdType) -> Result<u64> {
        let mut total_size = 0u64;

        if matches!(file_type, ContentIdType::Pack) {
            // Packs use fanout directory structure; use list_packs_and_dropped.
            let (_packs, dropped) = self.list_packs_and_dropped().await?;
            for path in dropped {
                if let Some(ext) = path.extension()
                    && ext.to_string_lossy() == REPO_DROPPED_EXTENSION
                {
                    if let Ok(size) = self.backend.lstat(&path).await {
                        total_size += size.size.unwrap_or(0);
                    }
                    self.backend.remove(&path).await?;
                }
            }
        } else if let Some(dir) = self.dir_for_type(file_type) {
            let entries = self.backend.list_dir(dir).await?;
            for node in entries {
                let path = node.into_path();
                if let Some(ext) = path.extension()
                    && ext.to_string_lossy() == REPO_DROPPED_EXTENSION
                {
                    if let Ok(size) = self.backend.lstat(&path).await {
                        total_size += size.size.unwrap_or(0);
                    }
                    self.backend.remove(&path).await?;
                }
            }
        }
        Ok(total_size)
    }

    /// Sets an extension to a file.
    pub async fn set_extension(
        &self,
        file_type: ContentIdType,
        id: &ID,
        extension: Option<&str>,
    ) -> Result<()> {
        let path = self.get_path(file_type, id);
        let ext_path = path.with_extension(extension.unwrap_or_default());
        self.backend.rename(&path, &ext_path).await?;

        Ok(())
    }

    /// Removes a snapshot from the repository, if it exists.
    pub async fn remove_snapshot(&self, id: &ID) -> Result<()> {
        let snapshot_path = self.snapshot_path.join(id.to_hex());

        if !self.backend.path_exists(&snapshot_path).await {
            return Err(MapacheError::SnapshotNotFound(format!(
                "snapshot {id} doesn't exist"
            )));
        }

        self.backend
            .remove(&snapshot_path)
            .await
            .map_err(|e| MapacheError::Backend(format!("could not remove snapshot {id}: {e}")))
    }

    /// Loads a snapshot by ID
    pub async fn load_snapshot(&self, id: &ID, extension: Option<&str>) -> Result<Snapshot> {
        let snapshot = self
            .load_file(
                id,
                StorageHint {
                    file_type: ContentIdType::Snapshot,
                    is_metadata: true,
                },
                extension,
            )
            .await
            .map_err(|e| {
                MapacheError::SnapshotNotFound(format!("no snapshot with ID '{id}' exists: {e}"))
            })?;
        let snapshot: Snapshot = serde_json::from_slice(&snapshot)?;
        Ok(snapshot)
    }

    /// Recall a dropped snapshot with ID
    pub async fn recall_dropped_snapshot(&self, id: &ID) -> Result<()> {
        let path = self.get_path(ContentIdType::Snapshot, id);
        let dropped_path = path.with_extension(REPO_DROPPED_EXTENSION);
        self.backend.rename(&dropped_path, &path).await?;
        Ok(())
    }

    /// Lists all snapshot IDs
    pub async fn list_snapshot_ids(&self) -> Result<Vec<ID>> {
        self.list_ids_for(ContentIdType::Snapshot, None)
            .await
            .map_err(|e| MapacheError::Backend(format!("could not list snapshots: {e}")))
    }

    pub(crate) async fn list_index_ids(&self) -> Result<Vec<ID>> {
        self.list_ids_for(ContentIdType::Index, None).await
    }

    /// Lists all .dropped snapshot IDs
    pub(crate) async fn list_dropped_snapshot_ids(&self) -> Result<Vec<ID>> {
        self.list_ids_for(ContentIdType::Snapshot, Some(REPO_DROPPED_EXTENSION))
            .await
            .map_err(|e| {
                MapacheError::Backend(format!(
                    "failed to list files with the dropped snapshot extension: {e}"
                ))
            })
    }

    /// Lists all IDs for a given file type, optionally filtered by extension.
    async fn list_ids_for(
        &self,
        file_type: ContentIdType,
        extension: Option<&str>,
    ) -> Result<Vec<ID>> {
        let paths = self.list_files_with_extension(file_type, extension).await?;
        Ok(Self::ids_from_paths(paths, extension.is_some()))
    }

    fn ids_from_paths(paths: Vec<PathBuf>, use_stem: bool) -> Vec<ID> {
        paths
            .into_iter()
            .filter_map(|path| {
                let name = if use_stem {
                    path.file_stem()
                } else {
                    path.file_name()
                };
                name.and_then(|s| s.to_str())
                    .and_then(|name| ID::from_hex(name).ok())
            })
            .collect()
    }

    /// Loads a pack.
    pub async fn load_pack(&self, id: &ID) -> Result<Vec<u8>> {
        // We don't really know what kind of pack we are loading, so it is not metadata
        self.load_file(
            id,
            StorageHint {
                file_type: ContentIdType::Pack,
                is_metadata: false,
            },
            None,
        )
        .await
    }

    /// Loads an index file.
    pub async fn load_index(&self, id: &ID) -> Result<IndexFile> {
        let data = self
            .load_file(
                id,
                StorageHint {
                    file_type: ContentIdType::Index,
                    is_metadata: true,
                },
                None,
            )
            .await?;

        index::IndexFile::deserialize(&data)
    }

    /// Loads the repository manifest using the current nonce layout.
    async fn load_manifest(
        secure_storage: Arc<SecureStorage>,
        backend: Arc<dyn StorageBackend>,
    ) -> Result<Manifest> {
        let raw = backend
            .read(&Handle::new(Path::new(MANIFEST_PATH)), 0, 0)
            .await?;
        let decoded = secure_storage.decrypt_inner(&raw)?;
        let decompressed = secure_storage.decompress(&decoded)?;
        let manifest = serde_json::from_slice(&decompressed)?;
        Ok(manifest)
    }

    /// Loads a lock file.
    pub async fn load_lock(&self, id: &ID) -> Result<Lock> {
        self.load_deserialized(id, ContentIdType::Lock, None).await
    }

    /// Loads a KeyFile.
    pub async fn load_key(&self, id: &ID) -> Result<keys::KeyFile> {
        self.load_deserialized(id, ContentIdType::Key, None).await
    }

    /// Finds a file in the repository using an ID prefix
    pub(crate) async fn find_with_extension(
        &self,
        file_type: ContentIdType,
        prefix: &str,
        extension: Option<&str>,
    ) -> Result<(ID, PathBuf)> {
        if prefix.len() > 2 * common::ID_LENGTH {
            // A hex string has 2 characters per byte.
            return Err(MapacheError::Format(format!(
                "invalid prefix length. The prefix must not be longer than the ID ({} chars)",
                2 * common::ID_LENGTH
            )));
        } else if prefix.is_empty() {
            // Although it is technically possible to use an empty prefix, which would find a match
            // if only one file of the type exists. let's consider this invalid as it can be
            // potentially ambiguous or lead to errors.
            return Err(MapacheError::Format("prefix cannot be empty".to_string()));
        }

        // Repository file names are lowercase hex, so a full lowercase ID can
        // be resolved directly without listing the whole directory (including
        // all 256 pack fanout folders).
        if prefix
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            && let Ok(id) = ID::from_hex(prefix)
        {
            let path = self.get_path(file_type, &id);
            let candidate = match extension {
                Some(ext) => path.with_extension(ext),
                None => path,
            };
            if self.backend.path_exists(&candidate).await {
                return Ok((id, candidate));
            }
            return Err(MapacheError::NotFound(format!(
                "file type {file_type} with prefix {prefix} doesn't exist"
            )));
        }

        let type_files = self.list_files_with_extension(file_type, extension).await?;
        let mut matches = Vec::new();

        for file_path in type_files {
            let file_stem = match file_path.file_stem() {
                Some(os_str) => os_str.to_string_lossy().into_owned(),
                None => {
                    return Err(MapacheError::Repo(format!(
                        "failed to list file for type {file_type}"
                    )));
                }
            };

            if file_stem.starts_with(prefix) {
                if matches.is_empty() {
                    matches.push((file_stem, file_path));
                } else {
                    return Err(MapacheError::Format(format!(
                        "prefix {prefix} is ambiguous"
                    )));
                }
            }
        }

        if matches.is_empty() {
            return Err(MapacheError::NotFound(format!(
                "file type {file_type} with prefix {prefix} doesn't exist"
            )));
        }

        let (file_stem, filepath) = matches.pop().ok_or_else(|| {
            MapacheError::Integrity(
                "expected to find matching file after successful prefix search".to_string(),
            )
        })?;
        let id = ID::from_hex(&file_stem)?;

        Ok((id, filepath))
    }

    /// Finds a file in the repository using an ID prefix
    pub async fn find(&self, file_type: ContentIdType, prefix: &str) -> Result<(ID, PathBuf)> {
        self.find_with_extension(file_type, prefix, None).await
    }

    pub fn reset_stats(&self) {
        self.stats.reset();
    }

    pub fn init_pack_saver(self: &Arc<Self>, num_packers: usize) -> Result<()> {
        if num_packers == 0 {
            return Err(MapacheError::Config(
                "pack saver workers must be greater than 0".to_string(),
            ));
        }

        tracing::info!(target: "repo", "Initializing pack saver (workers={num_packers})");
        let channel_capacity = num_packers.checked_mul(2).ok_or_else(|| {
            MapacheError::Config("pack saver worker count is too large".to_string())
        })?;
        let (tx, rx) = crossbeam_channel::bounded(channel_capacity);

        let weak_self = Arc::downgrade(self);
        let storage = self.secure_storage.clone();
        let max_packer_size = self.max_packer_size;

        // Capture the tokio runtime
        let rt_handle = tokio::runtime::Handle::current();

        let handle = std::thread::spawn(move || {
            let pack_saver = PackSaver::new(
                rx,
                rt_handle,
                weak_self,
                storage,
                max_packer_size,
                num_packers,
            )?;
            pack_saver.run()
        });

        *self.pack_saver_tx.write() = Some(tx);
        *self.pack_saver_handle.write() = Some(handle);

        Ok(())
    }

    /// Stops the pack-saver thread and joins it without persisting the index.
    ///
    /// Used on GC failure paths: leaving the thread running would let it keep
    /// writing packs and mutating the in-memory index while a later in-process
    /// run (e.g. a retried TUI clean) is already scanning or deleting. The
    /// on-disk index is intentionally left untouched so the previous, complete
    /// index files remain authoritative.
    pub async fn shutdown_pack_saver(&self) -> Result<()> {
        // Signal PackSaver to stop by dropping the channel
        let tx = self.pack_saver_tx.write().take();
        drop(tx);

        let handle = self.pack_saver_handle.write().take();
        if let Some(handle) = handle {
            tokio::task::spawn_blocking(move || {
                handle
                    .join()
                    .map_err(|_| MapacheError::Internal("pack saver thread panicked".to_string()))?
            })
            .await
            .map_err(|e| MapacheError::task_panicked("pack saver", e))??;
        }

        Ok(())
    }

    pub async fn flush_and_finalize_pack_saver(&self) -> Result<RepoStatsSnapshot> {
        tracing::info!(target: "repo", "Finalizing pack saver");
        self.shutdown_pack_saver().await?;

        tracing::info!(target: "repo", "Persisting index");
        let index_size = self.index().persist(self).await?;

        self.stats
            .index_raw_bytes
            .fetch_add(index_size.raw, Ordering::Relaxed);
        self.stats
            .index_meta_bytes
            .fetch_add(index_size.encoded, Ordering::Relaxed);

        tracing::info!(target: "repo", "Pack saver finalized");
        Ok(self.stats.snapshot())
    }

    pub fn index(&self) -> Arc<MasterIndex> {
        self.master_index.clone()
    }

    /// Whether a pack-saver thread is currently owned by this repository.
    #[cfg(test)]
    pub(crate) fn pack_saver_is_running(&self) -> bool {
        self.pack_saver_handle.read().is_some()
    }

    pub fn objects_path(&self) -> &Path {
        &self.objects_path
    }

    pub fn snapshot_path(&self) -> &Path {
        &self.snapshot_path
    }

    pub fn index_path(&self) -> &Path {
        &self.index_path
    }

    pub fn keys_path(&self) -> &Path {
        &self.keys_path
    }

    pub fn locks_path(&self) -> &Path {
        &self.locks_path
    }

    pub fn get_encoding_context(&self) -> Result<EncodingContext> {
        self.secure_storage.get_encoding_context()
    }

    /// Lists all packs in the repository.
    pub async fn list_packs(&self) -> Result<IdSet<ID>> {
        let (packs, _) = self.list_packs_and_dropped().await?;
        Ok(packs)
    }

    /// Lists all packs and dropped files (.tmp, .dropped, orphaned .ecc) in the
    /// objects directory.
    ///
    /// An `.ecc` file is considered orphaned if the corresponding pack file
    /// does not exist.
    pub async fn list_packs_and_dropped(&self) -> Result<(IdSet<ID>, Vec<PathBuf>)> {
        let mut packs = IdSet::default();
        let mut dropped = Vec::new();
        let mut ecc_files: Vec<(ID, PathBuf)> = Vec::new();

        let entries = self.backend.list_dir_recursive(&self.objects_path).await?;
        for node in entries {
            let path = node.into_path();
            let Some(filename) = path.file_name() else {
                continue;
            };
            // Try to parse as a hex pack ID first.
            if let Some(filename_str) = filename.to_str()
                && let Ok(id) = ID::from_hex(filename_str)
            {
                packs.insert(id);
                continue;
            }
            // Check for .ecc, .tmp, .dropped extensions.
            if let Some(ext) = path.extension() {
                let ext_str = ext.to_string_lossy();
                if ext_str == REPO_ECC_EXTENSION {
                    if let Some(stem) = path.file_stem().and_then(|s| s.to_str())
                        && let Ok(id) = ID::from_hex(stem)
                    {
                        ecc_files.push((id, path));
                        continue;
                    }
                    dropped.push(path);
                } else if ext_str == REPO_TMP_EXTENSION || ext_str == REPO_DROPPED_EXTENSION {
                    dropped.push(path);
                }
            }
        }

        // Collect orphaned .ecc files (base pack not present).
        for (id, path) in ecc_files {
            if !packs.contains(&id) {
                dropped.push(path);
            }
        }

        Ok((packs, dropped))
    }

    /// Returns the path to an object with a given hash in the repository.
    fn get_object_path(objects_path: &Path, id: &ID) -> PathBuf {
        let id_hex = id.to_hex();
        objects_path
            .join(&id_hex[..OBJECTS_DIR_FANOUT])
            .join(&id_hex)
    }

    pub fn get_path(&self, file_type: ContentIdType, id: &ID) -> PathBuf {
        let id_hex = id.to_hex();
        match file_type {
            ContentIdType::Pack => Self::get_object_path(&self.objects_path, id),
            ContentIdType::Snapshot => self.snapshot_path.join(id_hex),
            ContentIdType::Index => self.index_path.join(id_hex),
            ContentIdType::Key => self.keys_path.join(id_hex),
            ContentIdType::Lock => self.locks_path.join(id_hex),
        }
    }

    /// Returns the directory path for a file type.
    fn dir_for_type(&self, file_type: ContentIdType) -> Option<&Path> {
        match file_type {
            ContentIdType::Snapshot => Some(&self.snapshot_path),
            ContentIdType::Key => Some(&self.keys_path),
            ContentIdType::Index => Some(&self.index_path),
            ContentIdType::Lock => Some(&self.locks_path),
            ContentIdType::Pack => None,
        }
    }

    /// Lists all paths belonging to a file type (objects, snapshots, indices, etc.)
    /// with all extensions included.
    pub async fn list_all_files(&self, file_type: ContentIdType) -> Result<Vec<PathBuf>> {
        if let Some(dir) = self.dir_for_type(file_type) {
            return Ok(self
                .backend
                .list_dir(dir)
                .await?
                .into_iter()
                .map(|n| n.into_path())
                .collect());
        }

        // Pack: fanout with concurrency
        let backend = self.backend.clone();
        let objects_path = self.objects_path.clone();

        let results = stream::iter(0..(1 << (4 * OBJECTS_DIR_FANOUT)))
            .map(|n| {
                let backend = backend.clone();
                let dir = objects_path.join(format!("{n:0>OBJECTS_DIR_FANOUT$x}"));

                async move {
                    let entries = backend.list_dir(&dir).await?;
                    Ok::<Vec<PathBuf>, MapacheError>(
                        entries.into_iter().map(|n| n.into_path()).collect(),
                    )
                }
            })
            .buffer_unordered(parallelism::plan().list_all_files_concurrency)
            .collect::<Vec<_>>()
            .await;

        let mut files = Vec::new();
        for res in results {
            for path in res? {
                files.push(path);
            }
        }

        Ok(files)
    }

    /// Lists all paths belonging to a file type (objects, snapshots, indices, etc.)
    /// with extension.
    pub async fn list_files_with_extension(
        &self,
        file_type: ContentIdType,
        extension: Option<&str>,
    ) -> Result<Vec<PathBuf>> {
        let paths = self
            .list_all_files(file_type)
            .await?
            .into_iter()
            .filter(|p| {
                let file_ext = p.extension();

                match extension {
                    Some(ext) => file_ext.map(|os_str| os_str == ext).unwrap_or(false),
                    None => file_ext.is_none(),
                }
            })
            .collect();
        Ok(paths)
    }

    /// Lists all paths belonging to a file type (objects, snapshots, indices, etc.)
    /// with NO EXTENSION.
    #[inline]
    pub async fn list_files(&self, file_type: ContentIdType) -> Result<Vec<PathBuf>> {
        self.list_files_with_extension(file_type, None).await
    }

    /// Load the master index from file.
    /// Reload using the mode the repository was configured with.
    ///
    /// Read paths (restore, snapshot, diff, ...) go through here and therefore
    /// keep whatever `index_mode` the config selects, including a lazy pool.
    /// Callers that need a specific pool must call
    /// [`Self::reload_master_index_with_mode`] explicitly.
    pub async fn reload_master_index(&self) -> Result<()> {
        let mode = self.master_index.index_mode();
        self.reload_master_index_with_mode(mode).await
    }

    async fn read_index_file(&self, path: &Path, file_id: ID) -> Result<IndexFile> {
        let index_data = self
            .backend
            .read(
                &Handle::new_with_hint(path, ContentIdType::Index, true),
                0,
                0,
            )
            .await?;
        let secure_storage = self.secure_storage.clone();
        tokio::task::spawn_blocking(move || {
            file_id.verify_content(&index_data)?;
            let decoded = secure_storage.decode_owned(index_data)?;
            index::IndexFile::deserialize(&decoded).map_err(|e| {
                MapacheError::Format(format!(
                    "failed to load index file {}: {e}",
                    file_id.to_short_hex(4)
                ))
            })
        })
        .await
        .map_err(|e| MapacheError::task_panicked("index loading", e))?
    }

    /// Load the master index from file with the specified mode.
    /// - Eager: loads all indices into RAM (~50 bytes/blob, fastest lookups)
    /// - Lazy: loads only N most recent indices (hot), rest use cold metadata (~2 bytes/blob)
    pub async fn reload_master_index_with_mode(&self, index_mode: IndexMode) -> Result<()> {
        let _reload_guard = self.index_reload_lock.lock().await;
        tracing::info!(target: "repo", "Reloading master index (mode: {:?})", index_mode);
        let mut files = self.list_files(ContentIdType::Index).await?;
        files.sort_unstable(); // Ensure deterministic order
        let files: Vec<_> = files
            .into_iter()
            .filter_map(|path| {
                let file_name = path.file_name()?.to_string_lossy();
                ID::from_hex(&file_name).ok().map(|file_id| (path, file_id))
            })
            .collect();

        let on_disk_ids: IdSet<ID> = files.iter().map(|(_, file_id)| *file_id).collect();
        let existing_ids = self.master_index.ids();

        // Index files are append-only in normal operation. When the current
        // pool is intact and the loading mode is unchanged, only load files
        // that appeared since the previous reload. A missing file or mode
        // change requires a full rebuild to discard stale entries correctly.
        if self.master_index.index_mode() == index_mode
            && !existing_ids.is_empty()
            && existing_ids
                .iter()
                .all(|file_id| on_disk_ids.contains(file_id))
        {
            let new_files: Vec<_> = files
                .iter()
                .filter(|(_, file_id)| !existing_ids.contains(file_id))
                .cloned()
                .collect();
            if new_files.is_empty() {
                return Ok(());
            }

            // Keep input order so newer additions become more recent in lazy
            // mode and the existing LRU budget evicts correctly.
            let new_indices: Vec<Index> = stream::iter(new_files)
                .map(|(file_path, file_id)| async move {
                    let index_file = self.read_index_file(&file_path, file_id).await?;
                    Ok::<_, MapacheError>(Index::from_index_file(index_file, file_id))
                })
                .buffered(parallelism::plan().index_load_concurrency)
                .try_collect()
                .await?;

            for index in new_indices {
                self.master_index.add_index(index);
            }

            let resident_blobs = self.master_index.num_resident_blobs();
            if resident_blobs > 0 {
                self.master_index.initialize_bloom_filter(resident_blobs);
            }
            return Ok(());
        }

        // The requested mode has to govern the pool itself, otherwise it is only
        // an initial budget hint: `add_index` enforces `MasterIndex`'s own mode
        // and would happily evict indices right back to cold, which is what made
        // the GC believe it had a fully resident index when it did not.
        let staged_index = MasterIndex::new(index_mode);

        let budget = match index_mode {
            IndexMode::Eager => u64::MAX, // Load all
            IndexMode::Lazy(budget) => budget,
        };

        let mut num_hot = 0;
        let mut num_cold = 0;
        let mut resident_blobs: u64 = 0;

        // Process newest index files first and release each decoded file as
        // soon as it is classified. `buffered` overlaps downloads and decodes
        // while keeping exact newest-first order for the hot budget and LRU.
        // Lazy mode therefore keeps only the hot pool plus a small window of
        // transient decoded indices resident in memory.
        // At least one index is always loaded hot (its own per-index blob limit
        // may exceed a small budget; `enforce_blob_budget` accepts that single
        // oversized index resident).
        let mut loaded_stream = stream::iter(files.into_iter().rev().enumerate())
            .map(|(loaded_indices, (file_path, file_id))| async move {
                let index_file = self.read_index_file(&file_path, file_id).await?;
                Ok::<_, MapacheError>((loaded_indices, index_file, file_id))
            })
            .buffered(parallelism::plan().index_load_concurrency);

        while let Some(item) = loaded_stream.next().await {
            let (loaded_indices, index_file, file_id) = item?;
            let index_blobs = index_file
                .packs
                .iter()
                .flat_map(|pack| &pack.blobs)
                .filter(|blob| !matches!(blob.blob_type, BlobType::Padding))
                .count();
            let is_newest = loaded_indices == 0;
            let fits = resident_blobs.saturating_add(index_blobs as u64) <= budget;

            if is_newest || fits {
                let index = Index::from_index_file(index_file, file_id);
                staged_index.add_index(index);
                resident_blobs = resident_blobs.saturating_add(index_blobs as u64);
                num_hot += 1;
            } else {
                let bloom_filter = index::IndexMetadata::bloom_filter_from_index_file(&index_file);
                let metadata =
                    index::IndexMetadata::from_index_file(index_file, bloom_filter, file_id);
                staged_index.add_cold_metadata(metadata);
                num_cold += 1;
            }
        }

        tracing::info!(target: "repo", "Loaded {num_hot} hot + {num_cold} cold index files");
        ui::cli::verbose_1!("Loaded {} hot + {} cold index files", num_hot, num_cold);

        // The master bloom filter only ever holds resident blobs (cold indices keep
        // their own per-file filters), so size it from the resident count.
        let resident_blobs = staged_index.num_resident_blobs();
        if resident_blobs > 0 {
            tracing::debug!(target: "repo", "Initializing Bloom Filter for {} blobs", resident_blobs);
            staged_index.initialize_bloom_filter(resident_blobs);
        }

        self.master_index.replace_with(staged_index).await;

        Ok(())
    }

    /// Load and decode data from a pack file
    pub async fn load_from_pack(
        &self,
        id: &ID,
        blob_type: BlobType,
        offset: u32,
        length: u32,
        compressed: bool,
    ) -> Result<Vec<u8>> {
        let object_path = self.get_path(ContentIdType::Pack, id);
        let data = self
            .backend
            .read(
                &Handle::new_with_hint(
                    &object_path,
                    ContentIdType::Pack,
                    blob_type == BlobType::Tree,
                ),
                offset as isize,
                length as usize,
            )
            .await?;
        self.secure_storage.decode_blob_owned(data, compressed)
    }

    pub fn pack_size(&self) -> u64 {
        self.max_packer_size
    }
}

/// Finds a terminal node in a snapshot tree by name or glob.
pub async fn find_in_snapshot(
    repo: Arc<Repository>,
    snapshot: &Snapshot,
    pattern: &str,
) -> Result<Vec<(PathBuf, Node)>> {
    use crate::fs::{filter::GlobRule, tree::SerializedNodeStream};

    let root_tree_id = snapshot.tree;
    let starts_with_slash = pattern.starts_with('/');
    let pattern = pattern.trim_start_matches('/');
    let search_path = if starts_with_slash || pattern.contains('/') {
        PathBuf::from(pattern)
    } else {
        Path::new("**").join(pattern)
    };

    let glob_rule = GlobRule::new(&search_path);
    let mut stream =
        SerializedNodeStream::new(repo, Some(root_tree_id), PathBuf::new(), None, None).await?;
    let mut results = Vec::new();

    while let Some(res) = stream.next().await {
        let (node_path, stream_node_res) = res?;
        let stream_node = stream_node_res?;

        if glob_rule.is_strict_match(&node_path) {
            results.push((node_path, stream_node.node));
        }
    }

    Ok(results)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use parking_lot::Mutex;
    use rstest::rstest;
    use tempfile::tempdir;

    use super::*;
    use crate::{
        backend::mock::{BackendOp, MockBackend},
        commands::{
            Compression,
            cmd_snapshot::{self, CmdArgs, SnapshotOutcome, SnapshotRunOptions},
        },
        common::defaults::TEST_REPO_CONFIG,
        common::error::MapacheError,
        common::time,
        repository::{
            lock::LOCK_EXPIRE_TIMEOUT,
            packer::{PackedBlobDescriptor, Packer},
        },
        utils,
    };

    fn make_auth() -> Auth {
        Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("password".to_string()),
        }
    }

    #[tokio::test]
    async fn test_session_lock_clones_and_exclusive_upgrade() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let (repo, _, handle) = Repository::try_open_with_lock(
            &auth,
            None,
            backend.clone(),
            TEST_REPO_CONFIG,
            false,
            None,
        )
        .await?;
        drop(handle.clone());
        tokio::task::yield_now().await;
        assert_eq!(repo.get_locks().await?.len(), 1);

        let (_, _, other) = Repository::try_open_with_lock(
            &auth,
            None,
            backend.clone(),
            TEST_REPO_CONFIG,
            false,
            None,
        )
        .await?;
        assert!(matches!(
            handle.set_exclusive(true).await,
            Err(MapacheError::Locked(_))
        ));
        assert!(
            !repo
                .get_locks()
                .await?
                .iter()
                .any(|lock| lock.is_exclusive())
        );

        other.unlock().await;
        handle.set_exclusive(true).await?;
        assert!(repo.get_locks().await?[0].is_exclusive());
        assert!(matches!(
            Repository::try_open_with_lock(&auth, None, backend, TEST_REPO_CONFIG, false, None)
                .await,
            Err(MapacheError::Locked(_))
        ));

        handle.set_exclusive(false).await?;
        assert!(!repo.get_locks().await?[0].is_exclusive());

        let last = handle.clone();
        drop(handle);
        tokio::task::yield_now().await;
        assert_eq!(repo.get_locks().await?.len(), 1);
        drop(last);
        tokio::task::yield_now().await;
        assert!(repo.get_locks().await?.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn test_missing_locks_dir_is_treated_as_no_locks() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;

        // Simulate a repository left without `locks` (older `sync`, manual
        // cleanup). Listing it must mean "no locks", not a repository error.
        backend.remove(Path::new(LOCKS_DIR)).await?;
        assert!(!backend.is_dir(Path::new(LOCKS_DIR)).await);
        assert!(repo.get_locks().await?.is_empty());

        // A dry-run open acquires a lock without persisting anything, so it
        // cannot recreate `locks`; it must still succeed.
        let dry_repo = repo.for_dry_run().await?;
        dry_repo.try_acquire_lock_with_retry(true, None).await?;
        assert!(!backend.is_dir(Path::new(LOCKS_DIR)).await);
        Ok(())
    }

    #[tokio::test]
    async fn test_dry_run_repository_is_isolated() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;
        let dry_repo = repo.for_dry_run().await?;

        assert!(dry_repo.backend().is_dry_run());
        assert!(!repo.backend().is_dry_run());
        assert!(!Arc::ptr_eq(&repo.index(), &dry_repo.index()));

        let path = Path::new("dry-run-test");
        dry_repo
            .backend()
            .write(&Handle::new(path), WriteContents::Owned(vec![1]))
            .await?;
        assert!(!backend.path_exists(path).await);
        dry_repo.backend().remove(Path::new(MANIFEST_PATH)).await?;
        assert!(backend.path_exists(Path::new(MANIFEST_PATH)).await);
        Ok(())
    }

    #[tokio::test]
    async fn test_dry_run_snapshot_leaves_no_repository_files() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;
        let source = tempdir()?;
        std::fs::write(source.path().join("file.txt"), "snapshot dry-run data")?;

        let args = CmdArgs {
            paths: vec![source.path().to_path_buf()],
            as_root: Some(true),
            no_scan: Some(true),
            num_readers: Some(1),
            num_packers: Some(1),
            ..Default::default()
        };
        let outcome = cmd_snapshot::run_with_repo(
            repo.for_dry_run().await?,
            None,
            SnapshotRunOptions::from(&args),
            Arc::new(|_| {}),
            None,
            None,
        )
        .await
        .map_err(|error| MapacheError::Internal(error.to_string()))?;

        assert!(matches!(outcome, SnapshotOutcome::Saved(_)));
        assert!(repo.list_snapshot_ids().await?.is_empty());
        assert!(repo.list_packs().await?.is_empty());
        assert!(repo.list_index_ids().await?.is_empty());
        Ok(())
    }

    /// Test init a repo with password and open it
    #[tokio::test]
    async fn test_load_blob_rejects_oversized_zero_blob() -> Result<()> {
        // An index claiming an oversized zero blob must be rejected as an
        // integrity error before it can drive a giant allocation, i.e.
        // before the content hash of the synthesized bytes is verified.
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _, lock_handle) =
            Repository::try_open_with_lock(&auth, None, backend, TEST_REPO_CONFIG, false, None)
                .await?;

        let id = ID::from_bytes([0xab; 32]);
        let pack_id = ID::from_bytes([0xcd; 32]);
        let oversized = common::defaults::MAX_ZERO_BLOB_RAW_LENGTH + 1;
        let descriptor = PackedBlobDescriptor {
            id,
            blob_type: BlobType::Zero,
            offset: 0,
            length: 0,
            raw_length: oversized as u32,
            compressed: false,
        };
        repo.index()
            .add_pack(&repo, &pack_id, vec![descriptor])
            .await?;

        match repo.load_blob(&id).await {
            Err(MapacheError::Integrity(_)) => {}
            other => panic!("expected Integrity error for oversized zero blob, got: {other:?}"),
        }

        lock_handle.unlock().await;
        Ok(())
    }

    #[tokio::test]
    async fn test_init_pack_saver_rejects_zero_workers() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        assert!(matches!(
            repo.init_pack_saver(0),
            Err(MapacheError::Config(message)) if message == "pack saver workers must be greater than 0"
        ));

        Ok(())
    }

    /// Test init a repo with password and open it using a password stored in a file
    #[tokio::test]
    async fn test_init_and_open_with_password_from_file() -> Result<()> {
        let temp_dir = tempdir()?;
        let password_file_path = temp_dir.path().join("repo_password");

        std::fs::write(&password_file_path, "mapachito\npassword")?;

        let auth = utils::get_auth_with_command(&Some(password_file_path), None)?.unwrap();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());

        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (_, _, lock_handle) =
            Repository::try_open_with_lock(&auth, None, backend, TEST_REPO_CONFIG, false, None)
                .await?;
        lock_handle.unlock().await;

        Ok(())
    }

    /// Test that opening with a wrong password returns Auth error (retryable)
    #[tokio::test]
    async fn test_open_with_wrong_password_returns_auth_error() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let wrong_auth = Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("wrong_password".to_string()),
        };

        let result =
            Repository::try_open_unlocked(&wrong_auth, None, backend, TEST_REPO_CONFIG).await;

        let err = match result {
            Ok(_) => panic!("expected Err but got Ok"),
            Err(e) => e,
        };

        assert!(
            matches!(err, MapacheError::Auth(_)),
            "expected Auth error, got: {err}"
        );

        Ok(())
    }

    /// Blob save, flush, and load cycle for data and tree blobs
    #[tokio::test]
    async fn test_blob_save_and_load_cycle() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        repo.init_pack_saver(2)?;

        let data = b"hello world, this is test data for blob cycle";
        let id = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(data),
            SaveID::CalculateID,
        )?;

        let stats = repo.flush_and_finalize_pack_saver().await?;
        assert!(stats.data.raw > 0);
        assert!(stats.blobs > 0);

        let loaded = repo.load_blob(&id).await?;
        assert_eq!(loaded, data);

        // Tree blob
        repo.init_pack_saver(1)?;
        let tree_data = br#"{"nodes":[]}"#;
        let tree_id = repo.encode_and_save_blob(
            BlobType::Tree,
            WriteContents::Borrowed(tree_data),
            SaveID::CalculateID,
        )?;
        let _stats2 = repo.flush_and_finalize_pack_saver().await?;

        let loaded_tree = repo.load_blob(&tree_id).await?;
        assert_eq!(loaded_tree, tree_data);

        Ok(())
    }

    /// A per-snapshot compression override must change the encoding preset used
    /// for new blobs while sharing the backend and master index with the handle
    /// it was derived from.
    #[tokio::test]
    async fn test_with_compression_overrides_preset() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        // `None` disables blob compression, which is observable in the index.
        let uncompressed = repo.with_compression(Compression::None)?;
        uncompressed.init_pack_saver(1)?;

        let data = vec![b'A'; 64 * 1024];
        let id = uncompressed.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(&data),
            SaveID::CalculateID,
        )?;
        uncompressed.flush_and_finalize_pack_saver().await?;

        let loc = uncompressed
            .index()
            .get_data(&id)
            .await?
            .expect("blob must be indexed");
        assert!(!loc.compressed, "'none' override must skip zstd");

        // The shared index makes the blob readable through the original handle.
        assert_eq!(repo.load_blob(&id).await?, data);

        Ok(())
    }

    #[tokio::test]
    async fn test_open_rejects_v1_repository() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, secure_storage) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;
        let mut manifest = repo.manifest().clone();
        manifest.set_version(1);
        let manifest_bytes = serde_json::to_string_pretty(&manifest)?.into_bytes();
        backend
            .write(
                &Handle::new(Path::new(MANIFEST_PATH)),
                WriteContents::Owned(secure_storage.encode(&manifest_bytes)?),
            )
            .await?;

        let err = Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG)
            .await
            .err()
            .expect("v1 repository must be rejected");

        let message = err.to_string();
        assert!(message.contains("unsupported repository format version '1'"));
        Ok(())
    }

    #[tokio::test]
    async fn test_init_rejects_v1_format() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        let result = Repository::init(1, &auth, None, backend, None, false).await;
        assert!(result.is_err());
        Ok(())
    }

    /// A `Store` hint must keep the blob's payload uncompressed even when the
    /// global compression preset would compress it.
    #[tokio::test]
    async fn test_store_hint_keeps_blob_uncompressed() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let mut config = TEST_REPO_CONFIG;
        config.compression = Compression::Best;
        let (repo, _ss) = Repository::try_open_unlocked(&auth, None, backend, config).await?;
        repo.init_pack_saver(1)?;

        // Highly compressible: only the `Store` hint prevents zstd here.
        let data = vec![b'A'; 256 * 1024];
        let id = repo.encode_and_save_blob_with_hint(
            BlobType::Data,
            WriteContents::Borrowed(&data),
            SaveID::CalculateID,
            CompressionHint::Store,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        let loc = repo
            .index()
            .get_data(&id)
            .await?
            .expect("blob must be indexed");
        assert!(!loc.compressed, "Store hint must skip zstd");
        assert_eq!(loc.raw_length as usize, data.len());
        assert_eq!(repo.load_blob(&id).await?, data);

        Ok(())
    }

    /// Incompressible data must not grow: when zstd would expand a blob the
    /// repository stores the raw bytes instead.
    #[tokio::test]
    async fn test_raw_store_fallback_for_incompressible_data() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let mut config = TEST_REPO_CONFIG;
        config.compression = Compression::Best;
        let (repo, _ss) = Repository::try_open_unlocked(&auth, None, backend, config).await?;
        repo.init_pack_saver(1)?;

        // Pseudo-random, incompressible data.
        let mut x: u32 = 0x9e37_79b9;
        let mut data = Vec::with_capacity(256 * 1024);
        while data.len() < 256 * 1024 {
            x ^= x << 13;
            x ^= x >> 17;
            x ^= x << 5;
            data.extend_from_slice(&x.to_le_bytes());
        }

        let id = repo.encode_and_save_blob_with_hint(
            BlobType::Data,
            WriteContents::Borrowed(&data),
            SaveID::CalculateID,
            CompressionHint::Compress,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        let loc = repo
            .index()
            .get_data(&id)
            .await?
            .expect("blob must be indexed");
        assert!(
            !loc.compressed,
            "raw-store fallback must trigger when zstd expands the data"
        );
        assert_eq!(repo.load_blob(&id).await?, data);

        Ok(())
    }

    /// Index persists across repository reopen
    #[tokio::test]
    async fn test_index_persistence_across_reopen() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        // First session
        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;
        repo.init_pack_saver(2)?;

        let data = b"persistent blob data";
        let id = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(data),
            SaveID::CalculateID,
        )?;
        repo.flush_and_finalize_pack_saver().await?;
        drop(repo);

        // Second session
        let (repo2, _ss2) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;
        repo2.reload_master_index().await?;

        assert!(repo2.index().contains_exact(&id).await?);

        let loaded = repo2.load_blob(&id).await?;
        assert_eq!(loaded, data);

        Ok(())
    }

    /// Concurrent blob save and load
    #[tokio::test]
    async fn test_concurrent_blob_save_and_load() -> Result<()> {
        use futures::future::join_all;

        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        repo.init_pack_saver(4)?;

        let mut handles = Vec::new();
        for i in 0..10 {
            let r = repo.clone();
            handles.push(tokio::spawn(async move {
                let data = format!("concurrent blob {}", i);
                let id = r.encode_and_save_blob(
                    BlobType::Data,
                    WriteContents::Borrowed(data.as_bytes()),
                    SaveID::CalculateID,
                )?;
                Ok::<_, MapacheError>(id)
            }));
        }

        let ids: Vec<ID> = join_all(handles)
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| MapacheError::Internal(e.to_string()))?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        assert_eq!(ids.len(), 10);

        let stats = repo.flush_and_finalize_pack_saver().await?;
        assert!(stats.blobs > 0, "should have saved blobs");

        // Load all blobs concurrently
        let mut load_handles = Vec::new();
        for id in &ids {
            let r = repo.clone();
            let id = *id;
            load_handles.push(tokio::spawn(async move {
                let loaded = r.load_blob(&id).await?;
                Ok::<_, MapacheError>(loaded)
            }));
        }

        let loaded_data: Vec<Vec<u8>> = join_all(load_handles)
            .await
            .into_iter()
            .collect::<std::result::Result<Vec<_>, _>>()
            .map_err(|e| MapacheError::Internal(e.to_string()))?
            .into_iter()
            .collect::<Result<Vec<_>>>()?;

        assert_eq!(loaded_data.len(), 10);
        for (i, data) in loaded_data.iter().enumerate() {
            let expected = format!("concurrent blob {}", i);
            assert_eq!(data, expected.as_bytes(), "blob {} should match", i);
        }

        Ok(())
    }

    /// Regression test for the TOCTOU race in `encode_and_save_blob`.
    ///
    /// Many *OS threads* save the *same* content concurrently, gated by a
    /// barrier so they all pass the `add_pending_blob` gate at about
    /// the same time, and use a large payload so the encoding window (between
    /// the gate and the packer send in the old buggy code) is wide. Before the
    /// fix, several threads could all send the same blob, producing duplicate
    /// descriptors in the pack footer while the index deduplicated to a single
    /// entry. The test counts footer descriptors after flush and asserts
    /// exactly one exists.
    #[tokio::test]
    async fn test_concurrent_same_blob_no_duplicate_footer_entries() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, secure_storage) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        repo.init_pack_saver(8)?;

        // Large identical payload: widens the window between the gate check and
        // `add_pending_blob` in the old code, making the race deterministic.
        let data = vec![0xABu8; 4 * 1024 * 1024];
        let expected_id = ID::from_content(&data);

        const CONCURRENCY: usize = 16;
        let barrier = Arc::new(std::sync::Barrier::new(CONCURRENCY));

        let ids: Vec<ID> = std::thread::scope(|scope| {
            let mut handles = Vec::new();
            for _ in 0..CONCURRENCY {
                let r = repo.clone();
                let data = &data;
                let barrier = barrier.clone();
                handles.push(scope.spawn(move || {
                    barrier.wait();
                    let id = r.encode_and_save_blob(
                        BlobType::Data,
                        WriteContents::Borrowed(data),
                        SaveID::CalculateID,
                    )?;
                    Ok::<_, MapacheError>(id)
                }));
            }
            handles
                .into_iter()
                .map(|h| h.join().expect("scoped thread panicked"))
                .collect::<Result<Vec<_>>>()
                .expect("blob save should not fail")
        });

        assert_eq!(ids.len(), CONCURRENCY);
        for id in &ids {
            assert_eq!(
                *id, expected_id,
                "all tasks must compute the same content ID"
            );
        }

        let stats = repo.flush_and_finalize_pack_saver().await?;
        assert!(stats.blobs > 0, "should have saved blobs");

        // Every pack footer combined must contain exactly one descriptor for the ID.
        let packs = repo.list_packs().await?;
        let mut total_entries = 0usize;
        for pack_id in packs {
            let descriptors = Packer::parse_pack_footer(
                repo.as_ref(),
                repo.backend().as_ref(),
                secure_storage.as_ref(),
                &pack_id,
            )
            .await?;
            total_entries += descriptors.iter().filter(|d| d.id == expected_id).count();
        }

        assert_eq!(
            total_entries, 1,
            "duplicate pack footer entries for the same blob ID: {total_entries} found"
        );

        Ok(())
    }

    /// A failed save must release the pending-blob claim so a retry actually
    /// stores the content. Before the fix, the claim leaked and the retry
    /// returned success without sending anything to the packer.
    #[tokio::test]
    async fn test_failed_save_releases_pending_claim() -> Result<()> {
        let auth = make_auth();
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        // No pack saver is running, so the save fails after claiming the blob.
        let data = b"pending claim must be released";
        let error = repo
            .encode_and_save_blob(
                BlobType::Data,
                WriteContents::Borrowed(data),
                SaveID::CalculateID,
            )
            .expect_err("save without a pack saver must fail");
        assert!(matches!(error, MapacheError::Repo(_)));

        // The retry must reach the packer instead of being skipped as pending.
        repo.init_pack_saver(1)?;
        let id = repo.encode_and_save_blob(
            BlobType::Data,
            WriteContents::Borrowed(data),
            SaveID::CalculateID,
        )?;
        repo.flush_and_finalize_pack_saver().await?;

        assert_eq!(repo.load_blob(&id).await?, data);

        Ok(())
    }

    #[test]
    fn test_generate_key_file() -> Result<()> {
        let auth = Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("password".to_string()),
        };
        let master_key = KeyManager::generate_new_master_key();
        let keyfile_value = KeyManager::generate_key_file(&auth, &master_key.clone(), false)?;
        let keyfile: keys::KeyFile = serde_json::from_value(keyfile_value)?;

        let salt = utils::base64::decode(&keyfile.salt)?;
        let encrypted_key = utils::base64::decode(&keyfile.encrypted_key)?;

        let intermediate_key =
            SecureStorage::derive_key::<32>("password", &salt, keyfile.argon2_params()?)?;
        let ss = SecureStorage::new()
            .with_compression(Compression::Fast.to_level())
            .with_key(&*intermediate_key)?;

        let decrypted_key = ss.decrypt(&encrypted_key)?.to_vec();

        assert_eq!(*master_key, decrypted_key.as_slice());

        Ok(())
    }

    #[tokio::test]
    #[rstest]
    #[case(false, false)]
    #[case(false, true)]
    #[case(true, false)]
    #[case(true, true)]
    async fn test_acquire_lock_with_non_exclusive_lock(
        #[case] own_lock_exclusive: bool,
        #[case] other_lock_exclusive: bool,
    ) -> Result<()> {
        let auth = Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("password".to_string()),
        };
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());

        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let (r0, _ss0) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;

        let other_lock = Arc::new(Mutex::new(Lock::new(other_lock_exclusive)));
        r0.save_lock(&other_lock).await?;

        let own_repo_open_result = Repository::try_open_with_lock(
            &auth,
            None,
            backend.clone(),
            TEST_REPO_CONFIG,
            own_lock_exclusive,
            None,
        )
        .await;

        let is_err = own_repo_open_result.is_err();
        if let Ok((_, _, lock)) = own_repo_open_result {
            lock.unlock().await;
        }

        match (is_err, own_lock_exclusive, other_lock_exclusive) {
            (true, true, true)
            | (true, true, false)
            | (true, false, true)
            | (false, false, false) => Ok(()),
            (true, false, false) => {
                return Err(MapacheError::Integrity(
                    "Should not fail to acquire lock".to_string(),
                ));
            }
            (false, true, true) | (false, true, false) | (false, false, true) => {
                return Err(MapacheError::Integrity(
                    "Should fail to acquire lock".to_string(),
                ));
            }
        }
    }

    #[tokio::test]
    async fn test_acquire_lock_deletes_other_expired_lock() -> Result<()> {
        let auth = Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("password".to_string()),
        };
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());

        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let (r0, _ss0) =
            Repository::try_open_unlocked(&auth, None, backend.clone(), TEST_REPO_CONFIG).await?;

        let other_lock = Arc::new(Mutex::new(Lock::new_for_test(
            true,
            time::now() - time::duration_from_std(LOCK_EXPIRE_TIMEOUT).unwrap(),
        )));
        // Simulate a crashed owner on this host (impossible PID) so the lock is
        // stale regardless of the age-based expiry semantics.
        other_lock.lock().set_pid_for_test(i32::MAX as u32);
        r0.save_lock(&other_lock).await?;

        let (_, _, lock_handle) = Repository::try_open_with_lock(
            &auth,
            None,
            backend.clone(),
            TEST_REPO_CONFIG,
            true,
            None,
        )
        .await?; // The other expired lock should have been deleted

        lock_handle.unlock().await;

        Ok(())
    }

    /// The GC needs an index pool that is genuinely fully resident, while the
    /// repository may well be *configured* for lazy loading.
    ///
    /// `reload_master_index_with_mode(Eager)` used to be interpreted as nothing
    /// more than an initial budget hint: `MasterIndex` kept the mode it was
    /// constructed with, and every `add_index` re-enforced that mode's eviction.
    /// The GC then believed it held every blob while a large part of the index
    /// sat in cold metadata, and `merge_index` — which only folds resident
    /// indices — silently dropped those blobs.
    #[tokio::test]
    async fn test_reload_with_eager_mode_overrides_configured_lazy_mode() -> Result<()> {
        let auth = Auth {
            username: "mapachito".to_string(),
            password: Zeroizing::new("password".to_string()),
        };
        let backend: Arc<dyn StorageBackend> = Arc::new(MockBackend::new());

        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;

        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        // Configure a tiny lazy budget, then ask for eager explicitly.
        repo.master_index.set_index_mode(IndexMode::Lazy(1));
        assert_eq!(repo.master_index.index_mode(), IndexMode::Lazy(1));

        repo.reload_master_index_with_mode(IndexMode::Eager).await?;

        assert_eq!(repo.master_index.index_mode(), IndexMode::Eager);

        Ok(())
    }

    #[tokio::test]
    async fn test_reload_master_index_loads_only_new_files_and_rebuilds_after_removal() -> Result<()>
    {
        let auth = make_auth();
        let mock_backend = Arc::new(MockBackend::new());
        let backend: Arc<dyn StorageBackend> = mock_backend.clone();
        Repository::init(
            THIS_REPOSITORY_VERSION,
            &auth,
            None,
            backend.clone(),
            None,
            false,
        )
        .await?;
        let (repo, _ss) =
            Repository::try_open_unlocked(&auth, None, backend, TEST_REPO_CONFIG).await?;

        repo.reload_master_index().await?;

        let blob_a = ID::from_content(b"index-reload-a");
        let mut index_a = Index::new();
        index_a.add_pack(
            &ID::from_content(b"pack-a"),
            vec![PackedBlobDescriptor {
                id: blob_a,
                blob_type: BlobType::Data,
                offset: 0,
                length: 1,
                raw_length: 1,
                compressed: false,
            }],
        );
        index_a.persist(&repo).await?;
        let file_a = index_a.id().expect("persisted index has an ID");

        mock_backend.clear_history();
        repo.reload_master_index().await?;
        assert_eq!(
            mock_backend
                .history()
                .iter()
                .filter(|entry| matches!(&entry.op, BackendOp::Read { .. }))
                .count(),
            1
        );
        assert!(repo.index().contains_exact(&blob_a).await?);

        let blob_b = ID::from_content(b"index-reload-b");
        let mut index_b = Index::new();
        index_b.add_pack(
            &ID::from_content(b"pack-b"),
            vec![PackedBlobDescriptor {
                id: blob_b,
                blob_type: BlobType::Data,
                offset: 0,
                length: 1,
                raw_length: 1,
                compressed: false,
            }],
        );
        index_b.persist(&repo).await?;
        let file_b = index_b.id().expect("persisted index has an ID");

        mock_backend.clear_history();
        repo.reload_master_index().await?;
        let reads: Vec<_> = mock_backend
            .history()
            .into_iter()
            .filter_map(|entry| match entry.op {
                BackendOp::Read { path, .. } => Some(path),
                _ => None,
            })
            .collect();
        assert_eq!(reads, [repo.index_path().join(file_b.to_hex())]);
        assert!(repo.index().contains_exact(&blob_a).await?);
        assert!(repo.index().contains_exact(&blob_b).await?);

        mock_backend
            .remove(&repo.index_path().join(file_a.to_hex()))
            .await?;
        mock_backend.clear_history();
        repo.reload_master_index().await?;
        assert!(!repo.index().contains_exact(&blob_a).await?);
        assert!(repo.index().contains_exact(&blob_b).await?);

        Ok(())
    }
}
