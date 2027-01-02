//! WinFsp adapter for mounting repository snapshots on Windows.
//!
//! Uses [`winfsp-rs`](https://crates.io/crates/winfsp) with a synchronous
//! `FileSystemContext`: callbacks block on the CLI's Tokio runtime to load
//! trees and blobs through the shared [`MountCore`]. WinFsp itself is a
//! runtime prerequisite (kernel driver + DLL), not a build-time dependency.

mod reparse;

use std::{
    ffi::c_void,
    os::windows::ffi::{OsStrExt, OsStringExt},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::SystemTime,
};

use parking_lot::Mutex;
use windows_sys::Win32::{
    Foundation::{
        ERROR_NOT_SUPPORTED, GetLastError, LocalFree, STATUS_ACCESS_DENIED,
        STATUS_IO_REPARSE_DATA_INVALID, STATUS_NOT_A_REPARSE_POINT, STATUS_OBJECT_NAME_NOT_FOUND,
        STATUS_UNEXPECTED_IO_ERROR,
    },
    Security::{
        Authorization::{ConvertStringSecurityDescriptorToSecurityDescriptorW, SDDL_REVISION_1},
        GetSecurityDescriptorLength, PSECURITY_DESCRIPTOR,
    },
    Storage::FileSystem::FILE_ACCESS_RIGHTS,
    System::{
        LibraryLoader::LoadLibraryW,
        Registry::{HKEY_LOCAL_MACHINE, RRF_RT_REG_SZ, RegGetValueW},
    },
};
use winfsp::{
    FspError, U16CStr,
    filesystem::{FileInfo, FileSecurity, OpenFileInfo, VolumeInfo},
    host::{FileSystemHost, FineGuard, VolumeParams},
    winfsp_init,
};

use crate::{
    common::{
        ID,
        error::{MapacheError, Result},
        traits::BlobLoader,
    },
    mount::core::{FileAttr, FileKind, Ino, MountCore, MountOptions},
    repository::repo::Repository,
};

const FILE_ATTRIBUTE_READONLY: u32 = 0x0000_0001;
const FILE_ATTRIBUTE_DIRECTORY: u32 = 0x0000_0010;
const FILE_ATTRIBUTE_ARCHIVE: u32 = 0x0000_0020;
const FILE_ATTRIBUTE_REPARSE_POINT: u32 = 0x0000_0400;
const IO_REPARSE_TAG_SYMLINK: u32 = 0xA000_000C;

/// Windows FILETIME offset between 1601-01-01 and 1970-01-01 in 100ns units.
const FILETIME_EPOCH_DIFF: u64 = 116_444_736_000_000_000;

fn load_installed_winfsp() -> winfsp::Result<()> {
    let dll_name = if cfg!(target_arch = "x86_64") {
        "winfsp-x64.dll"
    } else if cfg!(target_arch = "x86") {
        "winfsp-x86.dll"
    } else if cfg!(target_arch = "aarch64") {
        "winfsp-a64.dll"
    } else {
        return Err(FspError::WIN32(ERROR_NOT_SUPPORTED));
    };

    let value_name: Vec<u16> = "InstallDir"
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();

    let mut last_error = 2; // ERROR_FILE_NOT_FOUND

    for subkey in ["SOFTWARE\\WOW6432Node\\WinFsp", "SOFTWARE\\WinFsp"] {
        let subkey: Vec<u16> = subkey.encode_utf16().chain(std::iter::once(0)).collect();

        // Query the registry value size.
        let mut size = 0u32;
        let status = unsafe {
            // SAFETY: registry path/value are null-terminated UTF-16; null data
            // pointer requests the required buffer size.
            RegGetValueW(
                HKEY_LOCAL_MACHINE,
                subkey.as_ptr(),
                value_name.as_ptr(),
                RRF_RT_REG_SZ,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                &mut size,
            )
        };
        if status != 0 {
            last_error = status;
            continue;
        }
        if size < 2 || !size.is_multiple_of(2) {
            continue;
        }

        // Read the install directory.
        let mut install_dir = vec![0u16; size as usize / 2];
        let status = unsafe {
            // SAFETY: install_dir has the reported size and all inputs remain valid.
            RegGetValueW(
                HKEY_LOCAL_MACHINE,
                subkey.as_ptr(),
                value_name.as_ptr(),
                RRF_RT_REG_SZ,
                std::ptr::null_mut(),
                install_dir.as_mut_ptr().cast(),
                &mut size,
            )
        };
        if status != 0 {
            last_error = status;
            continue;
        }

        let end = install_dir
            .iter()
            .position(|&unit| unit == 0)
            .unwrap_or(install_dir.len());

        let mut dll_path = PathBuf::from(std::ffi::OsString::from_wide(&install_dir[..end]));
        dll_path.push("bin");
        dll_path.push(dll_name);

        let dll_path: Vec<u16> = dll_path
            .as_os_str()
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();

        // Keep the DLL loaded for the process lifetime; winfsp_init reuses it.
        let module = unsafe {
            // SAFETY: dll_path is a valid, null-terminated UTF-16 path.
            LoadLibraryW(dll_path.as_ptr())
        };
        if !module.is_null() {
            return Ok(());
        }

        last_error = unsafe {
            // SAFETY: LoadLibraryW just failed, so GetLastError reports its error.
            GetLastError()
        };
    }

    Err(FspError::WIN32(last_error))
}

/// A read-only security descriptor granting read/execute to everyone.
/// Granting no write ACE makes WinFsp reject all write attempts with
/// `STATUS_ACCESS_DENIED` before any filesystem callback runs.
fn read_only_security_descriptor() -> winfsp::Result<Vec<u8>> {
    let sddl: Vec<u16> = "O:BAG:BAD:P(A;;FRFX;;;WD)"
        .encode_utf16()
        .chain(std::iter::once(0))
        .collect();

    let mut descriptor: PSECURITY_DESCRIPTOR = std::ptr::null_mut();
    let mut size = 0u32;

    let ok = unsafe {
        // SAFETY: sddl is a valid null-terminated UTF-16 string; output pointers
        // are writable and checked before use.
        ConvertStringSecurityDescriptorToSecurityDescriptorW(
            sddl.as_ptr(),
            SDDL_REVISION_1,
            &mut descriptor,
            &mut size,
        )
    };
    if ok == 0 || descriptor.is_null() {
        return Err(FspError::WIN32(unsafe {
            // SAFETY: called immediately after the failed Win32 call.
            GetLastError()
        }));
    }

    // Copy the descriptor bytes, then free the Win32 allocation.
    let len = unsafe {
        // SAFETY: descriptor is non-null and allocated by Advapi32.
        GetSecurityDescriptorLength(descriptor) as usize
    };

    let bytes = unsafe {
        // SAFETY: descriptor points to `len` readable bytes.
        std::slice::from_raw_parts(descriptor.cast::<u8>(), len)
    }
    .to_vec();

    unsafe {
        // SAFETY: descriptor was allocated by Advapi32 and is no longer used.
        let _ = LocalFree(descriptor);
    }

    Ok(bytes)
}

fn system_time_to_filetime(time: SystemTime) -> u64 {
    match time.duration_since(SystemTime::UNIX_EPOCH) {
        Ok(d) => u64::try_from(d.as_nanos() / 100)
            .unwrap_or(u64::MAX)
            .saturating_add(FILETIME_EPOCH_DIFF),
        Err(e) => FILETIME_EPOCH_DIFF
            .saturating_sub(u64::try_from(e.duration().as_nanos() / 100).unwrap_or(u64::MAX)),
    }
}

fn file_attributes(attr: &FileAttr, symlink_is_directory: bool) -> u32 {
    match attr.kind {
        FileKind::Directory => FILE_ATTRIBUTE_DIRECTORY,
        FileKind::Symlink => {
            FILE_ATTRIBUTE_REPARSE_POINT
                | if symlink_is_directory {
                    FILE_ATTRIBUTE_DIRECTORY
                } else {
                    FILE_ATTRIBUTE_ARCHIVE
                }
        }
        _ => FILE_ATTRIBUTE_READONLY | FILE_ATTRIBUTE_ARCHIVE,
    }
}

fn to_file_info(attr: &FileAttr, symlink_is_directory: bool) -> FileInfo {
    FileInfo {
        file_attributes: file_attributes(attr, symlink_is_directory),
        reparse_tag: if attr.kind == FileKind::Symlink {
            IO_REPARSE_TAG_SYMLINK
        } else {
            0
        },
        allocation_size: attr.size,
        file_size: attr.size,
        creation_time: system_time_to_filetime(attr.crtime),
        last_access_time: system_time_to_filetime(attr.atime),
        last_write_time: system_time_to_filetime(attr.mtime),
        change_time: system_time_to_filetime(attr.ctime),
        index_number: attr.ino.0,
        hard_links: 0,
        ea_size: 0,
    }
}

fn map_core_error(err: &MapacheError) -> FspError {
    tracing::error!(target: "winfsp", "Mount core error: {err}");
    FspError::NTSTATUS(STATUS_UNEXPECTED_IO_ERROR)
}

/// Open handle: inode plus its normalized NT path.
#[derive(Debug, Clone)]
struct WinFspHandle {
    ino: Ino,
    path: String,
}

struct WinFspContext<L: BlobLoader + ?Sized> {
    core: Arc<MountCore<L>>,
    security_descriptor: Vec<u8>,
    volume_creation_time: u64,
    volume_serial_number: u32,
    stop_tx: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
}

impl<L: BlobLoader + ?Sized> WinFspContext<L> {
    fn resolve_path(&self, path: &str) -> winfsp::Result<Option<Ino>> {
        self.core
            .rt_handle()
            .block_on(self.core.ensure_loaded_by_path(path))
            .map_err(|e| map_core_error(&e))
    }

    fn attr_by_path(&self, path: &str) -> winfsp::Result<Option<(Ino, FileAttr)>> {
        match self.resolve_path(path)? {
            Some(ino) => Ok(self.core.get_attr(ino).map(|attr| (ino, attr))),
            None => Ok(None),
        }
    }

    fn symlink_is_directory(&self, attr: &FileAttr) -> winfsp::Result<bool> {
        if attr.kind != FileKind::Symlink {
            return Ok(false);
        }
        // Resolve the target kind without blocking WinFsp on async work unless a
        // lazy tree must be loaded (symlinks inside snapshot contents). Mount-
        // generated symlinks (ids/latest, by_date/*) resolve from in-memory nodes.
        self.core
            .rt_handle()
            .block_on(self.core.symlink_target_is_directory(attr.ino))
            .map_err(|e| map_core_error(&e))
    }

    fn file_info(&self, attr: &FileAttr) -> winfsp::Result<FileInfo> {
        Ok(to_file_info(attr, self.symlink_is_directory(attr)?))
    }

    fn reparse_data_for(&self, ino: Ino, target: &str, buffer: &mut [u8]) -> winfsp::Result<u64> {
        let relative_target = self
            .core
            .rt_handle()
            .block_on(self.core.resolve_symlink_target(ino, target))
            .map_err(|e| map_core_error(&e))?
            .ok_or(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND))?;
        reparse::write_symlink(&relative_target, target, buffer)
    }
}

impl<L: BlobLoader + ?Sized + Send> winfsp::filesystem::FileSystemContext for WinFspContext<L> {
    type FileContext = WinFspHandle;

    fn get_security_by_name(
        &self,
        file_name: &U16CStr,
        security_descriptor: Option<&mut [c_void]>,
        reparse_point_resolver: impl FnOnce(&U16CStr) -> Option<FileSecurity>,
    ) -> winfsp::Result<FileSecurity> {
        let path = reparse::path_to_string(file_name);
        tracing::trace!(target: "winfsp", "GET_SECURITY_BY_NAME path={}", path);

        let Some((_, attr)) = self.attr_by_path(&path)? else {
            // If any path component is a symlink, ask WinFsp to resolve it.
            if let Some(security) = reparse_point_resolver(file_name) {
                return Ok(security);
            }
            return Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND));
        };

        let attributes = file_attributes(&attr, self.symlink_is_directory(&attr)?);
        let size = self.security_descriptor.len() as u64;

        if let Some(buffer) = security_descriptor {
            if (buffer.len() as u64) < size {
                return Ok(FileSecurity {
                    reparse: false,
                    sz_security_descriptor: size,
                    attributes,
                });
            }

            unsafe {
                // SAFETY: caller provided a large-enough buffer and the slices do not overlap.
                std::ptr::copy_nonoverlapping(
                    self.security_descriptor.as_ptr(),
                    buffer.as_mut_ptr().cast::<u8>(),
                    self.security_descriptor.len(),
                );
            }
        }

        Ok(FileSecurity {
            reparse: false,
            sz_security_descriptor: size,
            attributes,
        })
    }

    fn open(
        &self,
        file_name: &U16CStr,
        _create_options: u32,
        _granted_access: FILE_ACCESS_RIGHTS,
        file_info: &mut OpenFileInfo,
    ) -> winfsp::Result<Self::FileContext> {
        let path = reparse::path_to_string(file_name);
        tracing::trace!(target: "winfsp", "OPEN path={}", path);

        let Some((ino, attr)) = self.attr_by_path(&path)? else {
            return Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND));
        };
        if self.core.metadata_only() && attr.kind == FileKind::RegularFile {
            return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED));
        }

        *file_info.as_mut() = self.file_info(&attr)?;
        Ok(WinFspHandle { ino, path })
    }

    fn close(&self, _context: Self::FileContext) {}

    fn flush(
        &self,
        context: Option<&Self::FileContext>,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        let Some(handle) = context else {
            return Ok(());
        };
        match self.core.get_attr(handle.ino) {
            Some(attr) => {
                *file_info = self.file_info(&attr)?;
                Ok(())
            }
            None => Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND)),
        }
    }

    fn get_file_info(
        &self,
        context: &Self::FileContext,
        file_info: &mut FileInfo,
    ) -> winfsp::Result<()> {
        match self.core.get_attr(context.ino) {
            Some(attr) => {
                *file_info = self.file_info(&attr)?;
                Ok(())
            }
            None => Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND)),
        }
    }

    fn read_directory(
        &self,
        context: &Self::FileContext,
        _pattern: Option<&U16CStr>,
        marker: winfsp::filesystem::DirMarker<'_>,
        buffer: &mut [u8],
    ) -> winfsp::Result<u32> {
        tracing::debug!(target: "winfsp", "READDIR path={}", context.path);

        let dir_ino = context.ino;

        self.core
            .rt_handle()
            .block_on(self.core.ensure_loaded(dir_ino))
            .map_err(|e| map_core_error(&e))?;

        let parent_attr = self
            .core
            .get_node(dir_ino)
            .and_then(|node| self.core.get_attr(node.parent));

        let mut cursor = 0u32;
        let is_root = dir_ino == Ino::ROOT;

        // WinFsp expects "." and ".." for non-root directories only.
        if !is_root {
            let emit_dot = marker.is_none();
            let emit_dotdot = marker.is_none() || marker.is_current();

            if emit_dot && let Some(attr) = self.core.get_attr(dir_ino) {
                let info = self.file_info(&attr)?;
                if !reparse::append_dir_entry(buffer, &mut cursor, &info, ".")? {
                    return Ok(cursor);
                }
            }

            if emit_dotdot && let Some(attr) = parent_attr {
                let info = self.file_info(&attr)?;
                if !reparse::append_dir_entry(buffer, &mut cursor, &info, "..")? {
                    return Ok(cursor);
                }
            }
        }

        let marker_name = marker
            .inner_as_cstr()
            .filter(|m| !matches!(m.to_string_lossy().as_str(), "." | ".."))
            .map(|m| m.to_string_lossy());

        // Collect names/attrs under the stash lock, then resolve file info
        // outside it to avoid holding the lock across blocking WinFsp work.
        let mut entries = Vec::new();
        self.core
            .visit_children_after(dir_ino, marker_name.as_deref(), |attr, name| {
                entries.push((attr, name.to_string()));
                false
            });

        for (attr, name) in entries {
            let info = self.file_info(&attr)?;
            if !reparse::append_dir_entry(buffer, &mut cursor, &info, &name)? {
                break;
            }
        }

        reparse::finalize_dir_buffer(buffer, &mut cursor);
        Ok(cursor)
    }

    fn read(
        &self,
        context: &Self::FileContext,
        buffer: &mut [u8],
        offset: u64,
    ) -> winfsp::Result<u32> {
        tracing::trace!(
            target: "winfsp",
            "READ path={}, offset={}, size={}",
            context.path, offset, buffer.len()
        );
        if self.core.metadata_only() {
            return Err(FspError::NTSTATUS(STATUS_ACCESS_DENIED));
        }
        let parts = self
            .core
            .rt_handle()
            .block_on(
                self.core
                    .read_parts(context.ino, offset, buffer.len() as u32),
            )
            .map_err(|e| map_core_error(&e))?;

        let mut written = 0usize;
        for part in parts {
            let chunk = &part.data[part.start..part.end];
            let end = (written + chunk.len()).min(buffer.len());
            buffer[written..end].copy_from_slice(&chunk[..end - written]);
            written = end;
            if written == buffer.len() {
                break;
            }
        }
        Ok(written as u32)
    }

    fn get_volume_info(&self, out_volume_info: &mut VolumeInfo) -> winfsp::Result<()> {
        out_volume_info.total_size = 1u64 << 50;
        out_volume_info.free_size = 1u64 << 50;
        out_volume_info.set_volume_label("mapache");
        Ok(())
    }

    fn get_reparse_point_by_name(
        &self,
        file_name: &U16CStr,
        _is_directory: bool,
        buffer: &mut [u8],
    ) -> winfsp::Result<u64> {
        let path = reparse::path_to_string(file_name);
        tracing::trace!(target: "winfsp", "GET_REPARSE_POINT_BY_NAME path={}", path);

        let Some((ino, attr)) = self.attr_by_path(&path)? else {
            return Err(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND));
        };
        if attr.kind != FileKind::Symlink {
            return Err(FspError::NTSTATUS(STATUS_NOT_A_REPARSE_POINT));
        }
        let target = self
            .core
            .read_link(ino)
            .ok_or(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID))?;
        self.reparse_data_for(ino, &target, buffer)
    }

    fn get_reparse_point(
        &self,
        context: &Self::FileContext,
        _file_name: &U16CStr,
        buffer: &mut [u8],
    ) -> winfsp::Result<u64> {
        let attr = self
            .core
            .get_attr(context.ino)
            .ok_or(FspError::NTSTATUS(STATUS_OBJECT_NAME_NOT_FOUND))?;
        if attr.kind != FileKind::Symlink {
            return Err(FspError::NTSTATUS(STATUS_NOT_A_REPARSE_POINT));
        }
        let target = self
            .core
            .read_link(context.ino)
            .ok_or(FspError::NTSTATUS(STATUS_IO_REPARSE_DATA_INVALID))?;
        self.reparse_data_for(context.ino, &target, buffer)
    }

    fn dispatcher_stopped(&self, _normally: bool) {
        if let Some(tx) = self.stop_tx.lock().take() {
            let _ = tx.send(());
        }
    }
}

/// Active mount's unmount trigger. Only one filesystem can be mounted by a
/// single `mapache` CLI invocation.
type ActiveUnmount = (
    PathBuf,
    Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
);
static ACTIVE_UNMOUNT: Mutex<Option<ActiveUnmount>> = Mutex::new(None);

static VOLUME_SERIAL_COUNTER: AtomicU64 = AtomicU64::new(0);

/// A virtual filesystem that uses WinFsp to mount repository snapshots on
/// Windows.
#[allow(dead_code)]
pub struct MapacheFS<L: BlobLoader + ?Sized> {
    core: Arc<MountCore<L>>,
}

impl MapacheFS<dyn BlobLoader> {
    /// Mounts a `BlobLoader` at `mountpoint` and blocks until unmounted.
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
        tracing::info!(target: "winfsp", "Mounting loader at {:?}", mountpoint);
        load_installed_winfsp().map_err(|e| {
            MapacheError::Fuse(format!(
                "failed to load installed WinFsp DLL (is WinFsp installed?): {e}"
            ))
        })?;
        let _init = winfsp_init().map_err(|e| {
            MapacheError::Fuse(format!(
                "failed to initialize WinFsp (is the WinFsp driver installed?): {e}"
            ))
        })?;

        let core = Arc::new(MountCore::new(loader, repo, archive_root_tree, &options)?);
        let security_descriptor = read_only_security_descriptor()
            .map_err(|e| MapacheError::Fuse(format!("failed to build security descriptor: {e}")))?;
        let stop_tx = Arc::new(Mutex::new(Some(tokio::sync::oneshot::channel().0)));

        let context = WinFspContext {
            core: Arc::clone(&core),
            security_descriptor,
            volume_creation_time: system_time_to_filetime(SystemTime::try_from(
                &options.created_time,
            )?),
            volume_serial_number: VOLUME_SERIAL_COUNTER.fetch_add(1, Ordering::Relaxed) as u32
                ^ (std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_secs() as u32),
            stop_tx: Arc::clone(&stop_tx),
        };

        let mut volume_params = VolumeParams::new();
        volume_params
            .sector_size(512)
            .sectors_per_allocation_unit(1)
            .volume_creation_time(context.volume_creation_time)
            .volume_serial_number(context.volume_serial_number)
            .file_info_timeout(1000)
            .case_sensitive_search(true)
            .case_preserved_names(true)
            .unicode_on_disk(true)
            .persistent_acls(false)
            .reparse_points(true)
            .reparse_points_access_check(false)
            .named_streams(false)
            .read_only_volume(true)
            .post_cleanup_when_modified_only(true)
            .pass_query_directory_pattern(false)
            .flush_and_purge_on_cleanup(true);
        volume_params.filesystem_name("mapache");

        let mut host = FileSystemHost::<_, FineGuard>::new(volume_params, context)
            .map_err(|e| MapacheError::Fuse(format!("failed to create WinFsp host: {e}")))?;

        core.rt_handle().block_on(core.init_snapshot_tree());

        // Register the unmount trigger only once the host is ready.
        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        *stop_tx.lock() = Some(tx);
        *ACTIVE_UNMOUNT.lock() = Some((mountpoint.to_path_buf(), Arc::clone(&stop_tx)));

        let mount_result = host
            .mount(mountpoint)
            .map_err(|e| ("attach the mount point", e))
            .and_then(|()| {
                host.start()
                    .map_err(|e| ("start the filesystem dispatcher", e))
            });
        if let Err((stage, e)) = mount_result {
            *ACTIVE_UNMOUNT.lock() = None;
            stop_tx.lock().take();
            return Err(MapacheError::Fuse(format!(
                "failed to {stage} for WinFsp volume at {}: {e}",
                mountpoint.display()
            )));
        }

        tracing::info!(target: "winfsp", "WinFsp volume started at {:?}", mountpoint);
        let _ = rx.blocking_recv();

        *ACTIVE_UNMOUNT.lock() = None;
        // Dropping `host` unmounts the volume and stops the dispatcher.
        drop(host);
        tracing::info!(target: "winfsp", "WinFsp volume stopped");
        Ok(())
    }

    /// Signals the active WinFsp mount to unmount.
    pub fn unmount(mountpoint: &Path) -> Result<()> {
        tracing::info!(target: "winfsp", "Unmounting {:?}", mountpoint);
        let active = ACTIVE_UNMOUNT.lock().take();
        match active {
            Some((path, tx)) => {
                if path != mountpoint {
                    tracing::warn!(
                        target: "winfsp",
                        "unmount requested for {:?}, active mount is {:?}",
                        mountpoint, path
                    );
                    *ACTIVE_UNMOUNT.lock() = Some((path, Arc::clone(&tx)));
                    return Err(MapacheError::Fuse(format!(
                        "no active WinFsp mount at {}",
                        mountpoint.display()
                    )));
                }
                if let Some(tx) = tx.lock().take() {
                    let _ = tx.send(());
                }
                Ok(())
            }
            None => Err(MapacheError::Fuse(format!(
                "no active WinFsp mount at {}",
                mountpoint.display()
            ))),
        }
    }
}
