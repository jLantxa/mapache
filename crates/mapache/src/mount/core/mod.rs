//! Platform-neutral mount state shared by the FUSE and WinFsp adapters.

mod cache;
mod mount;
mod stash;

pub(super) use cache::{BlobCache, TreeCache};
pub(super) use mount::MountCore;
pub use mount::MountOptions;
#[cfg(any(unix, windows, test))]
pub(super) use stash::FsNode;
#[cfg(unix)]
pub(super) use stash::TTL;
pub(super) use stash::{FileAttr, FileKind, Ino, NodeKind, Stash, node_to_fileattr};
