//! Shared mount core and platform-specific filesystem adapters.

pub(crate) mod core;
#[cfg(unix)]
pub(crate) mod fuse;
#[cfg(windows)]
pub(crate) mod winfsp;

pub use core::MountOptions;
#[cfg(unix)]
pub use fuse::fs::MapacheFS;
#[cfg(windows)]
pub use winfsp::MapacheFS;
