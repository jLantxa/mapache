pub use crate::mount::MapacheFS;

use std::{io, path::PathBuf, sync::Arc};

use clap::Args;

use crate::{
    backend::new_backend_with_prompt,
    bundle::reader::BundleReader,
    commands::{GlobalArgs, ToExitCode, cleanup::CleanupHandler, with_repository_lock},
    common::{
        defaults::DEFAULT_FUSE_STASH_CACHE_SIZE_MIB, error::MapacheError, time, traits::BlobLoader,
    },
    fs,
    mount::MountOptions,
    ui::{self, cli::color::Colorize},
    utils::size,
};

#[derive(Debug, thiserror::Error)]
pub enum MountError {
    #[error("failed to open repository: {0}")]
    RepoOpenFail(String),
    #[error("mount failed: {0}")]
    MountFailed(String),
    #[error("mount interrupted by user")]
    Interrupted,
    #[error(transparent)]
    Repo(#[from] MapacheError),
    #[error(transparent)]
    Io(#[from] io::Error),
}

impl ToExitCode for MountError {
    fn to_exit_code(&self) -> i32 {
        match self {
            MountError::RepoOpenFail(_) => 10,
            MountError::MountFailed(_) => 20,
            MountError::Interrupted => 130,
            MountError::Repo(_) => 1,
            MountError::Io(_) => 4,
        }
    }
}

#[derive(Args, Debug)]
#[clap(
    about = "Mount the repository or a .mapache bundle as a file system",
    long_about = "Mount a repository or a .mapache bundle as a read-only file system,\n\
        making snapshots browsable through the OS file explorer.\n\n\
        Pass a mount point as the positional argument. Use --bundle to force\n\
        mounting a bundle file and --metadata-only to avoid loading file contents.\n\
        On Linux/macOS this uses FUSE (--allow-other lets other users access\n\
        the mount); on Windows it uses WinFsp, which requires -c/--create-mountpoint."
)]
pub struct CmdArgs {
    /// Mount point
    #[arg(value_parser)]
    pub mountpoint: PathBuf,

    /// Force mounting as a .mapache bundle
    #[arg(short, long, default_value_t = false)]
    pub bundle: bool,

    /// Allow other users to access the mount
    #[cfg(unix)]
    #[arg(long, value_parser, default_value_t = false)]
    pub allow_other: bool,

    /// Create the mountpoint if it does not exist (required on Windows; WinFsp creates it)
    #[arg(short, long, value_parser, default_value_t = false)]
    pub create_mountpoint: bool,

    /// Display files, but do not load its contents
    #[arg(long, value_parser, default_value_t = false)]
    pub metadata_only: bool,

    /// Max size of the internal data cache.
    #[arg(long = "cache-size-mib", value_parser, default_value_t = DEFAULT_FUSE_STASH_CACHE_SIZE_MIB)]
    pub data_cache_size_mib: f32,

    #[arg(skip)]
    pub internal_password: Option<String>,
}

pub async fn run(global_args: &GlobalArgs, args: &CmdArgs) -> Result<(), MountError> {
    tracing::info!(target: "mount", "Starting mount command (mountpoint={:?})", args.mountpoint);
    if !args.data_cache_size_mib.is_finite() || args.data_cache_size_mib < 0.0 {
        return Err(MountError::MountFailed(
            "cache-size-mib must be a non-negative finite number".to_string(),
        ));
    }
    let canonical_mountpoint = fs::get_absolute_normalized_path(&args.mountpoint)?;
    let actual_mountpoint = canonical_mountpoint.clone();
    #[cfg(windows)]
    let created_mountpoint = false;
    #[cfg(not(windows))]
    let mut created_mountpoint = false;

    #[cfg(windows)]
    {
        if fs::path_exists(&actual_mountpoint).await {
            return Err(MountError::MountFailed(
                "WinFsp requires a mountpoint path that does not already exist; it creates the directory itself"
                    .to_string(),
            ));
        }
        if !args.create_mountpoint {
            return Err(MountError::MountFailed(
                "mountpoint doesn't exist; use --create-mountpoint to let WinFsp create it"
                    .to_string(),
            ));
        }
        if !actual_mountpoint
            .parent()
            .is_some_and(std::path::Path::is_dir)
        {
            return Err(MountError::MountFailed(
                "parent directory of the mountpoint must already exist".to_string(),
            ));
        }
    }

    #[cfg(not(windows))]
    if !fs::path_exists(&actual_mountpoint).await {
        if args.create_mountpoint {
            std::fs::create_dir_all(&actual_mountpoint).map_err(|e| {
                MountError::MountFailed(format!("could not create mount point: {e}"))
            })?;
            created_mountpoint = true;
        } else {
            return Err(MountError::MountFailed(
                "mountpoint doesn't exist".to_string(),
            ));
        }
    } else if !actual_mountpoint.is_dir() {
        return Err(MountError::MountFailed(
            "mountpoint must be a directory".to_string(),
        ));
    }

    // Check if we are mounting a standalone bundle file
    let is_bundle = args.bundle || {
        let repo_path = PathBuf::from(&global_args.repo);
        repo_path.is_file() && repo_path.extension().is_some_and(|ext| ext == "mapache")
    };

    if is_bundle {
        return mount_bundle(global_args, args, &canonical_mountpoint, created_mountpoint).await;
    }

    // Standard repository mounting
    with_repository_lock(
        global_args.auth_file.as_ref(),
        global_args.password_command.as_deref(),
        global_args.key.as_ref(),
        new_backend_with_prompt(global_args.backend_options(false)).await?,
        global_args.to_repo_config(),
        false,
        global_args.retry_lock_duration,
        global_args.no_lock,
        |repo, _, lock_handle| async move {
            let cleanup_handler = CleanupHandler::new();
            cleanup_handler.add_lock(lock_handle);
            repo.reload_master_index().await?;

            #[cfg(unix)]
            let allow_other = args.allow_other;
            let metadata_only = args.metadata_only;
            let data_cache_size = (args.data_cache_size_mib * size::MiB as f32) as u64;

            ui::cli::log!("Mounting repository in {}", canonical_mountpoint.display());
            tracing::info!(target: "mount", "Mounting repository at {:?}", canonical_mountpoint);
            let created_time = repo.manifest().created_time();
            super::cmd_bundle::run_mount_loop(&canonical_mountpoint, cleanup_handler, move |mp| {
                MapacheFS::mount(
                    repo.clone() as Arc<dyn BlobLoader>,
                    Some(repo),
                    None,
                    mp,
                    MountOptions {
                        #[cfg(unix)]
                        allow_other,
                        metadata_only,
                        data_cache_size,
                        created_time,
                    },
                )
            })
            .await
            .map_err(|e| MountError::MountFailed(e.inner()))?;

            if created_mountpoint {
                let _ = std::fs::remove_dir_all(&canonical_mountpoint);
            }
            Ok(())
        },
    )
    .await
}

async fn mount_bundle(
    global_args: &GlobalArgs,
    args: &CmdArgs,
    mountpoint: &std::path::Path,
    created_mountpoint: bool,
) -> Result<(), MountError> {
    tracing::info!(target: "mount", "Mounting bundle at {:?}", mountpoint);
    let password = match &args.internal_password {
        Some(p) => zeroize::Zeroizing::new(p.clone()),
        None => ui::cli::request_password("Enter bundle password").map_err(|e| {
            MountError::MountFailed(format!("password prompt failed: {}", e.inner()))
        })?,
    };

    let reader = BundleReader::open(&global_args.repo, &password)
        .map_err(|e| MountError::MountFailed(format!("failed to open bundle: {}", e.inner())))?;
    let root_tree_id = reader.trailer.root_tree;
    let loader: Arc<dyn BlobLoader> = Arc::new(reader);

    let cleanup_handler = CleanupHandler::new();
    ui::cli::log!(
        "Mounting bundle {} in {}",
        global_args.repo.bold(),
        mountpoint.display()
    );

    let data_cache_size = (args.data_cache_size_mib * size::MiB as f32) as u64;
    #[cfg(unix)]
    let allow_other = args.allow_other;
    let metadata_only = args.metadata_only;
    let mp_clone = mountpoint.to_path_buf();

    super::cmd_bundle::run_mount_loop(mountpoint, cleanup_handler, move |mp| {
        MapacheFS::mount(
            loader,
            None,
            Some(root_tree_id),
            mp,
            MountOptions {
                #[cfg(unix)]
                allow_other,
                metadata_only,
                data_cache_size,
                created_time: time::now(),
            },
        )
    })
    .await
    .map_err(|e| MountError::MountFailed(e.to_string()))?;

    if created_mountpoint {
        let _ = std::fs::remove_dir_all(&mp_clone);
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use clap::Parser;

    #[cfg(windows)]
    use crate::{commands::CliGlobalArgs, common::config::MapacheConfig};

    use super::*;

    #[derive(Parser, Debug)]
    #[command(no_binary_name = true)]
    struct MountArgsParse {
        #[command(flatten)]
        args: CmdArgs,
    }

    fn parse(args: &[&str]) -> clap::error::Result<CmdArgs> {
        Ok(MountArgsParse::try_parse_from(args)?.args)
    }

    #[test]
    #[cfg(feature = "mount")]
    fn allow_other_is_unix_only() {
        let parsed = parse(&["/mp", "--allow-other"]);
        #[cfg(unix)]
        assert!(parsed.is_ok() && parsed.unwrap().allow_other);
        #[cfg(windows)]
        assert_eq!(
            parsed.unwrap_err().kind(),
            clap::error::ErrorKind::UnknownArgument
        );
    }

    #[cfg(windows)]
    #[tokio::test]
    async fn windows_mountpoint_validation() {
        let global =
            super::super::resolve_global(&CliGlobalArgs::default(), &MapacheConfig::default())
                .unwrap();

        let base = std::env::temp_dir().join(format!("mapache-mount-args-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&base);
        std::fs::create_dir_all(&base).unwrap();
        let missing = base.join("new");

        // Without -c, WinFsp must not create the mountpoint.
        let args = parse(&[missing.to_str().unwrap()]).unwrap();
        assert!(matches!(
            run(&global, &args).await,
            Err(MountError::MountFailed(_))
        ));
        assert!(!missing.exists());

        // With -c, a missing parent is not created either.
        let nested = base.join("missing-parent").join("new");
        let args = parse(&[nested.to_str().unwrap(), "-c"]).unwrap();
        assert!(matches!(
            run(&global, &args).await,
            Err(MountError::MountFailed(_))
        ));
        assert!(!nested.parent().unwrap().exists());

        // An existing mountpoint is left untouched.
        std::fs::create_dir(&missing).unwrap();
        let args = parse(&[missing.to_str().unwrap(), "-c"]).unwrap();
        assert!(matches!(
            run(&global, &args).await,
            Err(MountError::MountFailed(_))
        ));
        assert!(missing.is_dir());

        std::fs::remove_dir_all(&base).unwrap();
    }
}
