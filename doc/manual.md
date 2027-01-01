# Mapache User Manual

> **mapache** — a fast, secure, deduplicating, incremental backup tool.

---

## Table of Contents

1. [Introduction](#1-introduction)
2. [Installation](#2-installation)
3. [Quick Start](#3-quick-start)
4. [Concepts](#4-concepts)
5. [Configuration](#5-configuration)
6. [Hooks](#6-hooks)
7. [Repository Management](#7-repository-management)
8. [Taking Snapshots](#8-taking-snapshots)
9. [Restoring Data](#9-restoring-data)
10. [Exploring Snapshots](#10-exploring-snapshots)
11. [Retention Policies](#11-retention-policies)
12. [Maintenance](#12-maintenance)
13. [Security & Key Management](#13-security--key-management)
14. [Bundle Files](#14-bundle-files)
15. [Filesystem Mounts](#15-filesystem-mounts)
16. [Snapshot Lifecycle](#16-snapshot-lifecycle)
17. [Terminal User Interface](#17-terminal-user-interface)
18. [Shell Completions](#18-shell-completions)
19. [Environment Variables](#19-environment-variables)
20. [Global Options Reference](#20-global-options-reference)
21. [Full Command Reference](#21-full-command-reference)

---

## 1. Introduction

Mapache (Spanish for "raccoon") is a high-performance backup tool written in
Rust. It uses a **content-addressable repository model**: every file, directory,
and piece of metadata is decomposed into binary objects identified by their
cryptographic hash (BLAKE3). This enables **global deduplication** — if multiple
files or snapshots share the same content, even across different machines, the
data is stored only once.

Key properties:

- **Deduplication** — FastCDC (Content-Defined Chunking) splits files into
  variable-size chunks; only new chunks are stored.
- **Encryption** — Mandatory AES-GCM-SIV authenticated encryption. Data is
  never stored or transmitted in cleartext.
- **Compression** — Zstd compression with adjustable levels, or no compression
  at all for already-compressed data (video, photos).
- **Snapshots** — Every backup is a point-in-time snapshot. Snapshots are
  logically independent (no "full vs. incremental" chain) but share underlying
  data blobs.
- **Portable** — Single self-contained binary (statically linked on Linux and
  Windows; macOS binaries link Apple's system libraries). Regular commands
  need no extra runtime dependencies; Windows mounting additionally requires
  WinFsp.
- **Backends** — Local filesystem, SFTP, and S3-compatible object storage.
- **Verifiable** — Built-in integrity verification at every level.

### Project Status

Mapache is feature-complete and production-oriented, but relatively new. Users
should validate their own backup/restore workflows before relying on it for
mission-critical data.

---

## 2. Installation

### Quick Install (Linux, macOS, Windows, Android)

```bash
curl -fsSL https://github.com/jlantxa/mapache/raw/main/tools/install.sh | sh
```

Downloads the latest release binary for your platform and installs it to
`/usr/local/bin/mapache`. Set `VERSION` or `INSTALL_DIR` to customize.

### Pre-built Binaries

Download binaries from the
[Releases page](https://github.com/jlantxa/mapache/releases).
Linux and Windows binaries are statically linked and require no dependencies;
macOS binaries link Apple's system libraries.

### Install from crates.io

```bash
cargo install mapache
```

Builds the latest published version from source and links it against your
system's libraries (glibc on Linux, system frameworks on macOS). Requires
the [Rust toolchain](https://rustup.rs/) and a C toolchain, but no other
build dependencies. To install a specific version:

```bash
cargo install mapache --version x.y.z
```

> **Mounting prerequisites:** Linux needs the `fuse3` package at runtime;
> macOS 27+ needs macFUSE 5.5+ (`brew install --cask macfuse`, FSKit backend);
> Windows needs the WinFsp driver and runtime DLL (`winget install
> WinFsp.WinFsp` or <https://winfsp.dev/rel/>). Mapache loads the DLL only when
> the `mount` command is invoked. Building needs neither FUSE headers nor the
> WinFsp SDK. To install without mount, use `cargo install mapache
> --no-default-features`. Pre-built binaries include `mount` and require the
> platform driver only when mounting; on macOS 26 and earlier all other
> commands work, but `mount` fails with an unsupported error.
>
> FUSE and WinFsp resolve symlinks only to entries present in the linked
> snapshot.
> Absolute targets are mapped relative to that snapshot's source root; targets
> outside the snapshot or absent from it remain dangling. Relative symlinks are
> confined to the same snapshot as well.

### Build from Source

Requires the [Rust toolchain](https://rustup.rs/).

```bash
# Build release binary
cargo build --release

# Install to cargo bin path
cargo install --path crates/mapache
```

For a statically-linked build:

```bash
make release-static
```

### Feature Flags

- `mount` (default) — Filesystem mounting: FUSE on Unix and WinFsp on Windows.
  At runtime, Linux needs the `fuse3` package (`fusermount`), macOS 27+ needs
  macFUSE 5.5+ (FSKit), and Windows needs the WinFsp driver and runtime DLL.
  The DLL is loaded only for the `mount` command; building needs neither FUSE
  headers nor the WinFsp SDK. Official Android builds disable `mount`.

To build without mount support:

```bash
cargo build --release --no-default-features
```

To build with all features:

```bash
cargo build --release --all-features
```

### Docker

A Docker image with all cross-compilation toolchains is available at
[`tools/docker/`](https://github.com/jlantxa/mapache/tree/main/tools/docker).
See the README or CONTRIBUTING for usage.

---

## 3. Quick Start

### Initialize a Repository

```bash
# Local directory
mapache init -r /backup/myrepo

# SFTP server
mapache init -r sftp://user@host/backup

# S3 bucket
mapache init -r s3://my-bucket/backups
```

You will be prompted for a username and password. **Do not lose this password**
— it is the only way to access your data.

### Create a Snapshot

```bash
mapache snapshot ~/Documents -r /backup/myrepo

# Or pipe data directly via --stdin
tar czf - ~/Documents | mapache snapshot --stdin -r /backup/myrepo
```

### List Snapshots

```bash
mapache log -c -r /backup/myrepo
```

### Restore a Snapshot

```bash
# Restore the latest snapshot
mapache restore --target /tmp/restore -r /backup/myrepo
```

### Apply Retention and Clean Up

```bash
# Keep last 7 daily snapshots, then garbage-collect
mapache forget --keep-daily 7 --clean -r /backup/myrepo
```

---

## 4. Concepts

### Repository

A repository is a directory (local or remote) that stores all backup data. It
contains objects, pack files, indices, keys, snapshots, and locks.

```
repo/
├── index/          # Pack index files (blob → pack mapping)
├── keys/           # User key files
├── locks/          # Runtime lock files
├── manifest        # Repository metadata (ID, version, creation time)
├── objects/        # Pack files (00/..ff/ fanout)
└── snapshots/      # Snapshot metadata files
```

### Content-Addressable Storage

Every blob (chunk of data or tree metadata) is identified by the BLAKE3 hash
of its raw content. This means:

- Identical content produces the same hash → deduplication.
- Any change in content produces a different hash → integrity verification.

Zero-filled regions are deduplicated separately from chunking: mapache
recognizes all-zero content and stores only a marker (a `Zero` blob with
length 0 in the pack footer) instead of the bytes. Any number of zero regions —
in one file or across many — share the same marker and consume no pack space.

### Pack Files

Blobs are not stored individually. They are grouped into **pack files**
(default 16 MiB each) for I/O efficiency. A pack file contains multiple encoded
(compressed + encrypted) blobs and a footer that describes their offsets and
sizes.

### Index

The index maps blob IDs to their physical location (pack ID + offset + length).
It is the source of truth — any blob not in the index is considered non-existent
and subject to garbage collection.

#### Index Loading Modes

By default (and with `--index-mode eager`) all index files are loaded into RAM
for the fastest lookups. With `--index-mode lazy`, mapache keeps only the most
recently used indices resident — a "hot pool" bounded by
`runtime.lru-max-blobs` (default 1,000,000 blobs) — and tracks the rest as
lightweight cold entries, loading them from disk on demand. Lazy mode reduces
RAM usage on large repositories at the cost of re-reading cold indices; it can
be set per-command with `--index-mode` or globally in the `[global]` config
section.

### Snapshots

A snapshot is a point-in-time record of your files. It contains:

- The root tree ID (linking to all file/directory metadata)
- Timestamp, hostname, username
- Paths, tags, description
- Summary statistics (processed bytes, dedup counts, diff counts)

Snapshots are logically independent. Deleting an old snapshot does not affect
newer ones (shared blobs are reference-counted by the index).

### Chunking

Mapache uses FastCDC (Content-Defined Chunking) with:

- Minimum chunk: 512 KiB
- Average chunk: 1 MiB
- Maximum chunk: 8 MiB
- Normalization: L2

Chunker parameters are stable across versions to ensure consistent chunk
boundaries.

### Encryption

All data (packs, indices, snapshots, manifest) is encrypted with AES-GCM-SIV
using a randomly-generated 256-bit master key. User passwords are derived via
Argon2id to produce wrapping keys that encrypt the master key.

### Error Correction (ECC)

Mapache supports optional Reed-Solomon erasure coding to protect pack files
against bit-rot and silent data corruption. When enabled, each pack file gets
a parity-only sidecar (`.ecc` file) that stores redundant parity shards.

Key properties:

- **No data duplication** — sidecars store only parity shards, not the original
  data. A 50% ECC overhead adds ~50% of the data size in parity storage.
- **Stripe-based encoding** — data is split into 4 KiB shards and encoded in
  stripes (100 data shards by default). Encoding and repair work stripe by
  stripe, but the protected file and its parity are still held in memory
  while the sidecar is built or a file is repaired. Peak memory therefore
  scales with the largest protected file plus the configured ECC overhead,
  not with the shard size alone.
- **Transparent to hashing** — the BLAKE3 hash is computed on the original pack
  content. ECC sidecars are invisible to the content-addressable layer.
- **Compressed and encrypted** — like all repository objects, ECC sidecars are
  compressed and encrypted on disk.
- **Repair on verify** — `verify --repair` detects corruption via parity mismatch
  and reconstructs data using the remaining intact shards.

ECC is configured per-repository at initialization time with `--ecc <PERCENT>`.

---

## 5. Configuration

### Environment Variables

| Variable | Description |
|---|---|
| `MAPACHE_REPOSITORY` | Default repository URL/Path |
| `MAPACHE_USERNAME` | Repository username |
| `MAPACHE_PASSWORD` | Repository password |
| `MAPACHE_PASSWORD_COMMAND` | Shell command that prints repository credentials as JSON |
| `MAPACHE_CPU_COUNT` | CPU count to use for adaptive parallelism |
| `MAPACHE_MEMORY_BUDGET` | Memory budget override, such as `4GiB` or `auto` |
| `MAPACHE_CPU_SCALE` | CPU-derived parallelism scale from `0.25` to `4.0` |

### TOML Config File

Mapache can read settings from a TOML configuration file specified via
`--with-config <PATH>`. The file supports `[global]`, `[snapshot]`, `[restore]`,
`[forget]`, `[runtime]`, and `[hooks]` sections.

Generate the canonical template with:

```bash
mapache config template                             # Print to stdout
mapache config template --output ./mapache.toml     # Write to file
mapache config info                                 # Show detected resources and resolved parallelism plan
```

All values are commented out; uncomment and adjust as needed.

Example configuration:

```toml
[global]
repo = "s3://my-bucket/backups"
no-cache = false
ssh-privatekey = "~/.ssh/id_ed25519"
ssh-known-hosts = "~/.ssh/known_hosts"
auth-file = "~/.mapache/auth"
pack-size = 16.0
key-file = "~/.mapache/repo.key"
quiet = false
compression = "auto"
skip-incompressible = true
skip-compression = ["*.mp4", "*.zip"]
force-compression = []
retry-lock = "5m"
limit-upload = "10 MiB/s"
limit-download = "50 MiB/s"
index-mode = "eager"

[snapshot]
paths = ["/home/user/Documents"]
exclude = ["**/node_modules", "**/.git"]
exclude-if-present = [".snapshot-exclude"]
exclude-caches = false
exclude-larger-than = 10737418240 # bytes (10 GiB)
files-from = "~/.mapache/paths.txt"
hostname = "backup-host"
tags = "work,important"
one-file-system = false
use-fs-snapshot = false
fail-on-skipped = false
skip-if-unchanged = false
readers = 4
packers = 4

[restore]
strategy = "newer"
sparse = true
verify = true

[forget]
keep-daily = 7
keep-weekly = 4
keep-monthly = 6
keep-yearly = 2
keep-min = 3

[runtime]
memory-budget = "auto"
cpu-scale = 1.0
restore-pack-prefetch = 4
restore-blob-concurrency = 8
restore-max-open-files = 128
min-pack-size-factor = 0.05
gc-repack-concurrency = 8
blobs-per-index-file = 65535
index-flush-timeout-secs = 600
lru-max-blobs = 1000000
s3-multipart-threshold = 134217728
s3-multipart-part-size = 134217728

[runtime.group-shares]
# Optional; shares within a pipeline must sum to at most 1.0
snapshot-scan-cpu = 0.4
snapshot-pack-cpu = 0.6
restore-decode-memory = 0.35

[hooks.snapshot.pre]
command = "echo 'Starting snapshot'"

[hooks.snapshot.post]
command = "echo 'Snapshot finished: $MAPACHE_RESULT'"
```

CLI flags override config file values. Config file values supplement CLI lists
(e.g., `exclude` paths from both sources are combined).

### Authentication

Authentication can be provided via:

1. Interactive prompt (default) — prompts for username and password
2. `--auth-file <PATH>` — file with username on the first line and password on
   the second line
3. `--password-command <COMMAND>` or `MAPACHE_PASSWORD_COMMAND` — run a shell
   command whose standard output is a JSON object containing `username` and
   `password`, for example `{"username":"backup","password":"secret"}`.
   The command is used when no auth file is supplied and takes precedence over
   `MAPACHE_USERNAME` / `MAPACHE_PASSWORD`. Credentials are removed from the
   command's environment. A command failure is reported rather than falling
   back to an interactive prompt.
4. `MAPACHE_USERNAME` / `MAPACHE_PASSWORD` environment variables
5. `--key-file <PATH>` — path to an external key file (still requires username
   and password for authentication)

When authenticating interactively, mapache allows 3 password attempts before
failing.

---

## 6. Hooks

Mapache supports running custom shell scripts before and after certain commands.
This is useful for notifications, logging, mounting/unmounting filesystems,
or any pre/post processing.

### Configuration

Hooks are defined in the TOML config file under `[hooks.<command>]` sections:

```toml
[hooks.snapshot.pre]
command = "echo 'Starting snapshot'"
timeout = 300

[hooks.snapshot.post]
command = "/usr/local/bin/notify.sh"
```

Each hook can specify:

| Field | Type | Description |
|---|---|---|
| `command` | string | Shell command to execute (required) |
| `timeout` | integer | Max runtime in seconds (optional; no timeout if omitted) |

### Pre and Post Hooks

- **Pre hooks** run before the command starts. If the hook exits with a non-zero
  status, the command is **aborted** immediately.
- **Post hooks** run after the command finishes, regardless of success or
  failure. Non-zero exit status only logs a warning — the command is not
  affected.

### Supported Commands

Hooks can be configured for: `snapshot`, `restore`, `forget`, `clean`, and
`verify`.

### CLI Override

The `--pre-hook` and `--post-hook` flags can be passed on the command line to
override the TOML-configured hook for a single invocation. An empty string
falls through to the TOML hook. When a CLI override is used, the `timeout`
from the TOML config is **not** applied.

```bash
mapache snapshot /data --pre-hook "echo starting"
mapache snapshot /data --post-hook ""   # falls through to TOML hook
```

### Environment Variables

The following variables are passed to every hook script:

| Variable | Description |
|---|---|
| `MAPACHE_COMMAND` | The mapache command being run (e.g. `snapshot`, `restore`) |
| `MAPACHE_REPOSITORY` | The repository URL |
| `MAPACHE_RESULT` | (Post hooks only) `"success"` or the error message if the command failed |

For security, environment variables that carry credentials are **stripped**
from the hook environment and are never accessible to hook scripts. This
includes `MAPACHE_USERNAME`, `MAPACHE_PASSWORD`, `MAPACHE_PASSWORD_COMMAND`,
and the AWS credential variables mapache reads (`AWS_ACCESS_KEY_ID`,
`AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`).

### Timeout

When a timeout is configured and the hook exceeds it, the child process is
killed immediately. For **pre hooks**, this is treated as a failure and the
command is aborted. For **post hooks**, the timeout is only logged as a warning
and does not affect the command result.

### Shell Execution

Hook commands are executed via `sh -c` on Unix and `cmd /C` on Windows.

### Dry Run

When a command is run with `--dry-run`, hooks are **not executed**.

### Example

```toml
[hooks.snapshot.pre]
command = "df -h /backup > /tmp/disk-space-before.txt"

[hooks.snapshot.post]
command = """
  if [ "$MAPACHE_RESULT" = "success" ]; then
    curl -s -X POST https://hooks.example.com/backup-ok \
      -d "repo=$MAPACHE_REPOSITORY&cmd=$MAPACHE_COMMAND"
  fi
"""

[hooks.clean.pre]
command = "/usr/local/bin/maintenance-start.sh"
timeout = 60

[hooks.clean.post]
command = "/usr/local/bin/maintenance-end.sh"
```

---

## 7. Repository Management

### `init` — Initialize a Repository

```bash
mapache init -r <URL>
mapache init --ecc 50 -r <URL>     # Enable ECC with 50% overhead
mapache init --calibrate-kdf -r <URL>  # Tune Argon2id for this hardware
```

Creates a new empty repository at the given location. Supported URL schemes:

- Local: `/path/to/repo` or `local:/path/to/repo`
- SFTP: `sftp://user@host:port/path`
- S3: `s3://bucket-name/path`

| Flag | Description |
|---|---|
| `--ecc <0-100>` | Enable ECC with given overhead percentage (0 disables) |
| `--calibrate-kdf` | Benchmark Argon2id parameters on the current hardware (slow; use once) |

> **SSH key support:** mapache supports Ed25519 and ECDSA keys for SFTP
> authentication. RSA keys are **not** supported — use `ssh-keygen -t ed25519`
> to generate a compatible key pair.

You will be prompted for a username and password. A manifest file is created
with a unique repository ID and the current mapache version. **Do not lose
your password** — there is no password recovery mechanism.

New repositories use format v2. Existing repositories must also use format v2.

---

### `unlock` — Remove Stale Locks

```bash
mapache unlock -r <URL>
mapache unlock --force -r <URL>
```

Locks are created when mapache opens a repository and automatically released
on clean shutdown. If a process crashes, stale locks may remain. By default,
`unlock` removes only expired locks. Use `--force` to remove all locks
(including non-expired ones).

---

### `cache` — Manage Local Cache

```bash
mapache cache
mapache cache --delete <PREFIX> [<PREFIX>...]
mapache cache --clear
```

Mapache caches metadata (tree blobs, snapshots, indices) locally to speed up
subsequent operations on remote backends. The `cache` command lists cache
directories by repository ID, deletes specific caches by prefix, or clears all
caches.

---

### `copy` — Transfer Snapshots Between Repositories

```bash
mapache copy --all --from <URL> -r <URL>
mapache copy --all --from <URL> --dry-run -r <URL>
mapache copy --from <URL> --snapshot ID --host HOST -r <URL>
mapache copy --from <URL> --tags WORK --snapshot ID -r <URL>
```

Copies snapshots (and their data) from one repository to another. Useful for
migration, creating replicas, or consolidating backups. At least one of
`--all`, `--snapshot`, `--host` or `--tags` must be given to select which
snapshots to copy.

| Flag | Description |
|---|---|
| `--from <URL>` | Source repository URL (required) |
| `--from-ssh-privatekey <PATH>` | SSH private key for the source repository |
| `--from-ssh-known-hosts <PATH>` | SSH known hosts file for the source repository |
| `--all` | Copy all snapshots. Cannot be combined with `--snapshot`, `--host` or `--tags` |
| `--snapshot <PREFIX>` | Copy only snapshots with the given ID prefix (repeatable, or comma-separated) |
| `--host <HOST>` | Copy only snapshots from the given host (repeatable, or comma-separated) |
| `--tags <TAGS>` | Copy only snapshots with the given tag (repeatable, or comma-separated) |
| `--dry-run` | Show what would be copied without transferring data |

The copy operation:

1. Connects to both source (`--from`) and destination (`-r`) repositories
2. Lists all snapshots in the source, applying the given filters (`--all`, `--snapshot`, `--host`, `--tags`)
3. Skips snapshots already present in the destination (by ID)
4. Walks every referenced tree to discover all required data blobs
5. Filters out blobs already present in the destination (blob-level dedup)
6. Transfers only missing blobs, re-packing them at the destination
7. Writes snapshot metadata to the destination

Snapshots are re-encoded under the destination repository's master key, so
their file IDs are re-derived at the destination (blob IDs stay identical, as
they hash the plaintext). Any `parent`/`amends` links between copied snapshots
are remapped to the new IDs.

Both source and destination must be valid format v2 repositories.

Supports `--json` for machine-readable progress events.

---

### `sync` — Replicate a Repository

```bash
mapache sync --target <URL> -r <URL>
mapache sync --target <URL> --delete -r <URL>
mapache sync --target <URL> --dry-run -r <URL>
```

Synchronizes a repository to a different backend. Useful for creating replicas
or migrating between storage providers.

| Flag | Description |
|---|---|
| `--target <URL>` | Destination repository URL (required) |
| `--delete` | Delete files in destination that do not exist in source |
| `--dst-ssh-privatekey <PATH>` | SSH private key for destination |
| `--dry-run` | Show what would be copied/deleted without making changes |

The sync operation:

1. diffs source vs destination
2. deletes obsolete files (destination-only)
3. copies missing or changed files
4. synchronizes the manifest last to ensure destination validity.

`sync` replicates the raw storage layout, so both endpoints must use format v2.

---

### `rebuild-index` — Disaster Recovery

```bash
mapache rebuild-index
mapache rebuild-index --dry-run
```

Rebuilds the master index from scratch by scanning all existing pack files and
parsing their footers. Used for disaster recovery when the index is lost or
corrupted but all pack files are intact.

The command will:

1. List all pack files in the repository
2. Parse each pack footer to discover blobs
3. Build a new master index
4. Persist the new index
5. Delete old/replaced index files

---

the repository uses the new format
---

## 8. Taking Snapshots

### Basic Usage

```bash
mapache snapshot PATH [PATH...] -r <URL>
```

One or more paths can be specified. Mapache backs up each path, deduplicating
shared content across all of them.

### Common Options

| Flag | Description |
|---|---|
| `--as-root` | Use a single directory as the snapshot root (its children become top-level items) |
| `--exclude <PATH>` | Path to exclude (repeatable; pass the flag once per path) |
| `--exclude-file <PATH>` | File with exclude paths, one per line |
| `--exclude-if-present <FILE>` | Keep marker files but omit the other contents of any directory containing a marker (repeatable) |
| `--exclude-caches` | Shorthand for `--exclude-if-present CACHEDIR.TAG` |
| `--exclude-larger-than <SIZE>` | Omit regular files larger than a size such as `10MB` or `1GiB` |
| `--files-from <PATH>` | Read additional source paths from a file, one per line |
| `--host <HOST>` | Hostname to record in the snapshot (defaults to the system hostname) |
| `--tags <TAGS>` | Comma-separated tags for the snapshot |
| `--description <TEXT>` | Snapshot description |
| `--no-parent` | Force complete analysis of all files (skip parent diff) |
| `--no-scan` | Skip the initial file system scan |
| `--one-file-system` | Do not descend into entries on another filesystem (errors if device IDs cannot be determined) |
| `--use-fs-snapshot` | Windows: read sources through a VSS shadow copy, so files held open by running programs are captured (best effort; falls back to live reads with a warning without administrator privileges) |
| `--fail-on-skipped` | Fail without saving snapshot metadata if any source item is skipped |
| `--skip-if-unchanged` | Do not save a snapshot if no changes detected |
| `--parent <ID\|"latest">` | Use a specific snapshot as the parent for diffing |
| `--readers <N>` | Number of parallel file readers (default: adaptive) |
| `--packers <N>` | Number of parallel writer/packer threads (default: adaptive) |
| `--dry-run` | Simulate the backup without storing any data |
| `--stdin` | Read backup data from stdin as a single file at `/stdin`. Mutually exclusive with paths, excludes, and parent snapshot |
| `--with-atime` | Store file access times (off by default; may increase metadata size) |

With `--one-file-system`, each explicitly supplied source path starts its own
filesystem boundary. Entries on another device are not traversed. The option
requires filesystem device IDs: the device ID from `lstat` on Unix, the volume
serial number on Windows. Snapshot creation fails if they cannot be determined
for a source path.

### Filesystem Snapshots (Windows VSS)

`--use-fs-snapshot` (TOML: `use-fs-snapshot = true`) tells mapache to create a
Volume Shadow Copy Service (VSS) shadow copy of every local volume holding a
source path before reading anything, and to read all file contents and
directory listings from the shadow copy. A file that a running program keeps
open for exclusive access — something that is normally skipped — is then
captured like any other file.

VSS writers take part in the standard full-backup protocol: they flush their
in-memory state before the copy is frozen, so the shadow copies reflect a
consistent moment (at least crash-consistent, and effectively
application-consistent for applications whose writers cooperate). mapache
selects no writer components and consumes no writer metadata. The recorded
snapshot paths stay the original ones (`C:\Users\...`), so restores,
`--parent` diffing and `--one-file-system` behave exactly as without the
flag.

The feature is best effort, and per volume. When no shadow copy can be
created at all — mapache is not running as administrator or the Volume
Shadow Copy service is disabled — mapache logs a warning and takes the
snapshot with ordinary live reads instead of failing. When only some volumes
can be shadowed, the unsupported ones (network or `SUBST` drives, for
example) are skipped with a warning and read from the live filesystem while
the remaining volumes still use their shadow copies. Non-Windows platforms
ignore the flag with a warning.

VSS snapshots are taken per volume, so a source path on a volume mounted
inside a snapshotted drive (a directory mount point) is not covered by that
drive's shadow copy; such layouts need their own entry in the source path
list. Only one snapshot session can be active per mapache process; a second
concurrent snapshot warns and falls back to live reads.

Each VSS operation has a time limit (15 minutes). If a provider or writer
stops responding, mapache cancels the operation, logs a warning and
continues with live reads instead of hanging forever.

Shadow copies are deleted as soon as the source reads are done, before the
repository is flushed, so they only hold copy-on-write space for a short
time. If the process is killed outright, Windows reclaims them when the
system reclaims volume shadow copies on its own; they can also be removed
manually with `vssadmin delete shadows /all`.

### Exclusions

Exclusions accept literal paths and glob patterns (`**`, `*`, `?`).
Glob matching is per path component: `*` and `?` never cross a `/`. A pattern
without `**` therefore applies at one directory depth: for `restore`,
`--exclude "*.log"` excludes only `*.log` files at the snapshot root. Use `**`
to span any number of directories; `**/*.log` matches `a/b/c.log` at any depth.
Excluding a directory also excludes everything below it.

Non-glob paths are resolved to absolute paths when the options are parsed,
relative to the current working directory (`~` is expanded). This matters for
`snapshot` and `bundle`, where the matched paths are absolute:
`--exclude "target"` only excludes `<current directory>/target`, which may not
be the `target` directory of the source you are backing up. Use an absolute,
`~`, or `**/` glob path instead. `restore` and `amend` match paths relative to
the snapshot root, so the same `**/` guidance applies.

They can be specified inline or in a file:

```bash
# Inline exclusions (repeat the flag for multiple paths)
mapache snapshot ~/project --exclude "~/project/target" --exclude "~/project/.git"

# Exclude the same name at any depth
mapache snapshot ~/project --exclude "**/target" --exclude "**/.git"

# Paths may contain commas without further quoting
mapache snapshot ~/project --exclude "~/project/archive,2024.tar"

# Exclusion file (one path per line)
mapache snapshot ~/project --exclude-file ~/.mapache-exclude
```

`--exclude-if-present` prunes the contents of a directory when any named marker
file is present, while keeping the directory and its marker file(s).
`--exclude-caches` uses `CACHEDIR.TAG` as that marker. `--exclude-larger-than`
omits regular files above the specified size. These omitted items are counted
as skipped; `--fail-on-skipped` prevents snapshot metadata from being saved if
any source items were skipped.

`--files-from` reads additional source paths, one per line, and combines them
with any paths given as positional arguments:

```bash
mapache snapshot --files-from ~/.mapache/paths.txt -r /backup/repo
```

### Tags

Tags are comma-separated labels used for filtering snapshots in `log`,
`forget`, and other commands.

```bash
mapache snapshot ~/Documents --tags "work,important"
```

### Incremental Backups

By default, mapache uses the latest snapshot as the parent for incremental
diffing. Only changed/new files are processed; unchanged files are skipped.

```bash
# Explicitly set the parent snapshot
mapache snapshot ~/Documents --parent latest

# Force a full scan (ignore parent)
mapache snapshot ~/Documents --no-parent

# Use a specific snapshot as parent
mapache snapshot ~/Documents --parent abc1234f
```

### Skip If Unchanged

When `--skip-if-unchanged` is set, mapache compares the new snapshot's root
tree with the parent's. If they match, no new snapshot file is created.

### Parallelism

- `--readers`: Controls how many files are read and chunked concurrently.
- `--packers`: Controls how many threads compress, encrypt, and write pack
  files concurrently.
- Omitted concurrency settings are derived from detected logical CPUs and
  available memory. On Linux, CPU and memory limits from cgroups are included.
- The automatic memory budget is 70% of available memory. `--memory-budget`
  accepts `auto` or a size such as `4GiB`; `[runtime].memory-budget` and
  `MAPACHE_MEMORY_BUDGET` provide config and environment overrides.
- `--cpu-scale` adjusts CPU-derived limits from `0.25` to `4.0`; it can also be
  set with `[runtime].cpu-scale` or `MAPACHE_CPU_SCALE`. `MAPACHE_CPU_COUNT`
  overrides detected CPUs.
- The Tokio runtime uses one async worker per detected CPU and caps its blocking
  pool at twice that count (minimum 16, maximum 128). This prevents long
  `verify --read-packs` runs from creating Tokio's default of up to 512 blocking
  threads. Set `MAPACHE_MAX_BLOCKING_THREADS` to override the cap.
- Each command pipeline splits the budget between the stages that can run at
  the same time. For example, snapshot shares it between readers and packers,
  restore between prefetch, decoding and writing, and verify between pack-level
  work and per-pack batches. Group shares never add up to more than one whole
  machine, so raising one stage automatically leaves less for the others.
  Individual shares can be tuned with `[runtime.group-shares]` keys such as
  `snapshot-scan-cpu = 0.4` or `restore-decode-memory = 0.35`. The shares of a
  pipeline must still sum to at most `1.0`.
- Decode and file-write work pass through process-wide CPU and write limiters.
  Each CPU permit owns one CPU-bound task and the work inside that task stays on
  its own thread, so concurrently verified packs or restored streams cannot
  multiply past the detected CPU cap.
- Restore decoded buffers and verify batch buffers are also held against a
  hard, MiB-granular memory limiter sized from their group's allocation. If an
  explicit concurrency value asks for more buffer space than the group allows,
  the work waits for memory instead of exceeding the budget.
- Explicit command concurrency values are absolute and are not clamped. Mapache
  warns when an explicit value's estimated memory use exceeds the group budget.
- `mapache config info` prints the detected system profile, the runtime thread
  limits, the resolved parallelism plan, a per-pipeline demand breakdown (cores and bytes
  used versus budget), and the current limiter capacities and utilization.

Explicitly higher values can improve throughput on fast storage but consume
more memory.

### Dry Run

Using `--dry-run` shows what would be backed up without writing any data:

```bash
mapache snapshot ~/Documents --dry-run -r /backup/myrepo
```

Hooks are also skipped during dry runs (see [Hooks](#6-hooks)).

### Stdin Backup

Use `--stdin` to back up data from a pipe or redirected file as a single
virtual file at `/stdin`:

```bash
# Backup a database dump
pg_dump mydb | mapache snapshot --stdin -r /backup/myrepo

# Backup a tar archive
tar czf - /important/data | mapache snapshot --stdin -r /backup/myrepo --tags "archive"

# Redirect a file
mapache snapshot --stdin -r /backup/myrepo < /path/to/largefile.bin
```

The data is chunked, deduplicated, compressed, and encrypted identically to
regular files. The `--stdin` flag is mutually exclusive with paths, excludes,
and `--parent`.

> **Important**: `--stdin` requires non-interactive authentication (stdin is
> consumed by backup data, so the password cannot be prompted interactively).
> Use `--auth-file`, `--password-command`, or `MAPACHE_USERNAME` and
> `MAPACHE_PASSWORD` environment variables:
>
> ```bash
> # Option 1: auth file
> echo "myusername" > ~/.mapache-auth
> echo "mypassword" >> ~/.mapache-auth
> mapache snapshot --stdin -r /backup/myrepo --auth-file ~/.mapache-auth
>
> # Option 2: password command (prints a JSON credentials object)
> mapache snapshot --stdin -r /backup/myrepo \
>   --password-command 'my-credential-tool'
>
> # Option 3: environment variables
> MAPACHE_USERNAME=myusername MAPACHE_PASSWORD=mypassword \
>   mapache snapshot --stdin -r /backup/myrepo
> ```

### Snapshot Output

After a successful snapshot, mapache displays:

- Changes since parent (new/changed/deleted/unchanged files and dirs)
- Data and metadata sizes (raw vs compressed)
- The number of source items skipped, when non-zero
- The new snapshot ID

---

## 9. Restoring Data

### Basic Usage

```bash
mapache restore [SNAPSHOT] --target <DIR> -r <URL>
```

Restores a snapshot to the given target directory. The `SNAPSHOT` argument can
be a snapshot ID prefix or `latest` (default).

### Options

| Flag | Description |
|---|---|
| `--target <PATH>` | Restore destination (required) |
| `--include <PATH>` | Only restore this path (repeatable; pass the flag once per path) |
| `--include-file <PATH>` | File with paths to include, one per line |
| `--exclude <PATH>` | Exclude this path (repeatable; pass the flag once per path) |
| `--exclude-file <PATH>` | File with paths to exclude, one per line |
| `--strip-prefix` | Strip the longest common prefix from restored paths |
| `--strategy <MODE>` | Conflict resolution: `fail` (default), `skip`, `overwrite`, `newer` |
| `--delete` | Delete files in target that are not in the snapshot |
| `--no-preserve-root` | Allow `--delete` to remove root-level items |
| `--quit-on-error` | Exit immediately on the first restore error |
| `--sparse` | Create sparse files instead of preallocating |
| `--verify` | Verify content by hashing each blob and skip unchanged data (incremental restore) |
| `--batch-size <N>` | Max files per batch. Limits peak memory. Default: no limit (all files at once) |
| `--dry-run` | Simulate restoration |

### Conflict Strategies

| Strategy | Behavior |
|---|---|
| `fail` (default) | Abort with an error if any file already exists |
| `skip` | Keep the existing file, skip restoring |
| `overwrite` | Replace the existing file unconditionally |
| `newer` | Keep the file with the more recent modification time |

The same strategy applies to conflicting symlinks: `skip` keeps the existing
symlink with a warning, `overwrite` replaces it, `fail` aborts, and `newer`
compares modification times.

### Path Filtering

Restore include and exclude paths are matched against paths **inside the
snapshot**, relative to the snapshot root. The snapshot root depends on how the
snapshot was created:

```bash
# Snapshot root is the parent (~), stored paths are project/...
mapache snapshot ~/project

# Snapshot root is ~/project, stored paths are src/..., docs/...
mapache snapshot ~/project --as-root
```

Restore supports both include and exclude filtering:

```bash
# From a normal snapshot of ~/project, restore docs and src/main.rs
mapache restore --target /tmp/restore \
  --include project/docs --include project/src/main.rs

# Include globs are matched against snapshot paths; ** spans directories
mapache restore --target /tmp/restore --include "**/*.log"

# Exclude certain paths
mapache restore --target /tmp/restore --exclude "**/*.log" --exclude "**/*.tmp"

# Use filter files
mapache restore --target /tmp/restore --include-file restore-list.txt
```

### Strip Prefix

`--strip-prefix` removes the longest common prefix of the `--include` paths.
It has no effect without includes.

```bash
# Snapshot (created normally from ~/project) contains:
#   project/src/main.rs, project/docs/guide.md
mapache restore --target /tmp/restore \
  --include project/src/main.rs --include project/docs --strip-prefix
# Restores: /tmp/restore/src/main.rs and /tmp/restore/docs/guide.md

# A single include strips the file's parent directory as well
mapache restore --target /tmp/restore \
  --include "project/src/main.rs" --strip-prefix
# Restores: /tmp/restore/main.rs
```

### Delete Mode

`--delete` removes files in the target directory that do not exist in the
snapshot. Use with caution. `--no-preserve-root` extends deletion to the
root level of the restored tree.

### Sparse Files

`--sparse` creates sparse files instead of preallocating space. This is faster
on some filesystems but may cause fragmentation.

### Verification

By default, restore decides whether to overwrite a file based on the chosen
strategy alone. Use `--verify` to enable **content-level verification**:
the restorer reads each existing local file, hashes every blob, and compares
the result against the repository index.

| Strategy | verify=off | verify=on |
|---|---|---|
| `overwrite` | Always rewrites | Reads local file, skips unchanged blobs, only downloads and writes changed ones |
| `skip` | Always skips | Always skips |
| `fail` | Error if file exists | Error if file exists |
| `newer` | Compares modification times | Reads local file and compares blob-by-blob; falls back to mtime if sizes differ or verification fails |

When `--verify` is active with `overwrite` or `newer`, the restorer performs
**incremental restore**: each blob is individually compared against the local
file content. Only blobs whose hash differs from the on-disk data are
downloaded and written; unchanged blobs are skipped. This significantly speeds
up repeated restores of large files where only a small fraction of the content
changed.

If verification fails (e.g. unreadable file), the restorer falls back to the
strategy's default behavior.

### Dry Run

```bash
mapache restore --target /tmp/restore --dry-run
```

Simulates the full restore process (including conflict detection, path
filtering, and deletion) without touching the filesystem. Hooks are also
skipped (see [Hooks](#6-hooks)).

### Restore Output

Displays progress, a summary of errors and warnings, and total duration.

---

## 10. Exploring Snapshots

### `log` — List Snapshots

```bash
mapache log -r <URL>
mapache log -c -r <URL>           # Compact listing
mapache log --all -r <URL>        # Show active + dropped
mapache log --dropped -r <URL>    # Show only dropped
mapache log --tags "work" -r <URL> # Filter by tags
mapache log SNAPSHOT_ID -r <URL>  # Show specific snapshot
```

Full listing shows: ID, date, size, root, hostname, username, tags, paths,
and description. Compact mode (`-c`) shows a summary table.

---

### `ls` — Browse Snapshot Contents

```bash
mapache ls -r <URL>                        # List root of latest snapshot
mapache ls SNAPSHOT_ID -r <URL>            # List root of specific snapshot
mapache ls --path /home/user/docs -r <URL> # List specific path
mapache ls -l -r <URL>                     # Long listing (permissions, size, mtime)
mapache ls -H -r <URL>                     # Human-readable sizes
mapache ls -R -r <URL>                     # Recursive listing
```

---

### `find` — Search Snapshots

```bash
mapache find PATTERN -r <URL>              # Search in all snapshots
mapache find PATTERN --snapshot latest -r <URL>  # Search in latest only
mapache find PATTERN --snapshot ID -r <URL>      # Search in specific snapshot
mapache find PATTERN --json -r <URL>       # JSON output
```

Searches file and directory names by pattern across one or all snapshots.
When the pattern does not contain a `/`, the search is recursive and matches
in any subdirectory. Use a leading `/` (e.g. `find /file.txt`) to restrict
the search to the root directory of each snapshot.

Supports `--json` for machine-readable output. Exits with a non-zero code on
error.

---

### `diff` — Compare Snapshots

```bash
mapache diff SOURCE_ID TARGET_ID -r <URL>
```

Shows the differences between two snapshots. Symbol legend:

| Symbol | Meaning |
|---|---|
| `+` (green) | New file/directory |
| `-` (red) | Deleted file/directory |
| `M` (yellow) | Modified content |
| `m` (cyan) | Metadata changed |
| `T` (purple) | Type changed (file ↔ dir) |
| `U` (white) | Unchanged |

Output includes a summary table and a size comparison.

---

### `stats` — Repository Statistics

```bash
mapache stats -r <URL>
mapache stats --full -r <URL>   # Parse pack footers (expensive)
```

Shows:

- **Packs**: count, total size, optional footer analysis (blob count, encoded
  vs raw sizes, dangling blobs)
- **Index**: count, size, indexed blobs, raw/encoded sizes
- **Snapshots**: count, total snapshot metadata size
- **Snapshot reference summary**: referenced blobs (data + tree), raw/encoded
  sizes, compression ratios, total restorable size
- **Unreferenced blobs** (shown only if >0): blobs tracked in the index but
  not referenced by any snapshot, with their total reclaimable encoded size
- **Keys**: count, total size
- **Manifest**: size
- **Total repository size**

`--full` parses every pack footer, giving physical blob statistics and
dangling blob detection (expensive on large repositories).

---

### `dump` — Print File Contents

```bash
mapache dump SNAPSHOT_ID --path /path/to/file -r <URL>
mapache dump latest --path /path/to/file -r <URL>
```

Prints the contents of a single file from a snapshot to stdout. The
`SNAPSHOT_ID` argument accepts ID prefixes or `latest`.

---

### `cat` — Print Repository Objects

```bash
mapache cat manifest -r <URL>
mapache cat snapshot:ID -r <URL>
mapache cat pack:ID -r <URL>
mapache cat blob:ID -r <URL>
mapache cat tree:ID -r <URL>
mapache cat index:ID -r <URL>
mapache cat key:ID -r <URL>
mapache cat lock:ID -r <URL>
```

Prints a decoded representation of the selected repository object, which is
useful for debugging and manual inspection. Structured objects are printed as
JSON; `blob:ID` prints the blob as UTF-8 text and fails if its contents are not
valid UTF-8. This is not the raw on-disk representation.

---

## 11. Retention Policies

### `forget` — Remove Snapshots

```bash
mapache forget [SNAPSHOT_IDS...] -r <URL>     # Remove specific snapshots
mapache forget --keep-daily 7 -r <URL>         # Apply retention rules
mapache forget --keep-last 5 --clean -r <URL>  # Keep + GC
mapache forget --force SNAPSHOT_ID -r <URL>    # Permanently delete
```

### Retention Rules

By default, `forget` marks snapshots as dropped (renames to `.dropped`).
Use `--force` for immediate deletion.

| Rule | Description |
|---|---|
| `--keep-last <N\|all>` | Keep the last N snapshots by time. `all` keeps every snapshot. `0` and negatives are rejected. |
| `--keep-within <DUR>` | Keep all snapshots within a duration (e.g. `1d`, `2w`, `3m`, `30d`) |
| `--keep-hourly <N\|all>` | Keep N hourly snapshots. `all` keeps the latest snapshot in every hour that has one. |
| `--keep-daily <N\|all>` | Keep N daily snapshots. `all` keeps the latest snapshot in every day that has one. |
| `--keep-weekly <N\|all>` | Keep N weekly snapshots. `all` keeps the latest snapshot in every week that has one. |
| `--keep-monthly <N\|all>` | Keep N monthly snapshots. `all` keeps the latest snapshot in every month that has one. |
| `--keep-yearly <N\|all>` | Keep N yearly snapshots. `all` keeps the latest snapshot in every year that has one. |
| `--keep-tags <TAGS>` | Always keep snapshots with these tags |
| `--keep-min <N\|all>` | Always keep at least N snapshots after applying rules |

A snapshot is kept if **any** rule applies. Rules are inclusive, not exclusive.

### Grouping

By default, retention rules apply to every in-scope snapshot together. Use
`--group-by` to apply them independently to each group instead:

```bash
# Keep the newest snapshot of every host and source path set
mapache forget --keep-last 1 --group-by host,paths -r /backup/myrepo

# Keep seven daily snapshots per host
mapache forget --keep-daily 7 --group-by host -r /backup/myrepo
```

Valid dimensions are `host`, `paths`, and `tags`; combine them with commas.
`--keep-min` is applied per group as well, so every group keeps at least that
many snapshots. `forget` prints a per-group summary before the snapshot
tables. Grouping is opt-in in this release: without `--group-by`, behavior is
unchanged.

In the `[forget]` section of the TOML config, any `keep-*` setting (including
`keep-within`, `keep-tags`, and `keep-min`) accepts the quoted string `"None"`
(case-insensitive) to disable it without removing the setting:

```toml
[forget]
keep-last = 5
keep-daily = "None"
keep-within = "None"
keep-tags = "None"
keep-min = "None"
group-by = ["host", "paths"]
```

`"None"` behaves like an omitted setting, and an explicit CLI value still takes
precedence. It is a config-only value, not a CLI argument. If all rules are
disabled, `forget` still requires explicit snapshot IDs; it will not remove all
snapshots implicitly.

### Filtering

```bash
# Only consider snapshots with specific tags
mapache forget --keep-daily 7 --tags "work"

# Only consider snapshots from specific hosts
mapache forget --keep-daily 7 --host my-server
```

### Garbage Collection Integration

```bash
# Run GC after forget
mapache forget --keep-daily 7 --clean

# Custom GC tolerance
mapache forget --keep-daily 7 --clean --tolerance 10
```

### Dry Run

```bash
mapache forget --keep-daily 7 --dry-run
```

Shows which snapshots would be kept and removed without making changes.
Hooks are also skipped during dry runs (see [Hooks](#6-hooks)).

---

## 12. Maintenance

### `clean` — Garbage Collection

```bash
mapache clean -r <URL>               # Full GC with 0% tolerance
mapache clean --tolerance 10 -r <URL> # Tolerate 10% garbage per pack
mapache clean --no-repack -r <URL>    # Only remove unreferenced packs
mapache clean --dry-run -r <URL>      # Simulate
```

The garbage collector:

1. Scans all snapshots to determine which blobs are still referenced.
2. Identifies:
   - **Unused packs** — packs where no blobs are referenced (removed).
   - **Obsolete packs** — packs with blobs that will be repacked.
   - **Small packs** — packs smaller than the minimum size threshold (repacked).
   - **Stale index entries** — the index references a pack file that no longer
     exists and that no snapshot depends on (removed from the index). If a
     snapshot still depends on a missing pack, cleanup aborts instead of
     deleting anything.
   - **Tolerated packs** — packs with garbage below the tolerance threshold
     (kept as-is).
3. Repacks small packs and obsolete-pack survivors into new pack files.
4. Removes orphaned index entries.

When repacking runs, the number of blobs repacked is logged alongside the other
cleanup messages (for example, "Deleted 4 index files") and shown in the TUI
clean summary.

`--no-repack` skips repacking (equivalent to tolerance = 100%).

The garbage collector can be safely interrupted with SIGINT/SIGTERM (Ctrl+C).
The shutdown signal is checked at safe checkpoints between GC phases, so no
data corruption occurs. This also applies to `forget --clean`.

Hooks are skipped when running with `--dry-run` (see [Hooks](#6-hooks)).

---

### `verify` — Integrity Verification

```bash
mapache verify -r <URL>                    # Logical consistency check
mapache verify --read-packs -r <URL>       # Full physical verification
mapache verify --read-packs --sample 10%   # Verify 10% of packs
mapache verify --read-packs                # Adaptive parallel verification
mapache verify --repair                    # Repair corrupt packs via ECC
mapache verify --fail-early                # Stop on first error
mapache verify --with-cache                # Use local cache
mapache verify --dump-pack-blobs packs.txt # Dump every blob descriptor to file
```

#### Logical Verification (default)

- Checks that every snapshot references known tree blobs.
- Checks that every indexed blob points to an existing pack file.
- Verifies snapshot tree traversal integrity.

#### Metadata Verification

Index, snapshot, and manifest files are always checked: each one is read back
and validated against its content hash. With `--repair` and ECC enabled, a
corrupt metadata file is repaired from its parity sidecar when possible.

#### Physical Verification (`--read-packs`)

- Reads, decrypts, and hashes every blob in every pack (or a sample).
- Detects bit-rot (pack file hash mismatch) and individual blob corruption.
- Reports corrupt blobs and the files/snapshots they affect.

#### ECC Repair (`--repair`)

When ECC is enabled on the repository, `--repair` checks each pack against
its parity sidecar. The sidecar is decoded (decompressed + decrypted) before
use. Corrupt data shards are reconstructed from the remaining intact shards
using Reed-Solomon erasure coding. Repair reports all results but never aborts
early — it attempts to repair every pack regardless of individual failures.
Repair reads the full pack and its sidecar into memory, so it needs roughly
the pack size plus the ECC overhead in available RAM.

Seven outcome cases per pack:

| Outcome | Description |
|---|---|
| OK | Pack verified, ECC sidecar intact |
| OK + missing sidecar | Pack verified, no `.ecc` file found |
| OK + corrupt sidecar | Pack verified, ECC sidecar corrupted |
| Repaired | Pack had corruption, successfully repaired |
| Irrecoverable | Pack corrupted beyond RS recovery capability |
| Corrupt + missing sidecar | Pack corrupted, no ECC data available |
| Corrupt + corrupt sidecar | Pack and sidecar both corrupted |

#### Sampling

`--sample <PCT>` verifies only a random percentage of packs. Useful for
periodic integrity checks on large repositories.

#### Dump pack blobs (`--dump-pack-blobs`)

`--dump-pack-blobs <FILE>` writes every blob descriptor from every pack footer
to a plain-text file. Each line contains `<blob_id_hex> <blob_type> <pack_id_hex>`
for one descriptor. The flag runs with bounded memory (one pack at a time),
so it is safe on large repositories.

Useful for auditing what each pack physically contains, detecting phantom
descriptors, or identifying unreferenced blobs offline with `sort | uniq -w 64`.

---

### `repack` — Re-encode All Blobs

```bash
mapache repack -r <URL> --compression best
```

Re-encodes all reachable blobs using the current compression and pack-size
settings while preserving chunk IDs and snapshots. This is the way to change
the compression of an existing repository after the fact (e.g.
`--compression none` for content that does not compress, `best` for archival).

Old packs are removed after the replacement index is persisted. Repack requires
an exclusive lock and may take significant time on large repositories.
Re-encoding, segment reads, pack finalization and deletion use separate limits
derived from available CPUs and memory. `[runtime].gc-repack-concurrency` can
override encode-worker parallelism; by default it is sized to match `snapshot`
readers, while packers and segment reads scale on their own. The progress bar shows elapsed time and ETA, and the
command can be interrupted with Ctrl+C; an interrupted run leaves the existing
index and packs intact.

---

### `rechunk` — Recalculate Snapshot Chunks

```bash
mapache rechunk -r <URL>
```

Reconstructs every file from its snapshot blobs, recalculates its chunk
boundaries with the current chunker, and writes new blobs using the current
compression and pack-size settings.

Existing blobs are not deleted: blobs superseded by the rechunk remain in place
until a later `clean` reclaims the space. Rechunk requires an exclusive lock
and may take significant time on large repositories.

---

## 13. Security & Key Management

Mapache uses a dual-layer encryption model:

1. **Master Key** — A random 256-bit AES-GCM-SIV key stored encrypted inside
   key files. This key encrypts all repository data.
2. **User Keys** — Derived from username + password via Argon2id KDF. Each user
   key encrypts the master key. Multiple users can access the same repository.

Key files can be stored inside the repository (`keys/` directory) or exported
as standalone files.

### `key list` — List Keys

```bash
mapache key list -r <URL>
```

Shows all key files in the repository: username, key ID, creation date.

### `key add` — Add a New User

```bash
mapache key add -r <URL>                     # Store key in repository
mapache key add --path ~/my-backup-key -r <URL>  # Export key file locally
```

Requires an existing user's credentials to decrypt the master key, then
prompts for the new user's username and password.

### `key delete` — Remove a User

```bash
mapache key delete KEY_ID -r <URL>          # Requires confirmation
mapache key delete KEY_ID --yes -r <URL>    # Skip the confirmation prompt
```

Deletes a key file by ID prefix. The affected user will no longer be able to
access the repository. Deletion requires confirmation unless `--yes` is given.

### `key change-password` — Change Password

```bash
mapache key change-password -r <URL>
```

Prompts for current credentials, then for a new password. Generates a new key
file and deletes the old one.

### `key export` — Export a Key File

```bash
mapache key export KEY_ID -r <URL>           # Exports to ./keyfile
mapache key export KEY_ID --output ~/safe/keyfile -r <URL>
```

Exports a key file from the repository to a local path. This file can be used
later with `--key-file` to authenticate without username/password.

### Security Best Practices

- **Never lose your password** — there is no recovery mechanism.
- Export key files to a secure location for disaster recovery.
- Use `--key-file` to authenticate without typing passwords (useful for scripts).
- The repository is a **black box** — all data is encrypted. An attacker with
  full read access to the storage cannot decrypt any content without the master
  key.

### Renewing the Master Key

Mapache does not rotate the master key in place. If the master key (or a user
password that wraps it) is suspected to be compromised, the sanctioned
procedure is to recreate the repository under a fresh master key and copy the
data over:

1. Initialize a new repository with a new master key:
   `mapache init -r <NEW_URL>`
2. Copy every snapshot (this re-encrypts all data under the new master key):
   `mapache copy --all -r <NEW_URL> --from <OLD_URL>`
3. Verify the new repository: `mapache verify -r <NEW_URL>` and
   `mapache log -r <NEW_URL>`.
4. Destroy the old repository and all copies of its key files.

Note that any data already extracted under the old master key remains readable;
recreation only protects future access. Snapshot IDs are re-derived in the new
repository (they hash the encrypted bytes, which differ under the new key), but
all content is preserved.

---

## 14. Bundle Files

The `bundle` command creates, extracts, imports, exports, or mounts self-contained
`.mapache` bundle files. Bundles are encrypted, deduplicated archives that can be
transferred to other systems.

### Create a Bundle

```bash
# Create a bundle from files/directories
mapache bundle -b PATH [PATH...] -o bundle.mapache

# With exclusions (bundle paths are absolute, so use ** to match at any depth)
mapache bundle -b ~/project -o project.mapache -e "**/*.log" -e "**/tmp"

# Custom compression
mapache bundle -b ~/Documents -o docs.mapache --compression best

# Use a directory as the bundle root (its children become top-level items)
mapache bundle -b ~/Photos -o photos.mapache --as-root

# Enable ECC protection (10% overhead)
mapache bundle -b ~/Documents -o docs.mapache --ecc 10
```

### Extract a Bundle

```bash
mapache bundle -x bundle.mapache -o /tmp/extract
```

If `-o` is omitted, extracts to the current directory. If the bundle was created
with ECC (`--ecc`), corrupted blobs are automatically repaired during extraction
using Reed-Solomon erasure coding — no manual intervention needed.

> **Memory note:** ECC encoding and repair operate on the bundle's data section
> as a whole. Creating a bundle with `--ecc`, or repairing a corrupt one, needs
> memory proportional to the data section plus its parity overhead. Bundles
> without ECC are streamed and do not have this requirement.

### Export a Snapshot to a Bundle

```bash
# Export the latest snapshot
mapache bundle --export-snapshot latest -o backup.mapache -r /path/to/repo

# Export by snapshot ID prefix
mapache bundle --export-snapshot a1b2c3d4 -o backup.mapache -r /path/to/repo
```

The exported bundle contains all data from the snapshot. The bundle's blob IDs
match the repository, so importing the bundle into the same (or another)
repository will deduplicate automatically against existing blobs.

### Import a Bundle as a Snapshot

```bash
# Import a bundle as a snapshot into the repository
mapache bundle -i bundle.mapache -r /path/to/repo

# Import multiple bundles at once (each becomes a separate snapshot)
mapache bundle -i bundle1.mapache bundle2.mapache -r /path/to/repo
```

Blobs already present in the repository are skipped, making this efficient for
cross-repo transfers. Each imported snapshot appears in `log` with a description
recording which bundle file it came from.

### Mount a Bundle (`mount` feature)

```bash
mapache bundle -m bundle.mapache /mnt/bundle
mapache bundle -m bundle.mapache /mnt/bundle -c      # Auto-create mountpoint
mapache bundle -m bundle.mapache /mnt/bundle --metadata-only
```

Bundle-specific options:

| Flag | Description |
|---|---|
| `--export-snapshot <ID>` | Export mode: export snapshot to a bundle (requires `-r`) |
| `-i, --import` | Import mode: import bundle as snapshot (requires `-r`) |
| `-e, --exclude <GLOB>` | Exclude patterns (bundle mode only; `**/` spans directories) |
| `--as-root` | Use a single directory as the bundle root (bundle mode only) |
| `--readers <N>` | Parallel readers (default: adaptive) |
| `--ecc <0-100>` | Enable Reed-Solomon ECC with given overhead percentage |
| `--calibrate-kdf` | Benchmark Argon2id parameters for this hardware (slow; use once) |
| `-c, --create` | Create mountpoint if missing (mount mode; required on Windows, where WinFsp creates it) |
| `--allow-other` | Allow other users to access the mount (Unix only) |
| `--metadata-only` | Display file listing without loading contents |
| `--cache-size-mib <MIB>` | Data cache size (default: 256 MiB, mount mode) |

Bundles are password-protected (AES-GCM-SIV). The password is independent
from the repository password. Only bundle format v2 is supported.

---

## 15. Filesystem Mounts

### Mount a Repository (`mount` feature)

```bash
mapache mount /mnt/backup -r <URL>
mapache mount /mnt/backup -r <URL> --allow-other
mapache mount /mnt/backup -r <URL> --metadata-only
mapache mount /mnt/backup -r <URL> --create-mountpoint
mapache mount /mnt/backup -r <URL> --cache-size-mib 128
```

Mounts the entire repository as a filesystem. Unix uses FUSE and Windows uses
WinFsp. All snapshots are listed at the root; each snapshot directory contains
the backed-up files.

#### Windows (WinFsp)

Install the WinFsp driver and runtime DLL first (`winget install WinFsp.WinFsp`
or <https://winfsp.dev/rel/>). WinFsp manages the mountpoint directory itself:
it must **not** already exist, its parent directory must already exist, and
`-c`/`--create-mountpoint` is required. The directory is removed on unmount.

```powershell
mapache mount C:\mnt\backup -r <URL> -c
mapache mount C:\mnt\backup -r <URL> --metadata-only -c
```

#### macOS (FUSE / FSKit)

`mount` requires macOS 27 or later with macFUSE 5.5+ installed
(`brew install --cask macfuse`) and its FSKit file system extensions enabled
in System Settings. On earlier macOS versions all other commands work, but
`mount` fails with an unsupported error.

### Mount a Bundle

```bash
mapache mount /mnt/bundle -r bundle.mapache
mapache mount /mnt/bundle -r bundle.mapache -b  # Force bundle mode
```

If the repository path has a `.mapache` extension, mapache auto-detects it as a bundle.
The `--allow-other` option is available on Unix only; Windows mounts use WinFsp
and do not expose this FUSE option.

### Mount Options

| Flag | Description |
|---|---|
| `--allow-other` | Allow other users to access the mount (Unix only) |
| `-c, --create-mountpoint` | Create mountpoint if missing (required on Windows, where WinFsp creates it) |
| `--metadata-only` | List files without loading their contents |
| `--cache-size-mib <MIB>` | Internal data cache size (default: 64 MiB for repos, 256 MiB for bundles) |

Press `Ctrl+C` to unmount.

---

## 16. Snapshot Lifecycle

### `amend` — Modify a Snapshot

```bash
# Modify tags
mapache amend --tags "updated,important" -r <URL>

# Modify description
mapache amend --description "Backup before upgrade" -r <URL>

# Clear metadata
mapache amend --clear-tags -r <URL>
mapache amend --clear-description -r <URL>

# Amend specific snapshots (one or more IDs)
mapache amend <SNAPSHOT_ID> -r <URL>
mapache amend <SNAPSHOT_ID_1> <SNAPSHOT_ID_2> -r <URL>

# Add exclusions post-hoc (rebuilds tree)
mapache amend --exclude "**/*.log" -r <URL>

# Apply to all snapshots
mapache amend --all --tags "archived" -r <URL>

# Keep the old snapshot file
mapache amend --keep-old -r <URL>
```

When exclusions are added, mapache rebuilds the snapshot tree (creating new
tree blobs) without re-chunking file contents. The old snapshot file is
deleted unless `--keep-old` is set.

### `recall` — Recover Dropped Snapshots

```bash
mapache recall SNAPSHOT_ID -r <URL>
```

Restores a snapshot that was previously dropped (marked with `.dropped`
extension) by `forget`. The snapshot is reactivated and will appear in
`log` listings again.

---

## 17. Terminal User Interface

```bash
mapache tui -r <URL>
mapache tui -r <URL> --theme light
mapache tui -r <URL> --color ansi256
```

Launches an interactive terminal user interface with screens for:

- **Dashboard** — overview with version, repository path and ID, snapshot count,
  latest snapshot, session lock status and the command menu. Lock status comes
  from the in-memory session handle, without additional repository queries.
- **File explorer** — browse snapshot contents with inline detail panel
- **Snapshot detail** — inspect individual snapshots
- **Snapshot creation wizard**
- **Restore wizard**
- **Forget/retention management**
- **Diff screen** — navigable tree of changes between snapshots (`<`/`>` to
  browse adjacent pairs, `/` to filter, `u` to toggle unchanged files)
- **Find screen** — real-time glob search across all snapshots with progress,
  results table, and direct navigation to explorer/restore
- **Stats screen** (`6`) — repository statistics; asks on entry whether to
  collect quick or full stats (`f` afterwards adds the pack footers, `--full`,
  without re-reading other data) and `r` to refresh
- **Clean screen** (`7`) — run garbage collection with a tolerance percentage,
  an optional `--no-repack`/`--dry-run` mode, a live progress view and a
  summary of what was removed
- **Verify screen** (`8`) — run repository verification with optional
  `--read-packs`, percentage sampling, ECC `--repair`, and `--fail-early`,
  showing live per-phase progress and a pass/fail report with the integrity
  counters

The global shortcuts are `Ctrl+K` (command palette) and `F1` or `?` (help); both
are shown in the dashboard footer. `Ctrl+C` quits, and the mouse wheel — or drag
with the left button — scrolls. `q` returns to the previous screen — cancelling
any running operation — and only quits from the dashboard. Long-running work
such as loading the dashboard, searching, diffing, or snapshot, restore, clean
and verify runs in the background, so the interface stays responsive.

`Ctrl+K` opens a fuzzy **command palette** with both global actions and commands
from the active screen.

Transient toasts report info, success, warnings and errors, expire on their
own, and are dismissed by any key press or click. `Ctrl+N` opens the
notification centre with the full history (`c` clears it). File-based debug
logging is enabled independently with `MAPACHE_DEBUG_LEVEL`.

### TUI Colours and Themes

The TUI adapts its colours to the terminal and ships a dark and a light
variant of the Aurora palette: a deep navy canvas (or warm paper in light
mode) with keycap-style shortcuts and clearer contrast.

| Flag | Values | Description |
|---|---|---|
| `--theme <THEME>` | `auto` (default), `dark`, `light` | Colour scheme. `auto` uses the light palette when the terminal reports a light background (via `COLORFGBG`) and otherwise falls back to dark. |
| `--color <COLOR>` | `auto` (default), `truecolor`, `ansi256`, `ansi16`, `never` | Colour depth. `auto` detects the terminal's support and steps a 24-bit palette down to the 256- or 16-colour palette when needed. `never` disables colour, as does setting `NO_COLOR`. |

Terminals smaller than 80x24 show a resize hint instead of a clipped layout.

Quitting during snapshot, restore, clean or verify requests cancellation and
waits for the operation to finish before releasing the session lock. Clean
requires exclusive access while executing GC; it refuses to run if another
repository lock is active, then restores the previous session mode afterwards.
Stats refresh reloads the index; leaving, refreshing or changing stats mode
cancels and waits for the previous collection.

Configuration forms group options into **Basic** and **Advanced** sections.
Tab/Shift+Tab or the arrow keys move between fields, skipping section headers;
the form scrolls to keep the focused field visible and displays its help below.
Numeric fields accept typed digits as well as left/right adjustments.

Snapshot paths, restore path selections, tags, host filters and include/exclude
lists appear as chips. Enter opens an
empty entry editor; type a value and press Enter again to add it. Backspace in
an empty editor removes the last chip, and Esc discards an unfinished entry.
Each entry is a single value, so commas inside paths and glob patterns are
preserved. Restore preloads paths selected in the file explorer; removing all
path chips restores the entire snapshot. Non-empty Include patterns override
the path selection. The restore target remains a single destination directory.

Submitting invalid options focuses the offending field and shows the error
(for example, **Paths required**). Esc leaves an unchanged form immediately;
for changed values, it displays a warning and requires a second Esc to discard
them. Any other key dismisses that warning. While editing, Esc first closes
the editor; text-field edits are retained, while unfinished numeric/chip edits
are discarded.

In retention, confirmed discard restores the last applied rule and Force
values; applying a valid form establishes the new saved state.

Snapshot configuration also exposes **Exclude file**, **No scan**,
**One filesystem**, **Fail on skipped**, **Skip unchanged**, **Parent** and
**With atime**. The form also supports marker-file exclusions, cache-directory
exclusion, a maximum file size, and a custom recorded hostname. The
**Compression** choice can override the repository's compression preset for
this snapshot; **Default** leaves the repository setting unchanged. Parent
accepts a snapshot ID or `latest`; it cannot be combined with **No parent**.
**Dry run** simulates the snapshot with an isolated index and a write-discarding
backend. Progress is marked `[DRY RUN]`, and the summary does not report a
saved snapshot. The summary includes the number of skipped source items when
non-zero.

Restore supports **Include file** and **Exclude file** (one pattern per line),
**Quit on error** and **Sparse**. File patterns are combined with the form's
include/exclude lists using the same preparation as the CLI. **Delete** removes
target items absent from the snapshot after restoring and requires an extra
confirmation, except during a dry run. The target root stays protected unless
**No preserve root** is explicitly enabled; this option requires **Delete**.

Forget retention's **Keep min** keeps at least the given number of matching
snapshots after applying its rules. **Force** permanently deletes selected
snapshot metadata rather than staging it for removal; these snapshots cannot
be recalled. Keep-tags, host and tag filters remain available as chips.

Requires a supported terminal.

---

## 18. Shell Completions

```bash
mapache completion --shell bash --path /etc/bash_completion.d/
mapache completion --shell zsh --path /usr/share/zsh/site-functions/
mapache completion --shell fish --path ~/.config/fish/completions/
mapache completion --shell powershell --path ~/Documents/PowerShell/
```

Generates shell completion scripts for the given shell. Supported shells
include: `bash`, `zsh`, `fish`, `powershell`, `elvish`, and `nushell`.

---

## 19. Environment Variables

| Variable | Description |
|---|---|
| `MAPACHE_REPOSITORY` | Default repository URL/path (replaces `--repo`/`-r`) |
| `MAPACHE_USERNAME` | Repository username (used for authentication) |
| `MAPACHE_PASSWORD` | Repository password (used for authentication) |
| `MAPACHE_PASSWORD_COMMAND` | Shell command that prints repository credentials as JSON |
| `MAPACHE_REFRESH_RATE` | UI progress refresh rate in Hz (float) |
| `MAPACHE_DEBUG_PATH` | Directory to write debug logs to |
| `MAPACHE_DEBUG_LEVEL` | Debug log level: `trace`, `debug`, `info`, `warn`, `error`; unset disables the file logger |
| `MAPACHE_MEMORY_BUDGET` | Memory budget for parallel work: `auto` or a size such as `4GiB` |
| `MAPACHE_CPU_SCALE` | Scale CPU-derived parallelism (`0.25`–`4.0`) |
| `MAPACHE_MAX_BLOCKING_THREADS` | Override the Tokio blocking thread pool cap |
| `NO_COLOR` | Disable colour in the TUI (equivalent to `--color never`) |

If `MAPACHE_REPOSITORY` is set, the `-r` flag can be omitted for all commands.

If `MAPACHE_USERNAME` and `MAPACHE_PASSWORD` are set, interactive
authentication prompts are skipped.

`MAPACHE_PASSWORD_COMMAND` has the same behavior as `--password-command` and
is used when `--auth-file` is not supplied. Its output must be a JSON object
with `username` and `password` string fields.

The TUI also reads `TERM`, `COLORTERM` and `COLORFGBG` to detect the terminal's
colour depth and whether its background is light or dark; see
[TUI Colours and Themes](#tui-colours-and-themes).

---

## 20. Global Options Reference

These options are available on most commands. `cache` and `completion` do not
use a repository connection, and `config` only reads `--with-config`.

| Flag | Description |
|---|---|
| `-r, --repo <URL>` | Repository path or URL. Also read from `MAPACHE_REPOSITORY` |
| `--with-config <PATH>` | Path to TOML configuration file |
| `--no-cache` | Disable local caching |
| `--no-lock` | Open repository without acquiring a lock (read-only; skips lock file creation) |
| `--ssh-privatekey <PATH>` | SSH private key file (SFTP backend) |
| `--ssh-known-hosts <PATH>` | SSH known hosts file (SFTP backend) |
| `--auth-file <PATH>` | File with username on the first line and password on the second line |
| `--password-command <COMMAND>` | Shell command that prints repository credentials as JSON |
| `--pack-size <MIB>` | Pack target size in MiB (4–4095, default: 16) |
| `--memory-budget <SIZE>` | Memory budget for parallel work: `auto` or a size such as `4GiB` |
| `--cpu-scale <SCALE>` | Scale CPU-derived parallelism (`0.25`–`4.0`) |
| `-k, --key-file <PATH>` | Path to an external key file |
| `--quiet` | Suppress all logging output (verbosity = 0) |
| `-v, --verbosity <0-3>` | Verbosity level (0 = quiet, 3 = most verbose) |
| `--compression <LEVEL>` | Compression: `auto` (default), `none`, `fastest`, `fast`, `balanced`, `better`, `best`, or `level:N` (N = 1–19) |
| `--skip-compression <GLOB>` | Never compress files whose name matches this glob (repeatable) |
| `--force-compression <GLOB>` | Always compress files whose name matches this glob (repeatable), overriding `--skip-compression` and content skipping |
| `--no-skip-incompressible` | Compress everything instead of skipping data that does not benefit from it |
| `--retry-lock <DUR>` | Retry acquiring a lock for a duration (e.g., `5m`, `30s`, `5m30s`) |
| `--limit-upload <SPEED>` | Upload bandwidth limit (e.g., `10MB/s`, `500KB/s`, `1G`) |
| `--limit-download <SPEED>` | Download bandwidth limit (e.g., `10MB/s`, `500KB/s`, `1G`) |
| `--index-mode <MODE>` | Index loading mode: `eager` or `lazy` |
| `--json` | Output results in JSON format (supported by most commands) |
| `--pre-hook <CMD>` | Shell command to run before the main command (overrides TOML config) |
| `--post-hook <CMD>` | Shell command to run after the main command (overrides TOML config) |

### Compression Levels

| Preset | zstd Level | Use Case |
|---|---|---|
| `auto` (default) | 3 | Pick the level automatically (currently the `fast` preset) |
| `none` | — | No compression; store blobs as-is (still encrypted). Use for already-compressed content (video, photos, archives) |
| `fastest` | 1 | Maximum speed, minimum CPU |
| `fast` | 3 | Good balance |
| `balanced` | 5 | Balanced speed/ratio |
| `better` | 10 | Better compression, slower |
| `best` | 19 | Maximum compression, slowest |
| `level:N` | N | Custom zstd level (1–19) |

With `none`, data and tree blobs are stored uncompressed, which saves CPU and
avoids wasting space on content that does not compress. Each blob stores a
single *compressed/uncompressed* marker, so restoring, verifying, or migrating
the repository requires no extra configuration. Metadata (footers, index,
snapshots) is always compressed regardless of this setting. `none` is also
available in the TOML config as `compression = "none"`.

> **Note:** `none` is supported by repository format v2.

### Skipping Compression for Incompressible Files

Applying zstd to data that is already compressed (video, photos, archives,
encrypted files) wastes CPU and can even grow a blob slightly. Mapache decides
**per blob** whether to compress it, in this order of precedence:

1. A blob whose file name matches a `force-compression` pattern is always
   compressed.
2. A blob whose file name matches a `skip-compression` pattern is never
   compressed.
3. Otherwise, if content skipping is enabled, up to ~128 KiB of the blob are
   sampled as several evenly spaced windows, each compressed at the repository's
   own compression level, and the blob is stored uncompressed unless a majority
   of those windows shrink. Judging the windows independently (rather than as one
   buffer) stops a single compressible region — such as a media file's container
   header — from deciding for an otherwise incompressible blob.
4. Each blob is probed on its own. A media file's first blob is often a
   container header that really does compress, but later payload blobs do not;
   probing per blob compresses only the parts that benefit instead of
   extrapolating a header's verdict to the whole file.

As a final safety net, a blob is stored uncompressed whenever compression does
not make it smaller, so compression never expands the repository.

Content skipping is **enabled by default** for the supported repository format.

Patterns match the file name (not the full path), e.g. `*.mp4`, `*.zip`,
`cache-*`. They can be given on the command line or in the TOML config:

```toml
[global]
skip-compression = ["*.mp4", "*.zip", "*.7z"]
force-compression = ["*.json"]   # always compress, even if it looks compressed
skip-incompressible = true       # set to false to compress everything
```

On the command line, `--skip-compression` and `--force-compression` are
repeatable, and `--no-skip-incompressible` disables content skipping.

> **Note:** the same heuristic applies to bundles (`mapache bundle`), where each
> entry records whether it is compressed. Bundle import has no file names, so it
> applies content skipping but not the name patterns.

### Bandwidth Limit Format

```
1000        -> 1000 bytes/s
1K / 1KB   -> 1000 bytes/s  (or 1024 for K)
1M / 1MB   -> 1,000,000 bytes/s  (or 1,048,576 for M)
1G / 1GB   -> 1,000,000,000 bytes/s  (or 1,073,741,824 for G)
1.5M       -> 1,572,864 bytes/s
10MiB/s    -> 10,485,760 bytes/s
```

### Duration Format

```
30s     -> 30 seconds
5m      -> 5 minutes
5m30s   -> 5 minutes 30 seconds
1h      -> 1 hour
1d      -> 1 day
2w      -> 2 weeks
3m      -> 3 months (30-day months)
4y      -> 4 years (365-day years)
```

---

## 21. Full Command Reference

### `mapache init`

Initialize a new backup repository.

```
mapache init -r <URL>
  --ecc <0-100>          Enable ECC with given overhead percentage (0 disables)
  --calibrate-kdf        Benchmark Argon2id parameters for this hardware
```

### `mapache snapshot`

Create a new backup snapshot.

```
mapache snapshot [PATHS...] -r <URL>
  --as-root               Use a single directory as the snapshot root
  --exclude <PATH>        Path to exclude (repeatable)
  --exclude-file <PATH>   File with exclude paths (one per line)
  --exclude-if-present <FILE>  Omit directory contents when marker is present
  --exclude-caches        Exclude directory contents containing CACHEDIR.TAG
  --exclude-larger-than <SIZE>  Omit regular files above this size
  --files-from <PATH>     Read additional source paths, one per line
  --host <HOST>           Hostname to record in the snapshot
  --tags <TAGS>           Comma-separated tags
  --description <TEXT>    Snapshot description
  --no-parent             Force complete analysis (no parent diff)
  --no-scan               Skip the initial file system scan
  --one-file-system       Do not descend into a different filesystem
  --use-fs-snapshot       Windows: read sources through a VSS shadow copy
  --fail-on-skipped       Fail if any source item is skipped
  --skip-if-unchanged     Skip saving if no changes detected
  --parent <ID|latest>    Use specific parent snapshot
  --readers <N>           Parallel file readers (default: adaptive)
  --packers <N>           Writer threads (default: adaptive)
  --dry-run               Simulate without making changes
  --stdin                 Read data from stdin as file /stdin
  --with-atime            Store file access times
  --pre-hook <CMD>        Shell command to run before snapshot (overrides config)
  --post-hook <CMD>       Shell command to run after snapshot (overrides config)
```

### `mapache restore`

Restore a snapshot to a target path.

```
mapache restore [SNAPSHOT] --target <PATH> -r <URL>
  --target <PATH>         Restore destination (required)
  --include <PATH>        Path to include (repeatable)
  --include-file <PATH>   File with include paths (one per line)
  --exclude <PATH>        Path to exclude (repeatable)
  --exclude-file <PATH>   File with exclude paths (one per line)
  --strip-prefix          Strip longest common prefix from restored paths
  --strategy <MODE>       Conflict resolution: fail|skip|overwrite|newer
  --delete                Delete files in target not in snapshot
  --no-preserve-root      Allow --delete at root level
  --quit-on-error         Exit immediately on restore error
  --sparse                Create sparse files
  --verify                Verify content by hashing each blob (incremental restore)
  --batch-size <N>        Max files per batch (limits memory; default: no limit)
  --pre-hook <CMD>        Shell command to run before restore (overrides config)
  --post-hook <CMD>       Shell command to run after restore (overrides config)
  --dry-run               Simulate restoration
```

### `mapache forget`

Remove snapshots and apply retention policies.

```
mapache forget [SNAPSHOT_IDS...] -r <URL>
  --force                 Immediately delete (don't just mark)
  --tags <TAGS>           Filter by tags
  --host <HOST>           Filter by host (repeatable)
  --group-by <DIMS>       Apply rules per group: host,paths,tags
  --keep-last <N|all>     Keep last N snapshots (or all)
  --keep-within <DUR>     Keep snapshots within duration
  --keep-hourly <N|all>   Keep N hourly snapshots
  --keep-daily <N|all>    Keep N daily snapshots
  --keep-weekly <N|all>   Keep N weekly snapshots
  --keep-monthly <N|all>  Keep N monthly snapshots
  --keep-yearly <N|all>   Keep N yearly snapshots
  --keep-tags <TAGS>      Always keep snapshots with these tags
  --keep-min <N|all>      Minimum snapshots to keep
  --dry-run               Show what would be removed
  --clean                 Run garbage collector after
  -t, --tolerance <%>     GC garbage tolerance (0–100)
  --pre-hook <CMD>        Shell command to run before forget (overrides config)
  --post-hook <CMD>       Shell command to run after forget (overrides config)
```

### `mapache log`

Show snapshots in the repository.

```
mapache log [SNAPSHOT_ID] -r <URL>
  --dropped               Show only dropped snapshots
  --all                   Show active and dropped snapshots
  -c, --compact           Compact table listing
  --tags <TAGS>           Filter by tags
```

### `mapache ls`

List nodes/files in a snapshot.

```
mapache ls [SNAPSHOT] -r <URL>
  --path <PATH>           Path within snapshot
  -l, --long              Long listing format
  -H, --human-readable    Human-readable sizes
  -R, --recursive         Recursive listing
```

### `mapache find`

Find files and directories in the repository.

```
mapache find <TARGET> -r <URL>
  --snapshot <ID|latest>  Search in specific snapshot (all if omitted)
  --json                  Output results in JSON format
```

Exits with a non-zero code on error.

### `mapache diff`

Show differences between snapshots.

```
mapache diff <SOURCE_ID> <TARGET_ID> -r <URL>
```

### `mapache dump`

Print the contents of a file from a snapshot to stdout.

```
mapache dump [SNAPSHOT] -r <URL>
  --path <PATH>           Path to the file inside the snapshot (required)
```

### `mapache stats`

Show repository statistics.

```
mapache stats -r <URL>
  --full                  Parse pack footers for physical stats (expensive)
```

### `mapache clean`

Run garbage collection.

```
mapache clean -r <URL>
  -t, --tolerance <%>     Garbage tolerance (0–100, default: 0)
  --no-repack             Skip repacking
  --dry-run               Simulate without making changes
  --pre-hook <CMD>        Shell command to run before clean (overrides config)
  --post-hook <CMD>       Shell command to run after clean (overrides config)
```

### `mapache verify`

Verify repository integrity.

```
mapache verify -r <URL>
  --read-packs            Read, decrypt, hash all data (slow)
  --repair                Repair corrupt packs via ECC sidecars
  --with-cache            Use local cache (disabled by default)
  --fail-early            Stop on first error
  --sample <PCT>          Verify random sample of packs (e.g., 10 or 10.5%)
  --dump-pack-blobs <FILE> Dump all blob descriptors to a plain-text file
  --pre-hook <CMD>        Shell command to run before verify (overrides config)
  --post-hook <CMD>       Shell command to run after verify (overrides config)
```

### `mapache key`

Manage repository key files.

```
mapache key list -r <URL>
mapache key add -r <URL> [--path <PATH>] [--calibrate-kdf]
mapache key delete <KEY_ID> -r <URL> [--yes]
mapache key change-password -r <URL> [--calibrate-kdf]
mapache key export <KEY_ID> -r <URL> [-o <PATH>]
```

| Flag | Description |
|---|---|
| `--calibrate-kdf` | Benchmark Argon2id parameters on the current hardware (slow; use once) |

When `--calibrate-kdf` is used, mapache benchmarks the current hardware and
selects Argon2id memory/iterations/parallelism tuned to a 500 ms target. Memory
is auto-detected (10% of RAM, clamped to 32–64 MiB). Use this when creating a
key on a powerful server that will later be used for restores.

### `mapache ecc`

Manage Reed-Solomon ECC sidecars for the repository.

```bash
mapache ecc enable <PERCENT> -r <URL>      # Enable ECC and generate sidecars
mapache ecc disable -r <URL>               # Disable ECC and remove sidecars
mapache ecc set-percent <PERCENT> -r <URL> # Change overhead and regenerate
mapache ecc regenerate -r <URL>            # Regenerate all sidecars
```

| Subcommand | Description |
|---|---|
| `enable <PERCENT>` | Enable ECC with the given overhead percentage (1–100) and generate sidecars for all packs, indices, and snapshots |
| `disable` | Disable ECC and delete all `.ecc` sidecar files |
| `set-percent <PERCENT>` | Change the ECC overhead percentage; deletes old sidecars and regenerates with the new setting |
| `regenerate` | Regenerate all sidecars using the current ECC config (useful after corruption or parameter changes) |

`ecc` is available for all supported repositories, which use format v2.

### `mapache bundle`

Create, extract, import, export, or mount `.mapache` bundle files.

```
mapache bundle -b <INPUT...> -o <OUTPUT.mapache> [OPTIONS]
mapache bundle -x <INPUT.mapache> [-o <DIR>] [OPTIONS]
mapache bundle --export-snapshot <SNAPSHOT> -o <OUTPUT.mapache> -r <URL>
mapache bundle -i <INPUT.mapache...> -r <URL>
mapache bundle -m <INPUT.mapache> <MOUNTPOINT> [OPTIONS]

  -b, --bundle            Create mode
  -x, --extract           Extract mode
  -i, --import            Import mode: one or more bundle files (requires -r)
  --export-snapshot <SNAPSHOT>  Export mode: export snapshot (latest, prefix, or ID; requires -r)
  -m, --mount             Mount mode (FUSE on Unix, WinFsp on Windows)
  -o, --output <PATH>     Bundle file (-b, --export-snapshot) or destination (-x)
  -e, --exclude <GLOB>    Exclude patterns (bundle mode; **/ spans directories)
  --as-root               Use a single directory as the bundle root (bundle mode)
  --readers <N>           Parallel readers (default: adaptive)
  --ecc <0-100>           Enable Reed-Solomon ECC with given overhead percentage
  --calibrate-kdf         Benchmark Argon2id parameters for this hardware (create mode)
  -c, --create            Create mountpoint (mount mode; required on Windows)
  --allow-other           Allow other users (mount mode, Unix only)
  --metadata-only         Don't load file contents (mount mode)
  --cache-size-mib <MIB>  Data cache size (mount mode, default: 256)
```

### `mapache mount`

Mount repository or bundle as a filesystem (FUSE on Unix, WinFsp on Windows).

```
mapache mount <MOUNTPOINT> -r <URL>
  -b, --bundle            Force bundle mount
  --allow-other           Allow other users (Unix only)
  -c, --create-mountpoint Create mountpoint if missing (required on Windows)
  --metadata-only         Don't load file contents
  --cache-size-mib <MIB>  Data cache size (default: 64)
```

Exits with a non-zero code on error.

### `mapache cat`

Print repository objects.

```
mapache cat manifest -r <URL>
mapache cat <type>:<ID> -r <URL>
  Types: manifest, pack, blob, tree, index, key, snapshot, lock
```

### `mapache amend`

Modify an existing snapshot.

```
mapache amend [SNAPSHOT...] -r <URL>
  -a, --all               Apply to all snapshots
  --keep-old              Keep the old snapshot file
  --tags <TAGS>           Replace tags
  --clear-tags            Remove all tags
  --description <TEXT>    Replace description
  --clear-description     Remove description
  --exclude <PATH>        Exclude path (repeatable; rebuilds tree)
  --exclude-file <PATH>   File with exclude paths
```

### `mapache recall`

Recover a dropped (forgotten) snapshot.

```
mapache recall <SNAPSHOT_ID> -r <URL>
```

### `mapache rebuild-index`

Rebuild the index by scanning all packs.

```
mapache rebuild-index -r <URL>
  --dry-run               Simulate without making changes
```

### `mapache repack`

Re-encode all reachable blobs with current settings.

```
mapache repack -r <URL>
```

### `mapache rechunk`

Recalculate chunk boundaries for every snapshot file and write new blobs using
the current settings.

```
mapache rechunk -r <URL>
```

### `mapache copy`

Transfer snapshots between repositories.

```
mapache copy --all --from <URL> -r <URL>
  --from <URL>                Source repository (required)
  --from-ssh-privatekey <PATH>  SSH key for source repository
  --from-ssh-known-hosts <PATH>  SSH known hosts file for source
  --all                       Copy all snapshots (cannot be combined with the filters below)
  --snapshot <PREFIX>         Copy only snapshots with this ID prefix (repeatable)
  --host <HOST>               Copy only snapshots from this host (repeatable)
  --tags <TAGS>               Copy only snapshots with this tag (repeatable)
  --dry-run                   Show what would be copied without transferring
```

### `mapache sync`

Synchronize a repository to another backend.

```
mapache sync --target <URL> -r <URL>
  --delete                Delete files in destination not in source
  --dst-ssh-privatekey <PATH>  SSH key for destination
  --dst-ssh-known-hosts <PATH>  SSH known hosts file for destination
  --dry-run               Simulate without making changes
```

### `mapache unlock`

Remove stale locks.

```
mapache unlock -r <URL>
  -f, --force             Remove all locks (including non-expired)
```

### `mapache cache`

Manage local cache directories.

```
mapache cache
  --delete <PREFIX>...    Delete cache folders by ID prefix (repeatable)
  --clear                 Delete all cache folders
```

### `mapache completion`

Generate shell completion scripts.

```
mapache completion --shell <SHELL> --path <DIR>
  --shell <SHELL>         Shell type (bash, zsh, fish, powershell, elvish, nushell)
  --path <DIR>            Output directory
```

### `mapache config`

Manage repository configuration.

```
mapache config template [--output <PATH>]
  --output <PATH>         Write template to file instead of stdout

mapache config info [--with-config <PATH>]
```

`info` (alias `show`) prints the effective global settings, parallelism plan,
and group budget breakdown.

### `mapache tui`

Launch terminal user interface.

```
mapache tui -r <URL>
  --theme <THEME>         Colour scheme: auto|dark|light (default: auto)
  --color <COLOR>         Colour depth: auto|truecolor|ansi256|ansi16|never
                          (default: auto)
```
