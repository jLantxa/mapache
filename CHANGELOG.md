# Changelog

## Unreleased

### Added

- Added Windows filesystem mounting through WinFsp for repositories and bundles.
- `diff` accepts `latest` as a source or target snapshot selector.
- `log` supports `-n`/`--last <N>` to show only the most recent snapshots.
- `diff` supports `--summary` to show only the summary tables.

### Changed

- The TUI edit prompt for text and multi-select fields now uses a fixed-size
  wrapped modal with the controls on the last line.
- Updated `fuser` to v0.23.0 and dropped the libfuse/macFUSE build
  requirements. FUSE is now a runtime-only prerequisite for mounting.
- macOS `mount` now requires macOS 27+ with macFUSE 5.5+ (FSKit); all other
  commands continue to work on earlier macOS versions.
- **Faster mount reads**: FUSE and WinFsp directory listings now resume from
  the last cursor instead of cloning and rescanning the whole directory,
  symlink directory flags and per-file blob length prefixes are cached, and
  concurrent cache misses for the same blob or tree are coalesced.
- **Incremental index reloads**: reloading the master index now reads only new
  index files when the existing pool is intact, and lazy index lookups amortize
  recency updates to reduce lock contention.
- **Cached backend path validation**: LocalFS and SFTP cache validated
  non-symlink directory prefixes instead of checking every path component on
  each operation.
- **Faster command execution**: `stats` walks referenced trees once with global
  deduplication, `sync` lists backend directories and applies deletions
  concurrently, `forget` resolves and removes snapshots concurrently, `restore`
  counts work concurrently without redundant metadata lookups, `verify` checks
  metadata files in parallel and deduplicates the corruption-impact walk,
  `bundle` export/import/extract load trees concurrently, `clean` batches
  reference insertions, and `diff` resolves both selectors concurrently.
- **Faster ID and pack lookups**: ID prefixes are matched directly without hex
  allocations, `cat` loads the master index only for `tree` and `blob`, pack
  footers are read in a single range request, and ECC probes are skipped when
  ECC is disabled.
- **Smoother streams and UI**: snapshot and serialized tree/node streams prefetch
  with bounded concurrency and parse tree JSON off the async thread,
  `NodeDiffStream` overlaps polling of both inputs, the diff screen reloads its
  index off the UI task, and master index files load with bounded concurrency.

### Fixed

- FUSE and WinFsp resolve symlink targets only within their snapshot; absolute
  paths are mapped relative to that snapshot's source root, and missing or
  external targets remain dangling.
- Fixed clippy warnings in cache tests on Windows.

## v0.9.4 (2026-12-14)

### Fixed

- `clean` now reloads the master index using the configured index mode instead
  of forcing lazy mode. This keeps `--index-mode` / configured mode honored
  during garbage collection.
- `clean` no longer resolves referenced snapshot blobs with per-blob random
  index lookups during the reference walk. It collects referenced IDs while
  walking snapshots and resolves packs with a sequential index scan, avoiding
  lazy-index promotion/eviction thrashing that could stall `clean` on
  repositories with cold indices.

### Changed

- Updated `fuser` to v0.20.

## v0.9.3 (2026-12-12)

### Fixed

- `clean` no longer discards referenced blobs when a pack scheduled for removal
  still carries a duplicate footer entry for a blob whose indexed copy lives in
  a pack that will be retained. Duplicate detection now resolves each blob
  against the indexed copy selected among the candidate packs, and repacking
  skips blobs that remain reachable in a retained pack.
- The `clean` CLI now starts directly with the repository scan report instead of
  leading blank lines. `clean --json` also no longer emits a leading blank line.

## v0.9.2 (2026-12-10)

### Fixed

- `sync` now creates the target repository's `locks` directory without copying
  source lock files.
- Commands that inspect locks (`unlock`, `clean`, `repack`, TUI clean) no longer
  fail on a repository whose `locks` directory is missing: an absent directory
  is treated as "no locks". This also lets dry-run commands run against such a
  repository, since a dry-run backend cannot recreate the directory.
- `clean` and `repack` persist and validate the final index before deleting old
  indices or pack files. Cleanup aborts without deleting those files if
  referenced blobs or packs are missing, or if the final index still points to
  packs marked unused. Packs still referenced by the validated final index are
  retained even if they were initially scheduled for repacking.
- `clean --no-repack` now also prevents repacking duplicate and small packs,
  rather than only tolerating garbage in partially used packs.
- A failed `clean`/`repack` now stops and joins its pack-saver thread and reloads
  the on-disk index before returning, so an in-process retry (for example from
  the TUI) cannot race a leftover writer or start from a partially rewritten
  index.
- `clean --dry-run` reports planned cleanup instead of incorrectly reporting
  that the repository is already clean when repacking, deletion or stale-index
  cleanup is needed.

## v0.9.1 (2026-12-09)

### Added

- `mapache verify --sample` accepts both bare percentages (`10`) and percentages
  with a `%` suffix (`10%`), matching other percentage options.

### Changed

- `mapache snapshot` prints a more compact summary: the snapshot ID heads the
  block, the change and added-size tables drop their horizontal rules, a
  dedicated Ratio column shows the raw-to-stored ratio, and the separate
  result line now includes the processed item and skipped counts. The TUI
  snapshot summary shows the same ratio column.
- Require the snapshot ID (or latest) explicitly in `amend`, `dump`, `ls` and
  `restore` commands.
- `repack`/`clean` automatic parallelism now sizes the encode workers against
  the whole GC Pack budget instead of sharing it with the packer pool, and the
  packers are accounted as I/O in the Write group. On a 24-core machine this
  raises repack from 6 to 13 encode workers (snapshot gets 12 readers) and
  doubles the concurrent segment-read window from 4 to 8.

### Fixed

- Hooks no longer inherit credentials from the environment. Alongside
  `MAPACHE_USERNAME` and `MAPACHE_PASSWORD`, the hook environment now strips
  `MAPACHE_PASSWORD_COMMAND` and the AWS credentials mapache reads for S3
  (`AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`).
- Restore progress no longer freezes with a stale ETA/rate after file data is
  copied; it now shows the current restore stage (including metadata restore)
  with an active spinner.
- Cache read/write/invalidation errors no longer abort commands. Cache misses,
  unreadable or poisoned cache entries, failed cache writes, and failed cache
  invalidations are logged as warnings and the backend is used as the source of
  truth. Stale cache entries that cannot be invalidated after a backend rename
  are blocked from being served to avoid returning stale data.
- TUI retention rules configured as `all` are no longer dropped. The screen
  used to render the internal maximum value, which the parser rejected, so
  the preview could propose removing snapshots that should be kept.
- `mapache snapshot --with-config` now honors `no-parent` from the snapshot
  config. An explicit `--parent` on the command line still takes precedence.
- `mapache key delete` accepts `-y` as a short form of `--yes`.

## v0.9.0 (2026-11-30)

### Added

- **Grouped retention**: `mapache forget --group-by host,paths,tags` applies
  retention rules independently to each group of snapshots, so `--keep-last 1`
  with `--group-by host` keeps the newest snapshot of every host instead of
  the newest snapshot overall. `--keep-min` is applied per group as well. Without
  the flag, rules keep applying to all in-scope snapshots together. The TUI
  retention screen honors a configured `group-by`, and `forget` reports a
  per-group summary in text and JSON output.
- **Repack progress and interruption**: `mapache repack` now shows elapsed time
  and ETA on its progress bar, and can be interrupted safely with Ctrl+C
  (SIGINT / SIGTERM), exiting with code `130`. Interruption leaves the on-disk
  index and packs consistent.
- **Clean reporting**: `mapache clean` now logs how many blobs were repacked
  when the repack progress bar finishes, plus a breakdown of bytes added,
  deleted and net freed. The TUI clean summary shows the same figures.
- **TUI modernization**: the TUI gains a `Ctrl+K` command palette, `Esc` to
  close any panel and mouse-drag scrolling. The global shortcuts (`Ctrl+K`
  palette, `F1`/`?` help) are shown in the dashboard footer.

### Changed

- **TUI visual refresh**: the TUI now uses the Aurora palette with keycap-style
  shortcuts, brighter selection cues, a subtle solid progress track, an
  animated indeterminate bar while scanning and a smooth braille spinner. Dark
  and light variants keep their contrast targets, and colour-depth degradation
  (including `NO_COLOR`) still works.
- **CLI scan feedback**: snapshot, restore and bundle progress bars show a
  moving block highlight in the text colour while scanning, instead of a bare
  elapsed/bytes line.
- **Adaptive parallelism**: command workers, async windows, verification
  buffers, repository traversal and Rayon tasks now derive their defaults from
  detected CPUs and available memory (cgroup-aware on Linux). The automatic
  memory budget is 70% of available memory. Tune it with `--memory-budget`,
  `[runtime].memory-budget` or `MAPACHE_MEMORY_BUDGET`; adjust CPU-derived
  limits with `--cpu-scale`, `[runtime].cpu-scale` or `MAPACHE_CPU_SCALE`.
  Explicit command concurrency remains an absolute override.
- **Budget-balanced pipelines**: concurrently active stages now share the
  detected CPU and memory budget through per-pipeline budget groups instead of
  each receiving the whole machine. Restore decoded buffers and verification
  chunks are sized from their group allocation, and byte-level limiters keep
  those buffers inside the allocation at runtime. Process-wide CPU and write
  limiters bound nested decode and write work as well. Group shares can be
  tuned with `[runtime.group-shares]`, and `mapache config info` (alias
  `show`) now reports a per-pipeline demand breakdown plus limiter capacities
  and utilization.
- **Bounded Tokio threads**: the main runtime now sets an explicit async worker
  count and caps the blocking pool at twice the detected CPUs (16–128) instead
  of Tokio's default maximum of 512. Override it with
  `MAPACHE_MAX_BLOCKING_THREADS`.
- **Faster GC repack**: `mapache clean` now reuses each surviving blob's encoded
  payload after verifying its content ID, instead of compressing and encrypting
  it a second time. Repacked blobs are written in a stable `(pack ID, offset)`
  order, so the resulting packs are reproducible across runs. `mapache repack`
  still re-encodes everything with the current settings.
- **Local backend path validation**: the canonical repository base is now
  resolved once and symlink checks use async metadata instead of blocking calls.
  Directory listings also reuse the metadata they already fetch instead of
  stat-ing every entry twice. This removes the `stats --full` slowdown introduced
  by the v0.9.0 symlink hardening without weakening its containment checks.

### Fixed

- `amend --exclude` and `rechunk` now work on snapshots spanning several Windows
  drives. Excludes given as `D:\` or `D` are matched against the logical drive
  names stored in the tree, the amended snapshot's path list is updated, and the
  rewrite no longer fails with `Path traversal or invalid tree node name: ""`.
- The chunker's streaming API now keeps its read buffer initialized instead
  of handing arbitrary `Read` implementations uninitialized spare capacity,
  which was undefined behavior because readers may inspect the whole slice.
  The buffer is initialized only as it grows, and the stream now cuts the
  already-buffered data before asking for more input, with no change in chunk
  boundaries. After an I/O error the stream is now exhausted instead of
  yielding chunks from data read afterwards.
- `/proc/meminfo` parsing now ignores malformed lines instead of discarding the
  whole memory snapshot, and size options reject per-second suffixes.
- `rechunk` and bundle import now flush all rewritten blobs before publishing
  snapshots, and save every new snapshot before removing an old one, so an
  interrupted command cannot leave dangling references or drop the last copy
  of a snapshot.
- ECC sidecars are regenerated only for files whose stored bytes still match
  their content ID. Corrupt files keep their existing sidecar, and `ecc enable`
  and `ecc set-percent` no longer mark a repository as fully protected when any
  file was skipped.
- The cache invalidates both paths after a rename, including repairs that
  replace a cached object with a previously uncached source, and `remove` no
  longer lets a concurrent read repopulate the cache with deleted bytes.
- Repository paths are validated as relative to the backend root, and symlinks
  are rejected during path traversal and directory listings on local and SFTP
  backends, so crafted paths or remote links cannot escape the configured base.
- SFTP restores replace an existing destination with POSIX rename when the
  server supports it. Otherwise the old destination is kept until the new one
  is in place and is restored if the replacement fails, so a failed transfer
  cannot leave the destination missing.
- Hashed `known_hosts` entries are verified instead of ignored, and Argon2
  parameters read from untrusted keyfiles are capped before any derivation.
  Calibration now stays inside those caps, so `--calibrate-kdf` cannot write a
  keyfile or bundle that a later run refuses to open. Keyfiles written by older
  versions that exceed 64 MiB, 64 iterations or 2 GiB of memory-hard work are
  rejected; regenerate them with v0.8.0 without `--calibrate-kdf` before
  upgrading.
- Incremental snapshots compare the parent against its own root, so adding or
  removing a source path no longer reports unchanged files as new or deleted.
  Snapshots spanning several Windows drives restore their drive prefixes.
- Derived restore buffer budgets now scale with the configured memory budget
  instead of being floored to a fixed size on small machines.

### Removed

- The TUI log overlay (`Ctrl+L`) and its in-memory log buffer are gone. File
  logging is opt-in through `MAPACHE_DEBUG_LEVEL` (and `MAPACHE_DEBUG_PATH`);
  when it is unset, no tracing subscriber is installed.
- The `verify --parallel` option and `[verify].parallel` config setting were
  removed. Verification workers and buffers are derived from the adaptive plan;
  tune them through `--cpu-scale`, `--memory-budget` and `[runtime]` instead.
- Repository and bundle format v1 support, including the migration command,
  has been removed. v1 was deprecated in v0.7.0 and its removal was announced
  for v0.9.0; migrate any remaining v1 repositories with mapache v0.8.0 before
  upgrading.

## v0.8.0 (2026-11-07)

### Added

- **Filesystem snapshots on Windows (VSS)**: `--use-fs-snapshot` creates a
  Volume Shadow Copy Service shadow copy of each local volume holding a
  source path, and reads all file contents and directory listings from it, so
  files kept open by running programs are captured. VSS writers flush their
  state before the copy is frozen, recorded paths stay the original ones, and
  the session is best effort and per volume: without administrator privileges
  or an available VSS service, mapache warns and takes the snapshot with
  ordinary live reads, and a volume that cannot be shadowed (a network or
  `SUBST` drive, for example) is skipped with a warning while the remaining
  volumes still use their shadow copies. Shadow copies are released as soon
  as the source reads finish, and every VSS operation is time-limited so a
  stuck provider or writer cannot hang the snapshot.
- **Compression policy**: content that is already compressed is stored
  uncompressed. `--skip-compression <GLOB>` and `--force-compression <GLOB>`
  override the per-file decision, and `--skip-incompressible`
  (`--no-skip-incompressible` to disable it), enabled by default, samples each
  blob on its own and skips compression unless it shrinks. Compression never
  expands a blob. `--compression auto` (the new default) resolves to the `fast`
  preset. All of this requires format v2 and applies to bundles too.
- **Snapshot selection and omission**: `--one-file-system` stops at filesystem
  boundaries; `--files-from <PATH>` and `--host <HOST>` add source paths and set
  the recorded hostname; `--exclude-if-present <FILE>`, `--exclude-caches` and
  `--exclude-larger-than <SIZE>` prune directories and oversized files; and
  `--fail-on-skipped` fails instead of saving a snapshot that omitted items.
  Skipped items are reported in the snapshot summary.
- `--password-command <COMMAND>` / `MAPACHE_PASSWORD_COMMAND` obtain credentials
  from a command that prints `{"username": ..., "password": ...}`. An auth file
  takes precedence, and command failures are reported instead of prompting.
- `keep-*` retention settings in the TOML config accept `"None"` to disable a
  rule without removing its entry.
- `init` and bundle creation always use format v2; the legacy `--format`
  switches were removed. Existing v1 repositories can still be migrated, and
  legacy bundle data can still be read. Repository v1 support is scheduled for
  removal in v0.9.0.
- **Terminal UI**: new **Stats** (`6`), **Clean** (`7`) and **Verify** (`8`)
  screens, a help overlay (`?`/`F1`), a notification centre (`Ctrl+N`), a log
  overlay (`Ctrl+L`) and on-screen errors and warnings. Snapshot, Restore,
  Forget, Clean and Verify forms expose their full options under
  **Basic**/**Advanced** sections, with chip-based list inputs, per-field help,
  validation and discard confirmation. Colours adapt to the terminal
  (`--theme`, `--color`, `NO_COLOR`), and undersized terminals show a resize
  hint instead of a clipped layout.

### Changed

- Boolean flags are now plain presence flags (`--no-scan`, `--one-file-system`,
  `--fail-on-skipped`, `--verify`, `--delete`, ...): a following path argument
  is no longer consumed as a `true`/`false` value. TOML equivalents still accept
  `true`/`false`, and passing the flag still overrides the configured value.
- Snapshot progress scanning reads only node type, size and filesystem device
  metadata, skipping extended attributes, file flags and symlink targets.
- Marker-pruned directory contents count as skipped items, so
  `--fail-on-skipped` also rejects snapshots that omit them.
- **GC repack parallelism**: re-encoding during `clean`/`repack` uses a small
  worker pool instead of a single in-flight segment, and pack finalization/upload
  runs in parallel. Concurrency stays bounded by `gc-repack-concurrency`, the
  available CPU count and a fixed segment-byte budget, so raising it cannot
  multiply whole pack reads without limit. Packer workers match the snapshot
  default, keeping peak memory close to `snapshot` instead of scaling with cores.
- The minimum configurable pack size is now 4 MiB (previously 1 MiB):
  `--pack-size` and `global.pack-size` reject lower values.

### Fixed

- Path filters no longer treat commas as list separators. `--exclude` and
  `--include` accept one path per occurrence, so paths and glob patterns that
  contain commas (such as `(En,Fr,De,Es,It)`) are matched intact. Repeat the
  flag, or use `--exclude-file`/`--include-file`, to pass multiple paths.
- GC now removes unused and obsolete pack entries in one index rewrite when
  repacking, freezes finalized index maps, and defaults to eight in-flight pack
  segments to limit peak memory. Rewrite entry counts are logged for diagnosis.
  Pooled pack buffers no longer grow to twice the pack size, and blob
  decompression reuses pooled zstd contexts instead of creating one per blob.
- Harden restore and bundle path confinement, validate tree nodes, preserve
  symlink restore strategies and metadata handling, and secure bundle and
  key-file writes with owner-only key permissions on Unix.
- `s3://` backends: `remove` now recursively deletes key prefixes using bulk
  `DeleteObjects`, listing pagination no longer skips keys sorting before
  `1000`, reads at or past EOF return an empty buffer instead of a `416` error,
  same-path renames are no-ops, and `is_dir`/`lstat` handle edge cases more
  robustly.
- Restore wildcard includes expand against the snapshot's tree ID, fixing
  filtered restores from the CLI and TUI.
- Terminal UI: screens close and quit with correct session-lock and operation
  lifecycle handling; background work keeps the UI responsive and cancellable;
  layout, wrapping and truncation use Unicode display width; `q` returns to the
  previous screen and only the dashboard quits; and Enter on a find result opens
  the file explorer on the matched item. The file explorer clamps its selection
  after filtering instead of panicking on a stale index, clearing a no-match
  diff filter recovers the selection, snapshot-detail hints render as a bottom
  footer, breadcrumbs wrap wide characters by display width, the dashboard
  reserves the rows its detail panel renders and keeps mouse selection working
  after a failed reload, and info toasts expire after five seconds while any
  key press or click dismisses transient notifications.
- **Pack data-section hard limit**: the packer now refuses to let the encoded
  data section exceed `u32::MAX`, dispatching the current pack before adding a
  blob that would cross it. The configurable pack size remains a soft target,
  so a large final blob can no longer push the accumulated blob lengths past
  the `u32` offset space and leave a pack unparseable by `verify`,
  `rebuild-index` or GC.
- `stats --full` no longer reports a zero blob as a duplicate footer entry.
  Zero blobs resolve to the sentinel pack in the index, so the cross-pack
  comparison always flagged the single footer entry that `clean` intentionally
  preserves.

## v0.7.1 (2026-10-05)

### Fixed

- Removed leftover RSS debug logging from the GC repack path; the periodic
  `repack memory:` lines printed during `clean`/`repack` at any log level.
- **Lazy index mode no longer ignores cold indices.** `verify`, `copy`, `bundle`
  and `stats` resolved blobs only against resident indices, so correctly indexed
  cold blobs were reported as dangling, re-transferred or re-imported. All now
  resolve exactly. `MasterIndex` methods that only see resident indices were
  renamed to say so (`num_blobs` → `num_resident_blobs`, `contains` →
  `contains_exact`). `stats` also stopped trusting the in-memory pending-blob
  set, so its integrity counters no longer depend on whether a backup is running.
- TUI dashboard: the `mapache <version>` label now sizes itself instead of
  reserving a fixed 32 columns, giving the space to the repository path and ID.
- Updated `rust-s3` to v0.38, resolving RUSTSEC-2026-0194 and RUSTSEC-2026-0195,
  both reachable only through `quick-xml`, which v0.38 raises to v0.41.

## v0.7.0 (2026-10-03)

### Added

- **Repository format v2**: New repository format with compact binary
  serialization for index files, replacing JSON from v1. Tree blobs use JSON
  (same as v1) for forward-compatible extensibility. v1 support is scheduled
  for removal in v0.9.0.
- **`mapache migrate`**: New command to convert v1 repositories to v2 format.
  Re-encrypts packs, re-indexes files, and rebuilds the binary index.
  Supports `--dry-run` for preview. The command can now also be interrupted
  cleanly with Ctrl+C, exiting with the conventional interrupt code.
- **`--format`**: New flag in `init` to select repository format version.
- **`--compression none`**: Per-blob compression marker in v2 enables storing
  already-compressed content (video, photos, archives) without zstd overhead.
- **Zero blob deduplication**: New `BlobType::Zero` deduplicates zero-filled
  regions across snapshots. Zero blobs are stored in pack footers with length=0,
  consuming no pack space.
- **ECC (Reed-Solomon error correction)**: Optional parity-only sidecars (`.ecc`
  files) for pack files, configured via `--ecc <PERCENT>` during `init`. Striped
  encoding handles multi-gigabyte packs without loading the entire file into
  memory.
- **ECC in bundle format v2**: Bundle files now support inline Reed-Solomon ECC
  protecting the blob data section. Enabled with `--ecc <PERCENT>` during bundle
  creation. Corrupted blobs are automatically repaired during extraction.
- **`mapache ecc`**: New command to manage ECC sidecars after repository
  creation. Subcommands: `enable`, `disable`, `set-percent`, and `regenerate`.
  Allows enabling ECC on existing repositories, changing the overhead
  percentage, or regenerating all sidecars.
- **Verify metadata**: `mapache verify` can now check metadata files (index,
  snapshot, etc.) and repair them if ECC is enabled.
- **Lazy index loading**: Index files are now loaded on demand, reducing RAM
  usage for commands that don't need the full index.
- **KDF calibration**: Added `--calibrate-kdf` to allow calibrating the Argon2id
  parameters for a target run time in the running hardware. Memory is
  auto-detected (10% of RAM, clamped to 32–64 MiB).
- **`mapache verify --dump-pack-blobs <FILE>`**: Writes every pack blob
  descriptor as one line per blob: `<blob_id_hex> <blob_type> <pack_id_hex>`.
  Streams pack by pack with bounded memory, so it is safe on large
  repositories. Useful for auditing what each pack physically contains.
- **`mapache stats` unreferenced blobs**: The Snapshots section reports blobs
  tracked in the index but not referenced by any snapshot, with the reclaimable
  encoded bytes. The row is only shown when the count is non-zero. The metric
  lands reliably at zero after `clean` now that GC detects cross-pack phantom
  blob descriptors and stats walk cold indices too.
- **`copy --all`**: Added an option to `mapache copy` to copy all snapshots to a
  new repository in one go.
- **`mapache repack`**: New command that re-encodes every reachable blob using
  the current settings (e.g. `--compression none`, `--pack-size`), rebuilding
  the packs and dropping packs that are no longer referenced by any snapshot.

### Changed

- **GC repack memory**: pack segments are downloaded, decoded and immediately
  re-encoded in a streaming pipeline with a bounded window of concurrent
  segments (`[runtime] gc-repack-concurrency`), instead of collecting whole
  decoded batches. Decoding is lazy — blobs are decrypted/decompressed one at a
  time on the write path — so neither the number of blobs nor a segment's
  decoded size drives peak RSS; it stays flat regardless of how much data is
  being repacked. `[runtime] gc-decoded-budget` has been removed: configs
  that still set it will now fail to parse (a clear unknown-key error) and the
  key should be deleted. Packer pool buffers are also no longer pre-allocated to
  the full pack size, removing a fixed RSS cost proportional to `--pack-size`.
  `[runtime] gc-repack-concurrency` (default 4) tunes the segment pipeline
  width: higher overlaps more downloads for throughput, lower trims the
  in-flight encoded/decoded bytes.
- **`copy` requires a selector**: `mapache copy` now errors unless one of
  `--all`, `--snapshot`, `--host` or `--tags` is given. Previously a bare
  `copy` silently copied every snapshot in the source; use `--all` for that.

- **Restorer memory**: Reduced restore memory usage by compacting the per-blob
  planning data and eliminating redundant allocations in the pack download
  pipeline.
- **Lazy index eviction by blob budget**: In lazy mode, the resident (hot)
  index pool is bounded by a soft blob budget instead of a fixed index count.
  The least-recently-used resident index is evicted and fully unloaded from RAM
  (only its lightweight metadata is kept) each time the pool exceeds the budget,
  and at least one index is always kept resident even when a single index is
  larger than the budget. Evicted indices are re-loaded from disk on the next
  access. Configurable via `[runtime] lru-max-blobs` in the TOML config
  (default: 1,000,000).
- **Config key alignment**: TOML config keys now match the corresponding CLI
  flag names. `snapshot.num-readers` and `snapshot.num-packers` are now
  `snapshot.readers` and `snapshot.packers`; the old keys are no longer
  accepted.
- **AES-GCM-SIV nonce position**: In v2, encrypted blobs place the nonce at the
  end (`[ct | tag | nonce]`) instead of the start. Eliminates an extra
  allocation and memory copy during encryption.
- **v1 deprecation warning**: `snapshot`, `restore`, and other commands now warn
  when operating on v1 repositories. Consider migrating with `mapache migrate`.
- **TUI repository format indicator**: The dashboard top bar now shows the
  repository format version.
- **Bundle performance**: Speed up bundle writer and refactor archiver pipeline.
- **Small-file performance**: The archiver now chunks small files inline
  instead of round-tripping them through the chunker pool, and the chunker's
  stream buffer grows geometrically instead of allocating the full maximum
  size upfront. Small/medium sources use less memory and back up faster.
- **Bundle open retry**: Opening a bundle with the wrong password now prompts
  again instead of failing immediately.
- **Copy and sync format enforcement**: `mapache copy` and `mapache sync` now
  require source and destination repositories to use the same format version.
  Transferring between v1 and v2 repositories could silently mix incompatible
  storage layouts (sync) or leak v2-only features into v1 (copy).
- **Reduced lock hold time in GC referenced blob scanning**.
- **`mapache stats` performance**: File sizes are now derived from directory
  listings instead of one `lstat` per file, the objects directory is scanned
  once instead of twice, and the repository directories are listed concurrently.
  Snapshot analysis and `--full` pack footer parsing now run with bounded
  concurrency.
- **`mapache forget` combines explicit ids with retention rules**: Naming
  snapshots on the command line no longer discards the `--keep-*` rules
  (including those coming from the config file). Both are now applied together,
  with keep rules taking priority: a snapshot named for removal that is still
  covered by a retention rule is kept, and a warning reports which rule saved
  it. The policy line lists the explicit selection as `forget (N snapshots)`
  alongside the retention rules. Previously the `policy` argument group was
  declared with a single member and therefore enforced nothing, so
  `forget <id> --keep-last 1` was accepted and silently ignored the retention
  rules.
- **`mapache forget` output**: The keep and remove tables now include a `Reason`
  column naming the retention rules that kept each snapshot (`last`, `daily`,
  `tags`, `keep-min`, ...) or why it is removed. The active policy with its
  parameters is echoed above the tables, section headers show counts, dry runs
  are marked with a `[DRY RUN]` banner, and the summary points at
  `mapache recall` and `mapache clean`. The JSON output gains a top-level
  `policy` array and a `reason` field per entry.
- **Snapshot tables**: `log` and `forget` tables are rendered without extra cell
  padding, making them noticeably narrower.
- **`mapache amend` accepts multiple snapshot IDs**: Pass one or more snapshot
  IDs to amend them in a single invocation (e.g. `mapache amend <ID_1> <ID_2>`).
  Each selected snapshot is rewritten and reported with a progress counter when
  more than one is selected. The original `latest` default and `--all` flag are
  unchanged.
- **Keyfile format**: Key files now use a nested `kdf` object with an
  `algorithm` discriminator (e.g. `{"algorithm": "argon2id", "m": ...,
  "t": ..., "p": ...}`) instead of flat top-level `m`, `t`, `p` fields.
  Old v1 keyfiles are read transparently by constructing the `kdf` object
  from the flat fields.
- **CLI output polish**: `mapache log` aligns snapshot metadata labels, dims
  the description, and ends with a styled active/dropped summary.
  `mapache find` prints a search header, per-snapshot match headers with
  short ID and timestamp, and a match summary (or `No matches found`).
  `mapache cache list` gains a table header with Files/Modified/Size columns
  and a summary row, and `cache clean` shows per-package progress and a
  success summary. `mapache recall` now confirms the recalled snapshot with
  its ID and timestamp.

### Fixed

- **`rechunk` snapshot loss on no-op rewrites**: Running `rechunk` when the
  rewrite produces unchanged content (e.g. a second run with the same settings)
  deleted the snapshot it had just saved. Because snapshot IDs are
  content-addressed, the rewritten snapshot gets the same ID as the original, so
  saving the new file and then deleting the old one removed the only copy,
  leaving the repository with zero snapshots. The old snapshot is now only
  deleted when its ID differs from the newly saved one.
- **`mapache stats` accounting**: Pack counts and sizes no longer include
  `.ecc`, `.tmp` and `.dropped` files, and ECC bytes are no longer added
  twice to the reported total repository size.
- **Config precedence**: CLI flags now correctly take precedence over config
  file values. Previously any value present in the config silently overrode the
  explicit command-line flag (e.g. config `keep_last=1` won over
  `--keep-last 30`).
- **Restore metadata safety**: With `--strategy skip` or `--strategy newer`,
  files kept locally no longer get their metadata (mtime, permissions, xattrs)
  silently overwritten by the snapshot's metadata. Newly restored files and
  directories still receive the snapshot's metadata.
- **Copy integrity**: `mapache copy` now aborts (non-zero exit) when a source
  tree cannot be read, instead of writing a destination snapshot that silently
  references data which was never copied.
- **`rebuild-index` safety**: When any pack fails to parse, `rebuild-index`
  aborts and leaves the existing index untouched instead of persisting a
  partial index and deleting the original (which would orphan blobs). It also
  now holds an exclusive lock.
- **Blob verification**: Every blob read path (restore, cat/mount, diff, copy,
  GC, bundle extraction) now verifies that the decoded content matches its
  content ID, catching same-length blob swaps that pass AEAD decryption.
- **Keyfile hardening**: Argon2id parameters read from keyfiles are validated
  against sane bounds before any derivation, and keyfile decompression is
  capped at 64 MiB, preventing memory/CPU DoS via a planted malicious
  keyfile. Bundle headers get the same Argon2 parameter bounds check.
- **Data safety**: Skip files with missing blobs instead of silently corrupting
  them via offset drift. Validate decoded blob lengths against the index.
- **`sync` lock correctness**: `mapache sync` now aborts when the destination is
  an existing repository whose lock cannot be acquired, instead of silently
  continuing without a destination lock and degrading the copy. The unlocked
  fallback is only used for fresh (bootstrapping) destinations.
- **`copy` destination lock**: `mapache copy` now acquires a lock on
  the destination repository by default (honoring `--no-lock`).
- **Restore symlink strategy**: Restore now honors `--strategy` for symlinks:
  `skip` keeps a conflicting symlink with a warning, `overwrite` replaces it,
  and `fail` aborts — instead of always replacing or always failing regardless
  of the chosen strategy.
- **`restore --delete` with `--include`**: The delete pass now strips the same
  leading path prefix as the restore pass. Previously, deleting with
  `--include` looked for local directories under the full snapshot path.
- **Lock staleness**: A lock left by a process that is still running on the same
  host is no longer treated as stale merely because it exceeded the lock age.
  Locks are only reclaimed by age when the owning process cannot be confirmed
  alive (other or unknown host).
- **Skipped-file snapshot completeness**: Snapshots no longer abort with "root
  tree ID not set" when files are skipped mid-run (e.g. an unreadable file or a
  diff-resolution failure). After the stream ends, remaining trees are
  force-finalized so the snapshot completes and omits the skipped items with a
  warning.
- **Deleted nodes in snapshots**: The per-node progress counters count deleted
  nodes again; they had been silently dropped from the item counts.
- **Stat-failure visibility**: Files that fail to stat during directory
  scanning are now surfaced as visible warnings in snapshot and bundle output
  instead of being silently omitted with only a debug log, so data loss from
  permission errors is not silent.
- **`verify` error handling**: `mapache verify` now errors out on failures while
  listing index/snapshot metadata files and no longer discards per-snapshot
  corruption-impact traversal results (reported, and honored by `--fail-early`),
  instead of silently continuing as if everything was verified.
- **`migrate` / footer robustness**: Pack footer parsing and v1→v2 migration now
  detect out-of-bounds blob descriptors and `u32` offset overflow and return an
  error instead of panicking or wrapping on a malformed footer or a data section
  over 4 GiB.
- **Migration preserves dropped snapshots**: `migrate` now moves superseded
  objects to the `.dropped` trash instead of deleting them directly, so dropped
  snapshots — and their ECC sidecars — survive the rewrite. GC reclaims the
  trash afterwards.
- **Bundle writer bounds**: The ECC, index, and manifest section lengths written
  to the bundle trailer are now validated with `u32::try_from` instead of
  silently truncating any section larger than 4 GiB.
- **ECC crash-safety**: `ecc set-percent` regenerates sidecars before updating
  the manifest so the repository stays protected throughout, and `disable`
  resets the config before deleting obsolete sidecars.
- **Bundle ECC repair safety**: Repairing a corrupted bundle writes the
  repaired output to a `.repaired` file instead of overwriting the original,
  which is left untouched.
- **ECC repair integrity**: After repairing a corrupted bundle, the repaired
  shards are CRC-validated and the repair is refused if the check fails,
  instead of writing repaired (possibly wrong) data anyway. Partial-shard
  CRC mismatches are now caught.
- **Deterministic blob nonce**: Blob encryption nonces are now derived from the
  content hash instead of an independent random value, so the 96-bit GCM-SIV
  nonce can only repeat for identical content (which is safe for GCM-SIV),
  eliminating random collision risk at scale.
- **`key` destructive confirmation**: `key delete` now requires `--yes` (or
  an interactive confirmation) before proceeding.
- **`forget` explicit-target filters**: An explicitly named `--forget` snapshot
  that is excluded by the `--host`/`--tags` filters now errors out instead of
  silently forgetting nothing.
- **`amend` informative errors**: `amend` now reports that the snapshot was not
  found instead of claiming the operation was "interrupted by user".
- **FUSE read performance**: Mounted file reads now resolve blob lengths from
  the index and binary-search the first intersecting blob, instead of loading
  and decrypting every blob from the start of the file on each syscall.
- **Packer worker pool**: Workers that stop early after another worker
  reports an error now return their packer to the empty pool instead of
  dropping it, keeping the pool stable and preventing the pack-saver loop
  from hanging on a starved pool when a pack fails.
- **`gc` delete failures**: `gc` now counts per-object deletion failures,
  logs and emits user-visible errors for each one, and fails the run when
  any object could not be deleted instead of logging "Deleted N" as if
  everything succeeded.
- **Incremental metadata**: Record `chmod`/`chown`/`xattr`/flag changes that
  were silently lost when the `Unchanged` path overwrote fresh metadata.
- **Crash-safe renames**: Fsync the parent directory after every rename so
  directory entries survive power loss. Temp files now append `.tmp` instead
  of replacing the extension, preventing sibling collisions.
- **Pre-1970 timestamps**: Preserve negative timestamps instead of clamping
  to epoch, fixing silent metadata loss on old files.
- **Bundle validation**: Reject blob sizes and trailer fields that overflow
  `u32` instead of silently truncating.
- **Robust index/bundle parsing**: Parser reads no longer preallocate
  capacity from untrusted header counts before validating them, preventing
  crafted corrupt files from triggering giant allocations or corrupting
  headers.
- **Bundle cleanup on interrupt/error**: Delete the output file when a bundle
  creation is interrupted by Ctrl+C or fails after the file has been created.
  Also delay opening the bundle writer until after all upfront checks pass.
- **Verify exit codes**: Detect corrupt metadata files (exit code `23`) and
  preserve per-error exit codes in `clean`.
- **Distinct exit codes**: Every error variant now maps to its own exit code
  instead of collapsing to generic `1`, so scripts can distinguish failure
  categories (e.g. snapshot not found, repository error, I/O error).
- **Symlink restore safety**: Symlink subtrees no longer emit during tree
  walk, preventing writes through a symlink from escaping the target root.
- **Cache race**: Fix missed wakeups in download coalescing; failed downloads
  now fail fast for all waiters.
- **SFTP/S3**: Non-blocking connection acquisition; stop retrying permanent
  HTTP 4xx errors. Rate limiter now throttles reads in chunks.
- **Windows**: expand `~` when `HOME` is not set.
- **GC small-pack repack**: `clean` no longer merges a single small data pack
  with a single small tree pack. The pack saver keeps data and tree blobs in
  separate packers, so repacking one of each type produces the same number of
  packs with zero savings. Only small packs of the same blob type are merged
  when there are 2 or more. The "Action" line no longer claims to repack packs
  that will not be repacked, and the "Packs:" line shows 0 small when no merge
  is possible.
- **`find` interrupt handling**: Pressing Ctrl+C during `mapache find` now
  stops the search and exits with code 130 instead of continuing to scan.
- **`stats` interrupt handling**: Pressing Ctrl+C during `mapache stats` now
  stops snapshot analysis (and `--full` pack-footer parsing) and exits with
  code 130 instead of continuing to scan.

## v0.6.0 (2026-07-31)

### Fixed

- On Windows, files modified within the same second as the previous snapshot
  were misclassified as unchanged, causing stale data on restore with
  `--verify`. Fixed by using exact timestamp comparison in the archiver.
- Using `--keep-yearly all` (and `--keep-monthly`, `--keep-weekly`,
  `--keep-daily`, `--keep-hourly`) deleted all snapshots instead of keeping one
  per period. Fixed by short-circuiting the arithmetic overflow caused by the
  internal `usize::MAX` value.
- `--keep-last 0` was accepted and kept zero snapshots, causing all snapshots to
  be removed. Now rejected with a clear error. `--keep-last all` is also now
  accepted.
- The `restore_complete` JSON event always reported zero errors, warnings,
  items, and bytes even when the restore had non-zero counts. The summary
  counters now reflect the actual restore progress.
- Passing `0` to `--parallel` (verify), `--readers` (snapshot, bundle), or
  `--packers` (snapshot) caused hangs or panics. Now rejected at parse time
  with a clear error.
- Setting `gc-repack-concurrency`, `restore-blob-concurrency`,
  `restore-pack-prefetch`, `s3-multipart-part-size`, `snapshot.num-packers`,
  or `snapshot.num-readers` to `0` in the config file caused hangs or infinite
  loops. Now rejected at config load with a clear error.
- Setting `pack-size-mib` to `0` or values outside the supported range was
  silently accepted and could cause panics or misbehavior. Now rejected at
  config load with a clear error.
- A `MutexGuard` held across an `.await` point in the lock refresh handler
  could cause deadlocks. Also fixed: spawned tasks panicking silently in
  `Drop`, and the archiver `join!` discarding task errors.
- `--sample` in `verify` now requires `--read-packs` to take effect.
- Error messages in `verify`, `snapshot`, `completion`, and `cache` used Debug
  format (`{:?}`) for paths and error types, producing ugly output for users.
  Now uses Display format throughout.
- The `--keep-yearly` / `--keep-monthly` / `--keep-weekly` / `--keep-daily` /
  `--keep-hourly` help text incorrectly stated N must be "greater than 1".
  Corrected to "greater than 0", matching actual validation.
- `mount` interrupt message was inconsistent with other commands (missing
  "by user" suffix).
- Error message in `forget` number parser was inconsistent with other commands.

### Added

- **`hooks`**: Added pre/post hook support for `snapshot`, `restore`, `forget`,
  `clean`, and `verify` commands. Hooks are configured in the TOML config file
  and receive `MAPACHE_COMMAND`, `MAPACHE_REPOSITORY`, and `MAPACHE_RESULT`
  environment variables. Optional timeout per hook. Skipped on `--dry-run`.
  Supports `--pre-hook` and `--post-hook` CLI flags to override the
  TOML-configured hooks for a single invocation. Only the hooks for the active
  command are loaded into memory.
- **`bundle --export-snapshot`**: Export a repository snapshot to a
  self-contained `.mapache` bundle file. Requires `-r` / `--repo`.
- **`bundle --import`**: Import a `.mapache` bundle file as a new snapshot
  into the repository. Already-present blobs are skipped automatically
  (cross-repo deduplication). Requires `-r` / `--repo`.
- **`bundle --as-root`**: Use a single directory as the bundle root in bundle
  mode. The directory's children become the top-level items in the bundle,
  matching the behavior of `snapshot --as-root`.

### Changed

- **Incremental restore with `--verify`**: When `--verify` is used, the restorer
  now checks each blob individually against the local file content. Only blobs
  whose content has changed are downloaded and written; unchanged blobs are
  skipped, preserving existing bytes on disk. This significantly speeds up
  repeated restores of large files where only a fraction of the content changed.
- **Restorer**: Ordered metadata restoration as chown, xattrs, chmod, mtime;
  batched file restoration with a streaming pass; verify hardlink content and
  fall back to copy on failure.

## v0.5.2 (2026-07-08)

### Fixed

- Fixed `--exclude` paths in `mapache bundle`.

## v0.5.1 (2026-06-27)

### Fixed

- Fixed help text for init command.

### Added

- Added Linux Android ARM64 target.
- **`copy` command**: Copy snapshots from one repository to another with
  support for `--host`, `--tags`, and `--snapshot` filters.

## v0.5.0 (2026-06-23)

### Added

- **`--stdin` for `snapshot`**: New `--stdin` flag to read backup data from
  stdin as a single virtual file at `/stdin`, with full deduplication and
  encryption.
- **Interruptible `clean`**: The `clean` (and `forget --clean`) command can now
  be interrupted with SIGINT / SIGTERM. The shutdown signal is polled at safe
  checkpoints between GC phases.
- **JSON output for `find`**: The `find` command now supports `--json` output.
- **Error codes for `find` and `mount`**: Both commands now exit with
  meaningful error codes: `10` on repo open failure, `20` on command failure,
  and `130` on interrupt (mount only).
- **Sliding-window rate estimator**: Replaced indicatif's lifetime-average
  `per_sec`/`eta` with a configurable 10s sliding window for responsive ETA
  and throughput in progress bars (CLI and TUI).
- **Recursive filename search**: `find` now searches recursively when the
  pattern does not contain a `/` (e.g. `find file.txt` matches in any
  subdirectory). Use a leading `/` to restrict the search to the root
  (`find /file.txt`).
- **`dump` command**: New `dump` command to print the contents of a single
  file from a snapshot to stdout. Supports snapshot ID prefixes and `latest`.
- **`--no-lock`**: Added an option to open a repository without acquiring a
  lock.
- **Interactive diff screen (TUI)**: New `DiffScreen` with a navigable tree of
  changes (`+`/`~`/`-`), inline expand/collapse, `u` to toggle unchanged files,
  `<`/`>` to browse adjacent snapshot pairs, live spinner while loading, and
  `/` to filter entries by path.
- **Interactive find screen (TUI)**: New `FindScreen` with real‑time glob
  search across all snapshots, progress bar with spinner, results table, inline
  detail panel, and direct navigation to file explorer and restore.
- **Redesigned TUI theme**: The TUI now uses a refined colour palette and
  layout for improved readability.
- **config command**: Added a new `config` command to generate template config
  files.

### Changed

- **Restorer performance**: Optimized the restorer with a flattened parallel
  pipeline, concurrent blob decoding, and JIT file initialization. This
  improves restoration performance while maintaining a low memory footprint.
- **GC memory usage**: Repack memory usage is now bounded by a configurable
  budget, preventing excessive memory consumption during garbage collection
  with large packs.

### Fixed

- **Exit code on interrupt**: `snapshot`, `restore`, `sync`, `verify`, `forget`,
  `rechunk`, `amend`, and `rebuild-index` now all exit with code `130` (the
  conventional `128 + SIGINT`) when the user cancels the operation. Previously
  several of these silently returned success (exit `0`) on interrupt, leaving
  scripts with no way to detect the cancellation.

## v0.4.2 (2026-05-31)

### Security

- **Strict SSH Verification**: Implemented strict host key verification for the
  SFTP backend. The system now verifies server keys against `known_hosts` and
  prompts for confirmation on unknown hosts, preventing MITM attacks.
  Added support for default `known_hosts` locations on Unix and Windows.
- **Memory Safety**: Eliminated technical Undefined Behavior (UB) in
  `SecureStorage` compression by refactoring uninitialized buffer management.
  Maintained performance by avoiding zero-initialization while ensuring
  Rust's safety guarantees.

### Fixed

- **SFTP Backend**: Improved error reporting in the SFTP backend to show the
  full cause chain, making it easier to diagnose authentication and connection
  failures. Fixed a bug where some authentication errors were partially
  swallowed.
- **S3 Backend**: Fixed a bug where paths in the S3 backend were incorrectly
  joined, potentially bypassing the prefix configuration.

## v0.4.1 (2026-05-31)

### Fixed

- **Restorer Performance**: Fixed a regression introduced in v0.4.0 where
  parallel file writes within pack segments were lost, degrading restore speed.
  Per-file write batching with concurrent flush is now restored, and peak memory
  is further reduced by streaming pack segments and tightening the decoded data
  budget.
- **Progress Bar**: Fixed progress bar never reaching 100% when restoring with
  `--strategy newer` or `--strategy skip`. Skipped bytes are now correctly
  reported as processed.

### Changed

- **Archiver Performance**: Overlap I/O and content-defined chunking with
  compression and encryption for improved snapshot throughput.

## v0.4.0 (2026-05-28)

### Changed

- **Experimental TUI**: Introduced a modular Terminal User Interface for
  interactive repository management. Includes a dashboard, snapshot creation,
  restoration, and retention management. Enable via `--features tui`.
- **Bundle command**: New `bundle` command to create and restore standalone
  `.mapache` bundle files with full deduplication and encryption.
- **FUSE Bundle Mount**: Mount `.mapache` bundles as read-only filesystems
  via the `mount` command.
- **TOML Config File**: Added support for a `.toml` configuration file to
  centralize repository settings and runtime defaults.
- **Enhanced Retention Rules**: Added `--host` (multiple), `--keep-hourly`, and
  `--keep-min` flags to the forget command for more granular snapshot retention
  control.
- **Memory-Efficient Restore**: Blobs are now written immediately after
  decoding, reducing peak memory from O(all blobs in segment) to O(1 blob).
  Cuts restore memory usage without sacrificing parallelism.
- **Robust S3 Backend**: Implemented multipart uploads for files >= 128 MiB
  and recursive listing to avoid hundreds of directory requests during
  garbage collection.
- **Improved GC Efficiency**: Stream snapshots instead of loading all into
  memory upfront and process repack chunks in parallel with pipelining.
- **Memory-Efficient Verification**: Refactored verification to use a streaming
  approach, capping memory usage for large packs.
- **Enhanced Atomic Locks**: Added better metadata and robust stale lock
  detection with detailed conflict reporting.
- **Hardlink Restoration**: Restorer now detects and recreates hardlinks from
  snapshots, preserving inode sharing and nlink counts on Unix.
- **Access Time Preservation**: Added `--with-atime` flag to `snapshot` to
  optionally store and restore file access times. atime is not stored by default
  to avoid unnecessary metadata growth. On Linux, `O_NOATIME` is used when
  reading files to prevent the backup process from modifying access times.
- **Key export**: Added `key export` subcommand to extract a key file from the
  repository and save it locally.

## v0.3.0 (2026-05-05)

### Changed

- **Multi-platform Build System**: Overhauled the build system to support
  static, cross-platform releases for Linux (x64/ARM), Windows, and macOS.
- **Self-contained binary**: Link all dependencies statically for release
- **Redesigned Restorer**: Implemented a new high-performance, pack-centric
  restoration engine with background prefetching, range-based downloads, and
  concurrent restoration to significantly improve I/O efficiency.
- **Improved Metadata Restoration**: File and directory metadata are now
  restored in a separate bottom-up pass to ensure consistency.
- **Environment Variables**: Added support for `MAPACHE_REPOSITORY`,
  `MAPACHE_USERNAME`, and `MAPACHE_PASSWORD` to simplify automation and
  scripting.
- **Enhanced CLI UI**: Improved error and warning messages with clearer
  formatting and better cross-platform color support.
- Added `--exclude-file` and `--include-file` to read include and exclude paths
  from file.
- **Return codes**: Mapache can now return error codes. Experimental support
  added for the `init`, `snapshot`, `restore`, `verify`, `clean`, `sync`,
  `forget` and `ls` commands.

### Fixed

- Make sure that locks are always released under normal termination.
- Update dependencies patching some vulnerabilities.
- **Security fixes**:
  - Ensure files are never restored outside of the target directory.
  - Zeroize sensitive data (passwords, keys, etc.) after use.
  - Hardened FUSE permissions.
- **Stability and Safety**:
  - Optimized memory usage during restoration by using a fixed-size buffer for
    file verification.
  - Hardened garbage collection and retention logic by replacing risky panics
    with structured error handling.
  - Fixed a bug in `restore` with `--delete` where some nodes were not
    correctly identified for deletion.

## v0.2.3 (2026-04-01)

### Fixed

- Minor optimizations and cosmetic fixes.

### Changed

- Improved `mapache sync`.
- Allow snapshots with paths from multiple logical units (C:, D:, etc.).
- Extended metadata support.
  - Unix extended attributes (xattr).
  - Linux file attributes (`chattr`/`lsattr`).
  - Windows file attributes (Hidden, System, etc.).
  - Improved directory metadata restoration with a bottom-up pass.

## v0.2.2 (2026-03-22)

### Fixed

- `mapache restore` can now be interrupted again.

### Changed

- Added a rate limiter for all backends. The upload and download rates can now
  be selected with the `--limit-upload` and `--limit-download` options.
  For backends that do not support streaming (local and S3), the upload and
  downloads will be done in bursts, with an targeting the limit as an average
  rate. SFTP implements native throttling by sending chunks of dynamic size,
  targeting the limit as an average rate.

## v0.2.1 (2026-03-08)

### Fixed

- The LockHandle will no longer try to refresh or delete a lock in a dry
  backend as there is no lock file to delete, sparing some operations and
  retries in the backend.
- Dry backends no longer try to create the backend.
- Updated aws-lc-sys dependencies solving some security vulnerabilities.
- Disable permission checking in mounted snapshot. This would prevent the user
  from accessing snapshot nodes if the UID and GID differ from the user's.

### Changed

- When `mapache snapshot` cannot open a directory or file, it will print a
  warning but still continue with the snapshot.
- Replaced some sync utility functions with fully async versions.
- Improved scanning of node metadata, making the processing of small files
  a bit faster.

## v0.2.0 (2026-03-02)

### Fixed

- **Critical**: Fixed a bug in `ChunkStream` where it would fail to grow its
  buffer before reading, resulting in sub-optimal chunking and degraded
  performance.
- Fixed a bug that prevented old index files to be deleted by `mapache
  rebuild-index`.
- Cancel the scanning thread when `mapache snapshot` has finalized the tree in
  the rare case that the snapshot process is faster than the scanner.
- Removed unnecessary directory listing when parsing a pack footer.
- Fixed a bug that created the repository backend root before authenticating
  the user in the init command.

### Changed

- **Async Refactor**: The entire core has been refactored to use `tokio` for
  asynchronous I/O and concurrency. This improves performance and provides
  better resource management under high load.
- **S3 Backend**: Initial support for S3-compatible storage backends using
  `rust-s3`.
- **SFTP Backend**: Reimplemented the SFTP backend using `russh`. The new
  implementation is fully async, more reliable, and supports connection pooling
  with backpressure.
- **Memory Optimizations**: Heavy optimizations to the archiver and packer
  pipelines to bound memory usage and implement zero-copy buffer recycling.
- **Performance**: Optimized `LocalFS` to use `read_buf` for efficient, safe I/O
  without zero-initialization overhead where possible.
- The FSNodeStream now stats children in parallel.
- Added more stats to `mapache stats` and support for json output.
- Enhanced Repository Verification:
  - Bit-rot detection via full-file hashing of pack files.
  - Index-to-pack consistency checks to ensure all indexed blobs physically
    exist.

## v0.1.8 (2026-02-05)

### Changed

- `mapache verify` now doesn't use the local cache by default. Added a
  `--with-cache` option to enable it.
- Optimized `snapshot` performance by implementing `Packer` buffer recycling and
  offloading packer flushing to the `PackSaver` threads.
- Mapache can now print json output for selected commands using the`--json`
  option. Initial support is still limited to `init`, `log`, `snapshot` and
  `forget` commands.
- The repository master index is now only loaded when necessary, saving some
  RAM for those commands that don't need to access the index.

## v0.1.7 (2026-01-29)

### Fixed

- `mapache verify` is now very explicit about data corruption in the pack files.
  Before, it would log an error when a corrupt pack is found, but the logical
  check (indexed refs) could be `[OK]` and the user would be misled that the
  verification passed.
- Fixed an inconsistency in the number of reported processed items in
  incremental snapshots.

### Changed

- `--read-concurrency` and `--write-concurrency` in `mapache snapshot` are now
  called `--readers` and `--packers`.
- `mapache find` now accepts patterns and allows finding in a selected snapshot.
- Minor changes to the snapshot report.

## v0.1.6 (2026-01-26)

### Changed

- Improved error messages.
- Better progress logs in `mapache sync`.
- Unified the aggregator and pack saver stages in the Archiver pipeline for
  performance.
- Throttle UI events to improve responsiveness.

### Fixed

- Fixed snapshot summary data missing in the snapshot metadata.
- Fixed abbreviation of Windows paths appending a redundant separator after the
  root prefix.

## v0.1.5 (2026-01-24)

### Changed

- Added an aggregator stage to the Archiver pipeline to receive blobs from the
  processor threads and pack them in parallel.
- Big optimizations in the Archiver pipeline buffering to promote Zero-Copy for
  massive gains in performance. Mapache has traditionally been slow when
  processing many small files. This weakness seems to have been eliminated.
- The compression level is now configurable. Added a `--compression` global
  option to control the compression level.
- `--include` and `--exclude` now accept patterns. For example,
  `--exclude **/*.jpg` would exclude all .jpg files in every folder.
- Using the `mimalloc` allocator on Windows.
- `mapache cache` now displays the total size of the local cache.

## v0.1.4 (2026-01-16)

### Changed

- Optimized the `verify` command massively. Removed unnecessary duplicate checks
  and parallelize verification of packs.

### Fixed

- Fixed size reported by `rebuild-index`.

## v0.1.3 (2026-01-15)

### Changed

- Concurrency: Added a global `--retry-lock` to setup a timeout to retry
  acquiring a lock if the repository is already locked. No retries are attempted
  by default.
- Disaster Recovery: Added a `rebuild-index` command to rebuild the index by
  scanning all existing packs.
- Memory Optimization: The index `reverse_map` is now ephemeral. It is only
  loaded into RAM when strictly necessary (e.g., during clean or rebuild-index),
  drastically reducing the memory footprint for large repositories.

## v0.1.2 (2026-01-11)

### Changed

- Added a `find` command to find files and directories in the repository.
- Added a `--metadata-only` to `mapache mount` to mount snapshots with metadata
  only (no file data).
- Added an option to `mapache mount` to select the amount of memory allocated to
  the internal data cache.
- Highlight the directory path in recursive `ls`.
- Display a [DRY RUN] flag in snapshot and restore for better context.
- Optimizations to the index affecting the garbage collector.
- Optimizations to the FUSE internals.

## v0.1.1 (2025-12-18)

### Changed

- Added a `--no-preserve-root` option to `mapache restore`.
  This option is only used together with `--delete`. By default, `--delete` does
  not delete any node in the root directory as a protection.
  `--no-preserve-root` explicitly overrides this protection.
- Added a `--no-repack` option to `mapache clean` to disable repacking during
  garbage collection. Internally, this is equivalent to setting the tolerance
  to 100 %.

### Fixed

- Read-only files can now be renamed and deleted in Windows 10.

## v0.1.0 (2025-11-27)

### Changed

- Added a `rechunk` command to reprocess all files in all snapshot and rechunk
  them with the current chunker and parameters. The snapshots are rewritten,
  but the old chunks will be left unreferenced and deleted by the next run on
  the garbage collector.
- The custom chunker is now the default and only chunker. Use the `rechunk`
  command to run the deduplication on older repositories. The old chunks will
  be removed by the garbage collector the next time `clean` is called.
- The period-based retention rules (`keep-daily`, `keep-weekly`, `keep-monthly`
  and `keep-yearly`) now keep one snapshot per period for the last N periods
  instead of the last N snapshots.
- Added a `--skip-if-unchanged` flag to `mapache snapshot` to skip saving
  snapshots without new changes.

## v0.1.0-beta.5 (2025-11-14)

### Changed

- Abort snapshot early if a fatal error occurs.
- Run file system scan concurrently with the snapshot task.
- Added a new experimental chunker. This chunker is not used by default. To
  enable the new chunker, build mapache with the `custom-chunker` feature.

### Fixed

- Failing to read a symlink's target is not an error. Mapache stores all the
  metadata it can and continue.

## v0.1.0-beta.4 (2025-11-01)

### Changed

- Delete all .tmp files from the repository during GC.
- Best effort metadata restoring. Failing to restore metadata is not an error,
  only a warning.
  Highly likely and recurrent warnings, which don't affect the integrity of the
  data, should not be logged.
- `mapache forget` does not delete the snapshots permanently unless `--force` is
  used. The 'forgotten' snapshots are
  only marked for deletion (dropped) for the garbage collector. This prevents
  accidental deletion.
- Added a `recall` command to recover 'forgotten' (dropped) snapshots. `mapache
  log` can now also list dropped snapshots.

### Fixed

- Fixed calculation of file hashes (regression). The hash of a file is
  calculated after the contents are (potentially) encoded.
- Ignore files with invalid ID names when loading indices, snapshots and keys.
- Enforce read concurrency in snapshot cmd.
- Fixed unclear cleanup handler logs in snapshot cmd.

## v0.1.0-beta.3a (2025-10-27)

### Changed

- Support ssh keys for dst backend in `cmd_sync`.
- Minor optimizations to the Archiver.
- `cat` command now accepts a prefix ID for blobs and trees.
- Added `completion` command to generate autocompletion scripts.
- Restore symlink metadata on Unix.
- Added ETA to sync progress bar.
- Implemented a local cache to speedup reading frequently used metadata and
  reduce download operations.
- Added a `cache` command to manage cache folders.

## v0.1.0-beta.2a (2025-10-12)

### Changed

- Don't emit a warning for the first snapshot.
- Made FUSE a feature. The `mount` command can be disabled during compilation on
  those systems that don't support it.
- `clean` will now de-duplicate blobs existing in different packs.
- Minor optimizations to the index and garbage collector
- Minor optimizations to the SecureStorage and archiver pipeline.
- UI refresh rate is now configurable using the $MAPACHE_REFRESH_RATE
  environment variable and set to 10 Hz by default.
- Delete expired logs when acquiring a new lock. Implemented try-and-check to
  detect conflicts.

### Fixed

- Fail if no source paths are provided as arguments for `cmd_snapshots`.
- Append ID to snapshot folder in by_date directory in the FUSE mount to
  distinguish snapshots with close timestamps.

### Others

- Added many new tests, which helped find some bugs.

## v0.1.0-beta.1 (2025-09-28)

### Fixed

- Create restore target only once.
- Don't fail if directory was already restored.

## v0.1.0-alpha.5 (2025-09-15)

### Enhancements

- Added percentage indicator to snapshot, restore and clean.
- Improved progress reporting during snapshot verification.
- Remove mountpoint if `cmd_mount -c` created it.
- Added username to authentication. Accessing the repository now requires a
  username and password.
- Added a key command to manage Keyfiles. Keys can be created, modified and
  deleted.
- Added a sync command to synchronize a repository in a different backend.

### Changed

- `--resolution` option in `cmd_restore` is now called `--strategy`

### Fixed

- Report skipped nodes when restoring (increment processed items and bytes
  counters).
- Don't follow symlinks when normalizing source paths.
- Create parent directories before restoring symlinks

## v0.1.0-alpha.4 (2025-08-29)

- Added a progress spinner to log stats progress while analyzing snapshots.
- Added cross-compile support to compile builds for x64 Linux and Windows.

## v0.1.0-alpha.3 (2025-08-15)

- Diverse cleanups and micro-optimizations
- Cleaner report of restore warnings and errors
- Fix 'latest' symlink in FUSE mount

## v0.1.0-alpha.2 (2025-08-13)

- Fix cmd_mount not writing lock file
- Repack small packs based on the current pack size value
- Updated dependencies

## v0.1.0-alpha.1 (2025-08-07)

This is the first pre-release version of mapache.

The repository format cannot be considered stable and final yet. mapache has a
considerable number of features now, but I need to shift the focus on stability
and testing. Some planned features are missing and should be implemented in the
coming pre-release versions. The real challenge is deciding when to declare a
repository format as stable and what kind of promises can be made about
backwards compatibility in the future.

Proper documentation is also missing.
