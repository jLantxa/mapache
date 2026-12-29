#!/usr/bin/env python3
"""Build all Mapache cross-compilation targets via Docker.

Each target is compiled in its own container to avoid cargo registry lock
contention. Output goes to build/<name>/ with bin/, packed/, and build-info.json.

By default <name> is <UTC timestamp>_<short commit>. With --ref, <name> is
<ref>_<UTC timestamp> and artifact names use <ref>.

With --parallel N, each target's container output is written to
build/<name>/logs/<release_name>.log and the terminal only shows one status
line per target.

Usage:
  ./tools/docker/build.py --ref v0.6.0
  ./tools/docker/build.py
  ./tools/docker/build.py --ref v0.6.0 --no-image-rebuild
  ./tools/docker/build.py --ref v0.6.0 --target linux
  ./tools/docker/build.py --ref v0.6.0 --parallel 4
  ./tools/docker/build.py --ref v0.6.0 --build-type release --clean
  ./tools/docker/build.py --ref v0.6.0 --dry-run
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shlex
import shutil
import subprocess
import sys
import tarfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

SCRIPT_DIR = Path(__file__).resolve().parent
PROJECT_ROOT = SCRIPT_DIR.parent.parent
TARGETS_FILE = SCRIPT_DIR / "targets"
IMAGE_NAME = "mapache-builder"

# Must match the CARGO_HOME / registry mount inside the image (see Dockerfile).
CARGO_HOME = "/usr/local/cargo"
REGISTRY_VOLUME = "mapache-cargo-registry"

# The build runs as the host user so artifacts are never owned by root.
if sys.platform != "win32":
    HOST_UID: int | None = os.getuid()
    HOST_GID: int | None = os.getgid()
else:
    HOST_UID = HOST_GID = None

docker = shutil.which("docker")
if docker is None:
    print("error: docker not found in PATH", file=sys.stderr)
    sys.exit(1)


# ---------------------------------------------------------------------------
# Target: read from targets file, derive extras from triple
# ---------------------------------------------------------------------------

def _platform_from_triple(triple: str) -> str:
    # NOTE: match "-android" before "-linux-" because Android triples such as
    # aarch64-linux-android also contain "-linux-".
    if "-android" in triple:
        return "android"
    if "-linux-" in triple:
        return "linux"
    if "-windows-" in triple:
        return "windows"
    if "-darwin" in triple:
        return "darwin"
    return "unknown"


def _tool_from_triple(triple: str) -> str:
    # Android uses the NDK's clang directly (see CC_*/AR_*/LINKER in the
    # Dockerfile), so it builds with plain `cargo build`, not zigbuild.
    if "-android" in triple:
        return "build"
    # The host-musl target is built with the system musl-gcc toolchain.
    if triple == "x86_64-unknown-linux-musl":
        return "build"
    if triple == "x86_64-pc-windows-msvc":
        return "xwin"
    return "zigbuild"


def _target_dir_from_triple(triple: str) -> str:
    """Short name for CARGO_TARGET_DIR."""
    parts = triple.replace("-unknown-", "-").replace("-pc-", "-").split("-")
    return "-".join(parts[:2])


class Target:
    __slots__ = (
        "triple", "release_name", "rustflags", "feat_args",
        "platform", "is_exe", "tool", "target_dir",
    )

    def __init__(self, triple: str, release_name: str, rustflags: str,
                 feat_args: str, tool: str = ""):
        self.triple = triple
        self.release_name = release_name
        self.rustflags = rustflags
        self.feat_args = feat_args
        self.platform = _platform_from_triple(triple)
        self.is_exe = self.platform == "windows"
        # The targets file is authoritative; fall back to deriving the tool
        # from the triple for older/partial targets files.
        self.tool = tool or _tool_from_triple(triple)
        self.target_dir = _target_dir_from_triple(triple)


def read_targets() -> list[Target]:
    targets: list[Target] = []
    for line in TARGETS_FILE.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#"):
            continue
        parts = shlex.split(line)
        if len(parts) < 5:
            parts += [""] * (5 - len(parts))
        targets.append(Target(*parts))
    return targets


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def check_docker_reachable() -> None:
    try:
        subprocess.run(
            [docker, "info"],
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        print("error: docker is not running or lacks permissions", file=sys.stderr)
        sys.exit(1)


def image_exists() -> bool:
    return subprocess.run(
        [docker, "image", "inspect", IMAGE_NAME],
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
    ).returncode == 0


def _image_label(label: str) -> str | None:
    try:
        proc = subprocess.run(
            [docker, "image", "inspect", IMAGE_NAME, "--format",
             "{{index .Config.Labels " + json.dumps(label) + "}}"],
            stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True, check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    value = proc.stdout.strip()
    return value if value and value != "<no value>" else None


def _config_hash() -> str:
    h = hashlib.sha256()
    for name in ("Dockerfile", "build-target.sh", "entrypoint.sh"):
        h.update((SCRIPT_DIR / name).read_bytes())
        h.update(b"\0")
    return h.hexdigest()


def docker_build(triples: list[str], config_hash: str) -> None:
    print("> docker build …")
    subprocess.run([
        docker, "build", "-t", IMAGE_NAME,
        "--build-arg", f"RUST_TARGETS={' '.join(triples)}",
        "--build-arg", f"IMAGE_CONFIG_HASH={config_hash}",
        str(SCRIPT_DIR),
    ], check=True)


def image_up_to_date(triples: list[str], config_hash: str) -> bool:
    """The existing image already has the right config and all needed targets."""
    if not image_exists():
        return False
    if _image_label("mapache.config-hash") != config_hash:
        return False
    targets = _image_label("mapache.rust-targets")
    return targets is not None and set(triples).issubset(set(targets.split()))


def prepare_workspace() -> None:
    """Repair ownership of persistent mounts once, before the builds start.

    Older images (and interrupted runs) could leave the cargo registry volume
    or build/ root-owned. Fixing that in a single throwaway root container
    avoids every parallel build container racing to do the same thing.
    """
    if HOST_UID is None or HOST_GID is None:
        return
    vol_flags = ":z" if sys.platform != "win32" else ""
    # The registry only ever has one owner, so a top-level check is enough and
    # keeps repeat runs cheap. build/ can be mixed (interrupted runs), so fix
    # it recursively.
    script = f"""
reg={CARGO_HOME}/registry
if [ -d "$reg" ] && [ "$(stat -c %u "$reg" 2>/dev/null)" != "{HOST_UID}" ]; then
  chown -R {HOST_UID}:{HOST_GID} "$reg"
fi
chown -R {HOST_UID}:{HOST_GID} /mapache/build 2>/dev/null || true
"""
    subprocess.run([
        docker, "run", "--rm", "-u", "0",
        "-v", f"{PROJECT_ROOT}:/mapache{vol_flags}",
        "-v", f"{REGISTRY_VOLUME}:{CARGO_HOME}/registry",
        "--entrypoint", "sh", IMAGE_NAME, "-c", script,
    ], check=True)


# The console is shared by all worker threads when building in parallel, so
# every line is written under a lock to avoid interleaving.
_PRINT_LOCK = threading.Lock()


def _log(msg: str = "") -> None:
    with _PRINT_LOCK:
        print(msg, flush=True)


def _rel(path: Path) -> str:
    try:
        return str(path.relative_to(PROJECT_ROOT))
    except ValueError:
        return str(path)


def _tail(path: Path, n: int) -> str:
    try:
        lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
    except OSError:
        return ""
    return "\n".join(lines[-n:])


# ---------------------------------------------------------------------------
# build
# ---------------------------------------------------------------------------

def _target_rustflags(t: Target) -> str:
    """Rust flags for a target.

    On top of the flags declared in the targets file, macOS cross builds use
    dynamic lookup for dylibs provided by the host at runtime.
    """
    parts: list[str] = []
    if t.platform == "darwin":
        parts.append("-C link-arg=-Wl,-undefined,dynamic_lookup")
    if t.rustflags:
        parts.append(t.rustflags)
    return " ".join(parts)


def build_target(t: Target, build_type: str = "dev", dry_run: bool = False,
                 log_file: Path | None = None) -> None:
    cargo_target_dir = f"/mapache/build/target-{t.target_dir}"

    env = {
        "CARGO_TARGET_DIR": cargo_target_dir,
        "CARGO_PROFILE_RELEASE_LTO": "true",
        "CARGO_PROFILE_RELEASE_CODEGEN_UNITS": "1",
    }
    if build_type == "release":
        env["MAPACHE_BUILD_TYPE"] = "release"
    if HOST_UID is not None and HOST_GID is not None:
        env["BUILD_UID"] = str(HOST_UID)
        env["BUILD_GID"] = str(HOST_GID)

    vol_flags = ":z" if sys.platform != "win32" else ""

    # Build through the same entry point used by the CI workflow so both
    # workflows compile with identical flags (see tools/docker/build-target.sh).
    build_cmd = " ".join(
        shlex.quote(arg)
        for arg in ["sh", "/build-target.sh", t.triple, _target_rustflags(t), t.feat_args, t.tool]
    )
    docker_args = [
        docker, "run", "--rm",
        "-v", f"{PROJECT_ROOT}:/mapache{vol_flags}",
        "-v", f"{REGISTRY_VOLUME}:{CARGO_HOME}/registry",
        "-w", "/mapache",
    ]
    for k, v in env.items():
        docker_args += ["-e", f"{k}={v}"]
    docker_args += [IMAGE_NAME, "sh", "-c", build_cmd]

    if dry_run:
        _log(" ".join(shlex.quote(arg) for arg in docker_args))
        return

    # Without a log file (sequential mode) stream the container output live.
    if log_file is None:
        _log(f"\n===== {t.release_name} ({t.triple}) =====")
        subprocess.run(docker_args, check=True)
        return

    # Parallel mode: capture the container output to a per-target file so the
    # concurrent builds don't interleave on the terminal.
    log_file.parent.mkdir(parents=True, exist_ok=True)
    _log(f"[{t.release_name}] building…")
    start = time.monotonic()
    with open(log_file, "w", encoding="utf-8", errors="replace") as fh:
        proc = subprocess.run(docker_args, stdout=fh, stderr=subprocess.STDOUT)
    duration = time.monotonic() - start

    if proc.returncode != 0:
        _log(f"[{t.release_name}] FAILED after {duration:.0f}s — log: {_rel(log_file)}")
        raise subprocess.CalledProcessError(proc.returncode, docker_args)

    _log(f"[{t.release_name}] ok in {duration:.0f}s — log: {_rel(log_file)}")


# ---------------------------------------------------------------------------
# pack
# ---------------------------------------------------------------------------

def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def pack(ref: str, targets: list[Target], out: Path) -> None:
    bin_dir = out / "bin"
    packed_dir = out / "packed"
    bin_dir.mkdir(parents=True, exist_ok=True)
    packed_dir.mkdir(parents=True, exist_ok=True)

    print(f"\n=== Packing build {ref} ===\n")

    checksums_bin: list[str] = []
    missing: list[Target] = []

    for t in targets:
        base = f"mapache_{ref}_{t.release_name}"
        bin_ext = ".exe" if t.is_exe else ""
        bin_name = f"{base}{bin_ext}"

        binary = PROJECT_ROOT / "build" / f"target-{t.target_dir}" / t.triple / "release" / f"mapache{bin_ext}"
        if not binary.is_file():
            print(f"  WARNING missing  {t.release_name} ({binary})", file=sys.stderr)
            missing.append(t)
            continue

        # copy to bin/
        dest = bin_dir / bin_name
        shutil.copy2(str(binary), str(dest))
        h = sha256_file(dest)
        checksums_bin.append(f"{h}  {bin_name}")
        print(f"  bin/{bin_name}")

        # pack into archive
        arc_ext = ".zip" if t.platform in ("windows", "darwin") else ".tar.xz"
        archive_name = f"{base}{arc_ext}"
        archive_path = packed_dir / archive_name

        if t.platform in ("windows", "darwin"):
            with zipfile.ZipFile(str(archive_path), "w", zipfile.ZIP_DEFLATED) as zf:
                zf.write(str(dest), dest.name)
        else:
            with tarfile.open(str(archive_path), "w:xz") as tf:
                tf.add(str(dest), arcname=dest.name)

        print(f"  packed/{archive_name}")

    # Sort by file name for deterministic output (matches the CI workflow).
    checksums_bin.sort(key=lambda line: line.split("  ", 1)[-1])

    (bin_dir / "checksums.txt").write_text("\n".join(checksums_bin) + "\n")
    print(f"  bin/checksums.txt")

    # Packed archives contain the same binary; keep the authoritative binary checksums.
    (packed_dir / "checksums.txt").write_text("\n".join(checksums_bin) + "\n")
    print(f"  packed/checksums.txt")

    print(f"\n=== Build output ===")
    print(f"  {out}/")
    for f in sorted(bin_dir.iterdir()):
        print(f"    bin/{f.name}")
    for f in sorted(packed_dir.iterdir()):
        print(f"    packed/{f.name}")

    if missing:
        names = ", ".join(t.release_name for t in missing)
        print(f"\nwarning: {len(missing)} target(s) missing binaries: {names}", file=sys.stderr)


# ---------------------------------------------------------------------------
# cleanup
# ---------------------------------------------------------------------------


def cleanup() -> None:
    build_dir = PROJECT_ROOT / "build"
    if not build_dir.exists():
        return
    for d in build_dir.iterdir():
        if d.is_dir() and d.name.startswith("target-"):
            shutil.rmtree(d, ignore_errors=True)


# ---------------------------------------------------------------------------
# metadata
# ---------------------------------------------------------------------------


def _docker_image_id() -> str | None:
    try:
        proc = subprocess.run(
            [docker, "image", "inspect", IMAGE_NAME, "--format", "{{.Id}}"],
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    value = proc.stdout.strip()
    return value or None


def write_build_info(out: Path, ref: str, ref_explicit: bool, build_type: str, selected: list[Target]) -> None:
    info = {
        "ref": ref,
        "ref_explicit": ref_explicit,
        "build_type": build_type,
        "timestamp_utc": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_commit": _git_commit_full(),
        "git_commit_short": _git_short_commit(),
        "git_dirty": _git_dirty(),
        "targets": [
            {
                "triple": t.triple,
                "release_name": t.release_name,
                "platform": t.platform,
                "tool": t.tool,
                "feat_args": t.feat_args,
                "rustflags": _target_rustflags(t),
            }
            for t in selected
        ],
        "docker_image": IMAGE_NAME,
        "docker_image_id": _docker_image_id(),
        "command": sys.argv,
    }
    out.mkdir(parents=True, exist_ok=True)
    (out / "build-info.json").write_text(json.dumps(info, indent=2, sort_keys=True) + "\n")
    print("  build-info.json")


# ---------------------------------------------------------------------------
# cli
# ---------------------------------------------------------------------------

def _git_short_commit() -> str | None:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "--short=8", "HEAD"],
            cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    commit = proc.stdout.strip()
    return commit or None


def _default_ref() -> str:
    ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
    commit = _git_short_commit()
    return f"{ts}_{commit}" if commit else ts


def _sanitize_ref(ref: str) -> str:
    safe = "".join(ch if (ch.isalnum() or ch in "._-") else "_" for ch in ref)
    safe = safe.strip("._-")
    return safe or "build"


def _git_dirty() -> bool | None:
    try:
        proc = subprocess.run(
            ["git", "status", "--porcelain"],
            cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    return bool(proc.stdout.strip())


def _git_commit_full() -> str | None:
    try:
        proc = subprocess.run(
            ["git", "rev-parse", "HEAD"],
            cwd=PROJECT_ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
            check=True,
        )
    except (subprocess.CalledProcessError, FileNotFoundError):
        return None
    commit = proc.stdout.strip()
    return commit or None


def main() -> None:
    p = argparse.ArgumentParser(
        description="Build all Mapache cross-compilation targets via Docker.",
    )
    p.add_argument("--ref", help="Version ref used in build directory and artifact names (default: <utc-timestamp>_<commit>)")
    p.add_argument("--no-image-rebuild", action="store_true",
                   help="Skip docker build even if the image is outdated (default: rebuild only when needed)")
    p.add_argument("--target", action="append", dest="targets",
                   help="Only build targets matching platform or triple")
    p.add_argument("--build-type", choices=["dev", "release"], default="dev",
                   help="Build type: 'dev' marks non-tag builds as +dev (default), 'release' forces a release build")
    p.add_argument("--parallel", type=int, metavar="N",
                   help="Build N targets in parallel (default: sequential); "
                        "each target logs to build/<name>/logs/")
    p.add_argument("--clean", action="store_true",
                   help="Remove build/target-* directories after packing")
    p.add_argument("--dry-run", action="store_true",
                   help="Print docker commands without executing")
    args = p.parse_args()

    ref = _sanitize_ref(args.ref or _default_ref())

    check_docker_reachable()

    all_targets = read_targets()
    triples = [t.triple for t in all_targets]
    config_hash = _config_hash()

    if args.no_image_rebuild and image_exists():
        print(f"Image {IMAGE_NAME!r} exists, skipping build.")
    elif image_up_to_date(triples, config_hash):
        print(f"Image {IMAGE_NAME!r} is up to date, skipping build.")
    else:
        docker_build(triples, config_hash)

    selected = all_targets
    if args.targets:
        selected = [
            t for t in all_targets
            if t.platform in args.targets or t.triple in args.targets
        ]
        if not selected:
            print(f"No targets match {args.targets!r}", file=sys.stderr)
            sys.exit(1)

    if args.dry_run:
        if args.parallel and args.parallel > 1:
            with ThreadPoolExecutor(max_workers=args.parallel) as ex:
                futures = [ex.submit(build_target, t, args.build_type, True) for t in selected]
                for fut in as_completed(futures):
                    fut.result()
        else:
            for t in selected:
                build_target(t, build_type=args.build_type, dry_run=True)
        return

    if args.ref:
        ts = datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S")
        out = PROJECT_ROOT / "build" / f"{ref}_{ts}"
    else:
        out = PROJECT_ROOT / "build" / ref

    prepare_workspace()

    if args.parallel and args.parallel > 1:
        # Each build logs to its own file; the terminal only gets one concise
        # line per target so concurrent output stays readable.
        log_dir = out / "logs"
        failures: list[Target] = []
        with ThreadPoolExecutor(max_workers=args.parallel) as ex:
            futures = {
                ex.submit(
                    build_target, t, args.build_type, False,
                    log_dir / f"{t.release_name}.log",
                ): t
                for t in selected
            }
            for fut in as_completed(futures):
                target = futures[fut]
                try:
                    fut.result()
                except subprocess.CalledProcessError:
                    failures.append(target)
        if failures:
            # Print the failure details in one grouped block once every build
            # has finished, so they don't interleave with live status lines.
            print(f"\n=== {len(failures)} target(s) failed ===", file=sys.stderr)
            for t in failures:
                log_file = log_dir / f"{t.release_name}.log"
                tail = _tail(log_file, 40)
                print(f"\n----- {t.release_name} ({t.triple}) — {_rel(log_file)} -----",
                      file=sys.stderr)
                if tail:
                    print(tail, file=sys.stderr)
            names = ", ".join(t.release_name for t in failures)
            print(f"\nerror: {len(failures)} target(s) failed: {names}", file=sys.stderr)
            sys.exit(1)
    else:
        for t in selected:
            build_target(t, build_type=args.build_type)

    pack(ref, selected, out)
    write_build_info(out, ref, args.ref is not None, args.build_type, selected)
    if args.clean:
        cleanup()


if __name__ == "__main__":
    main()
