# mapache cross-compilation environment
# Use this image to compile mapache for any supported target.
#
# Usage:
#   docker build -t mapache-builder tools/docker
#
#   # Build a single target (source mounted from host)
#   docker run --rm -v $(pwd):/mapache mapache-builder \
#     sh /build-target.sh x86_64-unknown-linux-musl \
#       "-C target-feature=+crt-static" \
#       build
#
#   # Interactive development shell
#   docker run --rm -it -v $(pwd):/mapache mapache-builder
#
# The container entry point (tools/docker/entrypoint.sh) drops privileges to
# the owner of the mounted /mapache directory, so build artifacts are never
# left owned by root — even if a build is interrupted. Override with
# `-e BUILD_UID=$(id -u) -e BUILD_GID=$(id -g)` if needed.
#
# Toolchain versions are pinned below so the image is reproducible. When
# bumping any versioned argument, update the matching checksum too.

ARG FEDORA_VERSION=45
FROM fedora:${FEDORA_VERSION}
LABEL "Author"="Leuqar"

# Redeclare build args after FROM so they are in scope for the build stage.
ARG CARGO_ZIGBUILD_VERSION=0.23.0
ARG CARGO_XWIN_VERSION=0.23.1
# Rust compiler pinned so release binaries are reproducible. Bump deliberately
# (and let CI validate the result); this is independent from the crate's
# `rust-version` MSRV, which is checked separately in CI.
ARG RUST_VERSION=1.100.1
ARG ZIG_VERSION=0.16.0
# https://ziglang.org/download/index.json (x86_64-linux)
ARG ZIG_SHA256=70e49664a74374b48b51e6f3fdfbf437f6395d42509050588bd49abe52ba3d00
ARG NDK_VERSION=r26d
# Google only publishes a SHA1 for NDK artifacts.
ARG NDK_SHA1=fcdad75a765a46a9cf6560353f480db251d14765
ARG MACOSX_SDK_VERSION=26.1
ARG MACOSX_SDK_SHA256=beee7212d265a6d2867d0236cc069314b38d5fb3486a6515734e76fa210c784c

RUN dnf update -y && \
  dnf install -y \
  git clang lld llvm nasm cmake unzip xz util-linux \
  musl-libc-static musl-gcc && \
  dnf clean all

# Install the Rust toolchain under /usr/local (not /root) so an arbitrary
# build UID can read and execute it. HOME points at CARGO_HOME because it is
# writable by the build user.
ENV RUSTUP_HOME=/usr/local/rustup \
  CARGO_HOME=/usr/local/cargo \
  HOME=/usr/local/cargo \
  PATH="/usr/local/cargo/bin:${PATH}"

RUN curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs \
  | sh -s -- -y --no-modify-path --default-toolchain "${RUST_VERSION}"

RUN cargo install cargo-xwin --version "=${CARGO_XWIN_VERSION}" && \
  cargo install cargo-zigbuild --version "=${CARGO_ZIGBUILD_VERSION}"

# Pre-download Windows CRT/SDK into a cache the build user can write to
# (so builds don't fetch at runtime).
ENV XWIN_CACHE_DIR=/opt/cargo-xwin-cache
RUN mkdir -p "$XWIN_CACHE_DIR" /tmp/xwin-warm && cd /tmp/xwin-warm && \
  cargo init --name dummy && \
  RUSTFLAGS="-C target-feature=+crt-static" \
  cargo xwin build --release --target x86_64-pc-windows-msvc 2>/dev/null || true && \
  cd / && rm -rf /tmp/xwin-warm

# Download macOS SDK (repackaged from official Xcode — SHA256 verified)
RUN mkdir -p /opt/macosx-sdks && \
  curl -L "https://github.com/joseluisq/macosx-sdks/releases/download/${MACOSX_SDK_VERSION}/MacOSX${MACOSX_SDK_VERSION}.sdk.tar.xz" -o /tmp/macosx-sdk.tar.xz && \
  echo "${MACOSX_SDK_SHA256}  /tmp/macosx-sdk.tar.xz" | sha256sum -c && \
  tar -xJf /tmp/macosx-sdk.tar.xz -C /opt/macosx-sdks && \
  rm /tmp/macosx-sdk.tar.xz

ENV SDKROOT=/opt/macosx-sdks/MacOSX${MACOSX_SDK_VERSION}.sdk
ENV MACOSX_DEPLOYMENT_TARGET=10.12

# Download Android NDK (for Bionic C headers/linker; used directly via CC/LINKER env vars)
RUN curl -L "https://dl.google.com/android/repository/android-ndk-${NDK_VERSION}-linux.zip" -o /tmp/ndk.zip && \
  echo "${NDK_SHA1}  /tmp/ndk.zip" | sha1sum -c && \
  unzip -q /tmp/ndk.zip -d /opt && \
  rm /tmp/ndk.zip
ENV ANDROID_NDK_HOME="/opt/android-ndk-${NDK_VERSION}"
ENV CC_aarch64_linux_android="${ANDROID_NDK_HOME}/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android21-clang"
ENV AR_aarch64_linux_android="${ANDROID_NDK_HOME}/toolchains/llvm/prebuilt/linux-x86_64/bin/llvm-ar"
ENV CARGO_TARGET_AARCH64_LINUX_ANDROID_LINKER="${ANDROID_NDK_HOME}/toolchains/llvm/prebuilt/linux-x86_64/bin/aarch64-linux-android21-clang"

# Download Zig (used by cargo-zigbuild for cross-compilation)
RUN curl -L "https://ziglang.org/download/${ZIG_VERSION}/zig-x86_64-linux-${ZIG_VERSION}.tar.xz" -o /tmp/zig.tar.xz && \
  echo "${ZIG_SHA256}  /tmp/zig.tar.xz" | sha256sum -c && \
  tar -xJf /tmp/zig.tar.xz -C /opt && \
  rm /tmp/zig.tar.xz
ENV PATH="/opt/zig-x86_64-linux-${ZIG_VERSION}:${PATH}"

# Keep Zig's global cache off $HOME/.cache so it is stable regardless of UID.
ENV ZIG_GLOBAL_CACHE_DIR=/opt/zig-cache
RUN mkdir -p "$ZIG_GLOBAL_CACHE_DIR"

# Apply high optimizations
ENV CARGO_PROFILE_RELEASE_LTO="true"
ENV CARGO_PROFILE_RELEASE_CODEGEN_UNITS="1"

COPY build-target.sh /build-target.sh
COPY entrypoint.sh /entrypoint.sh

# CARGO_HOME is the build user's HOME, so make it writable by any UID; rustup
# and the toolchains are world-readable by default (umask 022). The cargo
# registry volume and /mapache/build are chowned to the host UID at runtime by
# entrypoint.sh / prepare_workspace(), so no recursive chmod is needed here.
RUN chmod 0777 /usr/local/cargo && chmod +x /entrypoint.sh

# Targets are passed as a build arg so editing tools/docker/targets never
# invalidates the expensive toolchain/cache layers above.
ARG RUST_TARGETS=""
ARG IMAGE_CONFIG_HASH=""
RUN for t in $RUST_TARGETS; do rustup target add "$t"; done
LABEL mapache.rust-targets="$RUST_TARGETS" \
      mapache.config-hash="$IMAGE_CONFIG_HASH"

WORKDIR /mapache
ENTRYPOINT ["/entrypoint.sh"]
CMD ["/bin/bash"]
