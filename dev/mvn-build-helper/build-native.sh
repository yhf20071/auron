#!/usr/bin/env bash

#
# Licensed to the Apache Software Foundation (ASF) under one or more
# contributor license agreements.  See the NOTICE file distributed with
# this work for additional information regarding copyright ownership.
# The ASF licenses this file to You under the Apache License, Version 2.0
# (the "License"); you may not use this file except in compliance with
# the License.  You may obtain a copy of the License at
#
#   http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

set -eo pipefail

# Preserve the calling directory
_CALLING_DIR="$(pwd)"

PROJECT_DIR="$(cd "$(dirname "$0")/../.."; pwd)"
cd "$PROJECT_DIR"

# Ensure vendored third-party source trees are ready before building.
./dev/vendors/setup-vendors.sh all

profile="$1"
features_arg=""
if [ -n "$2" ]; then
    features_arg="--features $2"
fi

libname=libauron
if [ "$(uname)" == "Darwin" ]; then
    libsuffix=dylib
elif [ "$(expr substr $(uname -s) 1 5)" == "Linux" ]; then
    libsuffix=so
elif [ "$(expr substr $(uname -s) 1 10)" == "MINGW64_NT" ]; then
    libname=auron
    libsuffix=dll
else
    echo "Unsupported platform $(uname)"
    exit 1
fi

# Detect the platform tag used for multi-arch packaging. This must match the
# `<os>-<arch>` tag computed at runtime by NativeLibraryLoader.resolvePlatformTag()
# so that native-engine/_build/<profile>/<platform>/libauron.so ends up packaged
# as native/<os>-<arch>/libauron.so inside the jar.
case "$(uname -s)" in
    Linux*)   os_tag="linux" ;;
    Darwin*)  os_tag="macos" ;;
    MINGW*)   os_tag="windows" ;;
    *)        os_tag="unknown" ;;
esac

case "$(uname -m)" in
    x86_64|amd64)  arch_tag="x86_64" ;;
    aarch64|arm64) arch_tag="aarch64" ;;
    *)             arch_tag="$(uname -m)" ;;
esac

platform_tag="${os_tag}-${arch_tag}"

cache_dir="native-engine/_build/$profile/$platform_tag"
cache_libpath="$cache_dir/$libname.$libsuffix"
cache_checksum_file="./.build-checksum.$profile.$platform_tag.$libname.$libsuffix.cache"
cargo_libpath="target/$profile/$libname.$libsuffix"

# Instruction set the Linux libraries are compiled for.
#
# Linux libraries are built in Docker on Apple Silicon and run on other machines, so
# they must never use `-C target-cpu=native`: `native` is the CPU of the build host,
# not of the cluster. An aarch64 library built that way contains SHA3 instructions
# (eor3, xar, ...) that Kunpeng-920 does not implement, and an x86_64 one takes
# whatever the host has, such as AVX-512 that Hygon C86 does not implement. The
# executor dies with SIGILL as soon as one of them executes.
#
# The defaults below only enable features that the deployment CPUs have, so the result
# does not depend on the build machine:
# - linux-aarch64, Kunpeng-920 (`lscpu` flags: fp asimd aes pmull sha1 sha2 crc32
#   atomics fphp asimdhp asimdrdm jscvt fcma asimddp asimdfhm): crc, crypto (aes, pmull,
#   sha1, sha2), lse, rdm, fp16 and dotprod.
# - linux-x86_64, Hygon C86 5380 (avx avx2 fma f16c bmi1 bmi2 movbe aes pclmulqdq
#   adx rdseed rdrand sha_ni ...): the skylake feature set, which is a subset of it.
#   No AVX-512, XOP, FMA4 or TBM.
#
# Set RUSTFLAGS to target a different fleet. Whatever the flags are, the built library
# is verified by check-native-isa.sh before it is packaged.
default_rustflags() {
    case "$platform_tag" in
        linux-aarch64) echo "-C target-cpu=generic -C target-feature=+crc,+crypto,+lse,+rdm,+fp16,+dotprod" ;;
        linux-x86_64)  echo "-C target-cpu=skylake" ;;
        linux-*)       echo "-C target-cpu=generic" ;;
        *)             echo "-C target-cpu=native" ;;
    esac
}

# cargo gives CARGO_ENCODED_RUSTFLAGS precedence over RUSTFLAGS; refuse to build if it
# is set, since it would silently replace the flags chosen here.
if [ -n "${CARGO_ENCODED_RUSTFLAGS:-}" ]; then
    echo "CARGO_ENCODED_RUSTFLAGS is set and would override RUSTFLAGS." >&2
    echo "Unset it so that the instruction set selected by build-native.sh applies." >&2
    exit 1
fi

export RUSTFLAGS="${RUSTFLAGS:-$(default_rustflags)}"

if [ "$os_tag" == "linux" ] && [[ "$RUSTFLAGS" == *"target-cpu=native"* ]] &&
    [ "${AURON_ALLOW_NATIVE_CPU:-false}" != "true" ]; then
    echo "RUSTFLAGS selects target-cpu=native, which pins the library to the CPU of the build" >&2
    echo "machine instead of the cluster's. Unset RUSTFLAGS to use the default profile," >&2
    echo "or set AURON_ALLOW_NATIVE_CPU=true to accept the risk deliberately." >&2
    exit 1
fi

# On aarch64 the linker defaults to 2MiB max-page-size, which inflates
# the .so with large alignment padding. Lower it to 64KiB (the largest
# page size supported by aarch64 Linux kernels) to keep the artifact
# compact. No-op on other architectures.
#
# jemalloc (used via tikv-jemalloc-sys) bakes the page size in at compile
# time. On aarch64 kernels with 16K/64K pages, a jemalloc built against a
# 4K-page host aborts at startup with "Unsupported system page size".
# Force lg-page-size=16 (2^16 = 64KiB) so the same artifact runs on all
# aarch64 kernel page-size configurations (4K/16K/64K).
# The 2MiB max-page-size default and jemalloc's baked-in page size are Linux issues;
# macOS's ld does not understand `-z`, so restrict these flags to Linux aarch64.
if [ "$arch_tag" == "aarch64" ] && [ "$os_tag" == "linux" ]; then
    export RUSTFLAGS="$RUSTFLAGS -C link-arg=-Wl,-z,max-page-size=65536"
    export JEMALLOC_SYS_WITH_LG_PAGE=16
fi

# The cached library is reused as long as this value does not change. It covers the
# compiler flags, this script and the sources, so that changing any of them rebuilds,
# and it excludes native-engine/_build so that building another platform from the same
# checkout does not invalidate this platform's cache. check-native-isa.sh is not part
# of it: it does not affect the binary and runs on the cached library anyway.
checksum() {
    # Determine whether to use md5sum or md5
    if command -v md5sum >/dev/null 2>&1; then
        hash_cmd="md5sum"
    elif command -v md5 >/dev/null 2>&1; then
        hash_cmd="md5 -r" # Use md5 -r for macOS to match md5sum format
    else
        echo "Neither md5sum nor md5 is available."
        exit 1
    fi

    feat_sum="$(echo "$features_arg" | $hash_cmd | awk '{print $1}')"
    flags_sum="$(printf '%s' "$RUSTFLAGS" | $hash_cmd | awk '{print $1}')"
    scripts_sum="$(cat dev/mvn-build-helper/build-native.sh | $hash_cmd | awk '{print $1}')"

    files_sum="$(
        find Cargo.toml Cargo.lock native-engine dev/vendors/patches dev/vendors/packages \
            \( -name .git -o -name _build -o -name target \) -prune -o -type f -print0 | \
        xargs -0 $hash_cmd 2>&1 | \
        sort -k1 | \
        $hash_cmd | awk '{print $1}'
    )"

    printf "%s%s%s%s%s" "$feat_sum" "$flags_sum" "$scripts_sum" "$files_sum" | $hash_cmd | awk '{print $1}'
}

if [ -f "$cache_libpath" ]; then
  if [ -f "$cache_checksum_file" ]; then
    old_checksum="$(cat "$cache_checksum_file")"
  else
    old_checksum="No checksum file found."
  fi

  new_checksum="$(checksum)"

  echo -e "old build-checksum: \n$old_checksum\n========"
  echo -e "new build-checksum: \n$new_checksum\n========"
fi

if [ ! -f "$cache_libpath" ] || [ "$new_checksum" != "$old_checksum" ]; then
    echo "Building native with [$profile] profile for [$platform_tag] with [$RUSTFLAGS]..."
    cargo build --profile="$profile" $features_arg --verbose --locked 2>&1

    mkdir -p "$cache_dir"
    rm -f "$cache_checksum_file"
    cp -f "$cargo_libpath" "$cache_libpath"

    # Verify before the build is recorded as cached, so that a failure is retried.
    ./dev/mvn-build-helper/check-native-isa.sh "$cache_libpath" "$platform_tag"

    new_checksum="$(checksum)"
    echo "build-checksum updated: $new_checksum"
    echo "$new_checksum" >"$cache_checksum_file"
else
    echo "native-engine source code and built libraries not modified, no need to rebuild"
    # The cached library is packaged as is, so it has to pass the same check.
    if ! ./dev/mvn-build-helper/check-native-isa.sh "$cache_libpath" "$platform_tag"; then
        rm -f "$cache_libpath" "$cache_checksum_file"
        echo "Removed the cached library; the next build rebuilds it." >&2
        exit 1
    fi
fi

echo "Native build completed successfully"

cd "${_CALLING_DIR}"
