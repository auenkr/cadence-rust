#!/usr/bin/env bash
set -euo pipefail

package=$1
data=$2
profile=$3
mkdir -p "$profile"

# Read and merge with the same Rust toolchain's llvm-profdata inside its
# native musl environment. Check its hash against the instrumented build.
docker run --rm --platform linux/amd64 --entrypoint sh \
  -v "$PWD/rust/rust-toolchain.toml:/src/rust-toolchain.toml:ro" \
  -v "$package:/package:ro" -v "$data:/raw:ro" -v "$profile:/merged" \
  -w /src "$RUST_IMAGE" -ec '
    rustup component add llvm-tools-preview
    rustc -vV > /merged/rustc.txt
    cmp /package/rustc.txt /merged/rustc.txt
    tool=$(rustc --print sysroot)/lib/rustlib/x86_64-unknown-linux-musl/bin/llvm-profdata
    cd /package
    printf "%s  %s\n" "$(cut -d" " -f1 profdata-tool.sha256)" "$tool" | sha256sum -c
    "$tool" --version > /merged/llvm-profdata.txt
    set -- /raw/*/*/*.profraw
    test "$#" = 16
    for raw do
      echo "$raw"
      "$tool" show --counts "$raw" > /tmp/profile.txt
      cat /tmp/profile.txt
      grep -Eq "^Maximum function count: [1-9][0-9]*" /tmp/profile.txt
    done > /merged/role-profiles.txt
    sha256sum "$@" > /merged/raw.sha256
    "$tool" merge -o /merged/merged.profdata "$@"
    "$tool" show --counts /merged/merged.profdata > /merged/merged-summary.txt
    cd /merged
    sha256sum merged.profdata > profile.sha256
    chmod 644 ./*
  '
cp out/drivers.sha256 "$profile/training-drivers.sha256"
cp out/rust-elf.sha256 "$profile/generator.sha256"
