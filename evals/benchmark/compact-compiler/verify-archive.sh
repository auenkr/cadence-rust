#!/usr/bin/env bash
set -euo pipefail

pack=${1:?package directory required}
policy=${2:?compiler policy required}
destination=${3:?extraction directory required}
archive="$pack/$policy.tar.xz"
manifest="$pack/$policy-manifest.txt"
elf_sha=$(sed -n 's/^elf_sha256=//p' "$manifest")
archive_sha=$(sed -n 's/^archive_sha256=//p' "$manifest")
printf '%s  %s\n' "$archive_sha" "$archive" | sha256sum -c
mkdir -p "$destination"
tar -xf "$archive" -C "$destination"
(
    cd "$destination"
    for binary in cadence-server-real cadence-history cadence-worker; do
        test cadence-server-real -ef "$binary"
        printf '%s  %s\n' "$elf_sha" "$binary" | sha256sum -c
    done
)
