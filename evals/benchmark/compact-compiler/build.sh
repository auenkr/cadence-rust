#!/usr/bin/env bash
# Build the two policies from the same compact source and Docker build context.
set -euo pipefail

source_dir=${1:?compact source checkout required}
out=${2:?output directory required}
shift 2
tools_image=${TOOLS_IMAGE:?pinned Go tools image required}
rust_image=rust:1-alpine@sha256:18f976945a72e7862f00f6aa3b3c96e4abb0db4316dbb098498b0eb1b936c915
mkdir -p "$out"

git -C "$source_dir" rev-parse HEAD > "$out/source.txt"
sha256sum "$source_dir/rust/Cargo.lock" >> "$out/source.txt"
printf '%s\n' "$rust_image" "$tools_image" >> "$out/source.txt"

# Use Cargo's package overrides so third-party crates and the final link keep
# their original profile. Keep both profile choices in this temporary recipe.
dockerfile="$out/Dockerfile.compiler-policy"
python3 - "$source_dir/rust/Dockerfile" "$dockerfile" "$rust_image" <<'PY'
from pathlib import Path
import sys

original, output, rust_image = sys.argv[1:]
recipe = Path(original).read_text()
base = "FROM rust:1-alpine AS chef"
build = "    cargo build --locked --release -p cadence-server --no-default-features --features compact-roles"
selector = "ARG COMPACT_LLD_RELR=0"
assert recipe.count(base) == recipe.count(build) == recipe.count(selector) == 1
recipe = recipe.replace(base, f"FROM {rust_image} AS chef")
recipe = recipe.replace(selector, selector + "\nARG COMPACT_COMPILER_POLICY=z")
recipe = recipe.replace(build, r"""    case "$COMPACT_COMPILER_POLICY" in \
        z) set -- ;; \
        history-persistence-o3) set -- \
            --config 'profile.release.package.cadence-history.opt-level=3' \
            --config 'profile.release.package.cadence-persistence.opt-level=3' ;; \
        persistence-o2) set -- \
            --config 'profile.release.package.cadence-persistence.opt-level=2' ;; \
        *) exit 1 ;; \
    esac; \
    rustc -vV && cargo build -v --locked --release -p cadence-server --no-default-features --features compact-roles "$@" """.rstrip())
Path(output).write_text(recipe)
PY

for policy in "$@"; do
    status=0
    docker build --progress=plain --target compact --platform linux/amd64 -f "$dockerfile" \
        --build-arg "GO_IMAGE=$tools_image" --build-arg STRIP_PACKAGED_TOOLS=1 \
        --build-arg COMPACT_LLD_RELR=1 --build-arg "COMPACT_COMPILER_POLICY=$policy" \
        -t "cadence-compiler-$policy:ci" "$source_dir" > "$out/$policy-build.log" 2>&1 || status=$?
    echo "$status" > "$out/$policy-build.exit"
    tail -12 "$out/$policy-build.log"
    test "$status" = 0

    for crate in cadence_history cadence_persistence cadence_server; do
        level=z
        if [[ "$policy" == history-persistence-o3 && "$crate" != cadence_server ]]; then
            level=3
        elif [[ "$policy" == persistence-o2 && "$crate" == cadence_persistence ]]; then
            level=2
        fi
        grep -E -- "--crate-name $crate .* -C opt-level=$level " "$out/$policy-build.log" \
            >> "$out/$policy-rustc-flags.txt"
    done

    image="cadence-compiler-$policy:ci"
    docker run --rm --entrypoint sh "$image" -ec '
        cd /usr/local/bin
        for role in cadence-server-real cadence-history cadence-worker; do
            test cadence-server-real -ef "$role"
            "./$role" --help >/dev/null
        done
        sha256sum -c /etc/cadence/cadence-server.sha256
    ' > "$out/$policy-image-check.txt"
    container=$(docker create "$image")
    files=$(mktemp -d)
    docker cp "$container:/usr/local/bin/cadence-server-real" "$files/"
    docker rm "$container" >/dev/null
    elf="$files/cadence-server-real"
    archive="$out/$policy.tar.xz"
    readelf -h -lW -dW "$elf" > "$out/$policy-elf-layout.txt"
    grep -Eq '\(RELR\)' "$out/$policy-elf-layout.txt"
    grep -Eq 'Flags:.*PIE' "$out/$policy-elf-layout.txt"
    if grep -Eq '\(NEEDED\)|^\s+INTERP\s' "$out/$policy-elf-layout.txt"; then
        exit 1
    fi
    (
        cd "$files"
        ln cadence-server-real cadence-history
        ln cadence-server-real cadence-worker
        tar --mtime=@0 --owner=0 --group=0 -cf - cadence-server-real cadence-history cadence-worker
    ) | xz -T1 -6 > "$archive"
    {
        printf 'installed_bytes=%s\n' "$(stat -c %s "$elf")"
        printf 'archive_bytes=%s\n' "$(stat -c %s "$archive")"
        printf 'elf_sha256=%s\n' "$(sha256sum "$elf" | cut -d' ' -f1)"
        printf 'archive_sha256=%s\n' "$(sha256sum "$archive" | cut -d' ' -f1)"
    } | tee "$out/$policy-manifest.txt"
    rm -r "$files"
done
