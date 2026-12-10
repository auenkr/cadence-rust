#!/usr/bin/env bash
set -euo pipefail
evidence=$1
repo=$2
mkdir -p "$evidence"
work=$(mktemp -d "${RUNNER_TEMP:?}/sqlite-write-replay.XXXXXX")
trap 'rm -rf "$work"' EXIT
export LC_ALL=C
git -C "$repo" rev-parse HEAD HEAD:rust HEAD:go > "$evidence/source.txt"
uname -a >> "$evidence/source.txt"
lscpu >> "$evidence/source.txt"
findmnt -n -T "$work" >> "$evidence/source.txt"
cc --version | head -n 1 >> "$evidence/source.txt"
python3 --version >> "$evidence/source.txt"

read -r version checksum < <(awk '
    $0 == "name = \"libsqlite3-sys\"" { found = 1 }
    found && /^version = / { version = substr($3, 2, length($3)-2) }
    found && /^checksum = / { print version, substr($3, 2, length($3)-2); exit }
' "$repo/rust/Cargo.lock")
crate=libsqlite3-sys-$version
curl --retry 3 -fsSL "https://static.crates.io/crates/libsqlite3-sys/$crate.crate" -o "$work/$crate.crate"
(cd "$work" && sha256sum --check <<< "$checksum  $crate.crate" && tar -xzf "$crate.crate")
# Match build_bundled for this Linux workspace. Keep the stock SQLite VFS.
mapfile -t flags < <(sed -n '/cfg.file(&source)/,/\.warnings(false)/s/.*\.flag("\([^"]*\)").*/\1/p' "$work/$crate/build.rs")
cc -O3 -fPIC -shared "${flags[@]}" -DHAVE_LOCALTIME_R "$work/$crate/sqlite3/sqlite3.c" \
  -ldl -lpthread -lm -o "$work/libsqlite-pinned.so"
cc -O2 -Wall -Wextra -Werror -fPIC -shared wal-observer.c -ldl -o "$work/wal-observer.so"
sha256sum "$work/libsqlite-pinned.so" "$work/wal-observer.so" hosted.sh replay.py wal-observer.c \
  "$repo/go/schema/sqlite/cadence/schema.sql" > "$evidence/sha256.txt"

cpus=$(python3 -c 'import os; print(",".join(map(str, sorted(os.sched_getaffinity(0))[:2])))')
export LD_PRELOAD="$work/wal-observer.so:$work/libsqlite-pinned.so"
source_id=$(python3 -c "import sqlite3; print(sqlite3.connect(':memory:').execute('SELECT sqlite_source_id()').fetchone()[0])")
grep -Fqx "#define SQLITE_SOURCE_ID      \"$source_id\"" "$work/$crate/sqlite3/sqlite3.h"
taskset -c "$cpus" python3 -u replay.py "$repo/go/schema/sqlite/cadence/schema.sql" "$work" |
  tee "$evidence/replay.jsonl"
