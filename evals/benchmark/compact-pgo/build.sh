#!/usr/bin/env bash
set -euo pipefail
lane=$1
source_tree=$2
output=$3
scripts=$(cd "$(dirname "$0")" && pwd)
mkdir -p "$output"
cd "$source_tree"
git rev-parse HEAD HEAD:rust HEAD:go > "$output/source.txt"
# Keep the compact recipe from the pinned source. The target is explicit so
# target PGO flags don't affect host build scripts and proc macros.
sed '/^# Go image: source/,$d' rust/Dockerfile |
  sed '/^RUN cargo install cargo-chef/d; /^FROM chef AS planner$/,/^# Opt-in size build/{ /^# Opt-in size build/!d; }; /^    cargo build --locked --release -p cadence-server/i\    export RUSTFLAGS="$RUSTFLAGS -C target-cpu=x86-64 $PGO_FLAGS"; \\' |
  sed '/^ARG COMPACT_FEATURES=/a ARG PGO_FLAGS=""\nCOPY --from=profile / /pgo/\nRUN rustup component add llvm-tools-preview' |
  sed '/^    cargo build --locked --release -p cadence-server/s/ --release / --release --target x86_64-unknown-linux-musl /' > "$output/recipe.Dockerfile"
if [[ "$lane" == pgo-scoped ]]; then
  sed -i '/^ARG PGO_FLAGS=/a ARG PGO_SCOPE_WRAPPER' "$output/recipe.Dockerfile"
  sed -i '/^    cargo build --locked --release --target x86_64-unknown-linux-musl -p cadence-server/i\    export RUSTC_WRAPPER="$PGO_SCOPE_WRAPPER"; \\' "$output/recipe.Dockerfile"
fi
cat >> "$output/recipe.Dockerfile" <<'DOCKER'

FROM compact-builder AS compact-pgo-input
RUN set -eu; mkdir /export; \
    cp target/x86_64-unknown-linux-musl/release/cadence-server /export/cadence-server-real; \
    cp "$(rustc --print sysroot)/lib/rustlib/x86_64-unknown-linux-musl/bin/llvm-profdata" /export/; \
    rustc -vV > /export/rustc.txt; \
    cargo -V > /export/cargo.txt; \
    ld.lld --version > /export/linker.txt; \
    apk info -v | sort > /export/apk.txt

FROM scratch AS compact-pgo-export
COPY --from=compact-pgo-input /export/ /
DOCKER

flags=
build_args=()
profile="$RUNNER_TEMP/profile-input"
mkdir -p "$profile"
case "$lane" in
  control) ;;
  train) flags='-Cprofile-generate=/tmp/compact-pgo' ;;
  pgo-scoped)
    (cd "$profile" && sha256sum -c profile.sha256)
    flags='-Cprofile-use=/pgo/merged.profdata -Cllvm-args=-pgo-warn-missing-function'
    # LLVM 23.1.5 normally permits three promotions per site and a 5% total
    # share. Keep one direct fast path for a target that dominates the site.
    flags+=' -Cllvm-args=-icp-max-prom=1 -Cllvm-args=-icp-total-percent-threshold=80'
    cp "$scripts/rustc-scope.sh" "$profile/"
    build_args+=(--build-arg PGO_SCOPE_WRAPPER=/pgo/rustc-scope.sh)
    sed -i '/^    cp target\/x86_64/a\    cp /tmp/compact-pgo-rustc-scope.txt /export/rustc-scope.txt; \\' "$output/recipe.Dockerfile"
    ;;
  *) exit 2 ;;
esac
printf '%s\n' "$flags" > "$output/pgo-flags.txt"
echo "$RUST_IMAGE" > "$output/base-image.txt"
status=0
docker buildx build --no-cache --progress=plain --platform linux/amd64 \
  --target compact-pgo-export -f "$output/recipe.Dockerfile" \
  --build-context "profile=$profile" --build-arg "PGO_FLAGS=$flags" "${build_args[@]}" \
  --build-arg "RUST_IMAGE=$RUST_IMAGE" --build-arg COMPACT_LLD_RELR=1 \
  --build-arg COMPACT_FEATURES=sqlite-only --output "type=local,dest=$output/elf" . \
  2>&1 | tee "$output/build.log" || status=$?
echo "$status" > "$output/build.exit"
grep -Ei 'warning:.*(profile|pgo)|hash mismatch' "$output/build.log" > "$output/profile-warnings.txt" || true
test "$status" = 0
test ! -s "$output/profile-warnings.txt"
cd "$output/elf"
elf=cadence-server-real
readelf -hlWd "$elf" > ../elf-layout.txt
grep -q 'Type:.*DYN' ../elf-layout.txt
grep -q 'Flags:.*PIE' ../elf-layout.txt
grep -q '(RELR)' ../elf-layout.txt
grep -q 'GNU_EH_FRAME' ../elf-layout.txt
! grep -Eq '\(NEEDED\)|^[[:space:]]+INTERP[[:space:]]' ../elf-layout.txt
readelf -SW "$elf" > ../sections.txt
grep -q '\.gcc_except_table' ../sections.txt
if [[ "$lane" == train ]]; then
  grep -q '__llvm_prf_cnts' ../sections.txt
else
  ! grep -q '__llvm_prf_' ../sections.txt
  rm llvm-profdata
fi
ln "$elf" cadence-history
ln "$elf" cadence-worker
tar --mtime=@0 --owner=0 --group=0 -cf - "$elf" cadence-history cadence-worker |
  xz -T1 -6 > ../compact.tar.xz
sha256sum "$elf" > ../elf.sha256
cd ..
sha256sum compact.tar.xz > archive.sha256
stat -c '%s %n' "elf/$elf" compact.tar.xz > sizes.txt
mv elf/*.txt .
if [[ "$lane" == pgo-scoped ]]; then
  sort -u -o rustc-scope.txt rustc-scope.txt
  for crate in cadence_history cadence_persistence; do
    grep -Fx "$crate profile" rustc-scope.txt
  done
  for crate in cadence_frontend cadence_matching cadence_server cadence_worker; do
    grep -Fx "$crate unprofiled" rustc-scope.txt
  done
  test "$(grep -c ' profile$' rustc-scope.txt)" = 2
fi
if [[ "$lane" == train ]]; then
  mv elf/llvm-profdata .
  sha256sum llvm-profdata > profdata-tool.sha256
fi
rm -r elf
