#!/usr/bin/env bash
set -euo pipefail

package=$1
binaries="$RUNNER_TEMP/shipped"
samples="$RUNNER_TEMP/samples"
mkdir -p "$binaries" out
out="$PWD/out"
(cd "$package" && sha256sum -c archive.sha256)
tar -xJf "$package/compact.tar.xz" -C "$binaries"
(cd "$binaries" && sha256sum -c "$package/elf.sha256")
export COMPACT_ELF_SHA
COMPACT_ELF_SHA=$(cut -d' ' -f1 "$package/elf.sha256")

for binary in cadence-server-real cadence-history cadence-worker; do
  test "$binaries/cadence-server-real" -ef "$binaries/$binary"
  qemu-x86_64 -cpu Nehalem "$binaries/$binary" --help > "$out/isa-$binary.txt"
done

(
  set -e
  cd go
  go build -p 2 -o "$out/cadence-sql-tool" ./cmd/tools/sql
  go build -p 2 -o "$out/cadence-cli" ./cmd/tools/cli
  go build -p 2 -o "$out/cadence-go-history" ./cmd/server
)
(
  cd evals/e2e/frontend-gate
  go build -p 2 -trimpath -o "$out/cadence-benchmark" ./benchmark
)
git clone -q https://github.com/cadence-workflow/cadence-samples "$samples"
git -C "$samples" checkout -q cc365fe999740e61b1bca45816fedd5b6adaa876
(cd "$samples" && go build -p 2 -o "$out/signalcounter" ./cmd/samples/recipes/signalcounter)
(cd "$out" && sha256sum cadence-benchmark cadence-cli cadence-sql-tool cadence-go-history signalcounter > tools.sha256)
git rev-parse HEAD HEAD:go > "$out/source.txt"
cp "$package/"{archive.sha256,elf.sha256} "$out/"

status=0
bash evals/e2e/gates/run-compact-sqlite-restart.sh "$binaries" "$RUNNER_TEMP/recovery" "$samples" \
  > "$out/recovery.log" 2>&1 || status=$?
echo "$status" > "$out/recovery.exit"
test "$status" = 0 || { tail -80 "$out/recovery.log"; exit "$status"; }

# Substitute the original Go History service and leave the remaining three
# roles on the same candidate archive. Use separate databases for this cell.
root="$PWD"
work="$RUNNER_TEMP/mixed"
mkdir -p "$work"
cp -r go/config "$work/config"
cd "$work"
for store in cadence visibility; do
  db=cadence.db
  if [[ "$store" == visibility ]]; then db=cadence_visibility.db; fi
  "$out/cadence-sql-tool" -pl sqlite --db "$db" setup -v 0.0
  "$out/cadence-sql-tool" -pl sqlite --db "$db" update-schema -d "$root/go/schema/sqlite/$store/versioned"
done > "$out/mixed-schema.log" 2>&1
pids=()
cleanup() {
  if (( ${#pids[@]} )); then
    kill -KILL "${pids[@]}" 2>/dev/null || true
    wait "${pids[@]}" 2>/dev/null || true
  fi
}
trap cleanup EXIT
for role in history matching frontend worker; do
  binary="$binaries/cadence-server-real"
  case "$role" in
    history) binary="$out/cadence-go-history"; port=7934 ;;
    matching) port=7935 ;;
    frontend) port=7833 ;;
    worker) binary="$binaries/cadence-worker"; port=7939 ;;
  esac
  "$binary" --root "$work" --env development --zone sqlite start --services "$role" \
    > "$out/mixed-$role.log" 2>&1 &
  pid=$!
  pids+=("$pid")
  for attempt in {1..60}; do
    kill -0 "$pid"
    if (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null; then break; fi
    sleep 2
  done
  (echo > "/dev/tcp/127.0.0.1/$port") 2>/dev/null
  expected="$COMPACT_ELF_SHA"
  if [[ "$role" == history ]]; then expected=$(sha256sum "$binary" | cut -d' ' -f1); fi
  printf '%s  /proc/%s/exe\n' "$expected" "$pid" | sha256sum -c > "$out/mixed-$role-executable.txt"
done
cli=("$out/cadence-cli" --address 127.0.0.1:7833 --transport grpc --domain pgo-mixed domain)
for attempt in {1..30}; do
  if "${cli[@]}" register --rd 1 || "${cli[@]}" describe; then break; fi
  sleep 2
done > "$out/mixed-domain.log" 2>&1
"${cli[@]}" describe >> "$out/mixed-domain.log"
for shape in echo activities; do
  "$out/cadence-benchmark" -endpoint 127.0.0.1:7933 -domain pgo-mixed -label mixed-go-history \
    -shape "$shape" -concurrency 4 -requests 30 -warmup 5 -output "$out/mixed-$shape.json" \
    > "$out/mixed-$shape-sdk.log" 2>&1
  jq -e '.transport == "tchannel" and .successful == 30 and .failed == 0 and (.errors | length == 0)' \
    "$out/mixed-$shape.json"
done
for pid in "${pids[@]}"; do kill -0 "$pid"; done
