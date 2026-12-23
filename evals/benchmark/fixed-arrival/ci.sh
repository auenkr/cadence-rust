#!/usr/bin/env bash
set -euo pipefail
if [[ "${GITHUB_ACTIONS:-}" != true || "${GITHUB_REPOSITORY:-}" != auenkr/cadence-rust ]]; then
  echo "Builds and mixed gates must run on auenkr/cadence-rust GitHub Actions." >&2
  exit 2
fi
cd "$(dirname "$0")/../../.."
mkdir -p evals/benchmark/fixed-arrival/evidence/run evals/benchmark/fixed-arrival/bin
BENCHMARK_SOURCE_DIR="${BENCHMARK_SOURCE_DIR:-$PWD}"
export BENCHMARK_SOURCE_DIR
service="${SERVICE:-matching}"
case "$service" in
  matching|frontend) rust_package=cadence-server ;;
  history) rust_package=cadence-history ;;
  all) rust_package=all ;;
  *) echo "Unsupported service: $service" >&2; exit 2 ;;
esac
exec > >(tee evals/benchmark/fixed-arrival/evidence/run/ci.log) 2>&1
trap 'echo "$?" > evals/benchmark/fixed-arrival/evidence/run/ci.exit' EXIT
python3 -m unittest discover -s evals/benchmark/fixed-arrival -p 'test_*.py'
(cd evals/benchmark/fixed-arrival && test -z "$(gofmt -l driver)" && go vet ./driver && go build -trimpath -o bin/driver ./driver)
mkdir -p /tmp/cadence-benchmark-go
rsync -a --exclude .git "$BENCHMARK_SOURCE_DIR/go/" /tmp/cadence-benchmark-go/
git -C /tmp/cadence-benchmark-go init -q
git -C /tmp/cadence-benchmark-go add -A
git -C /tmp/cadence-benchmark-go -c user.email=ci@example.com -c user.name=ci commit -qm ci
docker build -f /tmp/cadence-benchmark-go/Dockerfile --target cadence-auto-setup -t cadence-go:ci /tmp/cadence-benchmark-go > evals/benchmark/fixed-arrival/evidence/run/go-build.log 2>&1
# Rust binaries: reuse a prebuilt set (restored by the workflow from the GitHub cache, keyed on the
# rust/ + IDL tree hashes, package and profile) or build fresh with --no-cache and export the set.
prebuilt="$BENCHMARK_SOURCE_DIR/evals/benchmark/fixed-arrival/prebuilt"
bin_stage=builder
cache_complete() {
  [[ -n "${RUST_BIN_CACHE:-}" && -x "$RUST_BIN_CACHE/cadence-server" &&
     -s "$RUST_BIN_CACHE/cadence-toolchain.txt" && -s "$RUST_BIN_CACHE/cadence-server.sha256" ]] || return 1
  [[ "$service" != all || ( -x "$RUST_BIN_CACHE/cadence-history" && -x "$RUST_BIN_CACHE/cadence-worker" ) ]]
}
if cache_complete; then
  rm -rf "$prebuilt"; mkdir -p "$prebuilt"; cp -a "$RUST_BIN_CACHE/." "$prebuilt/"
  bin_stage=prebuilt
  echo "rust binaries: cache hit ($(cat "$prebuilt/cadence-server.sha256"))" | tee evals/benchmark/fixed-arrival/evidence/run/rust-bin-source.txt
else
  mkdir -p "$prebuilt"
  echo "rust binaries: fresh build" | tee evals/benchmark/fixed-arrival/evidence/run/rust-bin-source.txt
fi
rust_args=(-f evals/benchmark/fixed-arrival/Dockerfile --build-arg GO_IMAGE=cadence-go:ci --build-arg PROFILE="${PROFILE:-0}" --build-arg RUST_PACKAGE="$rust_package" --build-arg JOBS="$(nproc)" --build-arg BIN_STAGE="$bin_stage")
docker build --no-cache "${rust_args[@]}" -t cadence-rust:ci "$BENCHMARK_SOURCE_DIR" > evals/benchmark/fixed-arrival/evidence/run/rust-build.log 2>&1
if [[ "$service" == all ]]; then
  for role in history worker; do
    docker build --target "$role" "${rust_args[@]}" -t cadence-rust-${role}:ci "$BENCHMARK_SOURCE_DIR" > evals/benchmark/fixed-arrival/evidence/run/rust-${role}-image.log 2>&1
  done
fi
if [[ "$bin_stage" == builder && -n "${RUST_BIN_CACHE:-}" ]]; then
  mkdir -p "$RUST_BIN_CACHE"; cid=$(docker create cadence-rust:ci)
  docker cp "$cid:/usr/local/bin/cadence-server" "$RUST_BIN_CACHE/cadence-server"
  docker cp "$cid:/etc/cadence/cadence-toolchain.txt" "$RUST_BIN_CACHE/cadence-toolchain.txt"
  docker cp "$cid:/etc/cadence/cadence-server.sha256" "$RUST_BIN_CACHE/cadence-server.sha256"
  docker rm "$cid" > /dev/null
  if [[ "$service" == all ]]; then
    for role in history worker; do
      cid=$(docker create cadence-rust-${role}:ci); docker cp "$cid:/usr/local/bin/cadence-server" "$RUST_BIN_CACHE/cadence-${role}"; docker rm "$cid" > /dev/null
    done
  fi
fi
(cd "$BENCHMARK_SOURCE_DIR/go" && go build -p 2 -ldflags='-s -w' -o "$GITHUB_WORKSPACE/evals/benchmark/fixed-arrival/bin/cli" ./cmd/tools/cli)
if [[ "${PROFILE:-0}" == 1 ]]; then
  sudo apt-get install -y -q linux-tools-common "linux-tools-$(uname -r)" > evals/benchmark/fixed-arrival/evidence/run/perf-install.log 2>&1 || sudo apt-get install -y -q linux-tools-generic >> evals/benchmark/fixed-arrival/evidence/run/perf-install.log 2>&1
  sudo sysctl -w kernel.perf_event_paranoid=-1 kernel.kptr_restrict=0
  git clone -q --depth 1 https://github.com/brendangregg/FlameGraph /tmp/FlameGraph
  export FLAMEGRAPH_DIR=/tmp/FlameGraph
fi
git rev-parse HEAD > evals/benchmark/fixed-arrival/evidence/run/head.txt
sha256sum evals/benchmark/fixed-arrival/bin/* > evals/benchmark/fixed-arrival/evidence/run/drivers.sha256
if [[ "${SUITE:-false}" == true ]]; then
  status=0
  python3 evals/benchmark/fixed-arrival/suite.py --service "$service" || status=$?
  if [[ "${COMPARE_SMT:-false}" == true ]]; then
    ALTERNATE_SMT=true python3 evals/benchmark/fixed-arrival/suite.py --service "$service" || status=$?
  fi
  exit "$status"
fi
python3 evals/benchmark/fixed-arrival/run.py --service "$service" --rate "${RATE:-5}" --duration "${DURATION:-30}" --warmup "${WARMUP:-10}" --repetitions "${REPETITIONS:-1}" --repetition-offset "${REPETITION_OFFSET:-0}"
