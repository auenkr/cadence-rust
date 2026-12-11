#!/usr/bin/env bash
set -Eeuo pipefail
trap 'printf "durable-io step failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR

probe=evals/benchmark/durable-io
evidence="$RUNNER_TEMP/uring-replay-evidence"
data=$(mktemp -d "$RUNNER_TEMP/uring-replay-data.XXXXXX")
binary="$RUNNER_TEMP/durable-uring-replay"
trap 'rm -rf -- "$data"' EXIT
mkdir -p "$evidence"

if ! pkg-config --exists liburing || ! command -v strace >/dev/null; then
  sudo apt-get update
  sudo env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l apt-get install -y liburing-dev strace
fi
export GO111MODULE=off CGO_ENABLED=1 GOMAXPROCS=2
gofmt -d "$probe"/*.go > "$evidence/gofmt.diff"
test ! -s "$evidence/gofmt.diff"
echo "Building standalone replay"
go vet "./$probe"
go build -trimpath -o "$binary" "./$probe"
sha256sum "$binary" "$probe"/*.{go,c,h} > "$evidence/sha256.txt"

export DURABLE_IO_CPUS DURABLE_IO_CLK_TCK DURABLE_IO_DISK_STAT
DURABLE_IO_CPUS=$(python3 -c 'import os; cpus = sorted(os.sched_getaffinity(0)); assert len(cpus) >= 2; print(",".join(map(str, cpus[:2])))')
DURABLE_IO_CLK_TCK=$(getconf CLK_TCK)
case "$(findmnt -rn -o FSTYPE -T "$data")" in ext4|xfs) ;; *) exit 1 ;; esac
device=$(findmnt -rn -o MAJ:MIN -T "$data")
block=$(readlink -f "/sys/dev/block/$device")
if [[ -f "$block/partition" ]]; then
  block=$(dirname "$block")
fi
DURABLE_IO_DISK_STAT="$block/stat"
test -r "$DURABLE_IO_DISK_STAT"
{
  git rev-parse HEAD HEAD:go HEAD:rust
  go version
  pkg-config --modversion liburing
  uname -a
  lscpu
  findmnt -n -T "$data"
  lsblk -o NAME,MAJ:MIN,TYPE,FSTYPE,ROTA,SIZE,MOUNTPOINTS
  printf 'Probe CPU IDs: %s\nCLK_TCK: %s\nBlock stat: %s\n' \
    "$DURABLE_IO_CPUS" "$DURABLE_IO_CLK_TCK" "$DURABLE_IO_DISK_STAT"
  taskset -c "$DURABLE_IO_CPUS" awk '/^Cpus_allowed_list:/' /proc/self/status
  cat /proc/self/cgroup
  for setting in /sys/fs/cgroup/cpu.max /sys/fs/cgroup/cpu/cpu.cfs_{quota,period}_us; do
    if [[ -r "$setting" ]]; then
      printf '%s: ' "$setting"
      cat "$setting"
    fi
  done
} > "$evidence/source.txt"

echo "Running fault and process-crash cases"
taskset -c "$DURABLE_IO_CPUS" timeout --kill-after=5s 45s "$binary" faults "$data/faults" | tee "$evidence/faults.jsonl"
echo "Tracing writes and sync flags"
# Following io-wq threads with ptrace stalled ring teardown on the hosted
# kernel. Trace control syscalls and use SQE/CQE instrumentation for the ring.
timeout --kill-after=5s 20s strace -f -qq -yy -s 0 -e trace=openat,fcntl,pwrite64,fdatasync,fsync \
  -o "$evidence/syscalls.txt" taskset -c "$DURABLE_IO_CPUS" "$binary" trace "$data/trace" odsync
taskset -c "$DURABLE_IO_CPUS" timeout --kill-after=5s 20s "$binary" trace "$data/trace" uring_odsync \
  2> "$evidence/sqe-cqe.txt"
cat "$evidence/sqe-cqe.txt"
python3 "$probe/verify-uring-trace.py" "$evidence" | tee "$evidence/trace-summary.txt"
echo "Running matched 32-shard timing cells"
taskset -c "$DURABLE_IO_CPUS" timeout --kill-after=5s 120s "$binary" measure "$data/measure" | tee "$evidence/measure.jsonl"
