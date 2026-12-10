#!/usr/bin/env bash
set -Eeuo pipefail
trap 'printf "durable-io step failed at line %s: %s\n" "$LINENO" "$BASH_COMMAND" >&2' ERR
probe=evals/benchmark/durable-io
evidence="$RUNNER_TEMP/durable-io-evidence"
data="$RUNNER_TEMP/durable-io-data"
binary="$RUNNER_TEMP/durable-io-replay"
mkdir -p "$evidence" "$data"
gofmt -d "$probe"/*.go > "$evidence/gofmt.diff"
test ! -s "$evidence/gofmt.diff"
CGO_ENABLED=0 go vet "$probe"/*.go
CGO_ENABLED=0 go build -trimpath -o "$binary" "$probe"/*.go
sha256sum "$binary" "$probe"/* > "$evidence/sha256.txt"
cpus=$(python3 -c 'import os; print(",".join(map(str, sorted(os.sched_getaffinity(0))[:2])))')
[[ "$cpus" == *,* ]]
{
  git rev-parse HEAD HEAD:rust HEAD:go
  go version
  uname -a
  lscpu
  findmnt -n -T "$data"
  lsblk -o NAME,MAJ:MIN,TYPE,FSTYPE,ROTA,SIZE,MOUNTPOINTS
  printf 'Probe CPU IDs: %s\n' "$cpus"
} > "$evidence/source.txt"
export GOMAXPROCS=2
mount_type=$(findmnt -rn -o FSTYPE -T "$data")
case "$mount_type" in ext4|xfs) ;; *) exit 1 ;; esac
device=$(findmnt -rn -o MAJ:MIN -T "$data")
block=$(readlink -f "/sys/dev/block/$device")
if [[ -f "$block/partition" ]]; then
  # Linux only tracks flushes on whole devices.
  block=$(dirname "$block")
fi
export DURABLE_IO_DISK_STAT="$block/stat"
test -r "$DURABLE_IO_DISK_STAT"
{
  printf 'Block stat: %s\n' "$DURABLE_IO_DISK_STAT"
  cat /proc/self/cgroup
  for setting in /sys/fs/cgroup/cpu.max /sys/fs/cgroup/cpu/cpu.cfs_{quota,period}_us; do
    if [[ -r "$setting" ]]; then
      printf '%s: ' "$setting"
      cat "$setting"
    fi
  done
  cat "$DURABLE_IO_DISK_STAT"
} >> "$evidence/source.txt"

taskset -c "$cpus" "$binary" faults "$data/faults" | tee "$evidence/faults.jsonl"
command -v strace || (sudo apt-get update && sudo apt-get install -y strace)
strace -f -qq -yy -s 0 -e trace=openat,fcntl,pwrite64,fdatasync,fsync \
  -o "$evidence/syscalls.txt" taskset -c "$cpus" "$binary" trace "$data/trace"
python3 "$probe/verify-trace.py" "$evidence/syscalls.txt" | tee "$evidence/syscall-summary.txt"
taskset -c "$cpus" "$binary" measure "$data/measure" | tee "$evidence/measure.jsonl"
