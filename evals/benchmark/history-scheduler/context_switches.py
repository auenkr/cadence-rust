#!/usr/bin/env python3
"""Count History cgroup software events over the SDK measurement window."""
import json
import subprocess
import sys
import time
from pathlib import Path


def wait_for(path, limit):
    deadline = time.monotonic() + limit
    while not path.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(path)
        time.sleep(0.01)
    return time.time_ns()


start, end, output = map(Path, sys.argv[1:4])
pid, cpus = sys.argv[4:]
cgroup = next(line.removeprefix("0::/") for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines()
              if line.startswith("0::/"))
if not cgroup:
    raise RuntimeError("History must run in a dedicated cgroup")

start_seen = wait_for(start, 1200)
# The shell waits for the SDK end marker. Perf terminates with its command and
# aggregates software PMU events only on the two CPUs eligible for this cgroup.
events = "context-switches,cpu-migrations,task-clock"
status = subprocess.run(
    ["sudo", "perf", "stat", "--no-big-num", "-x,", "-o", str(output),
     "-a", "-C", cpus, "-e", events, "-G", ",".join([cgroup] * 3),
     "--", "timeout", "1800", sys.executable, "-c",
     "import pathlib,sys,time\nwhile not pathlib.Path(sys.argv[1]).exists(): time.sleep(0.01)", str(end)],
    check=False,
)
exit_seen = time.time_ns()
contents = output.read_text()
if status.returncode or any(event not in contents for event in events.split(",")) or "<not" in contents:
    raise RuntimeError(f"perf stat failed ({status.returncode}): {contents}")
output.with_suffix(".json").write_text(json.dumps({
    "history_pid": int(pid), "cpus": cpus, "cgroup": cgroup,
    "sdk_start_marker_ns": start.stat().st_mtime_ns, "sdk_end_marker_ns": end.stat().st_mtime_ns,
    "start_observed_ns": start_seen, "perf_exit_observed_ns": exit_seen,
}, indent=2) + "\n")
