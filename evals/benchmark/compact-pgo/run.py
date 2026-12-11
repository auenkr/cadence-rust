#!/usr/bin/env python3
"""Add live ELF checks, process RSS and profile collection to the pinned SQLite gate."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import threading
from concurrent.futures import ThreadPoolExecutor


def read_rss(pids, ready, end, stop, cpus):
    os.sched_setaffinity(0, cpus)
    peaks = dict.fromkeys(pids, 0)
    total_peak = samples = 0
    while not stop.is_set() and not end.exists():
        if ready.exists():
            rss = {
                role: int(next(line for line in Path(f"/proc/{pid}/status").read_text().splitlines()
                               if line.startswith("VmRSS:")).split()[1]) * 1024
                for role, pid in pids.items()
            }
            peaks = {role: max(peaks[role], value) for role, value in rss.items()}
            total_peak = max(total_peak, sum(rss.values()))
            samples += 1
        stop.wait(0.1)
    return {"samples": samples, "peak_sum_rss_bytes": total_peak, "peak_role_rss_bytes": peaks}


def main():
    root = Path(sys.argv.pop(1)).resolve()
    spec = importlib.util.spec_from_file_location(
        "paired_run", root / "evals/e2e/frontend-gate/benchmark/paired-run.py")
    gate = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(gate)
    backend = gate.sql_backend_pair
    original_sqlite, original_check, original_run = backend.sqlite_environment, backend.check_sqlite, gate.run
    raw_dir = os.environ.get("PGO_RAW")
    live = {}

    def sqlite_environment(root, out, env, cpus, data, tag, run):
        arm_env = original_sqlite(root, out, env, cpus, data, tag, run)
        if raw_dir:
            raw = Path(raw_dir) / out.name / tag
            raw.mkdir(parents=True)
            raw.chmod(0o777)
            overlay = out / f"profile-{tag}.yaml"
            overlay.write_text("services:\n" + "".join(
                f"  {role}:\n    environment:\n"
                f"      LLVM_PROFILE_FILE: /compact-pgo/{role}-%m-%p.profraw\n"
                f"    volumes:\n      - {raw}:/compact-pgo\n"
                for role in backend.SERVICES))
            arm_env["COMPOSE_FILE"] += os.pathsep + str(overlay)
        return arm_env

    def check_sqlite(out, identities, tag, data, cpus, run, before=False, image_files="rust"):
        original_check(out, identities, tag, data, cpus, run, before, image_files)
        cell = tag if before else "-".join(tag.split("-")[:2])
        processes = {}
        expected = (out.parent / f"{image_files}-binary.sha256").read_text().split()[0]
        for role, identity in identities.items():
            container = identity["container_id"]
            # The server may be a child of the image entry point. Verify the
            # actual role executable, using Docker's host-side process IDs.
            top = subprocess.check_output(["docker", "top", container, "-eo", "pid,args"], text=True)
            binary = backend.BINARIES[role]
            candidates = [int(line.split()[0]) for line in top.splitlines()[1:]
                          if line.split()[1].endswith("/" + binary)]
            if len(candidates) != 1:
                raise RuntimeError(f"{tag} {role}: expected one live role ELF: {top}")
            pid, = candidates
            executable = subprocess.check_output(["sudo", "sha256sum", f"/proc/{pid}/exe"], text=True).split()[0]
            if executable != expected:
                raise RuntimeError(f"{tag} {role}: unexpected live SHA256 {executable}")
            status = Path(f"/proc/{pid}/status").read_text()
            namespace_pid = int(next(line.split()[-1] for line in status.splitlines() if line.startswith("NSpid:")))
            processes[role] = {"pid": pid, "namespace_pid": namespace_pid, "sha256": executable,
                               "container": container}
        if before:
            live[cell] = processes
        elif live[cell] != processes:
            raise RuntimeError(f"{tag}: changed live role process")
        (out / f"live-{tag}.json").write_text(json.dumps(processes, indent=2) + "\n")

    def run(args, name, env=None, timeout=None, check=True):
        if name.startswith("run-") and "-collector-ready-file" in args:
            tag = name.removeprefix("run-")
            cell = "-".join(tag.split("-")[:2])
            pids = {role: row["pid"] for role, row in live[cell].items()}
            _, cpus = backend.low_end_cpus()
            ready = Path(args[args.index("-collector-ready-file") + 1])
            end = Path(args[args.index("-measurement-end-file") + 1])
            stop = threading.Event()
            with ThreadPoolExecutor(max_workers=1) as pool:
                task = pool.submit(read_rss, pids, ready, end, stop, cpus)
                try:
                    result = original_run(args, name, env, timeout, check)
                finally:
                    stop.set()
                rss = task.result()
                if not rss["samples"]:
                    raise RuntimeError(f"{tag}: missing process RSS samples")
                (gate.OUT / f"rss-{tag}.json").write_text(json.dumps(rss, indent=2) + "\n")
                return result
        if raw_dir and name.startswith("down-after-"):
            cell = name.removeprefix("down-after-")
            processes = live[cell]
            original_run(["sudo", "kill", "-TERM", *(row["pid"] for row in processes.values())],
                         f"terminate-{cell}", env, timeout=10)
            for role, row in processes.items():
                container = row["container"]
                original_run(["docker", "wait", container], f"wait-{cell}-{role}", env, timeout=120)
                if (gate.OUT / f"wait-{cell}-{role}.log").read_text().strip() != "0":
                    raise RuntimeError(f"{cell}: {role} did not shut down cleanly")
                raw = Path(raw_dir) / gate.OUT.name / cell
                candidates = list(raw.glob(f"{role}-*-{row['namespace_pid']}.profraw"))
                if len(candidates) != 1 or not candidates[0].stat().st_size:
                    raise RuntimeError(f"{cell}: missing profile from {role} process")
        return original_run(args, name, env, timeout, check)

    backend.sqlite_environment = sqlite_environment
    backend.check_sqlite = check_sqlite
    gate.run = run
    gate.main()


if __name__ == "__main__":
    main()
