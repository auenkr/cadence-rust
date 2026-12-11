"""Compare frozen and candidate SDK echo drivers on exact Go and Rust builds."""
import json
import os
import re
import subprocess
import uuid

from aggregate import quantiles_ns
from launch import launch
from probe import OUT, isolated_cpus, pinned_stack, run


def closed_loop(arm, clients, output):
    affinity = ",".join(map(str, clients))
    requests = 1200
    settings = ["-warmup", "200", "-concurrency", "32", "-requests", str(requests)]
    env = dict(os.environ, GOMAXPROCS=str(len(clients)))
    results = {}
    for driver in ("frozen", "profiled", "capacity"):
        path = output / f"{driver}.json"
        command = ["taskset", "-c", affinity, str(OUT / driver)]
        if driver == "capacity":
            command += ["capacity", "-task-list", f"benchmark-{uuid.uuid4()}"]
        else:
            command += ["-label", arm]
        log = output / f"{driver}.log"
        with log.open("w") as stream:
            run(command + settings + ["-output", str(path)], env=env, timeout=600,
                stdout=stream, stderr=subprocess.STDOUT)
        report = json.loads(path.read_text())
        if driver == "capacity":
            elapsed = (report["measured_to_ns"] - report["measured_from_ns"]) / 1e9
            rows = report["samples"]
            allowed = set()
            for part in report["cpu_status"].split(","):
                first, _, last = part.partition("-")
                allowed.update(range(int(first), int(last or first) + 1))
            if allowed != set(clients):
                raise RuntimeError("unexpected affinity")
            results[driver] = {
                "successful": len(rows), "failed": sum(bool(row.get("error")) for row in rows),
                "completion_per_s": len(rows) / elapsed, "elapsed_s": elapsed,
                "latency_ms": quantiles_ns(row["latency_ns"] for row in rows),
                "cpu_ms_per_workflow": report["cpu_ns"] / len(rows) / 1e6,
                "cpu_fraction": report["cpu_ns"] / 1e9 / elapsed / len(clients),
            }
        else:
            results[driver] = {
                "successful": report["successful"], "failed": report["failed"],
                "completion_per_s": report["successful_workflows_per_second"],
                "elapsed_s": report["elapsed_seconds"], "latency_ms": report["latency_ms"],
            }
            if driver == "profiled":
                cpu_ns = int(re.search(r"^measurement_cpu_ns=(\d+)$", log.read_text(), re.M).group(1))
                results[driver]["cpu_ms_per_workflow"] = cpu_ns / 1e6 / report["successful"]
                results[driver]["cpu_fraction"] = cpu_ns / 1e9 / report["elapsed_seconds"] / len(clients)
        if results[driver]["failed"] or results[driver]["successful"] != requests:
            raise RuntimeError(f"{arm} {driver}: incomplete SDK workload")
    return results


def main():
    output = OUT / "compatibility"
    output.mkdir()
    stack, clients = isolated_cpus()
    results = {}
    arms = {"go": "cadence-go:ci", "rust": "cadence-rust:ci"}
    for arm, image in arms.items():
        cell = output / arm
        with pinned_stack(stack, image, cell):
            results[arm] = {"closed": closed_loop(arm, clients, cell), "open": {}}
        (output / "summary.json").write_text(json.dumps(results, indent=2) + "\n")
    # Same offered load and client isolation for both deployments. Keep margin
    # below the slower frozen arm to exercise compatibility without overload.
    rate = max(1, int(min(r["closed"]["frozen"]["completion_per_s"] for r in results.values()) * .65))
    for arm, image in arms.items():
        cell = output / f"{arm}-paced"
        with pinned_stack(stack, image, cell):
            for policy in ("unique", "shared"):
                results[arm]["open"][policy] = launch(
                    OUT / "capacity", cell / policy, [{cpu} for cpu in clients],
                    rate=rate, seconds=20, concurrency=128, warmup=100, queues=policy,
                    minimum_rate=rate * .90, max_lag=20,
                )
                (output / "summary.json").write_text(json.dumps(results, indent=2) + "\n")


if __name__ == "__main__":
    main()
