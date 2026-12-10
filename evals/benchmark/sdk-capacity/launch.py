"""Run SDK shards on the same host. Each shard gets a disjoint logical CPU set."""
import argparse
from contextlib import ExitStack
import json
import os
from pathlib import Path
import subprocess
import time
import uuid

from aggregate import aggregate


def launch(driver, output, cpu_sets, *, rate, seconds, concurrency, warmup, queues,
           endpoint="127.0.0.1:7933", domain="benchmark", sticky=False, payload=1024,
           minimum_rate=None, max_lag=None):
    output.mkdir(parents=True)
    if not cpu_sets or not all(cpu_sets):
        raise ValueError("every shard needs a CPU")
    all_cpus = set().union(*cpu_sets)
    if sum(map(len, cpu_sets)) != len(all_cpus) or not all_cpus <= os.sched_getaffinity(0):
        raise ValueError("client CPU sets must be disjoint and available")
    prefix = f"benchmark-{uuid.uuid4()}"
    barrier = output / "arrival-epoch"
    paths = []
    processes = []
    with ExitStack() as cleanup:
        for index, cpus in enumerate(cpu_sets):
            affinity = ",".join(map(str, sorted(cpus)))
            ready = output / f"shard-{index}.ready"
            ledger = output / f"shard-{index}.json"
            task_list = f"{prefix}-{index}" if queues == "unique" else prefix
            command = [
                "taskset", "-c", affinity, str(driver), "capacity",
                "-endpoint", endpoint, "-domain", domain, "-task-list", task_list,
                "-shard", str(index), "-shards", str(len(cpu_sets)),
                "-rate", str(rate), "-duration", f"{seconds}s", "-warmup", str(warmup),
                "-concurrency", str(concurrency), "-payload-bytes", str(payload),
                f"-sticky={str(sticky).lower()}",
                "-ready", str(ready), "-barrier", str(barrier), "-output", str(ledger),
            ]
            env = dict(os.environ, GOMAXPROCS=str(len(cpus)))
            log = cleanup.enter_context((output / f"shard-{index}.log").open("w"))
            process = subprocess.Popen(command, env=env, stdout=log, stderr=subprocess.STDOUT)
            cleanup.callback(stop, process)
            paths.append((ready, ledger))
            processes.append((process, cpus, command))
        (output / "commands.json").write_text(json.dumps([
            {"argv": command, "gomaxprocs": len(cpus)} for _, cpus, command in processes
        ], indent=2) + "\n")
        deadline = time.monotonic() + 125
        while not all(marker.exists() for marker, _ in paths):
            if any(p.poll() is not None for p, _, _ in processes) or time.monotonic() >= deadline:
                raise RuntimeError(f"warmup did not finish, see {output}")
            time.sleep(.05)
        for p, cpus, _ in processes:
            if os.sched_getaffinity(p.pid) != cpus:
                raise RuntimeError("unexpected client CPU affinity")
        epoch = time.time_ns() + 3_000_000_000
        pending = barrier.with_suffix(".tmp")
        pending.write_text(f"{epoch}\n")
        pending.replace(barrier)
        drain_deadline = time.monotonic() + seconds + 130
        exits = [p.wait(timeout=max(1, drain_deadline - time.monotonic())) for p, _, _ in processes]
        (output / "exit-codes.json").write_text(json.dumps(exits) + "\n")

    reports = [json.loads(path.read_text()) for _, path in paths]
    summary, tail = aggregate(reports, queues)
    if summary["window_start_ns"] != epoch:
        raise RuntimeError("ledger epoch does not match the launch file")
    selected = output / "tail-selection.json"
    selected.write_text(json.dumps(tail) + "\n")
    result = subprocess.run([
        str(driver), "capacity", "-endpoint", endpoint, "-domain", domain,
        "-audit", str(selected), "-output", str(output / "tail-history.json"),
    ], timeout=600)
    failures = []
    if any(exits) or summary["failed"] or summary["dropped"]:
        failures.append("SDK or generator failures")
    if result.returncode:
        failures.append("tail audit failed")
    if minimum_rate is not None and (summary["in_window_completion_per_s"] < minimum_rate
                                     or summary["middle_half_completion_per_s"] < minimum_rate):
        failures.append("durable completion rate below minimum")
    lag = summary["generator_lag_ms"]["p99"]
    if max_lag is not None and (lag is None or lag > max_lag):
        failures.append("generator lag exceeds limit")
    summary["minimum_completion_per_s"] = minimum_rate
    summary["max_generator_p99_ms"] = max_lag
    summary["qualification_errors"] = failures
    (output / "summary.json").write_text(json.dumps(summary, indent=2) + "\n")
    if failures:
        raise RuntimeError(f"{output}: {', '.join(failures)}")
    return summary


def stop(process):
    if process.poll() is None:
        process.kill()
        process.wait()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--driver", type=Path, required=True)
    parser.add_argument("--out", type=Path, required=True)
    parser.add_argument("--cpus", required=True, help="semicolon-separated client CPU sets, e.g. '2,3;4,5'")
    parser.add_argument("--queues", choices=["unique", "shared"], default="unique")
    parser.add_argument("--rate", type=int, required=True)
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--concurrency", type=int, default=128)
    parser.add_argument("--warmup", type=int, default=200, help="workflows per client shard")
    parser.add_argument("--endpoint", default="127.0.0.1:7933")
    parser.add_argument("--domain", default="benchmark")
    parser.add_argument("--sticky", action="store_true")
    parser.add_argument("--payload", type=int, default=1024)
    parser.add_argument("--minimum-rate", type=float)
    parser.add_argument("--max-generator-p99-ms", type=float)
    args = parser.parse_args()
    cpus = [{int(cpu) for cpu in shard.split(",")} for shard in args.cpus.split(";")]
    launch(args.driver.resolve(), args.out.resolve(), cpus, rate=args.rate, seconds=args.seconds,
           concurrency=args.concurrency, warmup=args.warmup, queues=args.queues,
           endpoint=args.endpoint, domain=args.domain, sticky=args.sticky, payload=args.payload,
           minimum_rate=args.minimum_rate, max_lag=args.max_generator_p99_ms)


if __name__ == "__main__":
    main()
