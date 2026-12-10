"""Isolate the stack and SDK on disjoint hosted-runner logical CPUs."""
import json
import os
from pathlib import Path
import re
import shlex
import subprocess
import time


OUT = Path("out").resolve()
SERVICES = ("frontend", "matching", "history", "worker", "mysql")


def run(command, **kwargs):
    print(shlex.join(map(str, command)), flush=True)
    return subprocess.run(command, text=True, check=True, **kwargs)


def capture(command):
    return run(command, stdout=subprocess.PIPE).stdout.strip()


def wait(command, attempts, delay):
    for _ in range(attempts):
        try:
            run(command, timeout=10, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
            return
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError):
            time.sleep(delay)
    raise RuntimeError(f"never ready: {command!r}")


def stack_counters(compose):
    snapshots = {}
    for service in SERVICES:
        lines = capture(compose + ["exec", "-T", service, "cat", "/sys/fs/cgroup/cpu.stat"])
        snapshots[service] = {key: int(value) for key, value in (row.split() for row in lines.splitlines())}
    return snapshots


def probe():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need four disjoint logical CPUs")
    stack, clients = cpus[:2], cpus[2:4]
    stack_spec = ",".join(map(str, stack))
    override = OUT / "isolation.yml"
    override.write_text("services:\n" + "".join(
        f"  {svc}:\n    cpuset: '{stack_spec}'\n    mem_limit: 1400m\n"
        "    memswap_limit: 1400m\n    pids_limit: 2048\n"
        + ("    ports: !override ['127.0.0.1:7933:7933']\n" if svc == "frontend" else "")
        for svc in SERVICES if svc != "mysql") + f"  mysql:\n    cpuset: '{stack_spec}'\n")
    compose = ["docker", "compose", "-p", "sdk-capacity", "-f",
               "evals/e2e/docker-drop-in/docker-compose.split.yml", "-f", str(override)]
    cli = compose + ["exec", "-T", "frontend", "cadence", "--address", "127.0.0.1:7933",
                     "--domain", "benchmark", "domain"]
    summary = []
    try:
        run(compose + ["up", "-d"], timeout=480)
        wait(cli + ["register", "--rd", "1"], 60, 2)
        run(compose + ["config"], stdout=(OUT / "resolved-compose.yml").open("w"))
        for name, active_stack, active_clients, profile in (
            ("stack2-sdk2", stack, clients, False),
            ("stack2-sdk1", stack, clients[:1], False),
            ("stack1-sdk2", stack[:1], clients, False),
            ("stack2-sdk2-profile", stack, clients, True),
            ("stack2-sdk2-repeat", stack, clients, False),
        ):
            stack_affinity = ",".join(map(str, active_stack))
            client_affinity = ",".join(map(str, active_clients))
            ids = capture(compose + ["ps", "-q"]).splitlines()
            run(["docker", "update", "--cpuset-cpus", stack_affinity, *ids])
            identities = json.loads(capture(["docker", "inspect", *ids]))
            for item in identities:
                if item["HostConfig"]["CpusetCpus"] != stack_affinity:
                    raise RuntimeError("unexpected server CPU affinity")
            start, end, ready = [OUT / f"{name}.{suffix}" for suffix in ("start", "end", "ready")]
            output = OUT / f"{name}.json"
            log = OUT / f"{name}.log"
            env = dict(os.environ, GOMAXPROCS=str(len(active_clients)))
            if profile:
                env["SDK_CPU_PROFILE"] = str(OUT / f"{name}.pprof")
            command = ["taskset", "-c", client_affinity, str(OUT / "profiled"),
                       "-label", name, "-warmup", "200", "-requests", "4000",
                       "-concurrency", "128", "-output", str(output),
                       "-measurement-start-file", str(start), "-measurement-end-file", str(end),
                       "-collector-ready-file", str(ready)]
            print(shlex.join(command), flush=True)
            with log.open("w") as stream, subprocess.Popen(command, env=env, stdout=stream,
                                                           stderr=subprocess.STDOUT) as process:
                deadline = time.monotonic() + 420
                try:
                    while not start.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(.05)
                    status = Path(f"/proc/{process.pid}/status").read_text()
                    affinity = re.search(r"^Cpus_allowed_list:\s*(.+)$", status, re.M).group(1)
                    if set(os.sched_getaffinity(process.pid)) != set(active_clients):
                        raise RuntimeError("unexpected client CPU affinity")
                    before = stack_counters(compose)
                    ready.touch()
                    while not end.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(.05)
                    after = stack_counters(compose)
                    if process.wait(timeout=max(1, deadline - time.monotonic())):
                        raise RuntimeError(f"{name} failed; see {log}")
                finally:
                    if process.poll() is None:
                        process.kill()
            report = json.loads(output.read_text())
            cpu_ns = int(re.search(r"^measurement_cpu_ns=(\d+)$", log.read_text(), re.M).group(1))
            stack_delta = {svc: {key: value - before[svc][key] for key, value in stat.items()}
                           for svc, stat in after.items()}
            elapsed = report["elapsed_seconds"]
            summary.append({
                "name": name, "stack_affinity": stack_affinity, "client_affinity": affinity,
                "elapsed_s": elapsed, "success": report["successful"], "failed": report["failed"],
                "completion_per_s": report["successful_workflows_per_second"], "latency_ms": report["latency_ms"],
                "client_cpu_s": cpu_ns / 1e9, "client_cpu_ms_per_success": cpu_ns / 1e6 / report["successful"],
                "client_cpu_fraction": cpu_ns / 1e9 / elapsed / len(active_clients),
                "stack_cpu_fraction": sum(stat["usage_usec"] for stat in stack_delta.values())
                / 1e6 / elapsed / len(active_stack), "stack_cpu_delta": stack_delta,
            })
            (OUT / "probe-summary.json").write_text(json.dumps(summary, indent=2) + "\n")
            if profile:
                for mode in ("-top", "-top -cum"):
                    with (OUT / f"{name}{mode.replace(' ', '')}.txt").open("w") as stream:
                        run(["go", "tool", "pprof", *mode.split(), str(OUT / "profiled"),
                             str(OUT / f"{name}.pprof")], stdout=stream)
    finally:
        with (OUT / "stack.log").open("w") as stream:
            run(compose + ["logs", "--tail", "100"], stdout=stream, stderr=subprocess.STDOUT)
        run(compose + ["down", "-v", "--remove-orphans"])


if __name__ == "__main__":
    probe()
