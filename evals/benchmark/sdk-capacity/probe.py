"""Isolate the stack and SDK on disjoint hosted-runner logical CPUs."""
from contextlib import contextmanager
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
    last_error = ""
    for _ in range(attempts):
        try:
            run(command, timeout=10, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
            return
        except (subprocess.TimeoutExpired, subprocess.CalledProcessError) as error:
            last_error = error.stdout
            time.sleep(delay)
    raise RuntimeError(f"never ready: {command!r}: {last_error}")


def cgroup_paths(compose):
    paths = {}
    for service in SERVICES:
        container = capture(compose + ["ps", "-q", service])
        pid = capture(["docker", "inspect", "--format", "{{.State.Pid}}", container])
        value = Path(f"/proc/{pid}/cgroup").read_text().strip().removeprefix("0::/")
        paths[service] = Path("/sys/fs/cgroup") / value
    return paths


def stack_counters(paths):
    return {service: {key: int(value) for key, value in
                      (row.split() for row in (path / "cpu.stat").read_text().splitlines())}
            for service, path in paths.items()}


def isolated_cpus():
    cpus = sorted(os.sched_getaffinity(0))
    if len(cpus) < 4:
        raise RuntimeError("need four disjoint logical CPUs")
    return cpus[:2], cpus[2:4]


@contextmanager
def pinned_stack(stack, image, output):
    output.mkdir(parents=True, exist_ok=True)
    stack_spec = ",".join(map(str, stack))
    override = output / "isolation.yml"
    override.write_text("services:\n" + "".join(
        f"  {svc}:\n    cpuset: '{stack_spec}'\n    image: {image}\n    mem_limit: 1400m\n"
        "    memswap_limit: 1400m\n    pids_limit: 2048\n"
        + ("    ports: !override ['127.0.0.1:7933:7933']\n" if svc == "frontend" else "")
        for svc in SERVICES if svc != "mysql") + f"  mysql:\n    cpuset: '{stack_spec}'\n")
    compose = ["docker", "compose", "-p", "sdk-capacity", "-f",
               "evals/e2e/docker-drop-in/docker-compose.split.yml", "-f", str(override)]
    cli = compose + ["exec", "-T", "frontend", "cadence", "--address", "frontend:7833",
                     "--transport", "grpc", "--domain", "benchmark", "domain"]
    try:
        run(compose + ["up", "-d"], timeout=480)
        wait(cli + ["register", "--rd", "1"], 60, 2)
        with (output / "resolved-compose.yml").open("w") as resolved:
            run(compose + ["config"], stdout=resolved)
        ids = capture(compose + ["ps", "-q"]).splitlines()
        identities = json.loads(capture(["docker", "inspect", *ids]))
        for item in identities:
            if item["HostConfig"]["CpusetCpus"] != stack_spec:
                raise RuntimeError("unexpected server CPU affinity")
        (output / "stack-identities.json").write_text(json.dumps([
            {"service": item["Config"]["Labels"]["com.docker.compose.service"],
             "image": item["Config"]["Image"], "image_id": item["Image"],
             "affinity": item["HostConfig"]["CpusetCpus"]} for item in identities
        ], indent=2) + "\n")
        yield compose, ids
    finally:
        try:
            with (output / "stack.log").open("w") as stream:
                run(compose + ["logs", "--tail", "100"], stdout=stream, stderr=subprocess.STDOUT)
        finally:
            run(compose + ["down", "-v", "--remove-orphans"])


def probe():
    stack, clients = isolated_cpus()
    summary = []
    failed_cells = []
    with pinned_stack(stack, "cadence-go:ci", OUT) as (compose, ids):
        paths = cgroup_paths(compose)
        for name, active_stack, active_clients, profile in (
            ("stack2-sdk2", stack, clients, False),
            ("stack2-sdk1", stack, clients[:1], False),
            ("stack1-sdk2", stack[:1], clients, False),
            ("stack2-sdk2-profile", stack, clients, True),
            ("stack2-sdk2-repeat", stack, clients, False),
        ):
            stack_affinity = ",".join(map(str, active_stack))
            client_affinity = ",".join(map(str, active_clients))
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
                    before = stack_counters(paths)
                    ready.touch()
                    while not end.exists() and process.poll() is None and time.monotonic() < deadline:
                        time.sleep(.05)
                    after = stack_counters(paths)
                    driver_status = process.wait(timeout=max(1, deadline - time.monotonic()))
                finally:
                    if process.poll() is None:
                        process.kill()
            if driver_status:
                failed_cells.append(name)
            report = json.loads(output.read_text())
            cpu_ns = int(re.search(r"^measurement_cpu_ns=(\d+)$", log.read_text(), re.M).group(1))
            stack_delta = {svc: {key: value - before[svc][key] for key, value in stat.items()}
                           for svc, stat in after.items()}
            elapsed = report["elapsed_seconds"]
            summary.append({
                "name": name, "stack_affinity": stack_affinity, "client_affinity": affinity,
                "elapsed_s": elapsed, "success": report["successful"], "failed": report["failed"],
                "driver_exit": driver_status, "errors": report["errors"],
                "completion_per_s": report["successful_workflows_per_second"], "latency_ms": report["latency_ms"],
                "client_cpu_s": cpu_ns / 1e9,
                "client_cpu_ms_per_success": cpu_ns / 1e6 / report["successful"] if report["successful"] else None,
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
    if failed_cells:
        raise RuntimeError("failed saturation cells: " + ", ".join(failed_cells))


if __name__ == "__main__":
    probe()
