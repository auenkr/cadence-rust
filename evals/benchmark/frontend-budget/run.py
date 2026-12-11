#!/usr/bin/env python3
"""Compare JSON and typed decision completions over the same inline peers."""
import contextlib
import json
import os
from pathlib import Path
import socket
import statistics
import subprocess
import sys
import time

ROOT = Path(__file__).resolve().parents[3]
FIXTURE = ROOT / "rust/crates/cadence-frontend/tests/fixtures/echo-history.json"
COUNT = 20_000
CONCURRENCY = 128
EXPECTED = COUNT // 1000 * 7078
ARMS = [("socket", "typed"), ("socket", "typed-request"),
        ("dispatch", "typed"), ("dispatch", "typed-request")]


def chosen_cpus():
    groups = {}
    for cpu in sorted(os.sched_getaffinity(0)):
        path = Path(f"/sys/devices/system/cpu/cpu{cpu}/topology")
        core = tuple((path / field).read_text() for field in ("physical_package_id", "core_id"))
        groups.setdefault(core, []).append(cpu)
    cpus = [row[0] for row in groups.values()]
    if len(cpus) >= 4:
        return cpus[:2], cpus[2:4]
    if len(cpus) >= 2 and all(len(row) >= 2 for row in list(groups.values())[:2]):
        # Reserve separate physical cores even when each pair is SMT siblings.
        return list(groups.values())[0], list(groups.values())[1]
    raise RuntimeError(f"need two server and two driver logical CPUs: {groups}")


def wait_for(condition, *processes, seconds=180):
    until = time.monotonic() + seconds
    while time.monotonic() < until:
        for process in processes:
            if process.poll() not in (None, 0):
                raise RuntimeError(f"process {process.pid} exited {process.returncode}")
        value = condition()
        if value is not None:
            return value
        time.sleep(0.002)
    raise TimeoutError(f"missing condition after {seconds}s")


def read_when_ready(path, parse):
    try:
        return parse(path.read_text())
    except (FileNotFoundError, ValueError):
        return None


def bind_ready(port):
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=0.1):
            return True
    except OSError:
        return None


def cpu_sample(process, cores):
    stat = Path(f"/proc/{process.pid}/stat").read_text().rsplit(")", 1)[1].split()
    per_cpu = {}
    for line in Path("/proc/stat").read_text().splitlines():
        fields = line.split()
        if fields[0] in {f"cpu{cpu}" for cpu in cores}:
            per_cpu[fields[0]] = [int(v) for v in fields[1:9]]
    return {
        "wall_ns": time.monotonic_ns(),
        "process_user_ticks": int(stat[11]),
        "process_system_ticks": int(stat[12]),
        "cpu_ticks": per_cpu,
    }


def cpu_result(start, end):
    tick_ms = 1000 / os.sysconf("SC_CLK_TCK")
    user = (end["process_user_ticks"] - start["process_user_ticks"]) * tick_ms
    system = (end["process_system_ticks"] - start["process_system_ticks"]) * tick_ms
    wall = (end["wall_ns"] - start["wall_ns"]) / 1e9
    # Per-CPU IRQ/softIRQ ticks are a cross-check. They can also include host
    # activity, so keep them separate from process CPU.
    irq = sum(sum(end["cpu_ticks"][cpu][5:7]) - sum(initial[5:7])
              for cpu, initial in start["cpu_ticks"].items()) * tick_ms
    busy = sum(
        sum(end["cpu_ticks"][cpu][i] - initial[i] for i in (0, 1, 2, 5, 6))
        for cpu, initial in start["cpu_ticks"].items()
    ) * tick_ms
    return {
        "user_cpu_ms_per_echo": user / COUNT,
        "system_cpu_ms_per_echo": system / COUNT,
        "cpu_ms_per_echo": (user + system) / COUNT,
        "server_cpu_irq_ms_per_echo": irq / COUNT,
        "server_cpu_busy_ms_per_echo": busy / COUNT,
        "wall_seconds": wall,
        "fixture_echoes_per_second": COUNT / wall,
    }


def pin(cpus, *argv):
    return ["taskset", "-c", ",".join(map(str, cpus)), *map(str, argv)]


@contextlib.contextmanager
def child(cpus, argv, log, **env):
    with log.open("w") as output:
        proc = subprocess.Popen(pin(cpus, *argv), stdin=subprocess.PIPE, stdout=output,
                                stderr=subprocess.STDOUT, env=os.environ | env, text=True)
        try:
            yield proc
        finally:
            if proc.poll() is None:
                proc.terminate()
                try:
                    proc.wait(5)
                except subprocess.TimeoutExpired:
                    proc.kill()
                    proc.wait()


def test_args(binary, case):
    return [binary, case, "--ignored", "--nocapture", "--test-threads=1"]


def stats(server, path):
    server.stdin.write(f"{path}\n")
    server.stdin.flush()
    return wait_for(lambda: read_when_ready(path, json.loads), server, seconds=10)


def verify_socket(binary, sdk, server, root, clients, peer):
    before = stats(server, root / "before-verification.json")
    with (root / "verify.log").open("w") as log:
        subprocess.run(pin(clients, *test_args(binary, "frontend_budget_verify_socket")),
                       check=True, timeout=30, stdout=log, stderr=subprocess.STDOUT,
                       env=os.environ | {"FRONTEND_BUDGET_WIRE": str(root / "wire.json")})
        subprocess.run(pin(clients, sdk, "-fixture", FIXTURE, "-history-out", root / "sdk-history.json"),
                       check=True, timeout=30, stdout=log, stderr=subprocess.STDOUT)
    after = stats(server, root / "after-verification.json")
    # Base 23 calls, two empty polls, one returned decision, and a paged
    # history lookup. Continuation pages use the captured persistence cursor.
    assert after["calls"] - before["calls"] == 27, (before, after)
    assert after["verified_completions"] - before["verified_completions"] == 5, (before, after)
    with child(clients, test_args(binary, "frontend_budget_cancel_poll"), root / "cancel.log",
               FRONTEND_BUDGET_OUT=str(root)) as client:
        for attempt in range(50):
            pending = stats(server, root / f"poll-{attempt}.json")
            if pending["pending_polls"] == 1:
                break
            time.sleep(0.02)
        else:
            raise RuntimeError(f"{peer} peer did not get the poll")
        (root / "cancel").touch()
        assert client.wait(5) == 0
    for attempt in range(50):
        done = stats(server, root / f"cancel-{attempt}.json")
        if done["pending_polls"] == 0 and done["cancelled_polls"] == 1:
            break
        time.sleep(0.02)
    else:
        raise RuntimeError(f"{peer} peer leaked the poll or missed cancellation: {done}")
    for temporary in [*root.glob("poll-*.json"), *root.glob("cancel-*.json")]:
        temporary.unlink()
    (root / "cancellation-policy.json").write_text(json.dumps({"pending": pending, "done": done}))


def measure(binary, sdk, plan, root, ingress, handler, servers, clients):
    root.mkdir()
    peer = "direct"
    extra = dict(FRONTEND_BUDGET_OUT=str(root), FRONTEND_BUDGET_PEER=peer,
                 FRONTEND_BUDGET_HANDLER=handler,
                 FRONTEND_BUDGET_COUNT=str(COUNT), FRONTEND_BUDGET_CONCURRENCY=str(CONCURRENCY))
    if ingress == "dispatch":
        with child(servers, test_args(binary, "frontend_budget_dispatch"), root / "server.log", **extra) as process:
            start, end, calls = measure_interval(root, process, process, servers)
            (root / "stop").touch()
            assert process.wait(10) == 0
    else:
        with child(servers, test_args(binary, "frontend_budget_server"), root / "server.log", **extra) as process:
            wait_for(lambda: bind_ready(17933), process, seconds=30)
            if peer == "grpc":
                wait_for(lambda: bind_ready(17834), process, seconds=30)
            with child(clients, [sdk, "-plan", plan, "-out", root, "-count", str(COUNT),
                                 "-concurrency", str(CONCURRENCY)], root / "client.log") as driver:
                wait_for(lambda: True if (root / "ready").exists() else None, process, driver)
                prior = stats(process, root / "before.json")
                start, end, calls = measure_interval(root, process, driver, servers)
                after = stats(process, root / "after.json")
                assert after["calls"] - prior["calls"] == EXPECTED, (prior, after)
                assert driver.wait(10) == 0
    assert calls == EXPECTED, calls
    for log in root.glob("*.log"):
        assert "panicked at" not in log.read_text(), log
    return {"ingress": ingress, "peer": peer, "handler": handler, "calls": calls, "echoes": COUNT,
            "start": start, "end": end, **cpu_result(start, end)}


def measure_interval(root, server, driver, cpus):
    wait_for(lambda: True if (root / "ready").exists() else None, server, driver)
    start = cpu_sample(server, cpus)
    (root / "go").touch()
    calls = wait_for(lambda: read_when_ready(root / "result", int), server, driver)
    end = cpu_sample(server, cpus)
    return start, end, calls


def main(binary, sdk, root):
    servers, clients = chosen_cpus()
    os.sched_setaffinity(0, clients)
    plan = root / "plan.json"
    subprocess.run(pin(clients, *test_args(binary, "frontend_budget_export_plan")), check=True,
                   env=os.environ | {"FRONTEND_BUDGET_PLAN": str(plan)})
    for handler in ("typed", "typed-request"):
        verification = root / f"verify-{handler}"
        verification.mkdir()
        with child(servers, test_args(binary, "frontend_budget_server"),
                   verification / "server.log", FRONTEND_BUDGET_PEER="direct",
                   FRONTEND_BUDGET_HANDLER=handler, FRONTEND_BUDGET_VERIFY_COMPLETION="1") as process:
            wait_for(lambda: bind_ready(17933), process, seconds=30)
            verify_socket(binary, sdk, process, verification, clients, "direct")
    for name in ("wire.json", "sdk-history.json"):
        lhs = json.loads((root / "verify-typed" / name).read_text())
        rhs = json.loads((root / "verify-typed-request" / name).read_text())
        if name == "wire.json":
            assert len(lhs) == len(rhs), (lhs, rhs)
            for left, right in zip(lhs, rhs):
                assert left == right, (left, right)
        else:
            assert lhs == rhs, name
    cells = []
    for repeat, order in enumerate(([0, 1, 2, 3], [3, 2, 1, 0], [2, 3, 1, 0], [1, 0, 3, 2])):
        for position in order:
            ingress, handler = ARMS[position]
            label = f"{repeat}-{ingress}-{handler}"
            print(label, flush=True)
            row = measure(binary, sdk, plan, root / label, ingress, handler,
                          servers, clients)
            cells.append(dict(row, repeat=repeat))
            (root / "cells.json").write_text(json.dumps(cells, indent=2))
    medians = {
        f"{ingress}-{handler}": statistics.median(
            r["cpu_ms_per_echo"] for r in cells if (r["ingress"], r["handler"]) == (ingress, handler)
        )
        for ingress, handler in ARMS
    }
    deltas = []
    for repeat in range(4):
        socket_control, socket_request, dispatch_control, dispatch_request = [
            next(r["cpu_ms_per_echo"] for r in cells if (r["repeat"], r["ingress"], r["handler"])
                 == (repeat, ingress, handler))
            for ingress, handler in ARMS
        ]
        deltas.append({"socket_saved": socket_control - socket_request,
                       "dispatch_saved": dispatch_control - dispatch_request})
    (root / "summary.json").write_text(json.dumps({
        "server_cpus": servers, "driver_cpus": clients, "concurrency": CONCURRENCY,
        "target_cpu_ms_per_echo": 2000 / 3899, "durable": False,
        "peer": "direct",
        "reference_counts_per_thousand": {"local": 922, "matching": 78, "public_and_peer_calls": 7078},
        "typed_completion_requests_per_echo": 2,
        "typed_responses_per_echo": {
            "PollForDecisionTask": 2, "RespondDecisionTaskCompleted": 2, "GetWorkflowExecutionHistory": 1,
        },
        "median_cpu_ms_per_echo": medians,
        "paired_delta_cpu_ms_per_echo": deltas,
    }, indent=2) + "\n")


if __name__ == "__main__":
    main(*map(Path, sys.argv[1:]))
