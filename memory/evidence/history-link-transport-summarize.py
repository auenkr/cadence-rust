#!/usr/bin/env python3
"""Report inclusive CPU-clock groups and disjoint paired deltas for History-link evals."""

import argparse
from collections import Counter
import gzip
import json
from pathlib import Path
from statistics import median


HISTORY_PROTO = (
    "cadence_proto::uber::cadence::history::v1::",
    "cadence_proto::native::history::",
)
MATCHING_HISTORY = ("matching_history::", "matching_history_native")
FRONTEND_HISTORY = ("grpc_outbound::GrpcOutbound>::history", "cadence_frontend::history_client")
RPC_TRANSPORT = (
    "hyper::proto::h2::client::", "hyper::proto::h2::server::",
    "tonic::client::grpc::", "tonic::server::grpc::", "tonic::transport::channel::",
    "h2::", "tonic::codec::",
)
SCHEDULER = (
    "finish_task_switch", "try_to_wake_up", "futex_", "__schedule",
    "tokio::runtime::task::waker", "tokio::runtime::scheduler::multi_thread::worker::wake",
)
SOCKET = ("sock_sendmsg", "sock_recvmsg", "tcp_v4_connect", "tcp_v6_connect", "tcp_close",
          "tcp_sendmsg", "tcp_recvmsg", "inet_accept", "inet_stream_connect", "ip_queue_xmit",
          "net_rx_action", "net_tx_action", "veth_xmit", "tcp_cleanup_rbuf")
CODEC = ("prost::", "tonic::codec::")
ENCODE = ("::encode", "encoded_len")
DECODE = ("::decode", "::merge")


def includes(stack, symbols):
    return any(symbol in stack for symbol in symbols)


def stack_groups(role, trace):
    system = trace.rsplit(";", 1)[-1]
    history = includes(trace, HISTORY_PROTO)
    if role == "frontend":
        history |= includes(trace, FRONTEND_HISTORY)
    elif role == "matching":
        history |= includes(trace, MATCHING_HISTORY)
    h2_client = "hyper::proto::h2::client::" in trace
    h2_server = "hyper::proto::h2::server::" in trace
    transport = includes(trace, RPC_TRANSPORT)
    socket = includes(trace, SOCKET)
    scheduler = includes(system, SCHEDULER)
    codec = includes(trace, CODEC)
    return {
        "history_specific": history,
        "history_specific_transport": history and transport,
        "history_specific_encode": history and codec and includes(trace, ENCODE),
        "history_specific_decode": history and codec and includes(trace, DECODE),
        "shared_h2_client": h2_client,
        "shared_h2_server": h2_server,
        "shared_transport_with_socket": transport and socket,
        "shared_transport_with_scheduler_leaf": transport and scheduler,
        "all_socket": socket,
        "all_scheduler_leaf": scheduler,
    }


def summarize_stack(path, role, successful, cgroup_cpu_ms):
    totals = Counter()
    weight_ns = 0
    read_text = gzip.open if path.suffix == ".gz" else open
    with read_text(path, "rt", encoding="utf-8") as stacks:
        for line in stacks:
            trace, _, value = line.rpartition(" ")
            weight = int(value)
            weight_ns += weight
            for group, match in stack_groups(role, trace).items():
                totals[group] += weight if match else 0
    return {
        "sampled_cpu_ms_per_completion": weight_ns / 1e6 / successful,
        "cgroup_cpu_ms_per_completion": cgroup_cpu_ms,
        "inclusive_groups": {
            group: {"percent": 100 * weight / weight_ns,
                    "sampled_cpu_ms_per_completion": weight / 1e6 / successful}
            for group, weight in totals.items()
        },
    }


def run_summary(out, baseline, changed):
    cells = json.loads((out / "sql-backend-summary.json").read_text())
    paired = []
    for repetition in sorted({cell["repetition"] for cell in cells}):
        for concurrency in sorted({cell["concurrency"] for cell in cells}):
            pair = {cell["arm"]: cell for cell in cells
                    if cell["repetition"] == repetition and cell["concurrency"] == concurrency}
            a, b = pair[baseline], pair[changed]
            metrics = {}
            for field in ("full_workflows_per_second", "middle_half_workflows_per_second"):
                metrics[field] = b[field] / a[field] - 1
            for key in ("p50", "p95", "p99"):
                metrics[key] = b["latency_ms"][key] / a["latency_ms"][key] - 1
            for role in ("frontend", "history", "matching", "worker", "sdk"):
                metrics[f"cpu_{role}"] = b["cpu_s_per_1000"][role] / a["cpu_s_per_1000"][role] - 1
            if "process_rss_high_water_bytes" in a and "process_rss_high_water_bytes" in b:
                for role in ("frontend", "history", "matching", "worker"):
                    metrics[f"rss_{role}"] = (
                        b["process_rss_high_water_bytes"][role] / a["process_rss_high_water_bytes"][role] - 1)
            metrics["cpu_cluster"] = (
                sum(value for role, value in b["cpu_s_per_1000"].items() if role != "sdk") /
                sum(value for role, value in a["cpu_s_per_1000"].items() if role != "sdk") - 1)
            paired.append({"repetition": repetition, "concurrency": concurrency, "relative_changes": metrics})

    stacks = {}
    for cell in cells:
        for role in ("frontend", "history", "matching"):
            tag = f"{cell['repetition'] - 1:02d}-{cell['arm']}-c{cell['concurrency']}-{role}"
            files = list(out.glob(f"profile-{tag}.folded*"))
            if files:
                path, = files
                stacks[tag] = summarize_stack(path, role, cell["successful"], cell["cpu_s_per_1000"][role])
    return {
        "pairs": paired,
        "median_relative_change_by_concurrency": {
            concurrency: {
                name: median(pair["relative_changes"][name] for pair in paired
                             if pair["concurrency"] == concurrency)
                for name in paired[0]["relative_changes"]
            }
            for concurrency in sorted({pair["concurrency"] for pair in paired})
        },
        "cpu_profiles": stacks,
    }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("out", type=Path)
    parser.add_argument("baseline", choices=["unprofiled", "control"])
    parser.add_argument("changed", choices=["profiled", "candidate"])
    args = parser.parse_args()
    print(json.dumps(run_summary(args.out, args.baseline, args.changed), indent=2))
