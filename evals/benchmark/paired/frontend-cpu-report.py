#!/usr/bin/env python3
"""Attribute stock Frontend CPU stacks without assigning shared work to a route."""
from collections import Counter, defaultdict
import gzip
import json
from pathlib import Path
import re
import sys


ROUTES = {
    "StartWorkflowExecution": r"StartWorkflowExecution|start_workflow_(execution|request|response)",
    "GetWorkflowExecutionHistory": r"GetWorkflowExecutionHistory|get_workflow_execution_history",
    "PollForDecisionTask": r"PollForDecisionTask|poll_(?:for_)?decision(?:_task)?",
    "RespondDecisionTaskCompleted": (
        r"RespondDecisionTaskCompleted|respond_decision_(?:task_)?completed|decision_completed_request"
    ),
    "PollForActivityTask": r"PollForActivityTask|poll_(?:for_)?activity(?:_task)?",
    "RespondActivityTaskCompleted": (
        r"RespondActivityTaskCompleted|respond_activity_(?:task_)?completed"
    ),
}
ROUTES = {route: re.compile(pattern) for route, pattern in ROUTES.items()}

# First match wins. Match specialized inner stages ahead of outer handler/poll
# frames. Generic symbols are stage evidence only in their enclosing context.
STAGES = [
    ("branch read", r"cadence_persistence::history_reader::|HistoryAccess>::read_full_page"),
    ("adapter / conversion", (
        r"workflow_api::(?:decode_req|encode_resp)|cadence_proto::convert::|"
        r"grpc_outbound::(?:inner|\w+_request|\w+_response)\b|"
        r"workflow_backend::(?:typed|to_json)\b"
    )),
    ("owner routing", (
        r"MembershipResolver>::lookup|ServiceResolver>::lookup|Ringpop.*>::lookup|"
        r"::lookup_owner\b|::lookup_n\b|grpc_outbound::resolve_grpc_target|GrpcOutbound>::channel|"
        r"::(?:history|matching)_(?:owner|host|addr_for_\w+)\b|::history_workflow_id\b|"
        r"::workflow_id_to_history_shard\b|cadence_common::matching_lb::"
    )),
    ("public TChannel framing", (
        r"tchannel::(?:FrameReader|Call>::(?:initial|chunks)|response_frames|write_frame|read_frame)"
    )),
    ("caller context / policy / metrics", (
        r"header_forwarding::|production_hooks::context_from_headers|CallerMetadata>::from_sdk_headers|"
        r"cadence_frontend::wrappers::|augment_metric_tags|cadence_frontend::hop_trace::"
    )),
    ("internal RPC", (
        r"hyper::proto::h2::client::ConnTask|(?:^|[<:])h2::|tonic::(?:client|codec|transport::channel)::|"
        r"GrpcOutbound>::(?:history|matching|try_call)|"
        r"cadence_proto::uber::cadence::(?:matching|history)::v1::"
    )),
]
STAGES = [(stage, re.compile(pattern)) for stage, pattern in STAGES]
PUBLIC = "cadence_matching::tchannel::handle_call"
THRIFT = re.compile(r"cadence_thrift::value::(read|write)_struct")
JSON_SERDE = re.compile(
    r"^serde_json::(?:value|ser|de)::|^<serde_json::(?:value|ser|de)::.* as (?:serde|serde_core)::"
    r"|^<<cadence_api::.*>::(?:visit_map|visit_seq)::<&mut serde_json::value::de::"
)
HANDLER = re.compile(r"workflow_api::dispatch_thrift|HandlerApi>::call_with|dispatch_metered")
PROTOBUF = re.compile(r"prost::(?:encoding|message)::")
MUTABLE_STATE = re.compile(r"(?:Poll|Get)MutableState|(?:poll|get)_mutable_state")
ADAPTER_SITES = {
    "public request Thrift struct to typed JSON": re.compile(r"workflow_api::decode_req"),
    "JSON to public typed Thrift result": re.compile(r"workflow_api::encode_resp"),
    "internal gRPC bridge": re.compile(
        r"cadence_proto::convert::|grpc_outbound::(?:inner|\w+_request|\w+_response)\b"
    ),
    "typed workflow backend JSON": re.compile(r"workflow_backend::(?:typed|to_json)\b"),
}
HISTORY_JSON = re.compile(r"cadence_api::service_types::HistoryEvent as serde_core::de::Deserialize")
KERNEL = "([kernel.kallsyms])"
SOCKET = re.compile(r"\b(?:tcp_|inet_|sock_|__sys_(?:send|recv)|net_rx)")


def classify(frames):
    trace = "\n".join(frames)
    routes = {route for route, pattern in ROUTES.items() if pattern.search(trace)}
    route = next(iter(routes)) if len(routes) == 1 else "shared / unresolved"
    if not routes and MUTABLE_STATE.search(trace):
        route = "internal mutable-state call"

    if PUBLIC in trace and not HANDLER.search(trace):
        for frame in frames:
            wire = THRIFT.search(frame)
            if wire:
                return f"public Thrift {wire[1]}", route

    for stage, pattern in STAGES:
        if pattern.search(trace):
            return stage, route
        if stage == "adapter / conversion" and (
            any(JSON_SERDE.search(frame) for frame in frames)
            and (HANDLER.search(trace) or HISTORY_JSON.search(trace))
        ):
            return stage, route
        if stage == "internal RPC" and PROTOBUF.search(trace):
            return stage, route

    if HANDLER.search(trace) or PUBLIC in trace:
        return "other handler / dispatch", route
    if frames[0].endswith(KERNEL):
        kernel_trace = "\n".join(frame for frame in frames if frame.endswith(KERNEL))
        if SOCKET.search(kernel_trace):
            return "shared kernel socket work", route
        return "other kernel work", route
    return "other / runtime / unresolved", route


def read(path):
    return json.loads(path.read_text())


def profile(cell):
    sdk = read(cell / "sdk.json")
    resources = read(cell / "resources.json")
    completed = sdk["successful"]
    assert completed == sdk["requests"] and sdk["failed"] == 0
    assert sdk["transport"] == "tchannel" and not sdk["sticky_execution"]
    assert sdk["payload_bytes"] == 1024 and sdk["concurrency"] == 128
    roles = {}
    for role, before in resources["processes_before"].items():
        after = resources["processes_after"][role]
        ticks = sum(after[key] - before[key] for key in ("user_ticks", "system_ticks"))
        roles[role] = ticks * 1000 / resources["host_ticks_per_second"] / completed
    stack_cpu = resources["delta"]["usage_usec"] / 1000 / completed
    result = {
        "completed": completed,
        "throughput": sdk["successful_workflows_per_second"],
        "latency_ms": sdk["latency_ms"],
        "cpu_ms_per_completion": {"cgroup": stack_cpu, **roles},
        "two_cpu_ceiling_per_second": 2000 / stack_cpu,
        "cgroup_less_processes_cpu_ms_per_completion": stack_cpu - sum(roles.values()),
    }
    data = cell / "frontend-stacks.json.gz"
    if not data.exists():
        return result
    stages, routes, leaves = Counter(), Counter(), Counter()
    adapter_sites, quality = Counter(), Counter()
    route_stages = defaultdict(Counter)
    with gzip.open(data, "rt") as stream:
        for frames, weight in json.load(stream):
            stage, route = classify(frames)
            stages[stage] += weight
            routes[route] += weight
            route_stages[route][stage] += weight
            leaves[frames[0]] += weight
            if len(frames) == 1:
                quality["single_frame"] += weight
            if frames[0].endswith(KERNEL):
                quality["kernel_leaf"] += weight
            if stage == "adapter / conversion":
                trace = "\n".join(frames)
                matches = [site for site, pattern in ADAPTER_SITES.items() if pattern.search(trace)]
                site = matches[0] if len(matches) == 1 else "other / unresolved"
                if not matches and HISTORY_JSON.search(trace):
                    site = "history events deserialized from JSON, call site unresolved"
                adapter_sites[site] += weight
    samples = stages.total()
    sampled_cpu = samples * 2.5 / completed
    stage_cpu = {
        stage: weight / samples * roles["frontend"] for stage, weight in stages.items()
    }
    result.update(
        samples=samples,
        sampled_cpu_ms_per_completion=sampled_cpu,
        sampler_to_frontend_cpu_ratio=sampled_cpu / roles["frontend"],
        stack_quality_samples=quality,
        stages={
            stage: {
                "samples": weight,
                "frontend_cpu_share": weight / samples,
                "stack_cpu_share": weight / samples * roles["frontend"] / stack_cpu,
                "estimated_cpu_ms_per_completion": stage_cpu[stage],
                "two_cpu_ceiling_if_entire_stage_removed": 2000 / (stack_cpu - stage_cpu[stage]),
            }
            for stage, weight in stages.most_common()
        },
        routes=dict(routes.most_common()),
        route_stages=route_stages,
        adapter_sites={
            site: {"samples": weight, "estimated_cpu_ms_per_completion": weight / samples * roles["frontend"]}
            for site, weight in adapter_sites.most_common()
        },
        top_leaves=leaves.most_common(35),
        two_cpu_ceiling_if_entire_frontend_removed=2000 / (stack_cpu - roles["frontend"]),
    )
    return result


if __name__ == "__main__":
    cells = [Path(name) for name in sys.argv[1:]]
    print(json.dumps({cell.name: profile(cell) for cell in cells}, indent=2))
