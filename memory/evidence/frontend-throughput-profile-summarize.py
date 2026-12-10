#!/usr/bin/env python3
"""Summarize inclusive symbol weights in the Frontend-only perf captures."""

import gzip
import sys
from collections import Counter
from pathlib import Path


GROUPS = {
    "TChannel call (including handlers)": ("tchannel::handle_call::",),
    "TChannel framing": (
        "tchannel::Call>::initial", "tchannel::Call>::chunks", "tchannel::response_frames",
        "tchannel::FrameReader>", "tchannel::write_frame",
    ),
    "Thrift wire decode (inbound call)": ("cadence_thrift::value::read_struct",),
    "Thrift wire encode (inbound call)": ("cadence_thrift::value::write_struct",),
    "Workflow args conversion to JSON": ("workflow_api::decode_req",),
    "Workflow result conversion from JSON": ("workflow_api::encode_resp",),
    "Header forwarding and context construction": (
        "header_forwarding::forward_for_current_call", "header_forwarding::forwarded_headers",
        "header_forwarding::apply_caller_type", "header_forwarding::apply_outbound",
        "production_hooks::context_from_headers", "CallerMetadata>::from_sdk_headers",
    ),
    "Admission, authorization, version checks": (
        "wrappers::ratelimited::", "wrappers::quota_policy::",
        "wrappers::accesscontrolled::", "wrappers::versioncheck::",
    ),
    "History RPC methods and typed codec": (
        "grpc_outbound::GrpcOutbound>::history", "cadence_proto::uber::cadence::history::v1::",
    ),
    "Shared outbound HTTP/2 connection": ("hyper::proto::h2::client::ConnTask",),
    "Frontend-side History branch read": ("cadence_persistence::history_reader::read_history_branch",),
    "Local schedule callback drop": ("drop_glue::<cadence_service_core::yarpc::dispatch_with_transport",),
}


def summarize(path):
    totals = Counter()
    total = 0
    open_text = gzip.open if path.suffix == ".gz" else open
    with open_text(path, "rt", encoding="utf-8") as stacks:
        for line in stacks:
            trace, _, value = line.rpartition(" ")
            weight = int(value)
            total += weight
            for name, symbols in GROUPS.items():
                if (name.endswith("(inbound call)") and "tchannel::handle_call::" not in trace):
                    continue
                if any(symbol in trace for symbol in symbols):
                    totals[name] += weight
    print(f"{path.name} | CPU-clock weight {total} ns")
    for name in GROUPS:
        print(f"{100 * totals[name] / total:5.2f}%  {name}")


if __name__ == "__main__":
    for filename in sys.argv[1:]:
        summarize(Path(filename))
