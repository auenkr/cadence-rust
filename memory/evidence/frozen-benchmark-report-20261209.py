#!/usr/bin/env python3
"""Verify the three frozen benchmark downloads and render their HTML and ledger."""
import argparse
from dataclasses import dataclass
import hashlib
from html import escape
import json
import math
from pathlib import Path
import re
from statistics import median
import sys
from zipfile import ZipFile

MEMORY = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(MEMORY.parent / "tests/benchmark"))
from verify_artifacts import verify

HEAD = "4c1c0b72405e9671200f344235df800824bad0fe"
SOURCES = {
    "head": HEAD,
    "go_tree": "1942827eba428917911824b8b701d0ff9861fb73",
    "rust_tree": "72ce4ad07d3ea8e40dc44f5780597f52ea8de761",
    "driver_tree": "1838abfd6a295b7693beae534ed3067246c025e5",
}
RUNS = {
    48231368648: ("A", (1, 16, 64), 5, True),
    48231372680: ("B", (1, 16, 64), 5, False),
    48231377278: ("C", (128,), 3, True),
}
SERVICES = ("frontend", "matching", "history", "worker")
ARMS = ("go", "rust")
DB = "mysql"
BENCH = "frontend-matching-paired-benchmark-echo"
REPO = "https://github.com/auenkr/cadence-rust"


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read(path):
    return json.loads(path.read_text())


def key_values(path, separator):
    return dict(tuple(part.strip() for part in line.split(separator, 1))
                for line in path.read_text().splitlines() if separator in line)


def hashes(path):
    result = {}
    for line in path.read_text().splitlines():
        digest, binary = line.split()
        require(re.fullmatch(r"[0-9a-f]{64}", digest) and binary not in result,
                f"{path.name}: malformed or duplicate SHA256 entry")
        result[binary] = digest
    return result


def caps(compose, service, database=False):
    config = re.search(rf"^  {service}:\s*\n((?:^    .*\n)+)", compose, re.M)
    require(config, f"missing resolved Compose config for {service}")
    limits = dict(re.findall(r'^    (cpus|mem_limit|memswap_limit|pids_limit): "?([\d.]+)"?$',
                             config[1], re.M))
    memory = str((1800 if database else 1400) * 2**20)
    require(limits == {"cpus": "1.5" if database else "1", "mem_limit": memory,
                       "memswap_limit": memory, "pids_limit": "2048"},
            f"{service}: unexpected resolved limits {limits}")
    if not database:
        require("      DB: mysql\n" in config[1] and "      MYSQL_SEEDS: mysql\n" in config[1],
                f"{service}: expected MySQL service configuration")
    else:
        require(not re.search(r"^    (command|entrypoint|volumes):", config[1], re.M),
                "unexpected MySQL Compose override")


def binary_evidence(root):
    go = hashes(root / "go-binary.sha256")
    rust = hashes(root / "rust-binary.sha256")
    drivers = hashes(root / "drivers.sha256")
    server = rust["target/release/cadence-server"]
    history = rust["target/release/cadence-history"]
    require(server == rust["/usr/local/bin/cadence-server-real"], "installed Rust server hash differs")
    require(history == rust["/usr/local/bin/cadence-history"], "installed Rust History hash differs")
    return {
        "Go server": go["/usr/local/bin/cadence-server"],
        "Rust Frontend / Matching": server,
        "Rust History": history,
        "Rust Worker (build record)": rust["target/release/cadence-worker"],
        "SDK driver": drivers["../../out/cadence-benchmark"],
        "CLI": drivers["../../out/cadence-cli"],
    }


def sample(out, rep, arm, concurrency, names):
    stem = f"{rep:02d}-{arm}-c{concurrency}"
    result = read(out / f"result-{stem}.json")
    results = {"label": arm, "concurrency": concurrency, "requests": 1000, "warmup": 10,
               "payload_bytes": 1024, "transport": "tchannel", "shape": "echo",
               "target_rate": 0, "sticky_execution": False, "successful": 1000, "failed": 0, "errors": []}
    require(all(result[key] == value for key, value in results.items()), f"{stem}: workload mismatch")
    rate = result["successful_workflows_per_second"]
    require(math.isclose(rate, 1000 / result["elapsed_seconds"]), f"{stem}: throughput mismatch")
    latency = sorted(result["successful_latency_samples_ms"])
    p95, p99 = (latency[int((len(latency) - 1) * p)] for p in (.95, .99))
    require(result["latency_ms"]["p95"] == p95 and result["latency_ms"]["p99"] == p99,
            f"{stem}: raw latency samples disagree with percentiles")
    resources = read(out / f"resources-{stem}.json")["containers"]
    extra = read(out / f"cgroup-extra-{stem}.json")
    usage = {}
    for service, name in names.items():
        quota = "150000 100000" if service == DB else "100000 100000"
        require(all(extra[when][name]["cpu_max"] == quota for when in ("before", "after")),
                f"{stem}: unexpected {service} cgroup CPU quota")
        delta = extra["delta"][name]
        usage[service] = {
            "cpu": resources[name]["cpu_seconds"] if name in resources else delta["usage_usec"] / 1e6,
            "cores": resources[name]["average_cpu_cores"] if name in resources
            else delta["usage_usec"] / 1e6 / result["elapsed_seconds"],
            "peak": resources[name]["peak_cgroup_memory_bytes"] / 2**20 if name in resources else None,
            "throttle": delta["throttled_usec"] / 1e6,
        }
    return {"rate": rate, "p95": p95, "p99": p99, "usage": usage}


def extract(download, run_id):
    label, loads, repetitions, fresh = RUNS[run_id]
    lane = download / str(run_id)
    meta = read(lane / "run.json")
    require(meta["databaseId"] == run_id and meta["headSha"] == HEAD and meta["status"] == "completed",
            f"{run_id}: incorrect GitHub run identity or incomplete run")
    root = lane / BENCH
    if meta["conclusion"] != "success":
        detail = (lane / "failure.txt").read_text().strip()
        require(detail, f"{run_id}: failed run requires a diagnostic in failure.txt")
        return {"id": run_id, "label": label, "fresh": fresh, "failure": detail,
                "conclusion": meta["conclusion"], "loads": loads}

    artifact, = (a for a in read(lane / "artifacts.json")["artifacts"] if a["name"] == BENCH)
    with (lane / "artifact.zip").open("rb") as archive:
        digest = "sha256:" + hashlib.file_digest(archive, "sha256").hexdigest()
        require(artifact["digest"] == digest and artifact["workflow_run"]["id"] == run_id
                and artifact["workflow_run"]["head_sha"] == HEAD,
                f"{run_id}: GitHub artifact hash or source mismatch")
        with ZipFile(archive) as zip_file:
            zip_file.extractall(root)
    for name in ("head-sha.txt", "source-head.txt"):
        require((root / name).read_text().strip() == HEAD, f"{run_id}: wrong {name}")
    for step in ("paired-runner", "artifact-verification"):
        require((root / f"{step}.exit").read_text().strip() == "0", f"{run_id}: {step} did not pass")
    official = read(root / "artifact-verification.json")
    require(official == verify(root, HEAD), f"{run_id}: local and hosted verification disagree")
    out = root / "paired-benchmark"
    source = key_values(out / "source.txt", "=")
    require(all(source[k] == v for k, v in SOURCES.items()), f"{run_id}: source tree mismatch")
    for arm in ARMS:
        require((root / f"{arm}-image.txt").read_text().split()[0] == source[f"{arm}_image"],
                f"{run_id}: {arm} image ID mismatch")
    host = read(out / "host.json")
    expected_host = {
        "runner_os": "Linux", "runner_arch": "X64",
        "requests": 1000, "warmup": 10, "payload_bytes": 1024, "shape": "echo",
        "sticky_execution": False, "target_rate": 0, "transport": "TChannel",
        "database": "mysql:8.0", "rust_services": sorted(SERVICES), "control_image": None,
        "concurrency": list(loads), "repetitions": repetitions, "cpu_profile_services": [],
        "sql_digest": False, "order": "alternates by repetition; each arm gets a new database",
        "service_images": {arm: {svc: f"cadence-{arm}:ci" for svc in SERVICES} for arm in ARMS},
    }
    require(all(host[k] == v for k, v in expected_host.items()), f"{run_id}: paired inputs mismatch")
    build_log = (root / "rust-image-build.log").read_text()
    require(("importing cache manifest from gha:" not in build_log) == fresh,
            f"{run_id}: build cache mode contradicts frozen dispatch")
    cargo_step = re.search(r"^(#\d+) .*\bcargo build --locked\b", build_log, re.M)[1]
    cargo_cached = bool(re.search(rf"^{cargo_step} CACHED\s*$", build_log, re.M))
    require(not (fresh and cargo_cached), f"{run_id}: fresh Cargo build was cached")
    cpu = key_values(root / "runner-cpu.txt", ":")
    machine = key_values(root / "machine-spec.md", ":")
    require(cpu["Model name"] == machine["- CPU model"], f"{run_id}: runner CPU mismatch")
    jobs = [item for item in meta["jobs"] if item["name"] == "paired-benchmark"]
    require(len(jobs) == 1 and jobs[0]["conclusion"] == "success", f"{run_id}: paired job failed")
    commands = read(out / "commands.json")
    actual_order = [event["name"][3:] for event in commands if event["name"].startswith("up-")]
    expected_order = [f"{rep:02d}-{arm}" for rep in range(repetitions)
                      for arm in (ARMS if rep % 2 == 0 else reversed(ARMS))]
    require(actual_order == expected_order, f"{run_id}: arm order did not alternate")

    data = {load: {arm: [] for arm in ARMS} for load in loads}
    databases = set()
    for rep in range(repetitions):
        for arm in ARMS:
            stem = f"{rep:02d}-{arm}"
            identities = read(out / f"identities-{stem}.json")
            compose = (out / f"compose-{stem}.yaml").read_text()
            names = {}
            for service in SERVICES:
                caps(compose, service)
                names[service] = identities[service]["container_name"]
                log = (out / f"process-{stem}-{service}.log").read_text()
                executable = "cadence-server"
                if arm == "rust":
                    binary = f"cadence-{service}" if service in ("history", "worker") else "cadence-server-real"
                    executable = f"/usr/local/bin/{binary}"
                require(re.search(rf"\s{executable}\s.*--services={service}(\s|$)", log),
                        f"{run_id}: {stem} {service} executable mismatch")
            caps(compose, DB, database=True)
            db = identities[DB]
            databases.add(db["Image"])
            names[DB] = db["Name"].lstrip("/")
            require(db["Args"] == ["mysqld"] and db["Path"] == "docker-entrypoint.sh",
                    f"{stem}: unexpected MySQL process options")
            require(any(m["Type"] == "volume" and m["RW"] and m["Destination"] == "/var/lib/mysql"
                        for m in db["Mounts"]), f"{stem}: expected fresh MySQL data volume")
            require(all(db["HostConfig"][key] == value for key, value in {
                "NanoCpus": 1500000000, "Memory": 1800 * 2**20, "MemorySwap": 1800 * 2**20,
                "PidsLimit": 2048,
            }.items()), f"{stem}: MySQL inspect limits differ from Compose")
            for load in loads:
                data[load][arm].append(sample(out, rep, arm, load, names))

    database, = databases
    return {"id": run_id, "label": label, "cpu": cpu["Model name"], "vcpus": machine["- nproc"],
            "ram": machine["- RAM"], "runner": machine["- Runner image"], "database": database,
            "loads": loads, "reps": repetitions, "fresh": fresh, "cached": cargo_cached,
            "binaries": binary_evidence(root), "source": source, "data": data,
            "artifact": artifact["id"], "digest": digest, "conclusion": meta["conclusion"],
            "job": jobs[0]["databaseId"]}


@dataclass(frozen=True)
class MetricPair:
    values: list[float | None]
    digits: int = 2
    higher_is_better: bool | None = None

    def labels(self, *, highlight=False):
        labels = [f"{value:.{self.digits}f}" if value is not None else "—" for value in self.values]
        go, rust = self.values
        if (highlight and self.higher_is_better is not None
                and go is not None and rust is not None and labels[0] != labels[1]):
            rust_is_better = rust > go if self.higher_is_better else rust < go
            best = int(rust_is_better)
            labels[best] = f'<strong class="best">{labels[best]}</strong>'
        return labels

    def __str__(self):
        return " / ".join(self.labels())


def values(arms, metric):
    return [[sample[metric] for sample in arms[arm]] for arm in ARMS]


def extent(series, digits=2):
    return f"{min(series):.{digits}f}–{max(series):.{digits}f}"


def medians(arms, metric):
    return [median(v) for v in values(arms, metric)]


def ratios(arms, metric):
    return [rust / go for go, rust in zip(*values(arms, metric))]


def resource(arms, arm, service, metric):
    scores = [sample["usage"][service][metric] for sample in arms[arm]]
    return median(scores) if scores[0] is not None else None


def success(rows):
    return [row for row in rows if "failure" not in row]


def run_url(run):
    return f"{REPO}/actions/runs/{run['id']}"


def result_rows(runs):
    for run in success(runs):
        for load, arms in run["data"].items():
            yield (
                run["label"], f"c{load}", MetricPair(medians(arms, "rate"), higher_is_better=True),
                MetricPair(medians(arms, "p95"), 1, higher_is_better=False),
                MetricPair(medians(arms, "p99"), 1, higher_is_better=False),
                f"{median(ratios(arms, 'rate')):.3f}×",
                extent(ratios(arms, "rate"), 3) + "×",
                f"{sum(r > 1 for r in ratios(arms, 'rate'))}/{run['reps']}",
            )


def variation_rows(runs):
    for run in success(runs):
        for load, arms in run["data"].items():
            ranges = [" / ".join(extent(series, digits) for series in values(arms, metric))
                      for metric, digits in (("rate", 2), ("p95", 1), ("p99", 1))]
            yield (run["label"], f"c{load}", *ranges, extent(ratios(arms, "p95"), 3) + "×",
                   extent(ratios(arms, "p99"), 3) + "×")


def cpu_rows(runs):
    for run in success(runs):
        for load, arms in run["data"].items():
            for service in ("history", "mysql", "frontend", "matching", "worker"):
                yield (run["label"], f"c{load}", service,
                       *(MetricPair([resource(arms, arm, service, metric) for arm in ARMS], digits,
                                    higher_is_better=False if metric in ("cpu", "peak") else None)
                         for metric, digits in (("cpu", 3), ("cores", 3), ("throttle", 3), ("peak", 1))))


def build_mode(run):
    if "failure" in run:
        return "Fresh requested" if run["fresh"] else "Cache-enabled requested"
    if run["fresh"]:
        return "Fresh (--no-cache)"
    return "Cache-enabled, compile step cached" if run["cached"] else "Cache-enabled, compile step ran"


def between_runners(runs):
    shared = [run for run in success(runs) if run["loads"] == (1, 16, 64)]
    if len(shared) != 2:
        return "Between-runner variation requires both c1/c16/c64 runs to pass."
    first, second = shared
    shifts = []
    for load in first["loads"]:
        left, right = (medians(run["data"][load], "rate") for run in shared)
        changes = [100 * (b / a - 1) for a, b in zip(left, right)]
        shifts.append(f"c{load} {changes[0]:+.1f}% Go and {changes[1]:+.1f}% Rust")
    differing = [name for name, digest in first["binaries"].items() if digest != second["binaries"][name]]
    hash_text = "All recorded binary SHA256s match between A and B."
    if differing:
        hash_text = "Recorded SHA256s differ for " + ", ".join(differing) + "."
    persistence = "The MySQL image ID matches." if first["database"] == second["database"] else "The MySQL image IDs differ."
    build = ("Both lanes compiled the Rust binary." if not second["cached"]
             else "Lane B reused the compiled Rust layer.")
    return (f"B versus A median throughput moved by {', '.join(shifts)}. {hash_text} {persistence} "
            f"{build} Each arm comparison is paired within one runner. "
            "The between-runner deltas include runner variability.")


def baseline_summary(runs):
    rows = [(median(values(arms, "rate")[1]), run["label"], load)
            for run in success(runs) for load, arms in run["data"].items()]
    if not rows:
        return "These runs supplied no verified throughput baseline."
    rate, label, load = max(rows)
    return (f"The highest observed Rust median was {rate:.2f} workflows/s at c{load} on lane {label}. "
            "Measure future optimizations against the frozen Rust control on the same runner and load.")


def runner_delta_rows(runs):
    left, right, *_ = runs
    if any("failure" in run for run in (left, right)):
        return
    for load in left["loads"]:
        changes = [[100 * (b / a - 1) for a, b in
                    zip(medians(left["data"][load], metric), medians(right["data"][load], metric))]
                   for metric in ("rate", "p95", "p99")]
        yield (f"c{load}", *(" / ".join(f"{v:+.1f}%" for v in change) for change in changes))


def c128_notes(runs):
    lane = next(run for run in runs if run["loads"] == (128,))
    if "failure" in lane:
        return (f"Lane C did not validate ({lane['conclusion']}). {lane['failure']} "
                "Server saturation remains undetermined. The same-runner SDK driver has its own 60 s "
                "workflow timeout and 120 s client context, and the harness has a 1,800 s process timeout. "
                "Those limits are separate from service and database cgroups.")
    arms = lane["data"][128]
    fresh = runs[0]
    binaries = ("Lane C matches lane A's binary SHA256s and MySQL image ID. "
                if "failure" not in fresh and lane["binaries"] == fresh["binaries"]
                and lane["database"] == fresh["database"] else "")
    repeat = runs[1]
    context = ""
    if "failure" not in repeat and lane["cpu"] == repeat["cpu"]:
        go64, rust64 = medians(repeat["data"][64], "rate")
        go128, rust128 = medians(arms, "rate")
        context = (f"Lanes B and C use the same CPU model on distinct runners. "
                   f"Rust medians were {rust64:.2f} at c64 and {rust128:.2f} at c128 workflows/s. "
                   f"Go medians were {go64:.2f} and {go128:.2f} workflows/s. ")
    return (f"All three c128 pairs completed. {quota_notes(arms)} "
            f"{binaries}{context}"
            "The SDK driver runs on the same host and its CPU was unmetered. For echo, it applies "
            "a 60 s workflow timeout and a 120 s client context. "
            "A single high-load point on a separate runner cannot establish the saturation curve "
            "or distinguish driver capacity from server limits.")


def quota_notes(arms):
    def closest(arm):
        fractions = {svc: resource(arms, arm, svc, "cores") / (1.5 if svc == DB else 1)
                     for svc in (*SERVICES, DB)}
        service = max(fractions, key=fractions.get)
        throttle = resource(arms, arm, service, "throttle")
        return f"{arm.title()} {service} ({fractions[service]:.0%} of quota, {throttle:.3f} s throttled)"

    return f"Closest to the CPU quota by arm were {closest('go')} and {closest('rust')}."


def c64_notes(runs):
    return " ".join(f"Lane {run['label']}, c64. {quota_notes(run['data'][64])}"
                    for run in success(runs) if 64 in run["loads"])


RESULT_HEAD = ("Lane", "Load", "wf/s Go / Rust", "p95 ms Go / Rust", "p99 ms Go / Rust",
               "Median paired R/G", "Paired R/G range", "Rust wins")
VARIATION_HEAD = ("Lane", "Load", "wf/s range Go / Rust", "p95 ms range Go / Rust",
                  "p99 ms range Go / Rust", "Paired p95 R/G range", "Paired p99 R/G range")
RUNNER_HEAD = ("Load", "wf/s Go / Rust", "p95 Go / Rust", "p99 Go / Rust")
CPU_HEAD = ("Lane", "Load", "Container", "CPU s/1,000 Go / Rust", "Avg cores Go / Rust",
            "Throttled s Go / Rust", "Peak MiB Go / Rust")
CPU_NOTE = ("CPU is the measured cgroup counter delta per 1,000 successes. MySQL CPU and throttling use "
            "the adjacent cgroup snapshots and its average cores use SDK elapsed time. Peak memory is the "
            "median sampled cgroup peak across repetitions (50 ms samples). MySQL was sampled only at "
            "the boundaries, so its peak memory is unavailable. Throttled seconds are cumulative cgroup time.")
HASH_NOTE = ("The workflow records installed hashes for Go, Rust Frontend/Matching and Rust History. "
             "Rust Worker has a build-record hash and its runtime process path and immutable image ID were "
             "verified. The artifact excludes the executables, so local verification checks the hosted records.")
METHOD = ("The Go SDK ran 1,000 measured closed-loop echo workflows per arm with 10 warmups, "
          "1 KiB payload, TChannel and sticky execution disabled. The four Cadence services were all Go "
          "or all Rust. Arms alternate order and each arm gets a fresh MySQL 8.0 data volume. "
          "Every service has 1 CPU and 1,400 MiB. MySQL has 1.5 CPUs and 1,800 MiB. "
          "Memory-plus-swap limits match memory limits, and all five containers use a 2,048 PID cap. "
          "The MySQL command uses image defaults. Successful-only timing includes workflow completion "
          "and payload verification.")
DEFINITION = ("Throughput and latency summaries are medians of per-repetition results. Paired ratios are computed within "
              "each repetition and their range shows observed variability. These runs define the "
              "frozen Rust throughput baseline for follow-up changes. Ratios against pinned Go "
              "describe an external comparison.")
SOURCE_NOTE = ("Go overlay tree `a0e933f966ecb3e995d736b320fccbba5d1fc258` is pinned by the "
               "frozen commit and applied by the workflow. The artifacts record the Go gitlink, "
               "Rust tree, benchmark driver tree and the checked-out commit.")
REPRO = ("Save `gh run view RUN --json databaseId,status,conclusion,headSha,jobs` as "
         "`RUN/run.json` and `gh api repos/auenkr/cadence-rust/actions/runs/RUN/artifacts` as "
         "`RUN/artifacts.json` under the download root. Download the named artifact ZIP with "
         "`gh api repos/auenkr/cadence-rust/actions/artifacts/ARTIFACT_ID/zip > RUN/artifact.zip`. "
         "The extractor verifies the archive digest before unpacking it. For a failed run, "
         "save the diagnostic to `RUN/failure.txt`. Run "
         "`python3 -B memory/evidence/frozen-benchmark-report-20261209.py DOWNLOAD_ROOT`.")


def md_table(headers, rows):
    return "\n".join("| " + " | ".join(str(cell).replace("|", "\\|") for cell in row) + " |"
                     for row in (headers, ("---",) * len(headers), *rows))


def html_table(headers, rows):
    def content(cell):
        if isinstance(cell, MetricPair):
            return " / ".join(cell.labels(highlight=True))
        return escape(str(cell))

    def row(cells, cell_tag):
        return "<tr>" + "".join(f"<{cell_tag}>{content(cell)}</{cell_tag}>" for cell in cells) + "</tr>"
    return ('<div class="tbl"><table><thead>' + row(headers, "th") + "</thead><tbody>"
            + "\n".join(row(cells, "td") for cells in rows) + "</tbody></table></div>")


def write_ledger(runs):
    body = [
        "# Cadence frozen post-port benchmark, 2026-12-09",
        f"Source commit `{HEAD}`.",
        baseline_summary(runs),
        METHOD,
        DEFINITION,
        "## Runs and verification",
    ]
    for run in runs:
        link = f"[{run['id']}]({run_url(run)})"
        if "failure" in run:
            body.append(f"- Lane {run['label']} · {build_mode(run)} · {run['conclusion']}. {run['failure']} {link}")
        else:
            count = len(run["loads"]) * run["reps"] * 1000
            body.append(f"- Lane {run['label']} · {run['cpu']}, {run['vcpus']} vCPU, {run['ram']} RAM · "
                        f"{run['runner']} · {build_mode(run)} · {run['conclusion']}, hosted and local evidence "
                        f"verification passed · {count:,} successes and zero errors in each arm. "
                        f"{link} · [Artifact {run['artifact']}]({run_url(run)}/artifacts/{run['artifact']}) "
                        f"(`{run['digest']}`).")
    body.extend([
        SOURCE_NOTE,
        md_table(("Input", "Git object"), [(k, f"`{v}`") for k, v in SOURCES.items() if k != "head"]),
        HASH_NOTE,
        md_table(("Lane", "Binary or image", "SHA256"), [
            (run["label"], name, f"`{digest}`")
            for run in success(runs)
            for name, digest in {**run["binaries"], "Go image": run["source"]["go_image"],
                                  "Rust image": run["source"]["rust_image"],
                                  "MySQL image": run["database"]}.items()
        ]),
        "## Throughput and completion latency",
        md_table(RESULT_HEAD, list(result_rows(runs))),
        md_table(VARIATION_HEAD, list(variation_rows(runs))),
        between_runners(runs),
        "Lane B versus lane A, change in each arm's medians",
        md_table(RUNNER_HEAD, list(runner_delta_rows(runs))),
        "## CPU, throttling and peak memory",
        CPU_NOTE,
        c64_notes(runs),
        md_table(CPU_HEAD, list(cpu_rows(runs))),
        "## c128",
        c128_notes(runs),
        "## Reproduce the report",
        REPRO,
    ])
    return "\n\n".join(body) + "\n"


STYLE = """
:root{--fg:var(--foreground,#18212b);--fg-muted:var(--muted-foreground,#576577);
--panel:var(--card,#fff);--line:var(--border,#d7dce3);
--go:var(--chart-1,#2878ae);--rust:var(--chart-2,#c05322);--mono:var(--font-mono,monospace)}
body{margin:0;color:var(--fg);font:15px/1.5 var(--font-sans,system-ui)}
.wrap{max-width:980px;margin:0 auto;padding-block:8px 32px;display:grid;gap:24px}
header,section{display:grid;gap:10px;min-width:0}
h1,h2,h3,p{margin:0} h1{font-size:1.65rem;line-height:1.15} h2{font-size:1.15rem} h3{font-size:.95rem}
p{max-width:80ch} a{color:var(--go)} summary{cursor:pointer;font-weight:600}
.meta,.legend{color:var(--fg-muted);font-size:.84rem} .meta{overflow-wrap:anywhere}
code{font-family:var(--mono);font-size:.88em}
.charts{display:grid;grid-template-columns:repeat(auto-fit,minmax(min(240px,100%),1fr));gap:12px}
.chart,.tbl{background:var(--panel);border:1px solid var(--line);border-radius:var(--radius,8px);min-width:0}
.chart{padding:14px}
.tbl{overflow-x:auto} table{border-collapse:collapse;width:100%;font-size:.8rem;font-variant-numeric:tabular-nums}
th,td{padding:7px 9px;text-align:right;border-bottom:1px solid var(--line);white-space:nowrap}
th:nth-child(-n+2),td:nth-child(-n+2){text-align:left}
th{font-size:.74rem;color:var(--fg-muted)}
.bar-grid{margin-top:8px;display:grid;grid-template-columns:auto 1fr auto;gap:5px 8px;align-items:center;
font-size:.82rem;font-variant-numeric:tabular-nums}
.track{display:block;background:var(--line);height:11px;border-radius:2px}
.bar{display:block;height:100%;border-radius:2px}
.go{background:var(--go)} .rust{background:var(--rust)}
.sw{display:inline-block;width:10px;height:10px;border-radius:2px;margin-inline:5px}
.best{color:#15462b;background:#e0f4e7;border-radius:3px;padding-inline:.2em;font-weight:750}
"""


def chart(run, metric, maximum):
    bars = []
    for load, arms in run["data"].items():
        comparison = MetricPair(medians(arms, metric), 1, higher_is_better=metric == "rate")
        for arm, value, label in zip(ARMS, comparison.values, comparison.labels(highlight=True)):
            bars.append(
                f'<span>c{load} {arm.title()}</span><span class="track" aria-hidden="true">'
                f'<span class="bar {arm}" style="width:{100*value/maximum:.1f}%"></span></span>'
                f'<span>{label}</span>'
            )
    return (f'<div class="chart"><h3>{run["label"]} · {escape(run["cpu"])}</h3>'
            f'<div class="meta">{run["reps"]} paired repetitions</div>'
            '<div class="bar-grid">' + "".join(bars) + "</div></div>")


def chart_group(runs, metric):
    passed = success(runs)
    if not passed:
        return ""
    maximum = max(median(arm) for run in passed for arms in run["data"].values()
                  for arm in values(arms, metric))
    return '<div class="charts">' + "".join(chart(run, metric, maximum) for run in passed) + "</div>"


def write_html(runs):
    evidence = []
    for run in runs:
        url = run_url(run)
        detail = f"Lane {run['label']} · {build_mode(run)} · {run['conclusion']}"
        if "failure" in run:
            evidence.append(f'<p>{escape(detail)}. {escape(run["failure"])} <a href="{url}">{run["id"]}</a></p>')
            continue
        count = len(run["loads"]) * run["reps"] * 1000
        detail += (f" · {run['cpu']}, {run['vcpus']} vCPU, {run['ram']} RAM · "
                   f"{count:,} successes per arm, zero errors · hosted and local verification passed.")
        evidence.append(f'<p>{escape(detail)} <a href="{url}">{run["id"]}</a> · '
                        f'<a href="{url}/artifacts/{run["artifact"]}">Artifact {run["artifact"]}</a></p>')
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<title>Cadence frozen Rust benchmark</title><style>{STYLE}</style></head>
<body><main class="wrap">
<header>
<h1>Cadence frozen Rust benchmark</h1>
<p><strong>{escape(baseline_summary(runs))}</strong></p>
<p>{escape(DEFINITION)}</p>
<p>{escape(METHOD)}</p>
<p class="meta">2026-12-09 · <code>{HEAD}</code></p>
<div class="legend"><span class="sw go"></span>Go <span class="sw rust"></span>Rust</div>
<p class="legend"><strong class="best">Bold</strong> marks the better value in each Go / Rust pair.
Higher throughput wins. Lower latency, CPU seconds per 1,000 workflows, and peak memory win.
Highlighting requires two measured values that differ at the displayed precision.</p>
</header>
<section><h2>Completed workflows per second</h2>
{chart_group(runs, "rate")}
<p>{escape(between_runners(runs))}</p></section>
<section><h2>Completion latency and paired variation</h2>
<p>p99 latency in milliseconds, with a common scale across lanes.</p>
{chart_group(runs, "p99")}
{html_table(RESULT_HEAD, list(result_rows(runs)))}
<details><summary>Throughput and tail latency ranges across repetitions</summary>
{html_table(VARIATION_HEAD, list(variation_rows(runs)))}</details>
<details><summary>Lane B versus lane A, change in medians</summary>
{html_table(RUNNER_HEAD, list(runner_delta_rows(runs)))}</details></section>
<section><h2>CPU and peak memory by container</h2>
<p>{escape(c64_notes(runs))}</p>
<p class="meta">{escape(CPU_NOTE)}</p>
{html_table(CPU_HEAD, list(cpu_rows(runs)))}</section>
<section><h2>c128 load</h2><p>{escape(c128_notes(runs))}</p></section>
<section><h2>Run evidence</h2>{"".join(evidence)}
<p class="meta">{escape(HASH_NOTE)} <a href="evidence/frozen-benchmark-20261209.md">SHA256s and reproduction steps</a></p>
</section>
</main></body></html>
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("download", type=Path)
    args = parser.parse_args()
    runs = [extract(args.download, run_id) for run_id in RUNS]
    (MEMORY / "benchmark-report-frozen-20261209.html").write_text(write_html(runs))
    (MEMORY / "evidence" / "frozen-benchmark-20261209.md").write_text(write_ledger(runs))


if __name__ == "__main__":
    main()
