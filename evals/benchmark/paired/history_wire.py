"""Summarize plaintext History HTTP/2 in a dedicated hosted diagnostic cell."""
from collections import Counter, defaultdict
from datetime import datetime
import json
import os
from pathlib import Path
import re
import subprocess
import time


def capture_rows(capture, cpu_prefix, fields):
    command = [*cpu_prefix, "tshark", "-r", "-", "-d", "tcp.port==7834,http2",
               "-T", "fields", *(flag for field in fields for flag in ("-e", field))]
    # The decoder can be confined even when the runner owns the capture.
    # Open it outside the decoder and stream it without exposing its path.
    with subprocess.Popen([*cpu_prefix, "cat", "--", str(capture)], stdout=subprocess.PIPE) as reader:
        with subprocess.Popen(command, stdin=reader.stdout, stdout=subprocess.PIPE, text=True) as rows:
            reader.stdout.close()
            yield from rows.stdout
            decoder_status = rows.wait()
        if reader.wait() or decoder_status:
            raise RuntimeError("tshark could not read and decode the History capture")


def starts_connection(flags):
    # TCP's initial SYN sets SYN (0x02) without ACK (0x10).
    return int(flags, 16) & 0x12 == 0x02


def milliseconds(values):
    if not values:
        return {"samples": 0}
    ordered = sorted(value * 1000 for value in values)
    return {
        "samples": len(ordered),
        **{f"p{p}": ordered[(len(ordered) * p + 99) // 100 - 1] for p in (50, 95, 99)},
    }


class HistoryWire:
    def __init__(self, identities, prefix, cpu_prefix):
        self.prefix = prefix
        self.capture = prefix.with_suffix(".pcap")
        self.log = prefix.with_suffix(".log")
        self.cpu_prefix = cpu_prefix
        ips = {}
        for role in ("frontend", "matching", "history"):
            container = identities[role]["container_id"]
            networks = subprocess.check_output(
                ["docker", "inspect", "-f", "{{json .NetworkSettings.Networks}}", container],
                text=True,
            )
            ips[role], = [network["IPAddress"] for network in json.loads(networks).values()]
        self.callers = {ips[role]: role for role in ("frontend", "matching")}
        pid = subprocess.check_output(
            ["docker", "inspect", "-f", "{{.State.Pid}}", identities["history"]["container_id"]],
            text=True,
        ).strip()
        peers = f"(host {ips['frontend']} or host {ips['matching']})"
        command = [
            "sudo", "-n", "nsenter", "-t", pid, "-n", *cpu_prefix, "tcpdump", "-i", "eth0",
            "-Z", os.environ["USER"], "-p", "-B", "8192", "-w", str(self.capture),
            f"tcp port 7834 and host {ips['history']} and {peers}",
        ]
        # tcpdump can open the capture as root before dropping privileges.
        # Keep the private file owned by the runner that will read it.
        self.capture.touch(mode=0o600, exist_ok=False)
        with self.log.open("w") as log:
            self.process = subprocess.Popen(command, stdout=log, stderr=log)
        try:
            # The capture must begin before the SDK opens measured streams.
            for _ in range(100):
                if "listening on" in self.log.read_text():
                    break
                if self.process.poll() is not None:
                    raise RuntimeError(self.log.read_text())
                time.sleep(0.05)
            else:
                raise RuntimeError("History wire capture did not become ready")
        except BaseException:
            self.close()
            raise

    def close(self):
        if self.process.poll() is None:
            subprocess.run(
                ["sudo", "-n", "pkill", "-INT", "-f",
                 r"^tcpdump .* -w " + re.escape(str(self.capture)) + " "],
                check=False,
            )
        self.process.wait(timeout=15)

    def summarize(self, windows):
        self.close()
        log = self.log.read_text()
        if self.process.returncode or not re.search(r"(?m)^0 packets dropped by kernel$", log):
            raise RuntimeError(f"History wire capture was incomplete: {log}")
        measurements = []
        for start, end, result in windows:
            starts_at = datetime.fromisoformat(Path(start).read_text()).timestamp()
            ends_at = datetime.fromisoformat(Path(end).read_text()).timestamp()
            finished = json.loads(result.read_text())["successful"]
            measurements.append((starts_at, ends_at, finished, defaultdict(Counter),
                                 defaultdict(set), defaultdict(Counter), defaultdict(list),
                                 defaultdict(dict), defaultdict(Counter)))
        fields = ["frame.time_epoch", "ip.src", "ip.dst", "tcp.stream", "tcp.flags",
                  "tcp.dstport", "tcp.len", "http2.headers.path", "http2.streamid",
                  "http2.headers.status"]
        for row in capture_rows(self.capture, self.cpu_prefix, fields):
            epoch, src, dst, link, flags, port, size, methods, streams, statuses = row.rstrip("\n").split("\t")
            timestamp = float(epoch)
            # A TCP segment may contain several HTTP/2 frames. Match timing
            # only when all stream-bearing frames identify the same stream.
            ids = set(streams.split(",")) - {"", "0"}
            stream = next(iter(ids)) if len(ids) == 1 else None
            for start, end, _, counts, connections, links, elapsed, pending, peak in measurements:
                if not start <= timestamp <= end:
                    continue
                role = self.callers.get(src)
                if role is None:
                    role = self.callers[dst]
                    counts[role]["server_tcp_segments"] += 1
                    counts[role]["server_tcp_payload_bytes"] += int(size)
                    if statuses and stream is not None:
                        requests = pending[role].get(link, {})
                        sent = requests.pop(stream, None)
                        if sent is not None:
                            elapsed[role].append(timestamp - sent)
                    continue
                counts[role]["client_tcp_segments"] += 1
                counts[role]["client_tcp_payload_bytes"] += int(size)
                if port == "7834" and starts_connection(flags):
                    connections[role].add(link)
                for method in methods.split(","):
                    if method.startswith("/uber.cadence.history.v1.HistoryAPI/"):
                        counts[role][method.rsplit("/", 1)[1]] += 1
                        links[role][link] += 1
                        if stream is not None:
                            requests = pending[role].setdefault(link, {})
                            requests[stream] = timestamp
                            peak[role][link] = max(peak[role][link], len(requests))
                        else:
                            counts[role]["ambiguous_request_headers"] += 1
        for measurement, (_, _, result) in zip(measurements, windows):
            start, end, finished, counts, connections, links, elapsed, pending, peak = measurement
            tail = result.name.removeprefix("result-")
            per_link = {}
            for role in self.callers.values():
                counts[role]["tcp_connections_opened"] = len(connections[role])
                counts[role]["tcp_connections_with_requests"] = len(links[role])
                ordered = sorted(links[role].values(), reverse=True)
                per_link[role] = {
                    "requests_per_second": sum(ordered) / (end - start),
                    "task_starts_per_second": sum(
                        counts[role][name] for name in ("RecordDecisionTaskStarted", "RecordActivityTaskStarted")
                    ) / (end - start),
                    "busiest_16_request_counts": ordered[:16],
                    "request_count_distribution": Counter(ordered),
                    "peak_observed_unanswered_streams_per_connection": max(peak[role].values(), default=0),
                    "timed_headers_without_observed_response": sum(
                        len(requests) for requests in pending[role].values()
                    ),
                    "request_to_first_response_headers_ms": milliseconds(elapsed[role]),
                }
            report = {"successful": finished, "observations": counts, "per_completion": {
                role: {name: count / finished for name, count in values.items()}
                for role, values in counts.items()
            } if finished else {}, "links": per_link}
            (result.parent / f"history-wire-{tail}").write_text(json.dumps(report, indent=2) + "\n")
            (result.parent / f"history-wire-{tail.removesuffix('.json')}.log").write_text(log)
        self.capture.unlink()
