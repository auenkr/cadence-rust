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
            measurements.append((starts_at, ends_at, finished, defaultdict(Counter), defaultdict(set)))
        fields = ["frame.time_epoch", "ip.src", "ip.dst", "tcp.stream", "tcp.flags",
                  "tcp.dstport", "tcp.len", "http2.headers.path"]
        for row in capture_rows(self.capture, self.cpu_prefix, fields):
            epoch, src, dst, stream, flags, port, size, methods = row.rstrip("\n").split("\t")
            timestamp = float(epoch)
            for start, end, _, counts, connections in measurements:
                if not start <= timestamp <= end:
                    continue
                role = self.callers.get(src)
                if role is None:
                    role = self.callers[dst]
                    counts[role]["server_tcp_segments"] += 1
                    counts[role]["server_tcp_payload_bytes"] += int(size)
                    continue
                counts[role]["client_tcp_segments"] += 1
                counts[role]["client_tcp_payload_bytes"] += int(size)
                if port == "7834" and starts_connection(flags):
                    connections[role].add(stream)
                for method in methods.split(","):
                    if method.startswith("/uber.cadence.history.v1.HistoryAPI/"):
                        counts[role][method.rsplit("/", 1)[1]] += 1
        for (_, _, finished, counts, connections), (_, _, result) in zip(measurements, windows):
            tail = result.name.removeprefix("result-")
            for role in self.callers.values():
                counts[role]["tcp_connections_opened"] = len(connections[role])
            report = {"successful": finished, "observations": counts, "per_completion": {
                role: {name: count / finished for name, count in values.items()}
                for role, values in counts.items()
            } if finished else {}}
            (result.parent / f"history-wire-{tail}").write_text(json.dumps(report, indent=2) + "\n")
        self.capture.unlink()
