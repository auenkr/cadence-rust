"""Report Go Matching's regular Scanner and domain-wide sticky counter deltas."""

import re
import sys
from collections import Counter
from pathlib import Path

REGULAR = "cadence_sys_tl_scanner_tasklist_0"
STICKY = "__sticky__"
TYPES = ("activity", "decision")
METRICS = ("poll_timeouts_per_tl", "poll_success_per_tl")
SERIES = re.compile(r"(poll_(?:timeouts|success)_per_tl)(?:_total)?\{([^}]*)\}\s+(\S+)")


def read_counters(path):
    counters = Counter()
    for line in Path(path).read_text().splitlines():
        series = SERIES.match(line)
        if series:
            metric, labels, value = series.groups()
            tags = dict(re.findall(r'(\w+)="([^"]*)"', labels))
            queue, task_type = tags.get("tasklist"), tags.get("tasklistType")
            if tags.get("domain") == "cadence_system" and queue in (REGULAR, STICKY) and task_type in TYPES:
                counters[queue, task_type, metric] += int(float(value))
    return counters


def main(start_path, end_path=None):
    start = read_counters(start_path)
    if end_path is None:
        return int(any(start[REGULAR, task_type, METRICS[0]] <= 0 for task_type in TYPES))

    end = read_counters(end_path)
    print("queue\ttype\tmetric\tstart\tend\tdelta")
    for queue, scope in ((REGULAR, "scanner_regular"), (STICKY, "system_domain_sticky")):
        for task_type in TYPES:
            for metric in METRICS:
                key = queue, task_type, metric
                print(scope, task_type, metric, start[key], end[key], end[key] - start[key], sep="\t")

    for task_type in TYPES:
        timeouts = REGULAR, task_type, METRICS[0]
        matches = REGULAR, task_type, METRICS[1]
        if end[timeouts] <= start[timeouts] or end[matches] != start[matches]:
            print(f"Regular {task_type} sample requires timeout growth and zero task matches", file=sys.stderr)
            return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
