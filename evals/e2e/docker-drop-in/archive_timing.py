"""Correlate canary filestore timestamps without uploading workflow payloads."""

import csv
import json
from pathlib import Path
import sys


def timings(root):
    # Visibility names encode close time and the decimal run fingerprint.
    # History stems concatenate three fingerprints without separators.
    for history in sorted((root / "history").glob("*.history")):
        try:
            batches = json.loads(history.read_bytes())
            closed = int(batches[-1]["events"][-1]["timestamp"])
            elapsed = history.stat().st_mtime_ns - closed
        except (OSError, ValueError, KeyError, IndexError, TypeError):
            yield history.name, "", "", "", "unreadable"
            continue
        prefix = history.stem.split("_")[0]
        matches = [p for p in (root / "visibility").glob(f"*/{closed}_*.visibility")
                   if prefix.endswith(p.stem.split("_")[1])]
        if len(matches) != 1:
            yield history.name, closed, elapsed, "", "ambiguous" if matches else "missing"
        else:
            yield history.name, closed, elapsed, matches[0].stat().st_mtime_ns - closed, "paired"


if __name__ == "__main__":
    writer = csv.writer(sys.stdout)
    writer.writerow(["history_file", "close_ns", "history_delay_ns", "visibility_delay_ns", "status"])
    writer.writerows(timings(Path(sys.argv[1])))
