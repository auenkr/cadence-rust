#!/usr/bin/env python3
"""Install test-only probes into the pinned native replay checkout."""
from pathlib import Path
import sys

root = Path(sys.argv[1]) / "rust/crates/cadence-history/src/wiring/assembly"
harness = root / "real_engine_harness.rs"
source = harness.read_text()
for marker, hook in [
    ("        let s = r.new_workflow_snapshot;", "create(&r)"),
    ("        let m = r.update_workflow_mutation;", "update(&r)"),
]:
    assert source.count(marker) == 1
    source = source.replace(
        marker, f"        super::history_replay::journal_export::{hook};\n{marker}", 1
    )
harness.write_text(source)
replay = root / "history_replay.rs"
with replay.open("a") as file:
    file.write('\n#[path = "journal_export.rs"]\npub(super) mod journal_export;\n')
