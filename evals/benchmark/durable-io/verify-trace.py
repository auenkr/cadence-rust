"""Verify operation and startup syscalls in the unmeasured trace."""
import re
import sys
from pathlib import Path

lines = Path(sys.argv[1]).read_text().splitlines()
for mode, expected_syncs in (("fdatasync", 3), ("odsync", 1)):
    journal = f"/trace-{mode}"
    opened = [line for line in lines if "openat(" in line and f'{journal}"' in line]
    assert len(opened) == 1, opened
    assert ("O_DSYNC" in opened[0]) == (mode == "odsync"), opened
    # A <... resumed> line may hold the return value when another thread
    # made a syscall between entry and return.
    writes = [
        line for line in lines
        if f"{journal}>" in line and re.search(r"pwrite64\(.*4096, (0|4096)\)", line)
    ]
    assert len(writes) == 2, writes
    assert [int(line.split("4096, ")[-1].split(")")[0]) for line in writes] == [0, 4096], writes
    syncs = [line for line in lines if f"{journal}>" in line and "fdatasync(" in line]
    assert len(syncs) == expected_syncs, syncs
    print(f"{mode}: 2 x 4096-byte pwrite64, {len(syncs)} fdatasync including 1 startup sync")
