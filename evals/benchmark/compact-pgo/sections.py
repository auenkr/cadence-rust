#!/usr/bin/env python3
"""Attribute changes in installed ELF size to file-backed sections."""

import json
from pathlib import Path
import re
import sys


SECTION = re.compile(r"^\s*\[\s*(\d+)\]\s+(\S+)\s+(\S+)\s+\S+\s+\S+\s+(\w+)")


def package_sizes(package):
    sections = {}
    for line in (package / "sections.txt").read_text().splitlines():
        match = SECTION.match(line)
        if match and match[1] != "0" and match[3] != "NOBITS":
            name = match[2]
            if name in sections:
                raise ValueError(f"{package}: repeated section {name}")
            sections[name] = int(match[4], 16)
    if not {".text", ".rodata", ".eh_frame", ".gcc_except_table"} <= sections.keys():
        raise ValueError(f"{package}: incomplete section table")

    elf, archive = [int(line.split()[0]) for line in (package / "sizes.txt").read_text().splitlines()]
    overhead = elf - sum(sections.values())
    if overhead < 0:
        raise ValueError(f"{package}: file-backed sections exceed ELF size")
    return {"elf_bytes": elf, "archive_bytes": archive, "headers_and_padding": overhead, **sections}


def main(control, previous, candidate):
    arms = {
        "control": package_sizes(control),
        "previous_pgo": package_sizes(previous),
        "sized_pgo": package_sizes(candidate),
    }
    keys = sorted(set().union(*(sizes.keys() for sizes in arms.values())))
    report = {}
    for key in keys:
        values = {arm: sizes.get(key, 0) for arm, sizes in arms.items()}
        values["previous_minus_control"] = values["previous_pgo"] - values["control"]
        values["sized_minus_previous"] = values["sized_pgo"] - values["previous_pgo"]
        values["sized_minus_control"] = values["sized_pgo"] - values["control"]
        report[key] = values
    print(json.dumps(report, indent=2))


if __name__ == "__main__":
    main(*(Path(arg) for arg in sys.argv[1:]))
