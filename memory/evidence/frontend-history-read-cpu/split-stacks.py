#!/usr/bin/env python3
"""Partition Frontend branch-read CPU-clock stacks into disjoint symbol groups."""

import gzip
import sys
from collections import Counter
from pathlib import Path


READER = "cadence_persistence::history_reader::read_history_branch"
QUERY = "cadence_persistence::history_sql_sqlite::SqliteTx as"
NODE_STORE = "cadence_persistence::history_sqlite_stores::SqliteReadStore as"
HISTORY_BLOB = "cadence_thrift::history_blob::decode"
PAGING = "cadence_persistence::history_reader::read_branch_page"
FILTERING = "cadence_persistence::history_reader::store_read"


def summarize(path):
    count = Counter()
    opener = gzip.open if path.suffix == ".gz" else open
    with opener(path, "rt", encoding="utf-8") as stacks:
        for line in stacks:
            trace, _, value = line.rpartition(" ")
            weight = int(value)
            count["Frontend"] += weight
            frames = trace.split(";")
            if READER not in frames:
                continue
            count["Branch read"] += weight
            downstream = frames[frames.index(READER) + 1:]
            query = any(QUERY in frame and frame.endswith(">::query") for frame in downstream)
            if query:
                if any("::advance" in frame and "rusqlite::row::Rows" in frame for frame in downstream):
                    count["SQLite row advancement"] += weight
                    if "sqlite3_step" in downstream:
                        count["  SQLite sqlite3_step"] += weight
                else:
                    count["Other SQL query and column materialization"] += weight
            elif any(NODE_STORE in frame for frame in downstream):
                count["Store call and row conversion outside SQL query"] += weight
            elif any(HISTORY_BLOB in frame for frame in downstream):
                count["History blob decode"] += weight
                if any("History as cadence_thrift::value::FromThrift" in frame for frame in downstream):
                    count["  Typed event conversion"] += weight
                elif "cadence_thrift::value::read_struct" in downstream:
                    count["  Generic Thrift structure parsing"] += weight
                else:
                    count["  Other decoder samples"] += weight
            elif PAGING in downstream or FILTERING in downstream:
                count["Branch and store paging outside selector"] += weight
            else:
                count["Reader self and unattributed descendants"] += weight
    print(path.name)
    print(f"{'Group':49} {'CPU-ms':>10} {'% Frontend':>11} {'% Branch':>10}")
    for group in (
        "Frontend",
        "Branch read",
        "SQLite row advancement",
        "  SQLite sqlite3_step",
        "Other SQL query and column materialization",
        "Store call and row conversion outside SQL query",
        "History blob decode",
        "  Typed event conversion",
        "  Generic Thrift structure parsing",
        "  Other decoder samples",
        "Branch and store paging outside selector",
        "Reader self and unattributed descendants",
    ):
        branch_share = f'{100 * count[group] / count["Branch read"]:.2f}' if group != "Frontend" and count["Branch read"] else ""
        print(f'{group:49} {count[group] / 1e6:10.2f} {100 * count[group] / count["Frontend"]:11.2f} {branch_share:>10}'.rstrip())


if __name__ == "__main__":
    for filename in sys.argv[1:]:
        summarize(Path(filename))
