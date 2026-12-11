#!/usr/bin/env python3
"""Verify and compact downloaded hosted notifier-census archives."""
import hashlib
import json
from pathlib import Path
import sys
import zipfile

SDK_SHA256 = "e5960fed7e3d5289629f1b7867b619c8e06b80a1332e0dd07e327e8beb46b970"
REQUESTS = {"echo": 1000, "activities": 350}


def read_run(path, metadata):
    artifact = metadata["artifact"]
    digest = hashlib.sha256(path.read_bytes()).hexdigest()
    if artifact["digest"] != "sha256:" + digest:
        raise RuntimeError(f"GitHub artifact digest mismatch: {path}")
    with zipfile.ZipFile(path) as archive:
        def read_json(name):
            return json.loads(archive.read(name))

        def read_text(name):
            return archive.read(name).decode().strip()

        if read_text("head.txt") != metadata["head_sha"] or metadata["conclusion"] != "success":
            raise RuntimeError("Hosted source head or conclusion mismatch")
        if any(read_text(file) != "0" for file in ("build.exit", "runner.exit")):
            raise RuntimeError("Hosted build or benchmark failed")
        result = {
            **metadata, "source_trees": read_text("source-trees.txt").splitlines(),
            "cpu_model": next(line.split(":", 1)[1].strip() for line in
                              read_text("lscpu.txt").splitlines() if line.startswith("Model name:")),
            "rustc": read_text("rustc-vV.txt"), "conditions": read_json("conditions.json"),
            "cells": {},
        }
        build_hashes = {name: sha for sha, name in (
            line.split() for line in read_text("diagnostic.sha256").splitlines())}
        for cell in read_json("summary.json"):
            name = cell["cell"]
            shape = cell["shape"]
            if shape in result["cells"] or cell["requests"] != REQUESTS[shape]:
                raise RuntimeError("Unexpected fixed SDK cell")
            command = read_json(f"{name}/sdk-command.json")
            sdk = read_json(f"{name}/driver.json")
            if sdk["sha256"] != SDK_SHA256 or "-sticky=false" not in command or cell["failed"]:
                raise RuntimeError("Fixed SDK identity or completion mismatch")
            runtimes = {phase: read_json(f"{name}/{phase}-runtime.json")
                        for phase in ("initial", "measured", "recovered")}
            live_hashes = {role: runtime["sha256"] for role, runtime in runtimes["initial"].items()}
            for role, executable in (("history", "cadence-history"),
                                     ("frontend", "cadence-server-real"),
                                     ("matching", "cadence-server-real")):
                if live_hashes[role] != build_hashes[executable]:
                    raise RuntimeError(f"{name} {role} does not match the built executable")
            for phase, roles in runtimes.items():
                if {role: runtime["sha256"] for role, runtime in roles.items()} != live_hashes:
                    raise RuntimeError(f"{name} {phase} live binary mismatch")
                if any(not runtime["sqlite_wal_default_is_full"]
                       for role, runtime in roles.items() if role != "worker"):
                    raise RuntimeError(f"{name} {phase} SQLite WAL FULL missing")
            databases = read_json(f"{name}/initial-databases.json")
            if any(db["journal"] != "wal" for db in databases.values()) or (
                    databases != read_json(f"{name}/recovered-databases.json")):
                raise RuntimeError(f"{name} database identity changed")
            before = read_json(f"{name}/before-kill-history.json")
            if before != read_json(f"{name}/after-kill-history.json"):
                raise RuntimeError(f"{name} recovered history changed")
            result["cells"][shape] = {
                **cell, "live_hashes": {**live_hashes, "sdk": sdk["sha256"]},
                "sdk_command": command,
                "database_identity": databases, "recovered_history_matches": True,
            }
        if result["cells"].keys() != REQUESTS.keys():
            raise RuntimeError("Both fixed shapes must complete")
        return result


if __name__ == "__main__":
    paths = [Path(arg) for arg in sys.argv[1:]]
    if not paths or len(paths) % 2:
        raise SystemExit("usage: census.py RUN.zip METADATA.json [RUN.zip METADATA.json ...]")
    result = [read_run(path, json.loads(metadata.read_text()))
              for path, metadata in zip(paths[::2], paths[1::2], strict=True)]
    print(json.dumps(result, indent=2))
