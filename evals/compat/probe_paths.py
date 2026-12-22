"""Resolve compatibility inputs using the same workspace as each build."""
import json
import os
from pathlib import Path
import subprocess

ROOT = Path(__file__).resolve().parents[2]


def cargo_target(cwd):
    """Cargo interprets a relative CARGO_TARGET_DIR from the build directory."""
    override = os.environ.get("CARGO_TARGET_DIR")
    if override:
        return (cwd / override).resolve()
    return ROOT / "rust/target"


def ringpop_module():
    """Ask Go for the verified module in its configured cache."""
    module = "github.com/uber/ringpop-go"
    info = json.loads(subprocess.check_output(
        ["go", "mod", "download", "-json", module], cwd=ROOT / "go", text=True
    ))
    if info["Path"] != module or info["Version"] != "v0.10.0":
        raise RuntimeError(f"expected {module} v0.10.0, got {info['Path']} {info['Version']}")
    return Path(info["Dir"])
