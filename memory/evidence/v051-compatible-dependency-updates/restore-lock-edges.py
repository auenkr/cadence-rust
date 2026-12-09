"""Keep the previously locked targets of unrelated broad version ranges."""

import re
import subprocess
import sys
import tomllib
from pathlib import Path

path = Path(sys.argv[1])
base = subprocess.check_output(
    ["git", "show", "5e2b2817cc6de73a9c923826e9ea783f39b915b6:rust/Cargo.lock"],
    text=True,
)
original = {package["name"]: package for package in tomllib.loads(base)["package"]}
preserve = {
    "errno": ("windows-sys",),
    "nu-ansi-term": ("windows-sys",),
    "rustix": ("windows-sys",),
    "tempfile": ("getrandom", "windows-sys"),
}

blocks = path.read_text().split("[[package]]")
for index, block in enumerate(blocks[1:], start=1):
    package = tomllib.loads(block)["name"]
    for dependency in preserve.get(package, ()):
        pinned, = (
            entry for entry in original[package]["dependencies"]
            if entry.startswith(dependency + " ")
        )
        block, count = re.subn(
            rf'^ "{re.escape(dependency)} [^"]+",$', f' "{pinned}",', block, flags=re.M
        )
        assert count == 1, (package, dependency)
    blocks[index] = block

path.write_text("[[package]]".join(blocks))
