#!/usr/bin/env python3
"""Attribute ELF size of a symbolized (unstripped) build to crates / C libraries.

usage: size-attribution.py ELF OUT_DIR
Writes sections.txt, by-group.txt, top-symbols.txt in OUT_DIR. Measurement only.
"""
import re, subprocess, sys, collections, os

elf, out = sys.argv[1], sys.argv[2]
os.makedirs(out, exist_ok=True)

sec = subprocess.run(["size", "-A", "-d", elf], capture_output=True, text=True, check=True).stdout
open(f"{out}/sections.txt", "w").write(sec)

nm = subprocess.run(["nm", "-S", "-C", "--size-sort", "-t", "d", elf], capture_output=True, text=True, check=True).stdout
C_PREFIX = [
    ("sqlite3", "C:sqlite"), ("sqlite", "C:sqlite"), ("je_", "C:jemalloc"), ("_rjem", "C:jemalloc"),
    ("ring_core", "C:ring"), ("ring::", "ring"), ("aws_lc", "C:aws-lc"), ("OPENSSL", "C:openssl"),
    ("rd_kafka", "C:librdkafka"), ("rd_", "C:librdkafka"), ("sasl", "C:sasl"), ("ZSTD", "C:zstd"), ("ZSTD_", "C:zstd"),
    ("LZ4", "C:lz4"), ("deflate", "C:zlib"), ("inflate", "C:zlib"),
]
generic = re.compile(r"^<?\(?(?:&|\*const |\*mut |dyn )*")

def group(name):
    n = generic.sub("", name)
    for p, g in C_PREFIX:
        if n.startswith(p):
            return g
    m = re.match(r"([A-Za-z_][A-Za-z0-9_]*)::", n)
    if m:
        c = m.group(1)
        return c if c not in ("core", "alloc") else "core+alloc"
    m = re.match(r"([A-Za-z0-9_]+)", n)
    return "other:" + (m.group(1) if m else "?")

tot = collections.Counter()
syms = []
for line in nm.splitlines():
    p = line.split(None, 3)
    if len(p) < 4 or p[2].lower() not in "tdrbw":
        continue
    size = int(p[1])
    tot[group(p[3])] += size
    syms.append((size, p[3]))
    # type letters t/T = code, rest = data
all_total = sum(tot.values())
with open(f"{out}/by-group.txt", "w") as f:
    f.write(f"symbol-sized total bytes: {all_total}\n")
    for g, s in tot.most_common(60):
        f.write(f"{s:>10} {100*s/all_total:5.1f}%  {g}\n")
with open(f"{out}/top-symbols.txt", "w") as f:
    for s, n in sorted(syms, reverse=True)[:80]:
        f.write(f"{s:>9} {n[:200]}\n")
print(open(f"{out}/by-group.txt").read())
