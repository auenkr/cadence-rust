#!/usr/bin/env python3
"""Report the image's exact compressed layer sizes and comparable binary sizes."""

import argparse
import gzip
import hashlib
import io
import json
from pathlib import Path
import struct
import subprocess
import tarfile

RUST = {
    "cadence-server-real": "target/release/cadence-server",
    "cadence-history": "target/release/cadence-history",
    "cadence-worker": "target/release/cadence-worker",
}
GO_TOOLS = {"dockerize", "cadence", "cadence-sql-tool", "cadence-cassandra-tool"}
BIN_DIR = "usr/local/bin"


def gzip_size(data):
    return len(gzip.compress(data, compresslevel=9, mtime=0))


def alloc_sections(data):
    # Parse ELF64 little-endian section headers to compare loaded sections by name.
    if data[:6] != b"\x7fELF\x02\x01":
        raise ValueError("Expected a little-endian ELF64 binary")
    header_offset = struct.unpack_from("<Q", data, 40)[0]
    header_size, header_count, names_index = struct.unpack_from("<HHH", data, 58)
    headers = [
        struct.unpack_from("<IIQQQQIIQQ", data, header_offset + i * header_size)
        for i in range(header_count)
    ]
    names_offset = headers[names_index][4]
    sections = {}
    for name_offset, kind, flags, address, offset, size, *_ in headers:
        if not flags & 2:  # SHF_ALLOC: occupies memory during execution
            continue
        start = names_offset + name_offset
        name = data[start : data.index(b"\x00", start)].decode()
        contents = data[offset : offset + size] if kind != 8 else b""  # SHT_NOBITS
        sections[name] = {
            "address": address,
            "bytes": size,
            "flags": flags,
            "sha256": hashlib.sha256(contents).hexdigest(),
        }
    return sections


def measure(layout, output, expected):
    output.mkdir(parents=True, exist_ok=True)
    manifest = json.loads((layout / "manifest.json").read_text())
    report = {"layers": [], "executables": {}}
    found = {}
    embedded = None
    for descriptor in manifest["layers"]:
        digest = descriptor["digest"].removeprefix("sha256:")
        blob = layout / digest
        if blob.stat().st_size != descriptor["size"]:
            raise ValueError(f"Layer size mismatch for {digest}")
        categories = set()
        paths = []
        with tarfile.open(blob, "r|*") as layer:
            for member in layer:
                if not member.isfile():
                    continue
                path = member.name.removeprefix("./")
                name = Path(path).name
                if path == "etc/cadence/cadence-server.sha256":
                    embedded = layer.extractfile(member).read().decode()
                    categories.add("rust")
                elif path == f"{BIN_DIR}/{name}" and name in RUST.keys() | GO_TOOLS:
                    categories.add("rust" if name in RUST else "go-tools")
                    paths.append(path)
                    if name in found:
                        raise ValueError(f"Multiple OCI layers contain {path}")
                    found[name] = layer.extractfile(member).read()
                else:
                    categories.add("other")
        report["layers"].append(
            {
                "digest": descriptor["digest"],
                "bytes": descriptor["size"],
                "categories": sorted(categories),
                "executables": paths,
            }
        )

    if embedded is None:
        raise ValueError("Image does not contain /etc/cadence/cadence-server.sha256")
    checksums = dict(
        (path, sha) for sha, path in (line.split() for line in embedded.splitlines())
    )
    if set(checksums) != set(RUST.values()):
        raise ValueError("Image checksum manifest does not list all three Rust binaries")
    if expected and checksums != dict(
        (path, sha)
        for sha, path in (line.split() for line in expected.read_text().splitlines())
    ):
        raise ValueError("Image checksum manifest differs from published checksums")
    (output / "release-binary.sha256").write_text(embedded)
    with (output / "symbols.txt").open("w") as symbols:
        for name in sorted(RUST.keys() | GO_TOOLS):
            data = found[name]
            sha = hashlib.sha256(data).hexdigest()
            if name in RUST and sha != checksums[RUST[name]]:
                raise ValueError(f"Checksum mismatch for {name}")
            report["executables"][name] = {
                "raw_bytes": len(data),
                "gzip_bytes": gzip_size(data),
                "sha256": sha,
            }
            if name in RUST:
                report["executables"][name]["mapped_sections"] = alloc_sections(data)
                elf = output / name
                elf.write_bytes(data)
                with (output / f"{name}.elf.txt").open("w") as sections:
                    subprocess.run(
                        ["readelf", "-W", "-l", "-d", "-S", str(elf)],
                        stdout=sections,
                        check=True,
                    )
                result = subprocess.run(
                    ["nm", "-S", "--size-sort", "--radix=d", "--demangle", str(elf)],
                    capture_output=True,
                    text=True,
                    check=True,
                )
                symbols.write(f"\n{name}\n{result.stderr}")
                symbols.writelines(result.stdout.splitlines(keepends=True)[-25:])
                elf.unlink()

    for group, names in (("rust", RUST), ("go-tools", GO_TOOLS)):
        package = io.BytesIO()
        with tarfile.open(fileobj=package, mode="w", format=tarfile.USTAR_FORMAT) as tar:
            for name in sorted(names):
                entry = tarfile.TarInfo(name)
                entry.mode = 0o755
                entry.size = len(found[name])
                tar.addfile(entry, io.BytesIO(found[name]))
        report[f"{group}_tar_gzip_bytes"] = gzip_size(package.getvalue())
        report[f"{group}_only_oci_layer_bytes"] = sum(
            layer["bytes"] for layer in report["layers"] if layer["categories"] == [group]
        )
    report["oci_layer_bytes"] = sum(layer["bytes"] for layer in report["layers"])
    (output / "sizes.json").write_text(json.dumps(report, indent=2) + "\n")
    print("| Executable | Raw bytes | gzip -9 bytes |")
    print("| --- | ---: | ---: |")
    for name, stats in report["executables"].items():
        print(f"| {name} | {stats['raw_bytes']:,} | {stats['gzip_bytes']:,} |")
    print()
    for key in (
        "rust_tar_gzip_bytes",
        "go-tools_tar_gzip_bytes",
        "rust_only_oci_layer_bytes",
        "go-tools_only_oci_layer_bytes",
        "oci_layer_bytes",
    ):
        print(f"- {key} = {report[key]:,}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("layout", type=Path, help="skopeo dir: image directory")
    parser.add_argument("output", type=Path)
    parser.add_argument("--expected", type=Path, help="Published release-binary.sha256")
    args = parser.parse_args()
    measure(args.layout, args.output, args.expected)


if __name__ == "__main__":
    main()
