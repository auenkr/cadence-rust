"""Check the short traced cell separately from the timed cells."""

from pathlib import Path
import re
import sys

evidence = Path(sys.argv[1])
syscalls = (evidence / "syscalls.txt").read_text()
for arm in ("odsync", "uring_odsync"):
    assert re.search(fr'openat\(.*trace-{arm}".*O_DSYNC.*= [0-9]', syscalls), arm
    assert re.search(fr'fcntl\(.*trace-{arm}>, F_GETFL\).*O_DSYNC', syscalls), arm
    assert len(re.findall(fr'fdatasync\(.*trace-{arm}>\)', syscalls)) == 1, arm
assert len(re.findall(r'pwrite64\(.*trace-odsync>.*4096, (0|4096)\)', syscalls)) == 2
assert not re.search(r'pwrite64\(.*trace-uring_odsync>', syscalls)
assert re.search(r'io_uring_setup\(64, \{flags=0,', syscalls)
assert "IORING_REGISTER_IOWQ_AFF" in syscalls

events = (evidence / "sqe-cqe.txt").read_text()
assert re.findall(r"SQE id=(\d+) opcode=WRITE fd=\d+ flags=0 rw_flags=0 offset=(\d+) bytes=4096", events) == [
    ("1", "0"), ("2", "4096")
]
assert re.findall(r"CQE id=(\d+) result=(\d+)", events) == [("1", "4096"), ("2", "4096")]
print("Both arms verified O_DSYNC, two individual 4096-byte writes and only the startup fdatasync.")
print("Candidate used plain IORING_OP_WRITE, per-operation CQE and registered two-CPU io-wq affinity.")
