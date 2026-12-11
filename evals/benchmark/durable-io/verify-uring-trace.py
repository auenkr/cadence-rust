"""Check the short traced cell separately from the timed cells."""

from pathlib import Path
import re
import sys

evidence = Path(sys.argv[1])
syscalls = (evidence / "syscalls.txt").read_text()
assert re.search(r'openat\(.*trace-odsync".*O_DSYNC.*= [0-9]', syscalls)
assert re.search(r'fcntl\(.*trace-odsync>, F_GETFL\).*O_DSYNC', syscalls)
assert len(re.findall(r'fdatasync\(.*trace-odsync>\)', syscalls)) == 1
assert re.findall(r'pwrite64\(.*trace-odsync>.*4096, (0|4096)\) = 4096', syscalls) == ["0", "4096"]

events = (evidence / "sqe-cqe.txt").read_text()
assert re.search(r"requested_flags=0 registered io-wq affinity=\d+,\d+,", events)
flags = re.search(r"uring_odsync F_GETFL=(0x[0-9a-f]+) O_DSYNC=(0x[0-9a-f]+)", events)
assert flags and int(flags[1], 16) & int(flags[2], 16)
assert "uring_odsync records=2 bytes=8192 operation_fdatasyncs=0 reopened_exact=true" in events
assert re.findall(r"SQE id=(\d+) opcode=WRITE fd=\d+ flags=0 rw_flags=0 offset=(\d+) bytes=4096", events) == [
    ("1", "0"), ("2", "4096")
]
assert re.findall(r"CQE id=(\d+) result=(\d+)", events) == [("1", "4096"), ("2", "4096")]
print("Both arms verified O_DSYNC, two individual 4096-byte writes and zero per-operation fdatasync calls.")
print("Candidate used plain IORING_OP_WRITE, per-operation CQE and registered two-CPU io-wq affinity.")
