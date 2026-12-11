# Direct I/O for initialized shard journals

The frozen target of 3,899 durable Go SDK echoes/s on two server logical
CPUs implies approximately 47,396 independently acknowledged journal
records/s. Prior shard-depth testing reached 33,548 records/s at 32
owners on the fastest runner. On the Microsoft NVMe runner, short
buffered writes reduced application bytes by 60.8% and still issued
about one 4 KiB guest write per record at approximately 19,600/s.
The direct crossover checks whether page-cache handling contributes to
the measured storage ceiling. [Short-frame evidence](shard-owner-short-frame-20261211.md)
· [Depth evidence](shard-owner-depth-20261211.md)

Both arms serialize the same padded record bytes into disjoint 4 KiB
aligned slots. The direct arm uses an aligned staging buffer and a
separate `O_DIRECT | O_DSYNC` writer for the same locked inode.
Initialization and replay retain the buffered path. The direct open
requires kernel-reported memory and offset alignment compatible with
the slot and checks the live descriptor flags. A positive short direct
write can retry the identical whole slot at its original offset. An
error, a zero write or a second short write leaves the outcome
uncertain and fences the owner. The independently acknowledged
history append and execution mutation still use distinct writes.

The hosted gate compares both captured record files byte for byte
after their layout tags. It checks the existing differential, fence,
independent-owner, checksum, and SIGKILL cases before timing. The
multi-block fixture submits a real aligned first block, tests retry
of the full frame, then verifies recovery and slot reuse after a later
torn write. Single-block short faults model the prefix through the
buffered descriptor. The test exercises software faults and
same-mount process recovery.

The benchmark uses one optimized binary, 32 owners, and two selected
logical CPUs per cell. Its four initialized-extent cells run buffered,
direct, direct, buffered. Disk counters, journal CPU and exact
post-replay task IDs are recorded. The projection subtracts previously
measured native History CPU from the 0.513 ms whole-server budget.
It leaves SDK transport, task delivery, and the other roles outside
the synthetic replay.

[Hosted comparison](https://github.com/auenkr/cadence-rust/actions/runs/48781015172)
at `d31a32c5d9bd583b592efb1e518a70ad36cc1ec0`. The server Rust tree is
`2f9ff9347f9490ebfccb294c7ce3fcbc1f46c127`, matching the qualified
mainline source. This evaluation changes only benchmark code.

## First crossover

The run concluded **success**. The two direct cells reached
19,580 and 19,508 records/s, compared with 19,488 and 19,625 for
buffered. The median gap was −0.06%. Journal process CPU per replay
fell from 0.236–0.240 ms to 0.143–0.145 ms. Adding 0.246 ms for
native History projects 0.122–0.124 ms remaining for the rest of the
stack at the target. Direct replay p99 was 60.15–60.56 ms against
57.78–57.96 ms for buffered. This crossover used an AMD EPYC 7763 and
ext4 on the runner's `sda` device, with about one 4 KiB write per
record in the direct cells.

The four cells reopened 96,658 workflows, 1,174,970 records, and
884,996 ordered task IDs. All 21 direct differential and fault checks
passed, including the multi-block full-slot retry and torn-tail reuse.
The artifact ZIP matched SHA-256
`9bd283bb4d00e0cf395fbebc792a28b7be2a269855d654ac1966a3310365eb45`.
The optimized ELF SHA-256 was
`92b8ff106cfaf89be89a188df978b9145ba76d49a17a2d329d17e0ba8ad3294a`.
[Artifact](https://github.com/auenkr/cadence-rust/actions/runs/48781015172/artifacts/16520469361)
· [Reduced results](shard-owner-direct-io-20261211/48781015172/direct-io.json)

The reverse-order replication is
[48781578764](https://github.com/auenkr/cadence-rust/actions/runs/48781578764)
at `04f9b8465fb2bd88dc0e8a29378642275e48a2b1`. It applies the hosted
formatting diff and runs direct, buffered, buffered, direct.
