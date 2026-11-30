# Child workflow shape across runner CPUs (2026-11-30)

Question: master 3e051a4d0 child shape was Rust 0.92× Go (p95 +27%) on EPYC 9V45/9V74 but 1.52× on Xeon 8573C.
Method: `frontend-matching-benchmark.yml` dispatched on `bench-child-memory` (source_ref 3e051a4d0), shape=child, 300 req, c16,
3 reps, warmup default, rust_services=frontend,matching,history, control_ref=origin/master (control arm = Rust built from master).
Medians over 3 reps; 0 failed workflows in all arms.

| Run | CPU | Go wf/s | Rust wf/s | Control wf/s | Rust/Go | p95 Rust vs Go |
|--|--|--|--|--|--|--|
| 46410801615 | EPYC 7763 | 8.64 | 11.88 | 11.91 | 1.37× | -25% |
| 46410806638 | Xeon 8573C | 9.68 | 14.64 | 14.81 | 1.51× | -33% |
| 46410811806 | EPYC 7763 | 8.56 | 11.98 | 11.93 | 1.40× | -26% |
| 46410817129 | EPYC 7763 | 8.30 | 11.67 | 11.55 | 1.41× | -29% |
| 46410822094 | EPYC 9V74 | 10.74 | 11.93 | 11.23 | 1.11× | +8% |
| 46410826957 | EPYC 7763 | 8.69 | 12.14 | 12.17 | 1.40× | -27% |

Earlier (3e051a4d0 sweep): 46340378715 EPYC 9V45 0.92×; 46353385509 EPYC 9V74 0.92×; 46353381955 Xeon 8573C 1.52×.

## Reading
- Rust throughput is flat at about 11.7-12.1 wf/s on every EPYC and 14.6 on Xeon 8573C. Go varies 8.3-10.7: it is slower on 7763 and fastest on 9V74/9V45.
  The Rust-vs-Go gap therefore tracks how fast Go runs on the CPU, not a Rust slowdown. Rust is never below Go except on 9V45/9V74 in the earlier runs.
- 9V74 is the only CPU type where Rust does not clearly win (1.11× here, 0.92× earlier); 9V45 was seen once (0.92×) and not re-tested because the runner pool did not hand one out in 6 draws.
- Rust vs its own control: within ±1% except 9V74 (+6%), so run-to-run noise is small compared with the Go movement.

## Verdict
No consistent Rust regression: Rust wins on 5 of 6 new runs (1.37-1.51×). The sub-parity cases are only on the fastest EPYC parts (9V45/9V74) where Go gets ~10.7-13 wf/s.
The MySQL general-log query comparison was not run, since the criterion (Rust consistently slower on a CPU type) is not met on ≥4 runners and 9V74 shows 1.11× here.
No concrete Rust divergence from Go found. If 9V74/9V45 child needs proving, the next step is a general-log capture pinned to that CPU, which needs a runner-pinning option the workflow lacks.
