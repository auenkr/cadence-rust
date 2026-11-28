# Verify review items 2 and 3 (MySQL c16 p95, history-shape CPU), 2026-11-28

Source: review-fixability-20261128.md items 2 and 3. No Rust code changed. The harness got an optional fourth arm (commit 02b795b4b): `control_ref=<ref>+aa` builds the control from `<ref>` and runs the candidate image a second time as an A/A arm. Arm order rotates per rep, and every arm starts with a fresh DB in the same job/runner.

- **Arms:** `go` = Go, `control` = OLD Rust 5f6504e05, `rust` = NEW Rust (branch verify-c16-histcpu; its rust/go/go-overlay trees are identical to 50bdf2041/master), `aa` = NEW again.
- **Rust services:** frontend, matching and history. MySQL 8.0. Workflow: frontend-matching-benchmark.yml.
- **Cells:** default c16 ×5 reps, `transferProcessorMaxPollRPS=1000` c16 ×5 reps, history shape (20 requests, warmup 2, c4) ×3 reps. Each cell ran on 3 runners.
- **Values:** medians over reps. CPU-s = cgroup CPU-seconds during measurement. Anon = peak cgroup anon.
- **Decision rule (fixed before looking at the data):** a regression only if new−old exceeds the A/A spread |aa/new−1| on all 3 runners of the cell.
- **Analysis script:** /mnt/storage/service/tmp/vc16/an.py. Raw text: report.txt next to it.

## Verdicts
- **Item 2 (MySQL c16 p95): NOT a regression, noise.**
  - NEW vs OLD p95, default: −32.2%, −2.8%, −6.2%.
  - NEW vs OLD p95, RPS=1000: −16.2%, −1.1%, −3.6%.
  - NEW is never slower than OLD on any of the 6 runners, and there were 0 failures.
  - The +19%/+36% in the 50bdf2041 report came from comparing different runs on different CPUs. No bisect is needed.
- **Item 3 (history-shape CPU): NOT a regression by the rule.**
  - Three-service CPU-s NEW vs OLD: +3.0% (A/A 0.4%), +9.4% (A/A 2.7%), −1.0% (A/A 0.3%). It exceeds the A/A spread on 2 of 3 runners, not all 3.
  - History CPU-s: +1.3%, +9.8%, −1.2%. It exceeds on 1 of 3 runners.
  - Same-job Rust/Go three-service CPU is 0.84/0.80/0.76 (OLD 0.82/0.73/0.76). History CPU is 0.49/0.47/0.43.
  - The reported 1.01× does not reproduce. A small (≤10%) CPU increase on some AMD 9V74 runners stays a watch item. It is not bisected because it fails the rule.

## Runs and binaries
NEW cadence-server sha256 is 5c9396fbad1f… on all 9 runs. OLD is 220d897089f3… on 7 runs and e778ea2e1a3a… on 2 (def1, rps2): this is the per-build hash split from item 4. Go hashes are per run, listed in the tables.


### def1 [run 46159756185](https://github.com/auenkr/cadence-rust/actions/runs/46159756185) | AMD EPYC 9V74 80-Core Processor | sha new 5c9396fbad1f old e778ea2e1a3a go 1265a2ec0605
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 40.78 | 640.1 | 23.1 | 14.6 | 86 |
| control | 5 | 0 | 60.70 | 546.2 | 14.2 | 8.7 | 81 |
| rust | 5 | 0 | 66.94 | 370.5 | 15.1 | 9.1 | 81 |
| aa | 5 | 0 | 61.99 | 540.4 | 14.3 | 8.8 | 81 |
  p95: new-vs-old -32.2%  A/A spread 45.9%  exceeds=False  new/go 0.58 old/go 0.85
  cpu3: new-vs-old +6.4%  A/A spread 5.2%  exceeds=True  new/go 0.65 old/go 0.61
  hcpu: new-vs-old +4.2%  A/A spread 2.6%  exceeds=True  new/go 0.62 old/go 0.60
  wfs: new-vs-old +10.3%  A/A spread 7.4%  exceeds=False  new/go 1.64 old/go 1.49

### def2 [run 46159765314](https://github.com/auenkr/cadence-rust/actions/runs/46159765314) | AMD EPYC 9V45 96-Core Processor | sha new 5c9396fbad1f old 220d897089f3 go 22ef0be54c77
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 66.55 | 332.9 | 19.3 | 11.9 | 88 |
| control | 5 | 0 | 63.32 | 442.3 | 13.2 | 7.8 | 80 |
| rust | 5 | 0 | 56.50 | 430.0 | 13.2 | 8.0 | 81 |
| aa | 5 | 0 | 57.85 | 445.2 | 13.0 | 7.8 | 81 |
  p95: new-vs-old -2.8%  A/A spread 3.5%  exceeds=False  new/go 1.29 old/go 1.33
  cpu3: new-vs-old +0.0%  A/A spread 1.6%  exceeds=False  new/go 0.68 old/go 0.68
  hcpu: new-vs-old +1.4%  A/A spread 2.5%  exceeds=False  new/go 0.67 old/go 0.66
  wfs: new-vs-old -10.8%  A/A spread 2.4%  exceeds=True  new/go 0.85 old/go 0.95

### def3 [run 46159775284](https://github.com/auenkr/cadence-rust/actions/runs/46159775284) | Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz | sha new 5c9396fbad1f old 220d897089f3 go 4df95cbd102a
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 50.38 | 425.5 | 24.3 | 15.1 | 88 |
| control | 5 | 0 | 70.95 | 331.2 | 14.3 | 8.2 | 80 |
| rust | 5 | 0 | 71.90 | 310.5 | 14.5 | 8.4 | 81 |
| aa | 5 | 0 | 71.07 | 336.2 | 14.5 | 8.4 | 80 |
  p95: new-vs-old -6.2%  A/A spread 8.3%  exceeds=False  new/go 0.73 old/go 0.78
  cpu3: new-vs-old +1.6%  A/A spread 0.2%  exceeds=True  new/go 0.60 old/go 0.59
  hcpu: new-vs-old +2.2%  A/A spread 0.3%  exceeds=True  new/go 0.56 old/go 0.55
  wfs: new-vs-old +1.3%  A/A spread 1.2%  exceeds=False  new/go 1.43 old/go 1.41

### hist1 [run 46159762417](https://github.com/auenkr/cadence-rust/actions/runs/46159762417) | AMD EPYC 9V74 80-Core Processor | sha new 5c9396fbad1f old 220d897089f3 go 14d5c7109fbf
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 3 | 0 | 0.19 | 22498.4 | 61.9 | 33.9 | 60 |
| control | 3 | 0 | 0.26 | 16992.7 | 50.5 | 16.3 | 54 |
| rust | 3 | 0 | 0.24 | 18794.8 | 52.0 | 16.5 | 54 |
| aa | 3 | 0 | 0.28 | 18636.7 | 52.2 | 16.9 | 55 |
  p95: new-vs-old +10.6%  A/A spread 0.8%  exceeds=True  new/go 0.84 old/go 0.76
  cpu3: new-vs-old +3.0%  A/A spread 0.4%  exceeds=True  new/go 0.84 old/go 0.82
  hcpu: new-vs-old +1.3%  A/A spread 2.4%  exceeds=False  new/go 0.49 old/go 0.48
  wfs: new-vs-old -7.8%  A/A spread 17.1%  exceeds=False  new/go 1.24 old/go 1.35

### hist2 [run 46159772175](https://github.com/auenkr/cadence-rust/actions/runs/46159772175) | AMD EPYC 9V74 80-Core Processor | sha new 5c9396fbad1f old 220d897089f3 go 947a44171572
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 3 | 0 | 0.27 | 16083.4 | 63.5 | 34.3 | 60 |
| control | 3 | 0 | 0.33 | 14231.7 | 46.6 | 14.7 | 56 |
| rust | 3 | 0 | 0.34 | 12830.4 | 51.0 | 16.2 | 58 |
| aa | 3 | 0 | 0.35 | 12294.2 | 49.6 | 15.6 | 57 |
  p95: new-vs-old -9.8%  A/A spread 4.2%  exceeds=False  new/go 0.80 old/go 0.88
  cpu3: new-vs-old +9.4%  A/A spread 2.7%  exceeds=True  new/go 0.80 old/go 0.73
  hcpu: new-vs-old +9.8%  A/A spread 3.6%  exceeds=True  new/go 0.47 old/go 0.43
  wfs: new-vs-old +3.2%  A/A spread 0.5%  exceeds=False  new/go 1.29 old/go 1.25

### hist3 [run 46159780983](https://github.com/auenkr/cadence-rust/actions/runs/46159780983) | AMD EPYC 7763 64-Core Processor | sha new 5c9396fbad1f old 220d897089f3 go 5d8800ed7e14
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 3 | 0 | 0.23 | 17527.9 | 80.4 | 45.4 | 61 |
| control | 3 | 0 | 0.31 | 13453.9 | 61.5 | 19.8 | 51 |
| rust | 3 | 0 | 0.31 | 13147.4 | 60.9 | 19.5 | 50 |
| aa | 3 | 0 | 0.31 | 13041.7 | 60.7 | 19.5 | 51 |
  p95: new-vs-old -2.3%  A/A spread 0.8%  exceeds=False  new/go 0.75 old/go 0.77
  cpu3: new-vs-old -1.0%  A/A spread 0.3%  exceeds=False  new/go 0.76 old/go 0.76
  hcpu: new-vs-old -1.2%  A/A spread 0.1%  exceeds=False  new/go 0.43 old/go 0.44
  wfs: new-vs-old +1.8%  A/A spread 0.7%  exceeds=False  new/go 1.33 old/go 1.31

### rps1 [run 46159759385](https://github.com/auenkr/cadence-rust/actions/runs/46159759385) | AMD EPYC 9V74 80-Core Processor | sha new 5c9396fbad1f old 220d897089f3 go c75fcc2e1edf
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 47.99 | 582.9 | 21.8 | 13.8 | 86 |
| control | 5 | 0 | 66.76 | 478.2 | 13.4 | 8.2 | 80 |
| rust | 5 | 0 | 71.57 | 400.8 | 13.8 | 8.3 | 80 |
| aa | 5 | 0 | 72.59 | 427.8 | 13.1 | 8.0 | 80 |
  p95: new-vs-old -16.2%  A/A spread 6.7%  exceeds=False  new/go 0.69 old/go 0.82
  cpu3: new-vs-old +2.7%  A/A spread 4.9%  exceeds=False  new/go 0.63 old/go 0.61
  hcpu: new-vs-old +1.8%  A/A spread 3.5%  exceeds=False  new/go 0.60 old/go 0.59
  wfs: new-vs-old +7.2%  A/A spread 1.4%  exceeds=False  new/go 1.49 old/go 1.39

### rps2 [run 46159769094](https://github.com/auenkr/cadence-rust/actions/runs/46159769094) | AMD EPYC 7763 64-Core Processor | sha new 5c9396fbad1f old e778ea2e1a3a go ecd45ab82a3d
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 43.83 | 517.4 | 29.5 | 18.9 | 88 |
| control | 5 | 0 | 65.32 | 382.7 | 16.6 | 10.2 | 79 |
| rust | 5 | 0 | 64.73 | 378.5 | 16.7 | 10.2 | 80 |
| aa | 5 | 0 | 64.68 | 383.1 | 16.6 | 10.1 | 79 |
  p95: new-vs-old -1.1%  A/A spread 1.2%  exceeds=False  new/go 0.73 old/go 0.74
  cpu3: new-vs-old +0.6%  A/A spread 0.5%  exceeds=True  new/go 0.57 old/go 0.56
  hcpu: new-vs-old +0.3%  A/A spread 0.7%  exceeds=False  new/go 0.54 old/go 0.54
  wfs: new-vs-old -0.9%  A/A spread 0.1%  exceeds=True  new/go 1.48 old/go 1.49

### rps3 [run 46159778279](https://github.com/auenkr/cadence-rust/actions/runs/46159778279) | Intel(R) Xeon(R) Platinum 8370C CPU @ 2.80GHz | sha new 5c9396fbad1f old 220d897089f3 go 80426e45be8e
| arm | n | failed | wf/s | p95 ms | CPU-s fe+m+h | history CPU-s | history peak anon MiB |
| go | 5 | 0 | 52.66 | 447.3 | 22.8 | 14.4 | 88 |
| control | 5 | 0 | 66.91 | 433.5 | 13.1 | 7.7 | 78 |
| rust | 5 | 0 | 68.24 | 417.8 | 13.6 | 8.0 | 80 |
| aa | 5 | 0 | 67.88 | 429.2 | 13.2 | 7.8 | 79 |
  p95: new-vs-old -3.6%  A/A spread 2.7%  exceeds=False  new/go 0.93 old/go 0.97
  cpu3: new-vs-old +3.9%  A/A spread 3.1%  exceeds=True  new/go 0.59 old/go 0.57
  hcpu: new-vs-old +4.6%  A/A spread 3.4%  exceeds=True  new/go 0.56 old/go 0.53
  wfs: new-vs-old +2.0%  A/A spread 0.5%  exceeds=False  new/go 1.30 old/go 1.27
