# History MySQL idle pool on two CPUs, 2026-12-10

The [six-cell hosted benchmark](https://github.com/auenkr/cadence-rust/actions/runs/48469815865)
passed on `89f0ed80e39558e3fdcac47079913eac059f216a`. Each cell measured
6,000 echo workflows at concurrency 128 after 200 warmups. All 36,000
measured workflows completed with zero errors. The application and durable
MySQL containers shared two logical CPUs and 1,920 MiB of memory caps
without swap. The SDK and sampler used the other CPUs.

| Pair | Full workflows/s, stock → tuned | Middle-half workflows/s, stock → tuned | p99 ms, stock → tuned | CPU ms/completion, stock → tuned |
| --- | ---: | ---: | ---: | ---: |
| 1 | 76.03 → 98.10 | 74.21 → 97.94 | 2,672 → 1,937 | 24.82 → 18.88 |
| 2 | 75.75 → 98.85 | 74.70 → 99.94 | 2,571 → 1,890 | 25.02 → 18.67 |
| 3 | 74.39 → 95.17 | 72.93 → 94.86 | 2,513 → 1,925 | 25.51 → 19.41 |

History's default MySQL datastore was the only config change.
`maxIdleConns: 20` raised full-window throughput by 27.9–30.5% and
middle-half throughput by 30.1–33.8%. Workflow p99 fell by 23.4–27.5%,
and stack CPU per completion fell by 23.9–25.4%. Peak stack cgroup memory
stayed between 1,288 and 1,294 MiB across all cells. The override is opt-in.
The application-side max-open setting was unset in both arms.

This run used an Intel Xeon 6975P-C runner. The earlier 38.99 workflows/s
control used an AMD EPYC 9V74 runner. Use the stock control in the same
pair for the gain on this experiment. The earlier configuration
qualification passed the mixed MySQL and fault recovery gates.
[Prior qualification and configuration](mysql-pool-churn-20261209.md)

The artifact ZIP's SHA-256 matched GitHub's digest
`b5a69ba7143bd475dfc9012d033545cab9620bcb2324453424e655279b664b1f`.
Running the extractor from the tested branch against the downloaded SDK
samples and cgroups reproduced the JSON and Markdown reports byte for
byte. The JSON SHA-256 is
`03d06b57f22953749033f7aa38630c2a7146267416ad72e5c2491a08261dc4e9`.
[Extracted report and executable hashes](low-end-history-pool-20261210.json) · [Raw artifact](https://github.com/auenkr/cadence-rust/actions/runs/48469815865/artifacts/16368925254)
