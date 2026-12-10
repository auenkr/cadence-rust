| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-split | 22.67 | 20.85 | 8623.5 | 9993.0 | 52.522 | 806.133 | 147.658 | 2.76 | 172 | 431.95 |
| 2-isolated | 28.48 | 28.23 | 6570.1 | 7473.5 | 50.868 | 787.457 | 142.589 | 3.46 | 227 | 445.07 |
| 3-shared | 26.04 | 25.61 | 7596.9 | 8720.8 | 47.390 | 511.765 | 102.638 | 2.22 | 101 | 395.46 |
| 4-shared | 28.85 | 28.48 | 6646.1 | 7820.7 | 47.149 | 522.882 | 109.349 | 2.72 | 125 | 414.99 |
| 5-isolated | 27.50 | 26.72 | 6818.0 | 7655.0 | 49.621 | 788.073 | 141.671 | 3.46 | 140 | 411.81 |
| 6-split | 18.00 | 18.67 | 11153.9 | 13515.9 | 54.965 | 828.667 | 128.734 | 2.40 | 156 | 429.46 |

‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.
