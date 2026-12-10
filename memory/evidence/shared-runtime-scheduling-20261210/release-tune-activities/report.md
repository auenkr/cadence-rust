| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-shared | 22.82 | 22.95 | 7288.1 | 7932.3 | 66.646 | 561.447 | 119.605 | 2.88 | 138 | 416.14 |
| 2-shared-one | 23.55 | 23.84 | 8126.8 | 8790.8 | 59.216 | 317.081 | 80.383 | 1.92 | 68 | 370.72 |
| 3-shared-one | 23.98 | 23.99 | 7530.1 | 7831.2 | 57.625 | 316.659 | 80.093 | 1.97 | 73 | 376.04 |
| 4-shared | 24.94 | 25.04 | 6859.1 | 7410.2 | 63.190 | 542.287 | 116.010 | 3.17 | 118 | 400.34 |

‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.
