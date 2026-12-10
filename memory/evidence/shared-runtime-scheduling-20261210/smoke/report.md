| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-split | 27.46 | 27.03 | 273.9 | 306.8 | 57.094 | 190.217 | 26.217 | 4.27 | 31 | 184.19 |
| 2-isolated | 18.91 | 19.73 | 412.7 | 550.8 | 55.182 | 193.800 | 27.283 | 2.88 | 35 | 165.54 |
| 3-shared | 37.13 | 37.72 | 132.8 | 146.1 | 48.602 | 128.333 | 16.333 | 3.11 | 16 | 150.90 |

‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.
