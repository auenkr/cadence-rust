| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-split | 170.05 | 167.23 | 1201.8 | 1262.5 | 8.603 | 183.747 | 33.477 | 3.65 | 164 | 457.80 |
| 2-isolated | 191.74 | 190.67 | 1027.0 | 1108.6 | 8.291 | 185.136 | 33.151 | 3.98 | 155 | 451.08 |
| 3-shared | 185.34 | 184.07 | 1004.8 | 1069.7 | 8.037 | 127.357 | 24.202 | 3.45 | 122 | 441.73 |
| 4-shared | 193.29 | 190.02 | 1210.0 | 1432.1 | 7.654 | 121.947 | 22.601 | 3.32 | 121 | 452.95 |
| 5-isolated | 184.95 | 178.58 | 1439.3 | 1553.1 | 8.199 | 181.271 | 27.267 | 3.89 | 160 | 443.76 |
| 6-split | 183.77 | 182.61 | 1231.9 | 1358.1 | 8.588 | 181.406 | 30.893 | 4.27 | 157 | 453.07 |

‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.
