| Cell | Full/s | Middle half/s | p95 ms | p99 ms | Stack CPU ms/success | Switches/success‡ | Migrations/success‡ | Mean runnable | Peak Tokio threads† | Peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1-shared | 130.40 | 127.59 | 1564.2 | 1687.8 | 12.351 | 135.100 | 29.721 | 3.69 | 112 | 428.57 |
| 2-shared-one | 123.16 | 122.02 | 1918.7 | 2162.7 | 12.064 | 81.755 | 21.159 | 2.30 | 133 | 436.05 |
| 3-shared-one | 127.38 | 123.19 | 1395.7 | 1435.9 | 11.598 | 82.454 | 21.075 | 2.23 | 80 | 406.12 |
| 4-shared | 131.51 | 130.82 | 1858.8 | 1939.1 | 12.619 | 132.040 | 29.841 | 3.66 | 129 | 430.86 |

‡ Counts use cgroup perf when available. Sampled thread counters are lower bounds when threads exit between samples. Runnable counts are sample averages. † Sum of per-process peaks includes Tokio blocking threads.
