# Cadence Go-to-Rust migration AI usage

Snapshot taken 21 November 2026. Daily and migration-period buckets use Asia/Kolkata. Token and dollar figures cover attributable local telemetry through 20 November at 21:42 IST. Timing includes the local machine and the linked ARM host.

## Summary

| Measure | Observed |
|---|---:|
| Local token volume | **6,414,507,692** |
| Local usage records | **70,296** across 1,259 provider sessions |
| Local model cost at the T3 rate snapshot | **$1,177.60 USD** |
| Project threads inventoried | 1,376 local and 220 on ARM |
| Runs with timing | 4,021 of 4,107 inventoried |
| Sum of timed runs | **899.8 hours** |
| Time with at least one observed run open | **441.8 hours** |

The dollar figure is a rate-based estimate for the local host. The ARM follow-up below adds separate usage and cost figures. The selected telemetry contains zero provider-reported dollar amounts. Subscription fees, proxy charges, credits, invoices, ARM model usage, and CI compute are outside that estimate. The underlying usage records are a proxy for model activity. They cannot establish the exact number of billed API requests, retries, or failed requests without token counts.

## Model and token breakdown

| Local model | Usage records | Total tokens | Estimated USD |
|---|---:|---:|---:|
| Claude Sonnet 5.5 | 23,206 | 2,052,008,239 | $645.19 |
| Claude Opus 5.5 | 4,801 | 428,355,711 | $268.76 |
| GPT-6.1 Sol | 9,732 | 1,092,881,879 | $173.03 |
| Claude Haiku 5.5 | 4,742 | 522,005,310 | $34.88 |
| GPT-6 Luna | 25,272 | 2,166,170,516 | $30.96 |
| GPT-6.2 Sol | 816 | 78,396,732 | $12.73 |
| GPT-6.1 Terra | 1,727 | 74,689,305 | $12.03 |

Claude represented 46.8% of observed tokens and 80.6% of estimated cost ($948.83). Codex represented 53.2% of tokens and 19.4% of cost ($228.77). Sonnet and Opus together accounted for 77.6% of the estimate. Luna contributed 33.8% of token volume and 2.6% of cost. These are usage comparisons. The telemetry does not measure parity fixes delivered or quality per dollar by model.

| Token category | Tokens | Estimated USD | Share of estimate |
|---|---:|---:|---:|
| Uncached input | 85,835,763 | $53.74 | 4.6% |
| Cache reads | 6,171,124,254 | $434.89 | 36.9% |
| Cache writes | 124,344,560 | $459.68 | 39.0% |
| Output | 33,203,115 | $229.28 | 19.5% |

Cache reads account for 96.7% of measured input tokens. Reads and writes together account for 76.0% of cost. One-hour cache writes account for $363.47 of the write estimate. The 4,075,801 reasoning tokens reported by Codex are already included in output. Raw token volume therefore mainly reflects context rereads, and cache writes are the largest cost category.

T3-linked delegated sessions account for $822.77 (69.9%) of the estimate. Other directly linked project sessions account for $317.31. Seven sessions recovered through workspace or native child attribution add $37.52. The direct-ID-only estimate is $1,140.08.

## Migration timeline

The windows correspond roughly to Matching work through 30 October, the Matching-to-Frontend transition from 31 October to 3 November, and History work beginning 4 November. The report assigns usage by date. Work on shared infrastructure and services that overlaps a boundary stays in its observed date window. [Matching checkpoint](matching-current-progress-20261031.md) · [History migration plan](history-plan-20261104.md)

| Date window (IST) | Local usage records | Local tokens | Local estimated USD | Summed run hours, both hosts |
|---|---:|---:|---:|---:|
| Through 30 Oct | 28,692 | 2.483B | $293.42 | 398.8 |
| 31 Oct–3 Nov | 18,364 | 1.872B | $212.46 | 203.6 |
| 4 Nov onward | 23,240 | 2.060B | $671.72 | 297.4 |

From 4 November onward, the local estimate rose to 57.0% of total cost with 32.1% of tokens, or about $0.326 per million mixed tokens. The first window averaged $0.118 per million. One-hour cache writes account for $293.74 in the later window, equivalent to 43.7% of that window's estimate. The top three local days by estimated cost were 19 Nov ($92.36), 5 Nov ($90.05), and 3 Nov ($85.23).

## Time and outcomes

| Host | Project threads | Inventoried runs | Timed runs | Summed run hours | Hours with a run open | Median / P90 |
|---|---:|---:|---:|---:|---:|---:|
| Local | 1,376 | 3,493 | 3,492 | 749.4 | 348.5 | 1.0 / 26.0 min |
| Linked ARM | 220 | 614 | 529 | 150.4 | 94.5 | 1.5 / 33.7 min |
| Combined | 1,596 | 4,107 | 4,021 | 899.8 | 441.8 | 1.0 / 27.3 min |

The first observed run began on 14 October and the last timed run ended on 21 November. Summed time includes parallel runs. Hours with a run open count overlapping intervals once, including across hosts. Run windows can include tool execution, CI waits, approvals, or idle time. They do not measure human labor, model inference duration, or time spent in CI.

| Timed outcome | Runs | Summed hours |
|---|---:|---:|
| Completed | 3,418 | 519.9 |
| Interrupted | 147 | 158.2 |
| Cancelled | 244 | 139.3 |
| Failed | 206 | 81.5 |
| Rolled back | 6 | 0.9 |

Interrupted, cancelled, failed, and rolled-back runs together account for 15.0% of timed runs and 42.2% of summed hours. Many had already waited or done work before their terminal status. This is the strongest signal in the available timing data for examining long-running orchestration and recovery.

## Sources and limitations

- Used the running T3 CLI version `0.1.12-nightly.20261120.4994` for `environment list` and `thread list --project … --json`. The local CLI list returned 24 threads. The local read-only T3 v2 projections recovered the broader inventory, including 1,351 linked child threads and one deleted historical thread. The report excludes the audit session. The linked ARM project was enumerated through paginated T3 thread calls with subagents included.
- The ARM thread view returned at most 50 recent runs per thread. Two older threads account for the 85 inventoried runs without timestamps. One local run was in flight. Where start time was absent, timing used request time for 119 local and 46 ARM runs. No run IDs overlapped between the two observed host inventories.
- Joined the local T3 v17 usage cache to native provider session IDs from the project and its descendants. Checked workspace paths and native child links for unmatched records. Merged duplicate provider record keys using the larger token count per category. Unkeyed records retain their file and row identity. Usage matched 1,240 of 1,376 local project threads by native ID. Unmatched threads may have no token activity or lack attribution.
- The selected usage records span 22 October 17:04:48 UTC to 20 November 16:12:11 UTC. The rate snapshot was fetched on 20 November at 13:40 UTC. Applied its input, output, cache, context tier and speed rates. All selected rows could be priced at those rates. Earlier migration work and usage after the cache snapshot are outside the local estimate.
- ARM timing includes Codex, Claude and OpenCode. T3’s usage summary API has date and model filters, but no project filter. SSH access to the ARM transcript cache required an additional Tailscale authentication check. A subsequent T3 task executed on ARM and recovered the project-level figures below.

[Aggregate evidence by model, provider, day, attribution and run status](evidence/ai-usage-20261121.json)

## Linked ARM follow-up

T3 ran a read-only audit on `arm-instance` itself. It matched 147 of 150 Codex, 14 of 16 Claude, and all 48 OpenCode native provider-thread references in its audit scope. The cache declares coverage beginning 18 October. ARM runs began on 14 October.

| ARM model | Cache usage records | Uncached input | Cache reads | Cache writes | Output | Estimated USD |
|---|---:|---:|---:|---:|---:|---:|
| GPT-6 Luna | 23,314 | 49,359,765 | 1,994,123,648 | 0 | 7,339,796 | $28.55 |
| GPT-6.1 Sol | 6,864 | 15,563,328 | 912,404,608 | 0 | 2,305,386 | $145.42 |
| Claude Haiku 5.5 | 460 | 928 | 61,954,641 | 1,162,301 | 478,897 | $1.00 |
| Claude Opus 5.5 | 33 | 72 | 1,888,299 | 175,356 | 14,809 | $1.55 |
| Claude Sonnet 5.5 | 297 | 598 | 25,412,759 | 779,457 | 146,749 | $5.96 |
| **Total** | **30,968** | **64,924,691** | **2,995,783,955** | **2,117,114** | **10,285,637** | **$182.48** |

The ARM model cache accounts for 3.07 billion tokens. Adding the two host estimates gives $1,360.08 before any cross-host deduplication. Usage records were deduplicated within each host. Cross-host transcript overlap remains unverified.

### OpenCode and free models

The 48 matched ARM OpenCode database sessions recorded **$0.00**. Their counters show 17,173,632 input, 1,409,541,911 cache-read, 0 cache-write, 1,560,011 output, and 921,514 reasoning tokens. These are OpenCode's stored counters across free and other routes. They do not establish invoices or a free-model-only token total. The local OpenCode database had no matching sessions by project path or native ID.

The original ARM timed-run inventory identifies 91 runs on models or routes explicitly marked free. The model counts below describe runs, which can include multiple model interactions.

| Free model or route | Observed runs |
|---|---:|
| OpenCode Muse Spark 1.3 Contributor Free | 25 |
| OpenCode Beam Free | 18 |
| OpenCode DeepSeek V4.1 Flash Free | 16 |
| OpenCode Cat Jam Free | 11 |
| OpenCode MiniMax M3.1 Flash Free | 4 |
| OpenRouter Free Router | 4 |
| OpenCode GLM 5.3 Flash Free | 3 |
| OpenCode Space Bunny Free | 3 |
| OpenCode Step 5 Preview Free | 3 |
| OpenCode Exo Free | 1 |
| OpenRouter Cohere North Mini Code Free | 1 |
| OpenRouter NVIDIA Nemotron 3 Ultra 550B Free | 1 |
| OpenRouter Poolside Laguna S 2.1 Free | 1 |

The remaining 43 observed OpenCode runs used Big Pickle, CLIProxy, or OpenAI routes. OpenCode's aggregate database usage could not be apportioned by these route labels in this audit.

The ARM task also recovered 602 timed runs from the database after excluding 14 threads with “audit” in their titles. That subset totals **182h 37m** summed and **110h 24m** after merging overlapped intervals. The broad cross-host timing table above retains the original thread inventory because the two ARM queries have different inclusion rules. The ARM usage figures also use the title-filtered audit scope.

## Update 1 December 2026

Local usage was re-read from the refreshed T3 usage cache (v18; 1,521 linked provider threads plus any session under a `cadence-rust` path). Rates are the per-token effective rates implied by the 21 Nov evidence, including the 5-minute/1-hour cache-write mix. On the overlapping period (through 20 Nov) this method gives $1,170 against $1,178 originally. Evidence: [ai-usage-20261201-local.json](evidence/ai-usage-20261201-local.json).

| Local model | Total tokens | Estimated USD |
|---|---:|---:|
| Claude Sonnet 5.5 | 2,600,627,931 | $777.04 |
| Claude Opus 5.5 | 612,645,977 | $401.68 |
| GPT-6.1 Sol | 1,011,422,146 | $159.11 |
| Claude Haiku 5.5 | 522,101,079 | $34.91 |
| GPT-6 Luna | 2,181,258,161 | $31.13 |
| GPT-6.2 Sol | 129,555,156 | $21.06 |
| GPT-6.1 Terra | 74,689,305 | $12.03 |
| **Total local** | **7,132,289,755** | **$1,436.96** |

- Local cost grew by about $259 since 21 Nov. Spend from 21 Nov to 1 Dec was about $267 (roughly $24 a day).
- Spend from 25 Nov to 1 Dec was about $156, falling from about $47 a day to about $10 on 1 Dec.
- Spend from 4 Nov (History phase) to 1 Dec was about $928, roughly 65% of the local total.

### ARM host

A T3 audit on the ARM host re-read its usage cache and found only 958 records (about $16, Claude only, nothing after 18 Nov, no Codex models). This is inconsistent with the 21 Nov ARM audit (30,968 records, about $182.48) and is treated as an incomplete cache, not as a result. OpenCode on ARM shows 53 sessions, 19.06M input, 1.58M output, 0.93M reasoning and 1.41B cache-read tokens, all recorded at $0.

### Combined estimate

| Component | USD |
|---|---:|
| Local, refreshed 1 Dec | $1,437 |
| ARM, last reliable figure (21 Nov) | $182 |
| **Combined floor** | **about $1,620** |

The combined figure is a floor: ARM spend after 21 Nov is not included. Run-time and outcome tables above are not refreshed. Cross-host overlap was not checked. Figures are rate-based estimates, not invoices.
