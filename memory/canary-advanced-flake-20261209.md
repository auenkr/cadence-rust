# Advanced canary flake audit, 2026-12-09

## Original failure and rerun

Each case cell is completed / unsuccessful closed executions. The run ends after a fixed 12 minutes, so in-flight work can explain different closed totals.

| Run | Implementation | Job | Ordinary visibility | Archived visibility | Sanity | History archival | Batch | Search attributes |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| [47471871072](https://github.com/auenkr/cadence-rust/actions/runs/47471871072) | Go | Pass | 23/0 | 20/2 | 19/2 | 23/0 | 23/0 | 23/0 |
| [47471871072](https://github.com/auenkr/cadence-rust/actions/runs/47471871072) | Rust | Fail | 22/1 | 22/1 | 19/2 | 23/0 | 23/0 | 23/0 |
| [47478338799](https://github.com/auenkr/cadence-rust/actions/runs/47478338799) | Go | Pass | 23/0 | 21/1 | 19/1 | 23/0 | 23/0 | 23/0 |
| [47478338799](https://github.com/auenkr/cadence-rust/actions/runs/47478338799) | Rust | Pass | 23/0 | 21/2 | 19/2 | 23/0 | 23/0 | 23/0 |

The original run used head `fd24063b9f8bbd30717153a422fa2df7da9599f6`. The passing rerun used `6cb8c6446feb3e325e54dd6b90d18a4bd6520dbe`, which differs only in a memory note. The job logs and previously preserved artifacts record identical Rust binaries.

| Binary | SHA256 |
| --- | --- |
| cadence-server | `f8406f7ebbf31aca92a92aa58d5e1adf414c934877ca04fa2eb0f519dec07bde` |
| cadence-history | `89538bb39680ff2f306967ca3aa762c89016f9a7793bc5607b8c51330e8a09bf` |
| cadence-worker | `de17a884d2b5f93df3dda1fea8fc51b04b025eb39ffdbb284024f7517f247b4f` |

- The failing Rust `activity.visibility` returned `listOpenWorkflow returned 0 executions, expected=1` at 04:11:03.872 UTC for workflow `cadence.canary.cron-workflow.sanity-2026-12-05T04:11:01Z/workflow.visibility`, run `5ed66b1c-f189-4fd4-b8aa-a0e2e01aed1d`. The failure was about 2.117 seconds after workflow start and failed its sanity parent. The gate failed on that parent. [Preserved client error and workflow row](evidence/advanced-canary-visibility-47772980234/source-excerpts.tar.gz) [Failed Rust job](https://github.com/auenkr/cadence-rust/actions/runs/47471871072/job/145522109463)
- The separate archival failure was `failed to list archived workflows` with `TimeoutType: START_TO_CLOSE`. It failed its sanity parent with `workflow.archival.visibility failed: TimeoutType: START_TO_CLOSE`. The original Go job, original Rust job and both rerun jobs tolerated every archived-visibility failure and its parent under the existing 25% threshold. The Go canary runs another workflow and polls the filestore visibility read every five seconds. The timeout identifies the exhausted activity deadline. The logs do not identify which archive step consumed it. [Earlier Go reproduction](canary-advanced-20261202.md)
- GitHub still serves the original job logs. The run artifact endpoint lists zero artifacts after the workflow's three-day retention period. The checked-in timing audit preserves the original ordinary visibility error and closed row. Its instrumented run found one hit on the first open query for all 23 completed ordinary visibility executions in each arm. It has no publication, indexing, or search trace for the original miss. [Timing audit](evidence/advanced-canary-visibility-47772980234/README.md)
- A later Go-only advanced arm failed a different Elasticsearch check. In attempt 1 of run `48004813357`, `workflow.searchAttributes` returned `listWorkflow returned 0 executions, expected=1` in run `8d10ce87-fff2-4956-b39e-42e3776dcccc`, failing its sanity parent. Go ordinary visibility passed 23/23 in that arm. [Run attempt](https://github.com/auenkr/cadence-rust/actions/runs/48004813357/attempts/1) [Go artifact](https://github.com/auenkr/cadence-rust/actions/runs/48004813357/artifacts/16143362585)

## Paths checked

- Ordinary visibility takes one sample after a two-second workflow sleep. Go and Rust resolve the domain and pass the workflow ID, open-execution predicate and start-time bounds to Elasticsearch. Both retain a final start-time bounds check on the hits. History publishes the visibility update asynchronously, through Kafka and the Worker bulk indexer. Both configurations default to a one-second bulk flush, followed by Elasticsearch refresh. This path can serve an empty response before the start document is searchable. The original failure provides no trace to identify which stage was responsible. [Go canary](../go/canary/visibility.go) [Go store](../go/common/persistence/elasticsearch/es_visibility_store.go) [Rust Frontend query](../rust/crates/cadence-frontend/src/es_visibility.rs) [Rust Worker bulk processor](../rust/crates/cadence-worker/src/indexer/bulk.rs)
- The archived-visibility activity has a three-minute start-to-close deadline. It waits for an external workflow and then polls by workflow ID, type and close-time window. It retries empty results, unexpected run IDs and non-`BadRequest` errors until the validation succeeds or the activity deadline expires. History's close path invokes visibility archival after recording the close in both implementations. Frontend queries the filestore independently of ordinary Elasticsearch visibility. A terminal `START_TO_CLOSE` can cover either the external workflow wait or the archive lookup loop. [Go canary](../go/canary/visibilityArchival.go) [Go History](../go/service/history/task/transfer_task_executor_base.go) [Rust History](../rust/crates/cadence-history/src/task/transfer_task_executor_base.rs) [Rust Frontend reader](../rust/crates/cadence-frontend/src/archive_readers.rs)

## Comparison dispatches

All runs use the default 12-minute advanced canary with Kafka, Elasticsearch and filestore archival. The eight original workflow runs on `master` exercise both Go and Rust against MySQL. The audit branch adds database and implementation selectors for the remaining runs while keeping the Go and Rust source trees identical to `master` at the experiment base.

| Scope | Run head | Runs |
| --- | --- | --- |
| Paired MySQL on master | `5e2e7d5fbcf5f144fba9cdcc0ff39aa9f9997c0f` | [48135564022](https://github.com/auenkr/cadence-rust/actions/runs/48135564022), [48135571022](https://github.com/auenkr/cadence-rust/actions/runs/48135571022), [48135577983](https://github.com/auenkr/cadence-rust/actions/runs/48135577983), [48135584839](https://github.com/auenkr/cadence-rust/actions/runs/48135584839), [48135590946](https://github.com/auenkr/cadence-rust/actions/runs/48135590946), [48135598491](https://github.com/auenkr/cadence-rust/actions/runs/48135598491), [48135603720](https://github.com/auenkr/cadence-rust/actions/runs/48135603720), [48135610176](https://github.com/auenkr/cadence-rust/actions/runs/48135610176) |
| Paired PostgreSQL | `a01384d2acf1ceea73b7f7b8e625dd813b3b797a` | [48135820362](https://github.com/auenkr/cadence-rust/actions/runs/48135820362), [48135826976](https://github.com/auenkr/cadence-rust/actions/runs/48135826976) |
| Paired Cassandra | `a01384d2acf1ceea73b7f7b8e625dd813b3b797a` | [48135834630](https://github.com/auenkr/cadence-rust/actions/runs/48135834630), [48135839392](https://github.com/auenkr/cadence-rust/actions/runs/48135839392) |
| Go-only MySQL | `a01384d2acf1ceea73b7f7b8e625dd813b3b797a` | [48135799976](https://github.com/auenkr/cadence-rust/actions/runs/48135799976), [48135807045](https://github.com/auenkr/cadence-rust/actions/runs/48135807045), [48135812596](https://github.com/auenkr/cadence-rust/actions/runs/48135812596) |

```bash
scripts/ci/gh-run.sh dispatch canary-advanced.yml master
scripts/ci/gh-run.sh dispatch canary-advanced.yml t3/canary-flake-20261209 database=postgres arm=both
scripts/ci/gh-run.sh dispatch canary-advanced.yml t3/canary-flake-20261209 database=cassandra arm=both
scripts/ci/gh-run.sh dispatch canary-advanced.yml t3/canary-flake-20261209 database=mysql arm=go
scripts/ci/gh-run.sh summary <run-id> --keep
```

## Comparison results

The first six paired MySQL Go jobs passed. Across their artifacts, ordinary visibility completed 138 of 138 closed workflows. Archived visibility failed 14 of 134 closed workflows. All 14 failures report `TimeoutType: START_TO_CLOSE`, and each propagated to its sanity parent. The gate tolerated those failures. Rust and the remaining Go jobs are still running or queued.
