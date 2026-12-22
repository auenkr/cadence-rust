# Release qualification in progress, 22 December 2026

[Workflow ledger](runs.csv) records dispatch inputs, exact source revisions and hosted run links. Rows marked queued, pending or in progress need a fresh status check. Runs cover several revisions and do not certify a single release binary.

The first Go advanced canary reported one failed visibility archival execution on [MySQL](https://github.com/auenkr/cadence-rust/actions/runs/51008743205) and six on [PostgreSQL](https://github.com/auenkr/cadence-rust/actions/runs/51008867291). The parent failed in each case. [Cassandra](https://github.com/auenkr/cadence-rust/actions/runs/51008873239) completed all 23 visibility archival executions. The three basic Go jobs passed their original sanity checks. Commit `9583c285c` changes cleanup jitter for a separate comparison. The upstream timeout and required completion criteria remain in force.

The [standalone TLS probe](https://github.com/auenkr/cadence-rust/actions/runs/51009727376) failed during negative startup testing because the staged dynamic configuration was missing from its lookup path. Commit `bf86bb1cd` corrects the path. [Rerun](https://github.com/auenkr/cadence-rust/actions/runs/51012447845).

[Executable hashes](hashes.csv) come from the named artifact manifests, including baseline binaries. Join the run number to the final path component of each workflow link. A recorded hash by itself says nothing about the result.

The [SQL writer oracle](https://github.com/auenkr/cadence-rust/actions/runs/51009735608) failed to compile the test-only Go registry overlay. The pinned registry takes a shard count. The fix uses 1,000 shards as in the adjacent upstream tests and checks the verbose output for both oracle names.
