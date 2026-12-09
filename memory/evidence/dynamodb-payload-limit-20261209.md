# DynamoDB oversized config and domain payloads

Implementation branch `t3/dynamodb-payload-limit` starts at the pinned topology commit `202281d72216c4cf84bdb14ce86fb961aa96e9d1` with the topology formatting-only change from `768d48969` applied separately. The pinned Go source is `1942827eba428917911824b8b701d0ff9861fb73`. Its MySQL schema stores both `domains.data` and `cluster_config.data` as `MEDIUMBLOB`. The corresponding PostgreSQL schema uses `BYTEA`.

The payload changes are `b81f1ad51` (config and shared staging), `593e9025f` (domains), and `9059302fa` (fixture formatting). For topology descendants of `768d48969`, apply these three commits in order. The patch merges cleanly when using the common formatted tree as the base against topology snapshot `d44d7dce8`.

Config and domain rows store bytes inline when they fit. Larger writes store immutable binary chunks in the existing publication format. The transaction applies the config version condition or the domain UUID, name index, and notification counter conditions alongside the manifest and the stage commit marker. Reads are strongly consistent and verify the length and SHA256 of staged payloads.

The publication guard arbitrates recovery and commit. A canceled row transaction leaves the old row and indexes visible and allows guarded cleanup of the rejected chunks. A timeout or other ambiguous failure leaves the stage untouched by the writer. A retry uses the normal row conditions, and the existing expired-stage reaper can abandon interrupted staging. Committed chunks from superseded or deleted domains are retained so readers that already fetched a manifest can finish. The shared staging implementation caps one payload at 64 MiB, uses 256 KiB chunks, and writes at most 12 chunks per staging transaction.

## Hosted validation

```sh
gh workflow run rust-ci.yml --ref t3/dynamodb-payload-limit -f clean_target=true -f dynamodb_local=true
```

The DynamoDB Local gate uses a new process after restarting the database. It checks a 410 KiB binary config, duplicate-version rejection with a different payload, and latest-version ordering across inline and oversized rows. It also checks a 410 KiB domain description, creation and update, failed write conditions, name and UUID lookups, paging across inline and staged rows, and conversion back to inline data.

| Run | Head | Conclusion | DynamoDB Local Rust binary SHA256 |
| --- | --- | --- | --- |
| [Initial workspace validation](https://github.com/auenkr/cadence-rust/actions/runs/48218273774) | `593e9025f29c090dd54891dc39f453292e5f2315` | Formatting failed before clippy on two fixture lines. | — |
| [Clean workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48218384613) | `9059302fa94883919cd2187d80df053acd5b13ea` | Workspace formatting and Clippy passed. Cargo test exited 101 on two timing-sensitive tests in `cadence-matching/tests/matching_longpoll_expiry_parity.rs`, which use SQLite. The restart gate was skipped. | — |
| [Clean persistence crate and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48220392157) | `9059302fa94883919cd2187d80df053acd5b13ea` | Success. Formatting, persistence Clippy, crate tests, and DynamoDB Local restart passed. Build, write, and read exited 0. | `7b46fd398f887bbf101f1e0e26e6cd8034310b6075b31a641b9f81cda5298a19` |
| [Clean workspace retry and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48220433558) | `9059302fa94883919cd2187d80df053acd5b13ea` | Success. Workspace formatting, Clippy, tests, and the additional repository checks passed. DynamoDB Local build, write, and read exited 0. | `7b46fd398f887bbf101f1e0e26e6cd8034310b6075b31a641b9f81cda5298a19` |
