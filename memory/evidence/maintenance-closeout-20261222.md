# Maintenance closeout, 22 December 2026

The public quickstart uses the existing v0.5.1 release. No new server release or image was published. The main checkout switched from the unmerged volatile History experiment to master at `67e46351114563628e4a8b9a96324b68b0531013`. The branch remains available separately. No server code, schema or SDK interface changed.

## Hosted checks

| Check | Workflow head | Conclusion |
| --- | --- | --- |
| [Fresh workspace](https://github.com/auenkr/cadence-rust/actions/runs/51004217912) | `7b87fe4beffc6d33a26446b1dc06930866bfeb0d` | Success |
| [Published Compose quickstart](https://github.com/auenkr/cadence-rust/actions/runs/51005378807) | `2f6856bd45290dffa373c1911b2c8c0afab9696c` | Success |
| [Matching dependencies](https://github.com/auenkr/cadence-rust/actions/runs/51005734590) | `2f6856bd45290dffa373c1911b2c8c0afab9696c` | Success |
| [Compatibility path and fixture checks](https://github.com/auenkr/cadence-rust/actions/runs/51006477395) | `816098a5d1c1b6a8c7cb70c5c3abe466713081d9` | Success |
| [Final evaluation harness](https://github.com/auenkr/cadence-rust/actions/runs/51007017827) | `4f6cf8894a97c98a651fd35bb0767df7f53ff5a9` | Success |

The workspace and last documentation commit share the Rust tree `6d2860c91beee38b305b82e02c1cdd61ddd27540`, Go revision `1942827eba428917911824b8b701d0ff9861fb73` and overlay tree `1d104a2efe6ef478c8a9d0f5e9844d57e3195d9d`. Only the workspace README changed under Rust since the [December 11 snapshot](performance-snapshot-20261211.md). The Compose file, quickstart workflow, SDK driver and dependency check are unchanged since their recorded runs.

### Workspace

The manual run selected `clean_target=true`, skipped Rust cache restore and used `/home/runner/work/_temp/cargo-target-final`. The Clippy and test exit files were both zero. The 59 result lines in the workspace test log total 4,094 passed, zero failed and 45 ignored. Separate Worker SQL queue housekeeping, PostgreSQL pool wakeup and live Go/Rust Matching metrics steps passed. The redundant cached push run was cancelled. The workspace log archive SHA-256 was `f174166b3382645da328f312f6481cecb500908fc130cc0030e7932b3ddeed9f`.

### Published image

The Compose health check read a registered system domain. The bundled CLI registered `demo` over gRPC and confirmed one-day retention both before and after restarting Cadence. The existing Go SDK ran one warmup and one measured echo per phase with no failures. After restart the CLI queried the original workflow and run IDs and returned event 11, `WorkflowExecutionCompleted`. The all-in-one image digest was `sha256:799c018c584110f3cd041e3d8139271eaa132b3e71fa981e508583ea638c960d`. This test keeps MySQL running during the server restart.

### Executable SHA-256 values

| Executable | SHA-256 |
| --- | --- |
| Rust Matching metrics example | `626986b573eb5a08bb6162233680f6b4c6ecafb5fee9a6848a5ceb5572c4267d` |
| Pinned Go History peer | `7e28525870278447e568b6850dacd584d0ad2690fc65c6801309d36e5860ddab` |
| Rust Matching TChannel test | `7b901e408e2d76d0e20520d3910d78550b3d55356ec0db3e4dbd476143ac0787` |
| Rust PostgreSQL TLS and native store tests | `b3e8144641e71911ad5cfccaa23cbc84265635b83ca1669d6cd5287798fb063a` |

The dependency archive SHA-256 was `97cfd3602b37fd9009369c656566c5c15bff5c168f5c423c97b964da355470de`. The Go peer, TLS cases, native storage cross-read and fencing, and cleanup exit files were zero. These focused tests exercise three cases excluded by the default workspace command.

### Evaluation suite

The hosted checks cover 21 fixed-arrival tests, 37 paired benchmark tests, four SDK capacity tests, one heap diagnostics test and four probe path tests. The suite also checks tracked Python and Bash syntax, JavaScript lint, the Matching observer, Go driver builds, vet and tagged tests. The Go SWIM oracle reproduced the checked-in JSON without a diff. The benchmark comparison now derives conclusions from supplied manifests and rejects incomplete or failed evidence. Historical reports were preserved.

## Reproduction and limits

Use the [evaluation commands](../../evals/README.md) and the [Compose quickstart](../../README.md#run-the-published-release). The hosted artifacts expire after three days. The release checks above did not rerun every historical soak, cloud integration, service combination or benchmark. The earlier snapshot documents mixed-service hashes and the advanced canary archival exception. No new performance or complete parity claim is made.
