# Go MySQL and Rust Matching persistence interop

`../run-matching-mysql-interop.py` is an opt-in mixed-language harness. It
starts a disposable `mysql:8.0.36` container, initializes the exact schema at
`go/schema/mysql/v8/cadence/schema.sql`, and exercises this sequence:

1. Go's SQL `TaskStore`, wrapped by the real `persistence.TaskManager`, writes
   a leased task list and tasks. Go's SQL `DomainStore` writes two domain rows
   and notification versions. One domain and one task use `thriftrw_snappy`
   while their peers use `thriftrw`.
2. The ignored Rust integration test reads those Go rows, checks UUID paging,
   domain notification versions, task paging/count, stale-range rollback,
   transaction fencing under concurrent lease renewals, expiry metadata, and
   restart durability. It renews the Go queue and writes a task for Go to read.
3. Go `TaskManager` reads the Rust-updated lease/task rows and performs the
   range-fenced delete for the expired Rust task list.

The [timeout validation script](../run-matching-mysql-timeout-validation.sh) runs the vendored driver's unit tests from a temporary copy before invoking the [interop harness](../run-matching-mysql-interop.py). The harness needs Docker, the pinned Go reference and a Rust toolchain on a hosted runner. It also exercises MySQL cancellation, connection recovery and TLS.

This check covers the persisted expiry deadline and fenced delete. For service-level expiry and restart behavior, use the [mixed-service gate](../../e2e/gates/README.md).
