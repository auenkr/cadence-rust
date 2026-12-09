# DynamoDB staging recovery

Branch `t3/dynamodb-staging-recovery` starts from topology snapshot
`202281d72216c4cf84bdb14ce86fb961aa96e9d1`. The checkpoint formatting commit
`a87ebb4e6` applies the hosted formatter to untouched snapshot files so
the workspace CI formatting prerequisite can pass. A topology integration
that already formatted those files can omit that commit.

## Runtime behavior

- The native default-table factory starts both recovery jobs. Standalone
  History's execution-table override starts History recovery, and the
  standalone Matching queue-table override starts Matching recovery. The
  last table handle aborts its task. Once DynamoDB has accepted a request,
  the existing database fences and idempotent deletes also cover shutdown.
- A staging guard has a five-minute lease, renewed in the same transaction
  as each staged chunk or task batch. Recovery checks the current phase and
  lease again in the transaction that claims a candidate. Each writer must
  still own the pending phase to stage more data or publish its references
  and receipt. A writer stalled beyond the lease interval can lose its
  attempt and retry. Existing guards without a lease use a one-hour grace
  period based on their original timestamp.
- History discovers candidates through a filtered table scan. Matching
  queries its guard partition. Both cap each discovery page at 32 evaluated
  rows and continue through empty filtered pages using DynamoDB's cursor.
  Each visit deletes at most 12 History chunks or four Matching references
  and their task rows. Matching deletes a task only while its stage ID
  agrees with the abandoned reference. Recovery keeps an abandoned guard
  until its chunk or reference partition has drained.
- The History scan needs DynamoDB `Scan` permission along with the store's
  existing transactional and item permissions. The filter reduces returned
  data. DynamoDB still charges for the items it evaluates. Further
  qualification should measure the time and read cost of a complete sweep
  on large tables. The current lease uses application wall clocks.

## Retention follow-up

Committed History stage guards and chunks survive recovery. Historical
revisions can leave superseded committed chunks after the current pointer
moves or a row is deleted. A separate retention design needs to account
for live references and readers with an already loaded pointer.
Committed Matching guards remain necessary for task visibility, and
receipts preserve replay behavior. Matching normally removes completed
reference rows inline. Committed reference rows left by a crash during
that cleanup stay outside this recovery pass. History branch deletion
recovery is tracked separately.

## Hosted checks

- Hosted formatting succeeded at
  `96dae7ff70fad6589699384fb37c1a87898bbac6`.
  [Run 48218636846](https://github.com/auenkr/cadence-rust/actions/runs/48218636846)
- Clean-target workspace formatting and clippy passed at
  `a87ebb4e6bff53632ce07174f6bda2c0f0a1c68f`. The first attempt was
  cancelled after the existing
  `mongodb::tests::database_is_required_but_connection_is_lazy` test
  stayed active for more than 26 minutes. The second attempt passed that
  point and failed the existing
  `matching_mysql::tests::timed_domain_query_cancels_a_stalled_mysql_handshake`
  fixture while waiting for a loopback handshake. The focused run below
  passed both tests.
  [Attempt 1](https://github.com/auenkr/cadence-rust/actions/runs/48218738678/attempts/1)
  [Attempt 2](https://github.com/auenkr/cadence-rust/actions/runs/48218738678/attempts/2)
- The third attempt at the same source SHA finished successfully.
  Workspace formatting, clean-target workspace clippy, workspace tests,
  the DynamoDB Local gate and the additional repository checks passed. Both Local binaries exited 0 in the write and read phases, and the
  staging read phase took 32.37 seconds. Staging test binary SHA256
  `596c3dd6823692725ad07aa2894cd7a17396288bd77a3299adad96bb09bfe732`.
  Existing restart test binary SHA256
  `e55f8de37f36544c9cae4463347c740fef2cf29c0c5b6de2386b02b2c7206c36`.
  [Attempt 3](https://github.com/auenkr/cadence-rust/actions/runs/48218738678/attempts/3)
- The focused clean-target `cadence-persistence` run at
  `601b94de96d0a808d6b5d872deb793d0c808c128` finished successfully,
  including clippy, crate tests and the DynamoDB Local gate. The existing restart test and the staging
  fixture both exited 0 in both processes. The staging read phase finished
  in 32.38 seconds. Staging test binary SHA256
  `596c3dd6823692725ad07aa2894cd7a17396288bd77a3299adad96bb09bfe732`.
  Existing restart test binary SHA256
  `e55f8de37f36544c9cae4463347c740fef2cf29c0c5b6de2386b02b2c7206c36`.
  [Run 48222510780](https://github.com/auenkr/cadence-rust/actions/runs/48222510780)
- The Local gate starts the persistence test binary once per phase and
  restarts the DynamoDB container between phases. The staging fixture
  exercises expired leases, legacy guards, resumed partial cleanup,
  continued filtered pagination, live leases, committed data and receipts,
  conditional task cleanup, repeated startup, and both orders at the
  renewal-versus-recovery fence.
