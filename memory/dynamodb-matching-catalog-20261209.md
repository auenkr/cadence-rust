# DynamoDB Matching task-list catalog

Branch `t3/dynamodb-matching-pagination` started at native topology
`10e8fb9e9194d52a66b9097a9d6603c00709ba6f`. The change covers Matching
`ListTaskList` and its identity metadata.

- The catalog stores active UTF-8 identities in one DynamoDB partition. The
  canonical list still holds the range, revision, ack level and blob. Creating,
  recreating or deleting a list changes catalog membership in the canonical
  revision-fenced transaction.
  Renewing an active lease and updating its data use the canonical row alone.
- The listing reads a strongly consistent catalog query in batches of up to 128
  rows and reads the current canonical value for each returned identity. It
  keeps the existing exclusive cursor over UUID, name bytes and signed task
  type. The next token appears only when another live result exists. Each
  request observes current state at the time of its reads, as before.
- Names beyond 452 bytes share a bucket for their common prefix within their
  domain. The query visits only the relevant bucket and bounds retained results
  by the requested page size. A bucket with many names sharing the same domain
  and first 452 bytes is still reread when continuing within that bucket.
  The original 8 KiB name limit and native arbitrary-byte queue support apply.
- Upgrading a populated table requires upgrading all Matching writers before
  the first catalog listing. That listing performs a one-time table scan for
  legacy list identities and backfills them idempotently. It checks for live
  data transactionally before inserting each identity and only writes the
  durable readiness marker after the complete scan. Interrupted backfills can repeat the scan. Older writers
  must be kept off the table after initialization because they cannot publish
  new catalog membership. New writers can create and delete lists throughout
  the backfill.

The hosted persistence regression uses the existing DynamoDB Local restart
gate. Its catalog table mixes old-format active and deleted rows, current
leases, a native non-UTF-8 identity, unrelated large rows, signed type and
name-prefix boundaries, an 8 KiB queue name, and a fenced delete/lease race.
It verifies ordered pagination and tokens at several page sizes before and
after restart.

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-matching-pagination -f clean_target=true -f dynamodb_local=true
```

[Hosted validation and binary checksum](evidence/dynamodb-matching-catalog-20261209.md).
