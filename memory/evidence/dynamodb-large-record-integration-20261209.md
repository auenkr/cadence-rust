# Native DynamoDB integration ledger

Integration branch `t3/dynamodb-large-record-integration` starts at
`fe27fdc0bcf63fdc8adfd07f8e7b7b8b127b0f04` from
`t3/dynamodb-integration-ci`, which contains the topology, mutation receipts,
and fenced History branch deletion recovery. The baseline's fixtures and
evidence are inherited. The baseline's successful hosted validation was
picked from `7fc7dedd71ee2925c4b3124df00f6281b100185e` as
`c09ba779f633b44a3f02a375c8c115ea328fe81f`, with identical baseline code.

## Large config and domain records

Source evidence head `3e6a972780ffaf17d617ca9f8e2310197e6e4e88`.
The payload branch's queue-adapter formatting commit `0db98120f` has the
same patch as baseline ancestor `768d48969`.

| Source commit | Integration commit | Change |
| --- | --- | --- |
| `b81f1ad51b6625be9b7610b4eb084efd3fc8abe9` | `8df3320db74900baa067965b180e0419d9b9e863` | Config and shared payload staging |
| `593e9025f29c090dd54891dc39f453292e5f2315` | `1c3f158310283ebdcdf8d4b85caf1ae423085b74` | Domain metadata and payload publication |
| `9059302fa94883919cd2187d80df053acd5b13ea` | `e5728f89c2e3e0714b9ea7c297be1273ab6b60c2` | Hosted restart fixture formatting |
| `289077a93be5b158bbefaafcfc9271d171a0422d` | `3668b5ed9052192aee230a6a5f7ded0d4584961b` | Source restart evidence |
| `3e6a972780ffaf17d617ca9f8e2310197e6e4e88` | `730f731ae20597ee8128a0dfad10068cd55edda5` | Source workspace evidence |

Config/domain rows use inline data within a 400 KiB item budget with 1 KiB
reserved for overhead and an allowance for key and metadata bytes. Shared
staging caps each encoded payload at 64 MiB, uses 256 KiB chunks, and limits
a staging transaction to 12 chunks plus the guard. A conditional config or
domain metadata transaction publishes the manifest and commits its guard.
Reads verify the payload length and SHA256. Superseded and deleted domain
chunks remain available to in-flight readers. Committed-payload garbage
collection is open.

## History ordered task reads

Source checkpoint `1483cfefb51a975740bbe768122ca3ab8d738cb3`. Tested
code head `f7a66d623e9373e9150c3dfedb6e3df681dbbd78` passed clean
workspace and DynamoDB Local validation in
[48220166474](https://github.com/auenkr/cadence-rust/actions/runs/48220166474).

- Integrated the net code from `4815cdd573c2d2a86f3a52bbf3b15f44c3f38b8d`,
  `4f0631a430d9bad732bb942eb109642a14082df8`,
  `028a9145de28a3c4fab73e9a7d945a87a35893c5`,
  `9ea4ed56ada7b1b570ac443eca243f4ec7c8a050`, and
  `f7a66d623e9373e9150c3dfedb6e3df681dbbd78` as
  `f1f04bf34c3434cef0a47c1a16ece10fb53ba36c`. The integration retains
  the logical receipt and fenced branch-recovery checks and shares the
  oversized-record payload reference builder.
- Evidence picks are `47eab7ffe59b09981eeef9db72f6a2d5bb59c7d4` to
  `d5338c412d601c8c5be8ecb7fd89951bbd6cbdb0`,
  `0db1e0d8e2298de9d8fbd8a443b8d40cc5688a18` to
  `f3adc8b649abac8937a0e28e6559c9fa3e951090`, and
  `1483cfefb51a975740bbe768122ca3ab8d738cb3` to
  `7aa2e23e8ccb6241646cfdb05c58a8c70bbd8f80`.
- Drain legacy History writers before deployment. First indexed use imports
  each shard's retained batches and fences activation on the legacy revision.
  Interrupted imports can repeat that scan. Keep History writers on the
  indexed implementation after activation. Same-cluster transfer, timer, and
  replication use ordered pending partitions. Cross-cluster queue indexing
  and committed-payload garbage collection remain open.

## Abandoned staging recovery

Source evidence head `532b423894c2d8f831b6db86a2cfd52d6a65e098`.
Tested head `601b94de96d0a808d6b5d872deb793d0c808c128` passed the
focused DynamoDB Local restart and recovery race fixture in
[48222510780](https://github.com/auenkr/cadence-rust/actions/runs/48222510780).

- Integrated the net code from `ee7d56a905ec6484b9bd56205430849e780d9939`,
  `96dae7ff70fad6589699384fb37c1a87898bbac6`, and
  `407c03d9e28653267dba88d5b8ad51f5b8453707` as
  `04d390863e09deb247826795b6a51ad39b3288c0`.
  The baseline already contains the unrelated snapshot formatting from
  `a87ebb4e6bff53632ce07174f6bda2c0f0a1c68f`.
- Evidence picks are `601b94de96d0a808d6b5d872deb793d0c808c128` to
  `fb1363945d760b2173a0c27e9d44bd8b723c3e44` and
  `532b423894c2d8f831b6db86a2cfd52d6a65e098` to
  `73e5b73a0b051ccdf13011a8d954d825d86f32af`.
- The queue and large-record paths renew a five-minute lease per staging
  transaction. Reservation batches carry up to 32 three-action reservations
  plus a lease update. The reaper claims expired guards conditionally and
  gives pre-lease guards one hour. This replaces the queue-only branch's
  ten-minute age cutoff. Recovery discovers up to 32 rows per page and
  cleans up to 12 History chunks or four Matching references per visit.
  History guard discovery uses a charged table scan with application clocks
  and requires DynamoDB `Scan` permission.

## Matching task-list catalog

Source evidence head `60067ff5347e0f607cdb852fa34bd8959a7aee0d`.
Tested head `29dccc27d38642b04a2c3b6646b8e5f4875e3072` passed workspace
and DynamoDB Local validation in
[48222276779](https://github.com/auenkr/cadence-rust/actions/runs/48222276779).
The source restart binary SHA256 was
`8aafe42b5d5957984bfacc71d3ef0c94fc21f4d7831da7f6e1d71ea271cf7017`.
The net code and catalog notes come from `a4292fa9c93a82cbb83b19e696ddb5601431cb14`,
`8b86323c89270b3720f9010ad1bafcf29a6790e8`, and
`29dccc27d38642b04a2c3b6646b8e5f4875e3072`. The net integration is
`897a7685c243b9da7dc7a943265cdf82a5f830c8` with the source evidence
picked as `666a0d2cba416808b4614f355fabcf8064f4a1c2`.

Use an ordered rollout on populated tables. Drain the pre-index History
writers and reconcile any ambiguous v1 mutations against stored state.
Replace the pre-catalog Matching writers before permitting the first catalog
listing. The first indexed History operation scans each touched shard's
retained batches. The first catalog listing backfills legacy Matching rows.
Keep the upgraded writers in use after activation. An interrupted import or
backfill may repeat its scan.

The catalog queries up to 128 rows per request to DynamoDB and preserves the
exclusive UUID, name bytes, and signed task type cursor. The 8 KiB task-list
name limit remains in force. Names beyond 452 bytes with a shared domain and
prefix use the same bucket. A continuation inside a large shared-prefix
bucket can reread that bucket.

## Planned cross-cluster failover gate

Source checkpoint `ca6dc15046e92f7bc63699c790028a7c916f45ea`. The validated
gate code at `6c633a4ea96a14513279bff33ec6d9f9e0be0320` passed all 48
checks in [48225021350](https://github.com/auenkr/cadence-rust/actions/runs/48225021350).

| Source commit | Integration commit | Change |
| --- | --- | --- |
| `e1c65ea8b7663dd70274fe6762c69e2ecc184d90` | `b327d19dc766ab3cb56dd13e3e104ffac87a4a35` | Gate harness and workflow |
| `cc87f73f2b356fdac8b696ec0c68be267379148a` | `640d2ff3eea55f9f87e85636d8a9730a7e5b7916` | Fresh target workspace context |
| `b92ee3c8f6198c26e1bd5f31c92fd902ae54d78d` | `52675dfc2299f71f4e8fb59118d0901752bbabd3` | Separate Frontend listeners |
| `30248cc0c0e7a0ce5e09a4a04f92cdbe32bc2bfb` | `b728bea8a84afcb2628ca5a4e70cac5c47dd1dc1` | Gate and attempt evidence |
| `6c633a4ea96a14513279bff33ec6d9f9e0be0320` | `c5a88d2e9390a6628af90819bc4219c794fd9069` | Three core Ringpop seeds |
| `d7dcfd5ef3077ef19c003ecae2f27744d03d1f4a` | `f27da814f9a5dab5017883d41a6e20138b3b84e8` | First startup evidence |
| `ca6dc15046e92f7bc63699c790028a7c916f45ea` | `17ae2848fc22338cdbc0eb5e36a4cf04b6e7a065` | Passing failover evidence |

The gate runs two healthy Rust clusters on separate tables in the same
DynamoDB Local process. It verifies registration and replication of a
global domain, transfers ownership while the source stays healthy, and
resumes and completes the original SDK execution by its exact run ID on the
destination. Managed AWS DynamoDB, outage recovery, cross-cluster queue
indexing, and committed-payload garbage collection remain open.

## Validation

```sh
gh workflow run rust-ci.yml --repo auenkr/cadence-rust \
  --ref t3/dynamodb-large-record-integration -f package=cadence-persistence \
  -f clean_target=true -f dynamodb_local=true
```

The focused workflow uses standard `ubuntu-latest` runners and a fresh target
directory. The DynamoDB Local test container is limited to 1 GiB RAM with
matching swap limit, 1.5 CPUs and 2048 PIDs. The JVM heap is 512 MiB. The test
has a 90-second timeout per phase and uses a new Rust process after a database
restart. Evidence artifacts are retained for three days.

| Run | Tested head | Conclusion | DynamoDB Local Rust test binary SHA256 |
| --- | --- | --- | --- |
| [Source clean workspace and DynamoDB Local](https://github.com/auenkr/cadence-rust/actions/runs/48220433558) | `9059302fa94883919cd2187d80df053acd5b13ea` | Success | `7b46fd398f887bbf101f1e0e26e6cd8034310b6075b31a641b9f81cda5298a19` |
| [Large-record integration focused gate](https://github.com/auenkr/cadence-rust/actions/runs/48223755499) | `730f731ae20597ee8128a0dfad10068cd55edda5` | Success. DynamoDB Local build, write and read exited 0 | `690ae90d3e01e8f52616fd8eaab8d8e3304e8c4f4469b6f917cb70f9ec5faac6` |
| [Combined focused gate](https://github.com/auenkr/cadence-rust/actions/runs/48224844169) | `a5dabb8bb1b8b7fc0bf7570bc974b66965b83353` | Format, Clippy, crate tests, and both restart test builds passed. Write phase exited 101 at a receipt fixture assertion on the old History batch partition. The public queue assertion immediately before it passed. The fixture now checks the ordered pending partition for exactly one row. | `5ce1925b13ff7eac6935fe6de39ce9f0d78e0ef5d85745e1873e07d95dae36f7` |
| [Combined focused retry](https://github.com/auenkr/cadence-rust/actions/runs/48226179888) | `9be1ed13808e32acb7fdd215c1f33301f708cb45` | DynamoDB Local build, write, restart and read passed for both test binaries. | `95784c3c29da9f39da3c2cd4e8f3cc2a364cdcdef99c21e26a2a158516ac9dcc` |

The combined retry's staging test binary SHA256 was
`9dda8d2a0715744ca53ba4d3e16dc47b2ebba1eb48a1be9a55ffbab1fac80366`.
Both fixtures' build, write and read exit codes were 0.
