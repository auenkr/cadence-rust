# A single TLS stack for compact SQLite

The qualified compact SQLite static PIE already contains rustls for its
gRPC and TLS listeners, plus OpenSSL through the default reqwest HTTPS
backend. This branch evaluates reqwest's rustls native-root feature in
Frontend, service core, and Worker. The direct reqwest features still
include HTTP/2, charset support, system proxy support, and each
consumer's existing JSON or blocking features. The experiment keeps
the same pinned tool images, optimizer and link policy, SQLite layout,
SDK workload, and package archive format as the control.

The control is the package built at
`cbfaef1cf53faf18afbe0e02f02fd96ea7f29921`. It measured 46,683,920
installed bytes and 14,190,520 compressed bytes. The candidate adds
the three manifest changes, equivalent lockfile resolution, and a
package build assertion that the compact normal dependency graph
excludes OpenSSL and the native TLS connector. PostgreSQL still
requires OpenSSL in builds that include its optional driver.

- [Qualified control and restart](https://github.com/auenkr/cadence-rust/actions/runs/48669912655).
- [Hosted lock resolution](https://github.com/auenkr/cadence-rust/actions/runs/48746803879)
  passed at `0d27363936fdbe0619a07d5132fd0e188dd78aff`.
- [Candidate package and restart](https://github.com/auenkr/cadence-rust/actions/runs/48746950259)
  at `1ce78b5c00d24b274110abe2758ef1850697cbb4`.
- [Paired Go SDK workloads](https://github.com/auenkr/cadence-rust/actions/runs/48750196050)
  at `30ac604b57f38abe991e3b1f2ae432b6e951ac97`.

## Exact package recovery

The native restart job reopened the same workflow and visibility
SQLite files in WAL mode after killing all four role processes. The
original Go SDK signal-counter advanced from one to two completed
decisions, and 20 subsequent TChannel SDK echoes completed without
errors. All eight live executable digest checks matched the candidate
ELF. [Recovery artifact](https://github.com/auenkr/cadence-rust/actions/runs/48746950259/artifacts/16502104855)

## Package

The candidate ELF is **41,688,336 bytes (39.76 MiB)**, down **10.70%**.
The tool-free tar.xz is **12,777,988 bytes (12.19 MiB)**, down **9.95%**.
The static PIE retains packed relocations and unwind sections. The
compact dependency graph used rustls and the native certificate loader.
The OpenSSL and native TLS graph exclusions passed.
The installed ELF remains 6,110,153 bytes above the earlier
35,578,183-byte experiment budget. Compared with the sealed control,
`.text` shrank 3,203,936 bytes, `.rodata` 623,028 bytes,
`.eh_frame` 532,296 bytes, and `.data.rel.ro` 491,536 bytes.

| File | SHA-256 |
| --- | --- |
| Installed ELF | `dbc711bb0d76d433b1adf087821afb277e5d903ea55c967b1ad2a724d97ca9f0` |
| Tool-free tar.xz | `b7436d01318f8ee2bafdeacf5fbaa97b737eb5d148f024b9dce57633fbcc6e11` |

[Candidate package evidence](https://github.com/auenkr/cadence-rust/actions/runs/48746950259/artifacts/16501359640) ·
[Candidate archive](https://github.com/auenkr/cadence-rust/actions/runs/48746950259/artifacts/16502048241)

Changing the TLS provider can change the supported certificate and
handshake combinations. The SQLite SDK smoke and benchmark exercise
workflow behavior and the native role launch and recovery path. They
do not qualify all outbound HTTPS consumers, OAuth deployments,
archival endpoints, or configured proxies for a release.

## Durable SDK performance

The paired run passed all 60,000 measured workflows. Each shape used
four reverse-order pairs on its own hosted runner, with both packages
run on the same runner within each pair. The unchanged TChannel Go
SDK used two separate CPUs. The four Rust roles shared two logical
CPUs with fresh file-backed SQLite databases per cell. All 64 role
container image IDs matched the images assembled from the hash-checked
archives. The standalone recovery run checked live executable bytes.

| Median paired change | Echo | Ten activities |
| --- | ---: | ---: |
| Full throughput | −0.58% | +4.24% |
| Middle-half throughput | −0.56% | +2.48% |
| Server CPU per completion | +0.75% | −4.63% |
| p99 latency | +0.83% | +1.00% |
| Sampled peak stack memory | −1.13% | −0.53% |

Echo full throughput ranged from −3.25% to +5.33% across the four
pairs. One echo p99 was 49.75% higher. Ten-activity throughput fell
4.22% in one pair. The best candidate echo cell reached **140.12/s**
on its AMD EPYC 9V74 runner. The ten-activity pairs ran on an AMD EPYC
9V45 runner. The durable throughput target is 3,899/s.

[Echo artifact](https://github.com/auenkr/cadence-rust/actions/runs/48750196050/artifacts/16504570910) ·
[Activities artifact](https://github.com/auenkr/cadence-rust/actions/runs/48750196050/artifacts/16503562036) ·
[Echo cells](compact-native-roots-rustls-20261211/echo.json) ·
[Activity cells](compact-native-roots-rustls-20261211/activities.json)

## Workspace and disposition

Hosted formatting, uncached workspace Clippy and workspace tests
passed at `3af48b00d78afa66e13d71c3c0c799b477f5ee17`. The Rust tree
matches the packaged candidate. The test step reported 4,094 passed,
zero failed, and 45 ignored. The separate Worker SQL housekeeping and
PostgreSQL contention checks each passed one test.
[Workspace run](https://github.com/auenkr/cadence-rust/actions/runs/48751418494) ·
[Logs artifact](https://github.com/auenkr/cadence-rust/actions/runs/48751418494/artifacts/16504173819)

The smaller package remains an evaluation. The focused outbound
HTTPS checks below cover Frontend startup against a local JWKS
endpoint. Cloud archival and live provider compatibility remain
unverified. Echo throughput stayed near the baseline and
one echo pair had a substantial tail-latency regression.

## Outbound HTTPS parity

[Run 48755523630](https://github.com/auenkr/cadence-rust/actions/runs/48755523630)
passed at `ad4db3154644c83ffb57870a71d62e6a3083027d`. Both sealed
packages started the real SQLite-backed History and Matching peers.
Their Frontends rejected the untrusted certificate and the certificate
with a mismatched hostname before the HTTPS server received a request.
With the fixture CA supplied via `SSL_CERT_FILE`, each Frontend fetched
the JWKS over TLS 1.3 and opened its local listener. Both successful
Frontends matched the exact live ELF hashes from their archived packages.
[Package hashes and startup logs](https://github.com/auenkr/cadence-rust/actions/runs/48755523630/artifacts/16507880219)

## TLS 1.2 and proxy follow-up

[Run 48792944019](https://github.com/auenkr/cadence-rust/actions/runs/48792944019)
passed at `3a031b9b1daebd65f4f7d856483645ae9f776765` using the same
two sealed packages. Both Frontends fetched the JWKS over direct
TLS 1.2 and 1.3, and over TLS 1.2 through an HTTP CONNECT proxy set
with `HTTPS_PROXY`. With `NO_PROXY=localhost`, both fetched the keys
directly and opened no proxy tunnels. Both rejected an untrusted
certificate on the direct and proxied routes and rejected a direct
hostname mismatch before sending the HTTP request. All eight successful
Frontend launches matched their sealed ELF SHA-256.

[Logs and package identities](https://github.com/auenkr/cadence-rust/actions/runs/48792944019/artifacts/16524879627),
artifact ZIP SHA-256
`24daf38ddf2f93af4a948482e66bf8eee8b5f27441d9f33609c5d20f1b21ec85`.
