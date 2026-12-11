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
  dispatched at `1ce78b5c00d24b274110abe2758ef1850697cbb4`.

Changing the TLS provider can change the supported certificate and
handshake combinations. The SQLite SDK smoke and benchmark exercise
workflow behavior and the native role launch and recovery path. They
do not qualify all outbound HTTPS consumers, OAuth deployments,
archival endpoints, or configured proxies for a release.
