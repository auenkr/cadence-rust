# Carrying the decoded Frontend decision completion request

The qualified compact package is 44.52 MiB installed and 13.53 MiB
compressed. It reached 105–109 durable Go SDK echoes/s in the frozen
two-CPU comparison. The 100× target is 3,899/s, which allows 0.513 CPU-ms
per echo for all server roles.
[Qualified package and baseline](https://github.com/auenkr/cadence-rust/blob/3acc3d1d0/memory/evidence/performance-closeout-20261211.md)

The previous Frontend fixture used 1.106 CPU-ms per echo over public
TChannel with typed replies and inline peers. It still converted every
public request to JSON. Decision completion happens twice per echo, and
both requests carry nested decisions and payload bytes.
[Typed reply baseline](frontend-typed-dispatch-20261211.md)

## Compared paths

Both arms keep the same Thrift decode, typed replies, Frontend wrappers,
History peer request encoder and inline peers. The candidate keeps the
decoded completion request for the duration of the call. It supplies the
existing wrappers with the token, identity and decision count. The original
request is used at the local backend after admission and token-envelope
preparation. The fixture requires local routing. The request projection is
compiled only into the test build.

The same optimized test executable runs both arms on two server logical
CPUs with separate driver CPUs. Four repetitions alternate arms and
compare public TChannel and socket-free Thrift dispatch. Verification
checks the five expected History completion protobufs per arm, including
the returned-decision case with nonempty execution context, sticky
attributes and multiple query results. It also checks the existing SDK
result and 11-event histories, public wire errors and Matching poll
cancellation. The timed cells use fixed worker requests, synthetic
successful peer calls and captured batches, so the result measures a
Frontend CPU component of the durable SDK path.

## Hosted validation

[Comparison 48785096553](https://github.com/auenkr/cadence-rust/actions/runs/48785096553)
at `f27e0b7ce8534e1c78840a4e463cea862a576f6d` failed during compilation.
The oracle used the parent conversion module to look up a function in
the client submodule. The hosted formatting ZIP matched GitHub's
SHA-256 `3a6c8cb6fac488b2ec7fdd32f2b852a0c50884aece6b9195f784f27e52fb05eb`.
The correction uses the client submodule and applies the hosted formatting patch.

[Retry 48786688515](https://github.com/auenkr/cadence-rust/actions/runs/48786688515)
was dispatched at `5bed86ab4`. Timing is pending.

## Hosted result

The retry concluded **success** at
`5bed86ab4d4f8ca94de3b8b11fc6ad2916cc0e8c`, with an empty hosted
format patch. One AMD EPYC 7763 runner used CPUs 0–1 for the fixture
and inline peers and CPUs 2–3 for the SDK driver and sampler. Sixteen
cells completed **320,000 measured fixture echoes** and 2,264,960
calls. Both arms used the same optimized test executable.

| Ingress | Typed replies CPU-ms/echo | Typed request and replies CPU-ms/echo | Median paired CPU saving |
| --- | ---: | ---: | ---: |
| TChannel | 1.214 | 1.175 | 3.33% |
| Socket-free Thrift dispatch | 0.867 | 0.831 | 4.15% |

Every pair saved fixture CPU. Public TChannel saved a median 0.0405
CPU-ms per echo, with a 0.0205–0.053 range. Both arms produced the same
33 wire outcomes, decoded both 11-event SDK histories, sent the five
expected History completion protobufs, and canceled the original
parked Matching poll. The direct peer verified that typed completion
was active in the intended arm. The timed worker-side requests
replayed the stock route mix.
[Paired cells](frontend-typed-completion-20261211/cells.json)
· [Comparison summary](frontend-typed-completion-20261211/summary.json)

The public candidate fixture alone consumes 2.29× the target's
entire server CPU budget. This fixture excludes durable workflow
execution and real peer delivery. Keep the typed request projection
as diagnostic code. The structural work required for 3,899 durable
echoes/s remains open.

The [verified hosted artifact](https://github.com/auenkr/cadence-rust/actions/runs/48786688515/artifacts/16524673282)
ZIP SHA-256 was
`7cb23692bf3ce7f754ddcc8eba47def73b0f80cc6dfcbd2e4d0d54897aa962e6`.
The fixture executable SHA-256 was
`abf50b5c7cc6404d48e66e6523e76886dc2d0ae8294708dc076ccb7ec8784f68`.

The [fresh scoped Frontend CI run](https://github.com/auenkr/cadence-rust/actions/runs/48789751837)
concluded **success** at `368dc3b2455b4205d068f0c1f5fd373a2c794035`.
That revision adds only the evidence to the measured Rust source.
Formatting and Clippy passed, followed by 347 tests with zero
failures and five ignored. The Clippy and test steps used the
dedicated runner-local target and returned zero. The
[validation evidence ZIP](https://github.com/auenkr/cadence-rust/actions/runs/48789751837/artifacts/16524009918)
matched SHA-256
`e57e986cf8a05458c6a73d42d368df6cac6bcf0e472474d1461ab95a5ce69960`.
