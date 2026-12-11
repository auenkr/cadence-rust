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
