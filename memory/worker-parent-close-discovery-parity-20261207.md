# Worker parent-close History routing

Candidate branch `worker-parent-close-discovery-parity-20261207` is based on integration head `de48d85ae4a49f925d18daf8d1e6eefe323c81e9`. Go sources are pinned at `bb4833c865311f2e22eb6dfe73cad52b53dbaf4b`.

- `go/service/worker/service.go:285-299` gives the processor the resource client bean. `go/service/worker/parentclosepolicy/workflow.go:121-220` calls its History client for cancel and terminate, then handles the typed errors or forwards inactive-domain children to their active cluster.
- `go/client/clientBean.go:70` uses the factory History client. `go/client/clientfactory.go:109-145` supplies discovery, the named port and the 30-second timeout wrapper. `go/client/history/client.go:514-527,586-598,1160-1187` resolves the child workflow's shard and follows typed ownership redirects under that timeout.
- `go/service/history/shard/controller.go:593-605` reports the new owner's TChannel address. `go/common/membership/resolver.go:227-240` and `hostinfo.go:92-112` match that address against membership, including named transport addresses.

Rust was sending both parent-close mutations to the configured History bind address. The Worker now uses its existing Ringpop-backed History resolver and resolves the initial peer per child workflow, then resolves ownership redirects against current membership. The gRPC client keeps the same child mutation payload across redirects and shares one 30-second deadline. Ordinary RPC errors go to the existing activity error handling. Membership lookup failures propagate to the activity. Discovery initialization does not require a History member to have joined yet. A single discovered History host serves all shards, and the explicit fixed-channel constructor remains available.

The Worker tests `cancel_and_terminate_route_by_child_workflow_and_follow_current_owner` and `ordinary_abort_is_returned_without_retry_in_discovery_and_static_modes` exercise two live test gRPC listeners, named TChannel-to-gRPC redirects, unchanged workflow and first-run IDs, an absent redirect target, refreshed membership, single-host discovery, and fixed-channel error propagation.

Integration overlap with `worker-lifecycle-parity-20261207` is in `service.rs`. When combining the branches, build the resolver from its running `WorkerMembership::history_resolver(svc.persistence.num_history_shards)` as the lifecycle branch already does for the scanner. This candidate calls the integration base's asynchronous helper backed by the existing Worker provider.

Static verification used `git diff --check`. The requested CI dispatch uses `gh workflow run rust-ci.yml --ref worker-parent-close-discovery-parity-20261207 -f package=cadence-worker -f clean_target=true`. This lane hands back at dispatch. Mixed-cluster validation remains to be run from the integrated head.

CI dispatched for head `f5e5e1d1d3affe4213306412c7fd17592e453bd5`. Conclusion pending at handback. https://github.com/auenkr/cadence-rust/actions/runs/47766317605
