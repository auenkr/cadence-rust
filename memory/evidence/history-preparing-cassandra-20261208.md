# Cassandra Preparing workflow compatibility

The fixture starts a workflow with the pinned Go stack at `1a6c60a635692bcf024483204b2e339f09aef7be`. With the stack stopped, it updates the Cassandra execution and current-run pointer rows to Preparing and sets the source execution, timestamp and in-progress fields. The workflow ID, run ID, branch data and history are retained. Go has no public import-start RPC at this pin.

The [first run](https://github.com/auenkr/cadence-rust/actions/runs/47977808090) failed on `f84580836b716763cb7f83777a1722292df7671a` before starting Rust History. The Go reference successfully read the Preparing fields and left both fixture rows unchanged. Its public SignalWorkflowExecution call returned `UNKNOWN` with `cadence internal error, msg: Not enough hosts to serve the request` during startup. The built Rust History SHA256 was `9c1a761ffcc3b85fa499ef59dafce9167a14515b4f551c583966a014e09886d2`.

The [retry](https://github.com/auenkr/cadence-rust/actions/runs/47986075568) runs on `e7e95a665dfdd19e535e2e87bcbe0a4424f97b85`, including the integrated wire fix `4a9c1df65`. It retries that specific startup error inside the existing readiness deadline and still requires the exact `INVALID_ARGUMENT` import error. Both topology arms also check that History GetMutableState and PollMutableState return wire value 7 for Preparing with the seeded next event ID. The Rust arm replaces Go History completely while Go Frontend, Matching and Worker remain in use. The artifact records both arms' responses, row checks, process inventory, and built and launched Rust binary identities.

```sh
gh workflow run history-mixed-gate.yml --ref t3/history-cassandra-compat-gate \
  -f database=cassandra -f two_history=false -f history_preparing=true -f outbound=grpc
gh run watch 47986075568 --interval 60 --exit-status
```

The retry passed. Both arms returned Preparing (7) from GetMutableState and PollMutableState. The same public signal reached both History implementations and returned `INVALID_ARGUMENT` with `workflow import is in progress`. Both Cassandra rows and all checked mutable-state fields remained unchanged. The runtime inventory confirmed both Go History processes had exited and the live stack used Go Frontend, Matching and Worker with one Rust History process. The built and launched Rust History SHA256 matched at `bb94591148b09c194d4185a6e17c2ca6a9be6c53d61726f1aa15b844312668b3`. The gate exit was 0.
