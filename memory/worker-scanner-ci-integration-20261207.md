# Worker scanner integration validation

Branch `t3/worker-scanner-ci-integration` was built from the deprecation readiness candidate `8c77fb538b3795b9d6a1f0fb0dcab8109053ada3`. The tested merge `39009587d8253087efb841a2829bec3d9a67a93a` has that candidate as first parent and the scanner validation tip `b999aea8a96204a2c797e489e711d97b7a371fff` as second parent. Both the scanner poll-limit change `90c791f774c0f309f181883982e63b84f319e27f` and deprecation startup fix `b60574e3fc56562437badfad7ba6f3ead24797ed` are ancestors.

The first-parent diff adds the scanner poll limits and its Worker-only metrics and smoke path. The Rust CI, Frontend mixed, and History mixed workflows and their gate scripts match the first parent byte for byte. The cloud matrix still exercises source-history deletion for S3 and GCS. The live rebalance lane still exercises successful timer and failed-batch handoffs. Kafka recovery, scheduler restart, deprecation, and History-transfer inputs still route to their existing lanes. In the drop-in workflow, `worker_scanner_idle=true` requires `worker_only=true` and sets `WORKER_SCANNER_IDLE` for the Worker restart script. The default `false` runs the original crash-recovery path. Both modes use cold Worker-only image builds and verify the running Worker against its build digest. Diff whitespace, shell syntax, and Python parsing checks passed locally. All builds and runtime validation use GitHub Actions.

## Integration head

Both dispatches were in progress at handoff. GitHub reported `39009587d8253087efb841a2829bec3d9a67a93a` for both. This evidence file was committed after dispatch. The scanner gate uploads its Worker digest and launch evidence in `docker-dropin-e2e-out`.

| Run | Dispatch inputs | Status at handoff |
| --- | --- | --- |
| [Workspace Clippy and tests](https://github.com/auenkr/cadence-rust/actions/runs/47800813048) | `clean_target=true`, default workspace scope | In progress |
| [Mixed MySQL scanner polling and SDK smoke](https://github.com/auenkr/cadence-rust/actions/runs/47800813277) | `db=mysql`, `worker_impl=rust`, `worker_only=true`, `worker_scanner_idle=true`, `canary=false` | In progress |

## Prior runs

The scanner Worker package run [47785326125](https://github.com/auenkr/cadence-rust/actions/runs/47785326125) passed on `90c791f774c0f309f181883982e63b84f319e27f`. The [mixed scanner run](https://github.com/auenkr/cadence-rust/actions/runs/47786355915) passed on `e7feb9f92191adf6cb20d44dc235c9a3192818f0` with Rust Worker SHA256 `aa7084377f8a923f89bd2ce2a8d5b0bd896b26df79ab38b98834ea0ee06a71d7`. Both arms passed SDK and scanner smoke checks. Go and Rust each completed four regular activity poll timeouts. Go completed two regular decision poll timeouts and Rust completed four. Sticky metrics pool the entire system domain. The sample measures completed poll timeouts and leaves peak in-flight concurrency unmeasured.

The following runs all used combined candidate `11b43da3adcd4c827b185e81492b33921e21653e`. The hashes come from their GitHub Actions artifacts or the deprecation startup audit.

| Gate | Conclusion | Rust Worker SHA256 |
| --- | --- | --- |
| [S3 and GCS source-history deletion](https://github.com/auenkr/cadence-rust/actions/runs/47797492105) | Success | S3 `60e4c14dc06db705842afe1597ac9918d8b047a60e770638bc22b33bf1ac0eca`, GCS `cef8c57d59e7477dbc7fe0daf1ccb7f96fe592ce993a4a5d349e8fbeea6e6c4e` |
| [Successful timer and failed-batch rebalance](https://github.com/auenkr/cadence-rust/actions/runs/47797492160) | Success | `4834fb30cf809be018d55afe972aeb5393bfda37df8f772f20d2018545e6b193` |
| [History transfer](https://github.com/auenkr/cadence-rust/actions/runs/47797492145) | Success | `6af27cfa716a95641656910d457fb8ae16a71040accdafc06748ac428989c88e` |
| [Kafka recovery](https://github.com/auenkr/cadence-rust/actions/runs/47797492685) | Success | `dbfbd3825cc1bc02af6f3c271799c1f3ce0a537d78654ecd5784c9944d31e82c` |
| [Scheduler restart](https://github.com/auenkr/cadence-rust/actions/runs/47797491990) | Success | `dbfbd3825cc1bc02af6f3c271799c1f3ce0a537d78654ecd5784c9944d31e82c` |
| [Domain deprecation](https://github.com/auenkr/cadence-rust/actions/runs/47797492210) | Rust startup failure before SDK execution | `51f2c1096b1de116ca183bafb118c5ecc43a5d034e88ee22273b69e5cdd24545` |

The [deprecation startup retry](https://github.com/auenkr/cadence-rust/actions/runs/47800334530) was in progress at handoff on `b60574e3fc56562437badfad7ba6f3ead24797ed`. The independent [two-cluster rebalance retry](https://github.com/auenkr/cadence-rust/actions/runs/47799667784) was in progress on `3e3022979af6ad1ca0944d9ae08ccc926d64b12c` when checked.
