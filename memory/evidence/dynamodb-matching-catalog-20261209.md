# DynamoDB Matching catalog hosted validation

| Run | Tested head | Conclusion |
| --- | --- | --- |
| [Formatting patch](https://github.com/auenkr/cadence-rust/actions/runs/48221178313) | `a4292fa9c93a82cbb83b19e696ddb5601431cb14` | Passed. Applied the hosted formatter's patch for the catalog and fixtures. |
| [Initial clean workspace check](https://github.com/auenkr/cadence-rust/actions/runs/48221328553) | `8b86323c89270b3720f9010ad1bafcf29a6790e8` | Formatting passed. Clippy's compiler rejected the missing SDK error conversion on the two new catalog queries. The restart fixture did not run. |
| [Clean workspace and DynamoDB Local restart](https://github.com/auenkr/cadence-rust/actions/runs/48222276779) | `29dccc27d38642b04a2c3b6646b8e5f4875e3072` | Passed. Formatting, clean-target workspace Clippy, workspace tests, and both restart phases passed. Build, write and read exit codes were all 0. |

The write process passed in 9.65 seconds. A separate read process passed in
13.51 seconds after restarting the database container. The hosted Rust test
binary SHA256 was
`8aafe42b5d5957984bfacc71d3ef0c94fc21f4d7831da7f6e1d71ea271cf7017`.
The container used
`amazon/dynamodb-local:2.6.1@sha256:1856c05cc66a0e49dc1099e483ad2851477eeebe2135250ac11a1d1227db54b1`.
