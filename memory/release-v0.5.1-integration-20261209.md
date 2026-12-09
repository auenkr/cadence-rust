# v0.5.1 integration preparation (2026-12-09)

The frozen release candidate and its hosted validation results are recorded in the [v0.5.1 release candidate evidence](evidence/v051-release-candidate/README.md).

The aggregate branch starts at `origin/master` commit `5e2b2817cc6de73a9c923826e9ea783f39b915b6`. It fast-forwards through compatible dependency commits `752c6922c` and `7ae90c4a2`, then evidence-only commits `54bd9ed83` and `825076526`. The compatible tip `825076526437d7cf2f621ba61b72d95d75923d26` has Rust tree `1f0af442abcffaac6f59cb6bd2370daeba3163f9`, identical to the workspace CI source at `7ae90c4a2bec57e20b2e8928b6e3ceac61763c09`. The lock SHA-256 is `29ff97ca255a417084652b8eeb270e1d36aa1a632b0b3c8c083d8af590adebc4`. Exact-lock audit and workspace CI conclusions were **success** for those compatible updates. The audited lock still matched 14 vulnerabilities and five unmaintained warnings. [Aggregate branch](https://github.com/auenkr/cadence-rust/tree/t3/v051-integration-prep) · [Compatible changes and evidence](evidence/v051-compatible-dependency-updates/README.md) · [Exact-lock audit](https://github.com/auenkr/cadence-rust/actions/runs/48263187902) · [Workspace CI](https://github.com/auenkr/cadence-rust/actions/runs/48263125588)

## Integrate the outstanding patches

- SQLite source/manifest commits `02df47005` and `5b15c13aa` and lock commit `b6e771b05` passed standalone Persistence, SDK restart, and exact-lock validation. The isolated lock uses `rusqlite 0.41.1` and `libsqlite3-sys 0.39.1`. A dry-run `git merge-tree --write-tree 825076526 b3c193ea5` produced a conflict-free merge, including the former SQLite upgrade workflow tip. The in-place v0.5.0 upgrade gate is still under repair on the worker branch. Take the worker's vetted source, lock, upgrade harness, and evidence SHAs after handoff. [Worker evidence](https://github.com/auenkr/cadence-rust/tree/69be3f9b76c513ebae1a8f424b184af777e99bc3/memory/evidence/sqlite-security-v0.5.1) · [In-place upgrade attempt](https://github.com/auenkr/cadence-rust/actions/runs/48265181278)
- Take the Hickory worker's vetted source and lock commits, including transitive resolver changes needed by its actual consumers. Review the aggregate diff against the base and both worker locks. Preserve their explicit versions, sources, checksums, features, and required dependency edges. If the locks conflict or locked resolution fails, start from the current aggregate lock with all intended manifests in place. Run package-scoped `cargo update -p old-package@old-version --precise new-version` on a throwaway hosted workflow branch where a precise update is available. Use the worker's exact resolver commands for source changes and new packages. Download the generated lock and inspect each changed package stanza before accepting it. Keep unrelated dependency edge changes out. Use the existing compatible-branch [lock regeneration procedure](evidence/v051-compatible-dependency-updates/README.md) for that patch's known Windows edges and the final locked Linux and Windows metadata check if resolution changes. No Cargo commands run on the development host.
- Freeze the final aggregate source commit and lock SHA-256 before dispatch. Record candidate source, workflow head, run URL, conclusion, and binary SHA-256 for every service gate. Keep audit and temporary lock-generation workflow commits outside the source candidate.

## Dual-snapshot RustSec gate

Dispatch the isolated scan from the registered `repro-build-hash.yml` workflow path. On the scan branch this path contains the dispatch-only audit job. Pass the candidate's full commit SHA and checked-in lock SHA-256.

```bash
candidate_sha=$(git rev-parse "$candidate_ref^{commit}")
lock_sha256=$(git show "$candidate_sha:rust/Cargo.lock" | sha256sum | cut -d' ' -f1)
gh workflow run repro-build-hash.yml --repo auenkr/cadence-rust \
  --ref t3/v051-integration-scan -f copies="$candidate_sha:$lock_sha256"
```

The standard hosted job installs cargo-audit 0.23.0 with its published lock, verifies the requested source and lock bytes, and scans all lock entries against the official baseline DB commit `35cac1c5054654c38bccc4e77818412dd03f1f3d` and the official DB head fetched during the run. It reports advisory counts and categories for both. It fails if either scan shows any vulnerability matches. The five previously reported warnings are unmaintained entries for `chrono`, `chrono-tz`, `paste`, `rustls-pemfile`, and `unsafe-libyaml`. Inspect warnings in the fresh database independently. The job uploads the exact lock, raw terminal and JSON reports, status and provenance records, and SHA-256 manifest even when the gate fails. Download and preserve the artifact after verification because hosted retention is three days. [Scan branch](https://github.com/auenkr/cadence-rust/tree/t3/v051-integration-scan) · [Known-vulnerable control run](https://github.com/auenkr/cadence-rust/actions/runs/48266708768)

## Candidate validation and publishing

Use the exact frozen candidate branch for the existing public standard-runner gates. Leave `package` empty for final workspace validation. The DynamoDB input enables the release features in workspace Clippy and tests, then runs database restart fixtures. Dispatch MongoDB SDK separately from SQLite because their workflow inputs select different persistence backends.

```bash
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref "$candidate_branch" \
  -f clean_target=true -f dynamodb_local=true
gh workflow run sqlite-e2e.yml --repo auenkr/cadence-rust --ref "$candidate_branch"
gh workflow run sqlite-e2e.yml --repo auenkr/cadence-rust --ref "$candidate_branch" \
  -f mongodb_workflow_store=true
gh workflow run rust-ci.yml --repo auenkr/cadence-rust --ref "$candidate_branch" \
  -f clean_target=true -f mongodb_persistence=true
```

Rerun the SQLite v0.5.0 data recovery lane with the approved worker harness. The MongoDB SDK lane covers workflow persistence and restart against a direct MongoDB URI. Collect any Hickory-specific resolver or MongoDB SRV gate identified by the worker as additional evidence.

The v0.5.0 Docker Hub workflow builds the optimized DynamoDB-enabled image, checks the embedded Rust binary hashes, and runs the Go SDK echo smoke against MySQL and DynamoDB Local before pushing the same built artifacts. The current dispatch always pushes images on success. For a pre-approval packaging run without registry writes, use a temporary branch with a smoke-only wrapper retaining the same build and smoke steps and omitting login and push. Compare the exact source's Rust tree, Go submodule, Dockerfiles, and smoke harness with the wrapper run. To test and publish the same image in one run, wait for parent approval after source gates and both audits pass, then run the existing publish pipeline on the approved exact head with `tag=v0.5.1`, `namespace=auenkr`, and `push_latest=false`. Confirm the workflow head, image digests, source labels, and binary hashes before recording the GitHub release and matching annotated tag. [v0.5.0 release procedure and verified evidence](release-v0.5.0-20261209.md)
