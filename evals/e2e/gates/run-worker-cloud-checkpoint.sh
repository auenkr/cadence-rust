#!/usr/bin/env bash
# Runner-only Go -> Rust writer/codec integration gate. Run from the repository root.
set -euo pipefail

ROOT="$PWD"
backend="${1:?specify s3 or gcs}"
case "$backend" in
    s3) go_package=s3store ;;
    gcs) go_package=gcloud ;;
    *) printf 'unsupported archival backend %s\n' "$backend" >&2; exit 2 ;;
esac
ARTIFACTS="${RUNNER_TEMP:?}/worker-$backend-checkpoint-evidence"
mkdir -p "$ARTIFACTS"
export CADENCE_MULTIPART_DIR
CADENCE_MULTIPART_DIR="$(mktemp -d)"

git rev-parse HEAD > "$ARTIFACTS/head-sha.txt"
git -C go rev-parse HEAD > "$ARTIFACTS/go-head-sha.txt"
printf '%s\n' "$GITHUB_SERVER_URL/$GITHUB_REPOSITORY/actions/runs/$GITHUB_RUN_ID" > "$ARTIFACTS/run-url.txt"
printf '%s\n' "$CARGO_TARGET_DIR" > "$ARTIFACTS/target-dir.txt"

run_logged() {
    local name="$1" result=0
    shift
    "$@" > "$ARTIFACTS/$name.log" 2>&1 || result=$?
    printf '%s\n' "$result" > "$ARTIFACTS/$name.exit"
    tail -80 "$ARTIFACTS/$name.log"
    return "$result"
}

jq -n --arg target "$ROOT/go/common/archiver/$go_package/worker_multipart_checkpoint_test.go" \
    --arg source "$ROOT/evals/e2e/gates/go-$backend-multipart-checkpoint_test.go" \
    '{Replace: {($target): $source}}' > "$CADENCE_MULTIPART_DIR/go-overlay.json"
(
    cd go
    run_logged go-compile go test -buildvcs=false -p 2 -c -overlay "$CADENCE_MULTIPART_DIR/go-overlay.json" \
        -o "$CADENCE_MULTIPART_DIR/seed.test" "./common/archiver/$go_package"
)
(
    cd rust
    run_logged format rustfmt --edition 2021 --check crates/cadence-worker/src/archiver/progress/multipart_checkpoint_test.rs
    run_logged clippy cargo clippy --locked -p cadence-worker --all-targets -- -D warnings
    run_logged worker-tests cargo test --locked -p cadence-worker
    cargo test --locked -p cadence-worker --lib --no-run --message-format=json \
        > "$CADENCE_MULTIPART_DIR/rust-build.jsonl" 2> "$ARTIFACTS/rust-build.log" || {
        result=$?
        printf '%s\n' "$result" > "$ARTIFACTS/rust-build.exit"
        cat "$ARTIFACTS/rust-build.log"
        exit "$result"
    }
    printf '0\n' > "$ARTIFACTS/rust-build.exit"
)
rust_test="$(jq -er 'select(.reason == "compiler-artifact" and .profile.test and .target.name == "cadence_worker" and .executable != null) | .executable' \
    "$CADENCE_MULTIPART_DIR/rust-build.jsonl")"
sha256sum "$CADENCE_MULTIPART_DIR/seed.test" > "$ARTIFACTS/go-binary.sha256"
sha256sum "$rust_test" > "$ARTIFACTS/rust-binary.sha256"

collect_and_stop() {
    local evidence
    for evidence in go-checkpoint.json rust-checkpoint.json gcs-object-keys.json; do
        if [[ -f "$CADENCE_MULTIPART_DIR/$evidence" ]]; then
            cp "$CADENCE_MULTIPART_DIR/$evidence" "$ARTIFACTS/"
        fi
    done
    "${backend}_cleanup"
    rm -rf "$CADENCE_MULTIPART_DIR"
}
if [[ "$backend" == s3 ]]; then
    export CADENCE_GATE_S3=true CADENCE_S3_DOCKER=true
    export CADENCE_S3_BUCKET=cadence-worker-checkpoint
    export AWS_ACCESS_KEY_ID=cadencegate AWS_SECRET_ACCESS_KEY=cadencegate-secret AWS_REGION=us-east-1
    # shellcheck source=lib-s3.sh
    source evals/e2e/gates/lib-s3.sh
    trap collect_and_stop EXIT
    # The helper reads $! even on the Docker path, where no process was backgrounded.
    set +u
    s3_start
    set -u
    export CADENCE_MULTIPART_S3_ENDPOINT="http://127.0.0.1:$S3_PORT"
else
    export CADENCE_GCS_BUCKET=cadence-worker-checkpoint
    # shellcheck source=lib-gcs.sh
    source evals/e2e/gates/lib-gcs.sh
    trap collect_and_stop EXIT
    gcs_start_emulator
fi

run_logged go-seed "$CADENCE_MULTIPART_DIR/seed.test" -test.v -test.timeout=2m -test.run '^TestWorkerMultipartCheckpointSeed$'
run_logged rust-resume timeout 2m "$rust_test" --ignored --exact --nocapture \
    "archiver::progress::multipart_checkpoint_test::resume_go_multipart_checkpoint_in_$backend"
test -s "$CADENCE_MULTIPART_DIR/rust-checkpoint.json"
