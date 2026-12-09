#!/usr/bin/env bash
set -euo pipefail

source_root="$GITHUB_WORKSPACE/go"
scanner="$RUNNER_TEMP/govulncheck-bin/govulncheck"
provenance="$EVIDENCE_DIR/provenance.txt"
{
  printf 'run_url=%s/%s/actions/runs/%s\n' "$GITHUB_SERVER_URL" "$GITHUB_REPOSITORY" "$GITHUB_RUN_ID"
  printf 'run_attempt=%s\nhead_sha=%s\n' "$GITHUB_RUN_ATTEMPT" "$GITHUB_SHA"
  printf 'host=%s\nrunner_image=%s %s\n' "$(uname -sm)" "${ImageOS:-unknown}" "${ImageVersion:-unknown}"
  printf 'expected_go_source_sha=%s\nmodule_directory=%s\n' "$CADENCE_SOURCE_SHA" "$SCAN_PATH"
} > "$provenance"
test "$(git rev-parse HEAD)" = "$GITHUB_SHA"
test "$(git rev-parse HEAD:go)" = "$CADENCE_SOURCE_SHA"
git submodule update --init --recursive go

verify_source() {
  test "$(git -C "$source_root" rev-parse HEAD)" = "$CADENCE_SOURCE_SHA"
  test -z "$(git -C "$source_root" status --porcelain --untracked-files=all --ignore-submodules=none)"
}

verify_source
{
  printf 'go_source_sha=%s\n' "$(git -C "$source_root" rev-parse HEAD)"
  git -C "$source_root" submodule status --recursive
} >> "$provenance"
(
  cd "$RUNNER_TEMP"
  GOBIN="$(dirname "$scanner")" go install "golang.org/x/vuln/cmd/govulncheck@$GOVULNCHECK_VERSION"
)
cd "$source_root/$SCAN_PATH"
{
  go version
  go version -m "$scanner"
  sha256sum "$scanner"
  sed -n '/^module /p' go.mod
  printf 'build_tags=default\n'
} >> "$provenance"

scan() {
  local label="$1" scope="$2" scan_exit=0 render_exit=0
  shift 2
  local report="$EVIDENCE_DIR/$label"
  mkdir -p "$report"
  {
    printf 'scope=%s\nworking_directory=%s\n' "$scope" "$PWD"
    go env -json GOMOD GOOS GOARCH CGO_ENABLED GOWORK GOFLAGS GOTOOLCHAIN
    printf 'scan_started_utc=%s\nscan_command=govulncheck -format=json' "$(date -u +%FT%TZ)"
    printf ' %q' "$@"
    printf '\n'
  } > "$report/status.txt"
  timeout 4m "$scanner" -format=json "$@" > "$report/govulncheck.json" 2> "$report/scan.stderr" || scan_exit=$?
  printf 'scan_finished_utc=%s\nscan_exit=%s\n' "$(date -u +%FT%TZ)" "$scan_exit" >> "$report/status.txt"
  if [[ "$scan_exit" != 0 ]]; then
    printf 'status=scan_failed\n' >> "$report/status.txt"
    printf '%s: scan failed (%s)\n' "$label" "$scan_exit"
    tail -20 "$report/scan.stderr"
    return 1
  fi
  "$scanner" -mode=convert -format=text -show=verbose,version \
    < "$report/govulncheck.json" > "$report/govulncheck.txt" 2> "$report/render.stderr" || render_exit=$?
  printf 'render_exit=%s\n' "$render_exit" >> "$report/status.txt"
  case "$render_exit" in
    0|3) printf 'status=completed\n' >> "$report/status.txt" ;;
    *) printf 'status=render_failed\n' >> "$report/status.txt"; return 1 ;;
  esac
  printf '%s: completed (text exit %s)\n' "$label" "$render_exit"
  tail -12 "$report/govulncheck.txt"
}

required_exit=0
if [[ "$SCAN_NAME" == tools ]]; then
  # tools.go is build-tagged and imports programs to pin versions. Scan the
  # actual commands in this graph even when ./... has no default-tag packages.
  scan source-default 'Default-tag packages in internal/tools, excluding tests' -mode=source -scan=symbol ./... || true
  if ! scan tool-commands 'Command entry points represented by tools.go, excluding tests' -mode=source -scan=symbol \
      github.com/daixiang0/gci \
      github.com/dmarkham/enumer \
      github.com/gogo/protobuf/protoc-gen-gofast \
      github.com/hexdigest/gowrap/cmd/gowrap \
      github.com/mgechev/revive \
      github.com/vektra/mockery/v3 \
      go.uber.org/mock/mockgen \
      go.uber.org/nilaway/cmd/nilaway \
      go.uber.org/thriftrw \
      go.uber.org/yarpc/encoding/protobuf/protoc-gen-yarpc-go \
      go.uber.org/yarpc/encoding/thrift/thriftrw-plugin-yarpc \
      golang.org/x/tools/cmd/goimports; then
    required_exit=1
  fi
else
  if ! scan source-default 'All module packages, excluding tests' -mode=source -scan=symbol ./...; then
    printf 'workspace_fallback=independent module scan failed, see source-default/scan.stderr\n' >> "$provenance"
    export GOWORK="$source_root/go.work"
    scan source-workspace 'All module packages in the pinned upstream workspace, excluding tests' -mode=source -scan=symbol ./... ||
      required_exit=1
  fi
  scan source-tests 'All module packages, including tests' -mode=source -scan=symbol -test ./... || true
fi

if [[ "$SCAN_NAME" == server ]]; then
  # The upstream cadence-server build uses cmd/server/main.go in the root workspace.
  cd "$source_root"
  export GOWORK="$source_root/go.work"
  binary="$RUNNER_TEMP/cadence-server"
  build_exit=0
  printf 'build_gowork=%s\nbuild_command=./scripts/build-with-ldflags.sh -o %s cmd/server/main.go\n' \
    "$GOWORK" "$binary" > "$EVIDENCE_DIR/server-build.txt"
  timeout 8m ./scripts/build-with-ldflags.sh -o "$binary" cmd/server/main.go \
    > "$EVIDENCE_DIR/build.stdout" 2> "$EVIDENCE_DIR/build.stderr" || build_exit=$?
  printf 'build_exit=%s\n' "$build_exit" >> "$EVIDENCE_DIR/server-build.txt"
  if [[ "$build_exit" == 0 ]]; then
    sha256sum "$binary" >> "$EVIDENCE_DIR/server-build.txt"
    go version -m "$binary" >> "$EVIDENCE_DIR/server-build.txt"
    scan server-binary 'Linked symbols in the upstream cadence-server binary' -mode=binary -scan=symbol "$binary" ||
      required_exit=1
  else
    tail -20 "$EVIDENCE_DIR/build.stderr"
    required_exit=1
  fi
fi

verify_source
printf 'source_status=clean_after_scanning\n' >> "$provenance"
exit "$required_exit"
