#!/usr/bin/env bash
set -euo pipefail

samples=${1:?Pass the cadence-samples checkout}
out=$PWD/out
cli=$out/cadence-cli
scanner_id=worker-restart-tl-scanner
scanner_type=cadence-sys-tl-scanner-workflow
scanner_task_list=cadence-sys-tl-scanner-tasklist-0
arm_dir=
sample_pid=
scanner_idle=${WORKER_SCANNER_IDLE:-false}
if [[ $scanner_idle == true ]]; then
    export COMPOSE_FILE="${COMPOSE_FILE:?Missing split Compose file}:evals/e2e/docker-drop-in/docker-compose.scanner-metrics.yml"
fi
compose() { docker compose --project-name worker-restart "$@"; }
cadence() { timeout 12 "$cli" --address 127.0.0.1:7833 --transport grpc "$@"; }

collect_arm() {
    if [[ -n $sample_pid ]]; then
        kill "$sample_pid" 2>/dev/null || true
        wait "$sample_pid" 2>/dev/null || true
        sample_pid=
    fi
    compose ps --all > "$arm_dir/compose-ps-final.txt" 2>&1 || true
    compose logs --no-color --tail 300 > "$arm_dir/compose.log" 2>&1 || true
    compose down --volumes --remove-orphans > "$arm_dir/compose-down.log" 2>&1
}

on_exit() {
    local status=$?
    trap - EXIT
    if [[ -n $arm_dir ]]; then
        collect_arm || status=1
        printf '%s\n' "$status" > "$arm_dir/result.exit"
    fi
    exit "$status"
}
trap on_exit EXIT

retry() {
    local limit=$1
    shift
    local deadline=$((SECONDS + limit))
    until "$@"; do
        if ((SECONDS >= deadline)); then
            printf 'Timed out after %ss: %s\n' "$limit" "$*" >&2
            return 1
        fi
        sleep 5
    done
}

snapshot() {
    local phase=$1 service container
    compose ps --all > "$arm_dir/$phase-ps.txt"
    for service in mysql frontend history matching worker; do
        container=$(compose ps --all --quiet "$service")
        test -n "$container"
        docker inspect --format '{{json .}}' "$container" |
            jq '{Id, Image, image: .Config.Image, service: .Config.Labels["com.docker.compose.service"],
                 services: [.Config.Env[] | select(startswith("SERVICES="))],
                 startedAt: .State.StartedAt, running: .State.Running, exitCode: .State.ExitCode}' \
            > "$arm_dir/$phase-$service.json"
    done
}

worker_ready() {
    compose logs --no-color worker > "$arm_dir/worker-startup.log" 2>&1 &&
        grep -E ' worker started$|"msg"[[:space:]]*:[[:space:]]*"worker started"' \
            "$arm_dir/worker-startup.log" > /dev/null
}

verify_running_worker() {
    local phase=$1 executable=cadence-server
    if [[ $CADENCE_IMAGE_WORKER == cadence-rust:ci ]]; then
        executable=cadence-worker
    fi
    # The image's shell-form CMD can leave a shell at PID 1.
    compose exec -T worker sh -ec '
        for proc in /proc/[0-9]*; do
            if [ "$(readlink "$proc/exe" 2>/dev/null)" = "/usr/local/bin/$1" ]; then
                tr "\000" "\n" < "$proc/cmdline" | grep -Fx -- "--services=worker" || continue
                sha256sum "$proc/exe"
            fi
        done
    ' sh "$executable" | tee "$arm_dir/$phase-worker-process.txt"
    test "$(grep -c '^--services=worker$' "$arm_dir/$phase-worker-process.txt")" = 1
    if [[ $CADENCE_IMAGE_WORKER == cadence-rust:ci ]]; then
        test "$(awk '/\/proc\// {print $1}' "$arm_dir/$phase-worker-process.txt")" = "$worker_sha"
    fi
}

worker_has_exited() {
    local container
    container=$(compose ps --all --quiet worker)
    test -n "$container" && test "$(docker inspect --format '{{.State.Running}}' "$container")" = false
}

terminate_worker() {
    local pid
    pid=$(awk -F/ '/\/proc\/[0-9]+\/exe/ {print $3}' "$arm_dir/before-worker-process.txt")
    [[ $pid =~ ^[0-9]+$ ]] || return 1
    printf 'signal=SIGTERM pid=%s\n' "$pid"
    compose exec -T worker sh -ec 'kill -TERM "$1"' sh "$pid"
    retry 90 worker_has_exited
}

scanner_progress() {
    local phase=$1 after_ns=$2 run_id=${3:-}
    local run_args=()
    if [[ -n $run_id ]]; then run_args=(--rid "$run_id"); fi
    cadence --domain cadence-system workflow describe --wid "$scanner_id" "${run_args[@]}" --print_raw \
        > "$arm_dir/$phase-scanner.json" 2> "$arm_dir/$phase-scanner.err" &&
    jq -e --argjson after "$after_ns" --arg run_id "$run_id" '
        .workflowExecutionInfo.execution.runId as $run
        | select(($run | type) == "string" and ($run_id == "" or $run == $run_id))
        | .pendingActivities[]?
        | select(.activityType.name == "cadence-sys-tl-scanner-scvg-activity")
        | select(.lastStartedTimestamp > $after and .lastHeartbeatTimestamp >= .lastStartedTimestamp)
        | {runId: $run, attempt, lastStartedTimestamp, lastHeartbeatTimestamp, startedWorkerIdentity}
    ' "$arm_dir/$phase-scanner.json" > "$arm_dir/$phase-scanner-progress.json"
}

sample_completed() {
    local phase=$1 wid=$2 rid=$3
    rm -f "$arm_dir/$phase-history.json"
    cadence --domain cadence-samples workflow show --wid "$wid" --rid "$rid" \
        --output_filename "$arm_dir/$phase-history.json" > "$arm_dir/$phase-history.txt" 2>&1 &&
    jq -e 'any(.[]; .eventType == "ActivityTaskCompleted")
           and .[-1].eventType == "WorkflowExecutionCompleted"' "$arm_dir/$phase-history.json" > /dev/null
}

run_sample() {
    local phase=$1 wid rid
    (cd "$samples" && timeout 30 bin/helloworld -m trigger) > "$arm_dir/$phase-sdk.log" 2>&1
    wid=$(sed -nE 's/.*"WorkflowID":[[:space:]]*"(helloworld_[0-9a-f-]+)".*/\1/p' "$arm_dir/$phase-sdk.log")
    rid=$(sed -nE 's/.*"RunID":[[:space:]]*"([0-9a-f-]+)".*/\1/p' "$arm_dir/$phase-sdk.log")
    test -n "$wid"
    test -n "$rid"
    retry 85 sample_completed "$phase" "$wid" "$rid"
    printf 'SDK sample completed (%s): %s %s\n' "$phase" "$wid" "$rid"
}

diagnostics_history_has_close() {
    local domain=$1 wid=$2 rid=$3 file=$4 event=$5
    cadence --domain "$domain" workflow show --wid "$wid" --rid "$rid" \
        --output_filename "$file.json" > "$file.txt" 2>&1 &&
    jq -e --arg event "$event" '.[-1].eventType == $event' "$file.json" > /dev/null
}

run_diagnostics() {
    local target_id=worker-diagnostics-target target_run diagnostic_run diagnostic_id
    cadence --domain cadence-samples workflow start --wid "$target_id" \
        --workflow_type diagnostics-timeout-target --tasklist diagnostics-unpolled \
        --execution_timeout 5 --decision_timeout 2 > "$arm_dir/diagnostics-target-start.log"
    target_run=$(sed -nE 's/^Started Workflow Id: worker-diagnostics-target, run Id: ([0-9a-f-]+)$/\1/p' \
        "$arm_dir/diagnostics-target-start.log")
    test -n "$target_run"
    retry 45 diagnostics_history_has_close cadence-samples "$target_id" "$target_run" \
        "$arm_dir/diagnostics-target-history" WorkflowExecutionTimedOut

    cadence --domain cadence-samples workflow diagnose --wid "$target_id" --rid "$target_run" \
        > "$arm_dir/diagnostics-start.log"
    diagnostic_id=cadence-samples-$target_run
    diagnostic_run=$(sed -nE "s/^Domain: cadence-system, Workflow Id: $diagnostic_id, Run Id: ([0-9a-f-]+)$/\1/p" \
        "$arm_dir/diagnostics-start.log")
    test -n "$diagnostic_run"
    retry 45 diagnostics_history_has_close cadence-system "$diagnostic_id" "$diagnostic_run" \
        "$arm_dir/diagnostics-starter-history" WorkflowExecutionCompleted
    retry 30 cadence --domain cadence-system workflow query --wid "$diagnostic_id" --rid "$diagnostic_run" \
        --query_type query-diagnostics-report > "$arm_dir/diagnostics-query.json" 2> "$arm_dir/diagnostics-query.err"
    python3 evals/e2e/docker-drop-in/worker-diagnostics-report.py "$arm_dir"
}

verify_topology() {
    local service image image_id
    for service in frontend history matching worker; do
        image=cadence-go:ci
        if [[ $service == worker ]]; then image=$CADENCE_IMAGE_WORKER; fi
        image_id=$(docker image inspect --format '{{.Id}}' "$image")
        jq -e --arg service "$service" --arg image "$image" --arg image_id "$image_id" '
            .running and .service == $service and .services == ["SERVICES=" + $service]
            and .image == $image and .Image == $image_id
        ' "$arm_dir/before-$service.json" > /dev/null
    done
}

capture_scanner_metrics() {
    curl -fsS --max-time 5 http://127.0.0.1:18001/metrics |
        awk '/^poll_(timeouts|success)_per_tl(_total)?\{/ && /domain="cadence_system"/ &&
             /tasklist="(cadence_sys_tl_scanner_tasklist_0|__sticky__)"/' > "$1"
}

scanner_metrics_ready() {
    local sample=$arm_dir/scanner-metrics-start.prom
    capture_scanner_metrics "$sample" &&
        python3 evals/e2e/docker-drop-in/scanner-poll-deltas.py "$sample"
}

sample_scanner_idle() {
    local type phase start_sec end_sec
    retry 150 scanner_metrics_ready || return
    start_sec=$(date +%s)
    for phase in start end; do
        if [[ $phase == end ]]; then
            sleep 125
            capture_scanner_metrics "$arm_dir/scanner-metrics-end.prom" || return
            end_sec=$(date +%s)
        fi
        for type in activity decision; do
            cadence --domain cadence-system tasklist describe --tl "$scanner_task_list" --tasklisttype "$type" \
                > "$arm_dir/$phase-$type-pollers.txt" 2>&1 || true
        done
    done
    printf 'sample_seconds=%s\n' "$((end_sec - start_sec))" | tee "$arm_dir/scanner-idle.tsv"
    python3 evals/e2e/docker-drop-in/scanner-poll-deltas.py \
        "$arm_dir/scanner-metrics-start.prom" "$arm_dir/scanner-metrics-end.prom" |
        tee -a "$arm_dir/scanner-idle.tsv"
}

scanner_smoke_progress() {
    scanner_progress smoke 0 && return
    # An activity that completes between Describe calls has no pending heartbeat.
    rm -f "$arm_dir/smoke-history.json"
    cadence --domain cadence-system workflow show --wid "$scanner_id" \
        --output_filename "$arm_dir/smoke-history.json" > "$arm_dir/smoke-history.txt" 2>&1 &&
    jq -e '
        [.[] | select(.activityTaskScheduledEventAttributes.activityType.name ==
                      "cadence-sys-tl-scanner-scvg-activity") | .eventId] as $scheduled
        | any(.[]; .eventType == "ActivityTaskCompleted" and
              (.activityTaskCompletedEventAttributes.scheduledEventId as $id | $scheduled | index($id) != null))
    ' "$arm_dir/smoke-history.json"
}

run_arm() {
    local arm=$1 restart_at scanner_run service sample_status=0
    export CADENCE_IMAGE_WORKER=$2
    arm_dir=$out/worker-$arm
    mkdir -p "$arm_dir"
    compose config --format json | jq -S . > "$arm_dir/compose.json"
    test "$(jq -r '.services | keys | join(" ")' "$arm_dir/compose.json")" = 'frontend history matching mysql worker'
    if [[ $arm == rust ]]; then
        jq -S --arg image "$CADENCE_IMAGE_WORKER" '.services.worker.image = $image' \
            "$out/worker-go/compose.json" > "$arm_dir/expected-compose.json"
        diff -u "$arm_dir/expected-compose.json" "$arm_dir/compose.json"
    fi
    compose up -d > "$arm_dir/compose-up.log" 2>&1
    # The Worker creates system domains against the shared MySQL metadata version.
    retry 180 worker_ready
    retry 180 cadence --domain cadence-samples domain register --rd 1 > "$arm_dir/domain-register.log" 2>&1
    cadence --domain cadence-samples domain describe > "$arm_dir/domain.txt"
    # Allow registration to reach the services' domain caches.
    sleep 10

    (cd "$samples" && exec bin/helloworld -m worker) > "$arm_dir/sdk-worker.log" 2>&1 &
    sample_pid=$!
    run_sample before
    if [[ ${WORKER_DIAGNOSTICS:-false} == true ]]; then
        snapshot before
        verify_topology
        verify_running_worker before
        run_diagnostics
        snapshot after
        verify_running_worker after
        for service in mysql frontend history matching worker; do
            diff -u "$arm_dir/before-$service.json" "$arm_dir/after-$service.json"
        done
        collect_arm
        printf '0\n' > "$arm_dir/result.exit"
        arm_dir=
        return
    fi
    if [[ $scanner_idle == true ]]; then
        snapshot before
        verify_topology
        verify_running_worker before
        sample_scanner_idle || sample_status=$?
        printf '%s\n' "$sample_status" > "$arm_dir/scanner-idle.exit"
    fi
    # The automatically started scanner is a twice-daily cron workflow.
    # Start the production workflow and activity on demand for this run.
    cadence --domain cadence-system workflow start --wid "$scanner_id" \
        --workflow_type "$scanner_type" --tasklist "$scanner_task_list" \
        --execution_timeout 1200 --decision_timeout 10 > "$arm_dir/scanner-start.log" 2>&1
    if [[ $scanner_idle == true ]]; then
        retry 150 scanner_smoke_progress
        collect_arm
        printf '0\n' > "$arm_dir/result.exit"
        arm_dir=
        return
    fi
    retry 150 scanner_progress before 0
    scanner_run=$(jq -er .runId "$arm_dir/before-scanner-progress.json")
    snapshot before
    verify_topology
    verify_running_worker before

    if [[ ${WORKER_SIGTERM:-false} == true ]]; then
        terminate_worker |& tee "$arm_dir/worker-terminate.log"
        snapshot stopped
        jq -e '.running == false and .exitCode == 0' "$arm_dir/stopped-worker.json" > /dev/null
        if [[ $arm == rust ]]; then
            compose logs --no-color worker > "$arm_dir/worker-stopped.log"
            grep -Eq '\| worker stopped$' "$arm_dir/worker-stopped.log"
        fi
    else
        compose kill --signal SIGKILL worker |& tee "$arm_dir/worker-kill.log"
        snapshot stopped
        jq -e '.running == false and .exitCode == 137' "$arm_dir/stopped-worker.json" > /dev/null
    fi
    run_sample worker-down
    restart_at=$(date +%s%N)
    printf '%s\n' "$restart_at" > "$arm_dir/worker-restart-ns.txt"
    compose start worker |& tee "$arm_dir/worker-start.log"
    run_sample after
    # The abandoned activity is retried by Go History after its five-minute heartbeat timeout.
    retry 480 scanner_progress after "$restart_at" "$scanner_run"
    snapshot after
    verify_running_worker after
    for service in mysql frontend history matching; do
        diff -u "$arm_dir/before-$service.json" "$arm_dir/stopped-$service.json"
        diff -u "$arm_dir/before-$service.json" "$arm_dir/after-$service.json"
    done
    jq -e --slurp '
        .[0].Id == .[1].Id and .[0].Image == .[1].Image
        and .[0].startedAt != .[1].startedAt and .[1].running
    ' "$arm_dir/before-worker.json" "$arm_dir/after-worker.json" > /dev/null
    cat "$arm_dir"/{before,after}-scanner-progress.json
    collect_arm
    printf '0\n' > "$arm_dir/result.exit"
    arm_dir=
}

export CADENCE_IMAGE_FRONTEND=cadence-go:ci CADENCE_IMAGE_HISTORY=cadence-go:ci CADENCE_IMAGE_MATCHING=cadence-go:ci
test "$(docker image inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' cadence-rust:ci)" = "$GITHUB_SHA"
worker_sha=$(awk '$2 == "target/release/cadence-worker" {print $1}' "$out/rust-binary.sha256")
[[ $worker_sha =~ ^[a-f0-9]{64}$ ]]
printf 'source_sha=%s\nworker_sha256=%s\n' "$GITHUB_SHA" "$worker_sha" | tee "$out/worker-build.txt"

run_arm go cadence-go:ci
run_arm rust cadence-rust:ci
if [[ $scanner_idle == true ]]; then
    test "$(cat "$out/worker-go/scanner-idle.exit")" = 0
    test "$(cat "$out/worker-rust/scanner-idle.exit")" = 0
elif [[ ${WORKER_DIAGNOSTICS:-false} == true ]]; then
    diff -u "$out"/worker-{go,rust}/diagnostics-report-comparable.json | tee "$out/worker-diagnostics.diff"
fi
