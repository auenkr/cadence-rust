#!/usr/bin/env bash
# Runs cadence-java-samples mains against 127.0.0.1:7833 (gRPC) and asserts workflow results.
# Usage: run-samples.sh <samples-dir> <cadence-cli> <out-dir>
set -u
S=$1; CLI=$2; OUT=$3; mkdir -p "$OUT/logs"
C() { "$CLI" --address 127.0.0.1:7833 --transport grpc --domain samples-domain "$@"; }
PKG=com.uber.cadence.samples.hello
CP=$(cat "$OUT/classpath.txt")
fails=()
# list_line <WorkflowType>: newest list line (open+closed) for that type
list_line() { { C workflow list --open --more --pagesize 200; C workflow list --more --pagesize 200; } 2>&1 | grep -F -- "$1" | head -1; }
wf_id() { list_line "$1" | grep -oE '[0-9a-f]{8}-[0-9a-f-]{27}' | head -1; }
events() { # <id> <outfile>: event type names only
  C workflow show -w "$1" 2>&1 | grep -oE '(Workflow|Decision|Activity|Child|Timer|Marker|Upsert|Signal|External|Request|Cancel)[A-Za-z]*' \
    | grep -E '^(WorkflowExecution|DecisionTask|ActivityTask|StartChild|ChildWorkflow|Timer|Marker|UpsertWorkflow|ExternalWorkflow|SignalExternal|RequestCancel|CancelTimer|CancelWorkflow)' > "$2"
}
# run <Main> <timeout> <expect-exit>   (exit 124 = timeout)
run() {
  timeout "$2" java --add-opens=java.base/java.lang=ALL-UNNAMED --add-opens=java.base/java.time=ALL-UNNAMED \
    -cp "$CP" "$PKG.$1" > "$OUT/logs/$1.log" 2>&1; rc=$?
  echo "$1 exit=$rc (want $3)"
  [ "$rc" = "$3" ] || { fails+=("$1:exit$rc"); tail -30 "$OUT/logs/$1.log"; }
}
# check <Main> <WorkflowType> <status-regex>
check() {
  sleep 2; l=$(list_line "$2"); echo "$1 list: $l"
  echo "$l" | grep -qiE "$3" || fails+=("$1:status")
  id=$(wf_id "$2"); [ -n "$id" ] && events "$id" "$OUT/events-$1.txt"
}
run HelloActivity 120 0;        check HelloActivity GreetingWorkflow "complet"
run HelloSignal 120 0;          check HelloSignal GreetingWorkflow "complet"
run HelloQuery 120 0;           check HelloQuery GreetingWorkflow "complet|terminat|running"
run HelloChild 120 0;           check HelloChild GreetingWorkflow "complet"
run HelloActivityRetry 180 0;   check HelloActivityRetry GreetingWorkflow "complet"
run HelloSaga 120 0;            check HelloSaga SagaWorkflow "complet|fail"
run HelloCancellation 120 0;    check HelloCancellation GreetingWorkflow "cancel|complet"
run HelloException 120 0;       check HelloException GreetingWorkflow "fail"
# HelloPeriodic runs forever: let ~1 iteration happen, then kill and terminate the workflow.
run HelloPeriodic 25 124
id=$(wf_id GreetingWorkflow); C workflow show -w "$id" 2>&1 | grep -qE 'ContinuedAsNew|ActivityTaskCompleted' || fails+=("HelloPeriodic:no-progress")
C workflow terminate -w "$id" --reason done >/dev/null 2>&1 || true
# Grep generic expected output
grep -q "Hello" "$OUT/logs/HelloActivity.log" || fails+=("HelloActivity:output")
printf '%s\n' "${fails[@]:-}" > "$OUT/failed.txt"
echo "GATE SUMMARY failed: [${fails[*]:-}]"
[ ${#fails[@]} = 0 ]
