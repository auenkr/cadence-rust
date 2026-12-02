#!/usr/bin/env bash
# Usage: run-arm.sh <db> <arm> <image>   (cwd = repo root; needs out/cadence-cli, /tmp/cs/bin/*, /tmp/lib.sh)
# Runs one arm of the all-in-one drop-in gate. Writes out/<arm>/*; exit code 0 = all assertions passed.
set -u
db=$1 arm=$2 img=$3
O=$PWD/out/$arm; mkdir -p $O
export COMPOSE_FILE=$PWD/tests/docker-drop-in/docker-compose.allinone.$db.yml COMPOSE_PROJECT_NAME=aio$arm CADENCE_IMAGE=$img
export DOMAIN=cadence-samples CLI_FLAGS="--address 127.0.0.1:7833 --transport grpc --domain cadence-samples"
source /tmp/lib.sh
failed=()
chk() { local n=$1; shift; "$@" || { failed+=("$arm/$n"); echo "FAILED $arm/$n"; }; }
up_wait() { for i in $(seq 1 120); do (echo > /dev/tcp/127.0.0.1/7833) 2>/dev/null && return 0; sleep 3; done; return 1; }
docker compose up -d > $O/up.log 2>&1 || { cat $O/up.log; docker compose logs --no-color > $O/compose.log 2>&1; echo "GATE SUMMARY failed: [$arm/up]"; exit 1; }
chk port up_wait
# wait until frontend actually serves (auto-setup + ringpop)
for i in $(seq 1 60); do $cli --address 127.0.0.1:7833 --transport grpc --domain default domain describe >/dev/null 2>&1 && break; sleep 5; done
docker compose exec -T cadence ps -ef > $O/ps.txt 2>&1 || true
cat $O/ps.txt | grep -E 'cadence' | grep -v grep || true
docker image inspect $img --format '{{.Id}}' > $O/image-id.txt
docker compose exec -T cadence sh -c 'cat /etc/cadence/*.sha256 2>/dev/null' > $O/sha256.txt || true
if [ "$arm" = rust ]; then
  chk ps-history grep -q 'cadence-history' $O/ps.txt
  chk ps-two-real test "$(grep -c 'cadence-server-real' $O/ps.txt)" -ge 2
  chk ps-worker grep -q 'cadence-server-go' $O/ps.txt
fi
chk default-domain $cli --address 127.0.0.1:7833 --transport grpc --domain default domain describe > $O/default-domain.txt
for i in $(seq 1 40); do $cli $CLI_FLAGS domain register --rd 1 && break; sleep 5; done
sleep 10
$cli $CLI_FLAGS domain describe > $O/domain.txt 2>&1; chk domain grep -q cadence-samples $O/domain.txt
cd /tmp/cs; mkdir -p $O/samples
for s in helloworld signalcounter timer childworkflow query cancelactivity sleep cron; do
  nohup bin/$s -m worker > $O/samples/$s-worker.log 2>&1 &
done
sleep 15
t() { bin/$1 "${@:2}" >> $O/samples/$1-client.log 2>&1; }
t helloworld -m trigger; chk helloworld wait_for helloworld_ "complete" 120
t timer -m trigger; chk timer wait_for timer_ "complete" 180
t childworkflow -m trigger; chk child wait_for parentworkflow_ "complete" 120
t signalcounter -m trigger; sleep 5; id=$(wf_id signal_counter_); echo "signal id=$id"
t signalcounter -m signal -w "$id" -sig 3; sleep 5
C workflow show -w "$id" > $O/signal-show.txt 2>&1
chk signal-event grep -qi signaled $O/signal-show.txt
C workflow terminate -w "$id" --reason done || true
cid=$(wf_id parentworkflow_); C workflow show -w "$cid" > $O/child-show.txt 2>&1
t query -m trigger; sleep 5; id=$(wf_id query_)
chk query t query -m query -w "$id" -t __stack_trace
chk query-out grep -qi "stack\|goroutine\|query" $O/samples/query-client.log
C workflow terminate -w "$id" --reason done || true
t cancelactivity -m trigger; sleep 5; id=$(wf_id cancel_)
t cancelactivity -m cancel -w "$id"; chk cancel wait_for cancel_ "cancel" 120
t cron -m trigger; chk cron wait_for cron_ "continued\|completed\|cron" 150
id=$(wf_id cron_); C workflow terminate -w "$id" --reason done || true
# restart whole container with work in flight
t sleep -m trigger; t timer -m trigger; t helloworld -m trigger
docker compose restart cadence > $O/restart.log 2>&1
chk port-restart up_wait; sleep 20
chk sleep-restart wait_for sleep_ "complete" 240
chk timer-restart wait_for timer_ "complete" 240
t childworkflow -m trigger; chk child-restart wait_for parentworkflow_ "complete" 120
# SIGKILL whole container with a timer in flight
t timer -m trigger; sleep 3
docker compose kill -s SIGKILL cadence > $O/kill.log 2>&1
docker compose up -d cadence >> $O/kill.log 2>&1
chk port-kill up_wait; sleep 20
chk timer-kill wait_for timer_ "complete" 300
t helloworld -m trigger; chk hello-after-kill wait_for helloworld_ "complete" 120
C workflow list --more --pagesize 100 > $O/list-final.txt 2>&1
# normalized event types (DecisionTask* dropped: count is timing dependent)
ev() { grep -oE '(WorkflowExecution|ActivityTask|Timer|ChildWorkflowExecution|MarkerRecorded|SignalExternal|UpsertWorkflow|RequestCancel)[A-Za-z]*' "$1" | grep -v '^$'; }
ev $O/signal-show.txt > $O/signal-events.txt; ev $O/child-show.txt > $O/child-events.txt
docker compose logs --no-color > $O/compose.log 2>&1 || true
pkill -f /tmp/cs/bin || true
docker compose down -v >/dev/null 2>&1
echo "GATE SUMMARY failed: [${failed[*]:-}] arm=$arm db=$db image=$img"
echo "GATE SUMMARY failed: [${failed[*]:-}]" > $O/summary.txt
[ ${#failed[@]} = 0 ]
