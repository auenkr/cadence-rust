#!/usr/bin/env python3
"""History replication gate: Go History <-> Rust History across two clusters (both directions).

Cluster A (cluster0) is the initial STANDBY, cluster B (cluster1) the initial ACTIVE. Frontend, Matching and
Worker are always Go. --rust-cluster picks which cluster runs Rust History (the other cluster is all Go):
  A : Go active (B) -> Rust standby (A)
  B : Rust active (B) -> Go standby (A)
Steps: register global domain on B; run workflows (signal, activity, timer, child, query) on B with the Go SDK;
assert standby history equals active history (event ids/types/versions + version histories, via
`cadence workflow show` / `admin workflow describe`); fail over to A (plain domain update on B); finish the
parked workflow and run a new one on A; assert histories equal again (now A is active, B standby).
Databases: mysql | postgres | cassandra (disposable container, schemas created by Go --auto-setup).
The DynamoDB failover mode runs both clusters entirely in Rust with native workflow tables.
The MySQL Worker rebalance mode keeps both Go cores and A's Go Worker running
while replacing B's Go Worker at the first persisted rebalance timer.
"""
import argparse, base64, json, os, re, secrets, signal, socket, subprocess, sys, time
from pathlib import Path
from datetime import datetime
from urllib.request import urlopen

ap = argparse.ArgumentParser()
ap.add_argument('--database', choices=['mysql', 'postgres', 'cassandra'], default='mysql')
ap.add_argument('--out', type=Path, required=True)
ap.add_argument('--rust-history-binary', type=Path)
ap.add_argument('--rust-cluster', choices=['A', 'B'])
ap.add_argument('--task-dlq-failover', action='store_true')
ap.add_argument('--worker-rebalance', choices=['go', 'rust'])
mode = ap.add_mutually_exclusive_group()
mode.add_argument('--worker-domain-replication', choices=['go', 'rust'])
mode.add_argument('--worker-cassandra-purge', choices=['go', 'fenced', 'legacy-writer'])
mode.add_argument('--dynamodb-failover', action='store_true')
ap.add_argument('--rust-frontend-binary', type=Path)
ap.add_argument('--fenced-queue-test-binary', type=Path)
ap.add_argument('--replication-payload-oracle', type=Path)
ap.add_argument('--rebalance-driver', type=Path)
ap.add_argument('--rust-worker-binary', type=Path)
ap.add_argument('--rust-server-binary', type=Path)
ap.add_argument('--go-server', type=Path)
ap.add_argument('--go-cli', type=Path, required=True)
ap.add_argument('--driver', type=Path)
ap.add_argument('--rust-root', type=Path, required=True)
args = ap.parse_args()
if args.task_dlq_failover and (args.database != 'cassandra' or args.rust_cluster != 'A' or
                              not os.environ.get('CADENCE_REPL_CASSANDRA_CONTAINER')):
    ap.error('Task DLQ failover requires the disposable Cassandra lane with Rust History on standby A')
if not (args.worker_domain_replication or args.worker_cassandra_purge or args.driver):
    ap.error('--driver is required for workflow replication and rebalance')
if args.dynamodb_failover:
    if not (args.rust_server_binary and args.rust_history_binary and args.rust_worker_binary
            and os.environ.get('AWS_ENDPOINT_URL_DYNAMODB')):
        ap.error('DynamoDB failover requires all Rust binaries and a DynamoDB Local endpoint')
elif not args.go_server:
    ap.error('--go-server is required for the mixed lanes')
elif args.worker_domain_replication:
    if (args.database != 'mysql' or not os.environ.get('CADENCE_REPL_MYSQL_CONTAINER')
            or not args.replication_payload_oracle or args.worker_rebalance
            or args.rust_cluster or args.rust_history_binary
            or (args.worker_domain_replication == 'rust' and not args.rust_worker_binary)):
        ap.error('Worker domain replication requires the disposable MySQL lane and two Go cores')
elif args.worker_cassandra_purge:
    if (args.database != 'cassandra' or not os.environ.get('CADENCE_REPL_CASSANDRA_CONTAINER')
            or args.worker_rebalance or args.rust_cluster or args.rust_history_binary
            or (args.worker_cassandra_purge != 'go' and not args.rust_worker_binary)
            or (args.worker_cassandra_purge == 'fenced'
                and not (args.rust_frontend_binary and args.fenced_queue_test_binary))):
        ap.error('Worker purge requires the disposable Cassandra lane, two Go cores and Rust binaries')
elif args.worker_rebalance:
    if (args.database != 'mysql' or not os.environ.get('CADENCE_REPL_MYSQL_CONTAINER')
            or not args.rebalance_driver or (args.worker_rebalance == 'rust' and not args.rust_worker_binary)):
        ap.error('Worker rebalance requires the disposable MySQL lane, --rebalance-driver and --rust-worker-binary for the Rust arm')
    if args.rust_cluster or args.rust_history_binary:
        ap.error('Worker rebalance requires Go History on both clusters')
elif not (args.rust_history_binary and args.rust_cluster):
    ap.error('History replication requires --rust-history-binary and --rust-cluster')
root = Path(__file__).resolve().parents[3]
work = args.out.resolve(); work.mkdir(parents=True, exist_ok=True)
plugin = args.database
envp = 'CADENCE_' + plugin.upper()
db_addr = os.environ.get(envp + '_ADDR', '127.0.0.1:5432' if plugin == 'postgres' else '127.0.0.1:3306')
db_user = os.environ.get(envp + '_USER', 'postgres' if plugin == 'postgres' else 'root')
db_pass = os.environ.get(envp + '_PASSWORD', 'cadence')
cass_host = os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS', '127.0.0.1')
cass_port = int(os.environ.get('CADENCE_CASSANDRA_PORT', '9042'))
dom = 'tc-repl-' + secrets.token_hex(3)

keys = ['A_FE', 'A_FE_GRPC', 'A_HIST', 'A_HIST_GRPC', 'A_MATCH', 'A_MATCH_GRPC', 'A_WORKER', 'A_PPROF1', 'A_PPROF2', 'A_PPROF3', 'A_PPROF4',
        'B_FE', 'B_FE_GRPC', 'B_HIST', 'B_HIST_GRPC', 'B_MATCH', 'B_MATCH_GRPC', 'B_WORKER', 'B_PPROF1', 'B_PPROF2', 'B_PPROF3', 'B_PPROF4']
if args.worker_rebalance:
    keys.append('A_FE_METRICS')
if args.dynamodb_failover:
    keys.extend(['A_FE_HTTP', 'B_FE_HTTP'])
socks = [socket.socket() for _ in keys]
for s in socks:
    s.bind(('127.0.0.1', 0))
P = {k: str(s.getsockname()[1]) for k, s in zip(keys, socks)}
for s in socks:
    s.close()
(work / 'ports.json').write_text(json.dumps(P, indent=2))

dyn = (root / 'go/config/dynamicconfig/development.yaml').read_text()
if args.worker_rebalance:
    assert 'system.enableFailoverManager:' not in dyn
    dyn += '\nsystem.enableFailoverManager:\n  - value: true\n'
    # Legacy failover requires destination pollers for every populated source
    # task list. Keep only the named SDK pollers in the fixture domains even
    # when the replacement Worker scans them before the next batch.
    scheduler_enabled = 'worker.enableScheduler:\n- value: true\n  constraints: {}\n'
    assert dyn.count(scheduler_enabled) == 1
    dyn = dyn.replace(scheduler_enabled, 'worker.enableScheduler:\n- value: false\n  constraints: {}\n', 1)
if args.worker_domain_replication:
    dyn += '\nworker.replicationTaskMaxRetryDuration:\n  - value: 2s\n'
if args.worker_cassandra_purge:
    key = 'system.enableCassandraAllConsistencyLevelDelete'
    assert f'{key}:' not in dyn
    dyn += f'\n{key}:\n  - value: true\n'
rust_dyn = dyn + '\nsystem.enableGRPCOutbound:\n  - value: true\n'
if args.task_dlq_failover:
    # The only Go History in this lane is the source. Its scheduled queue
    # can execute a cached task even after the Cassandra row is deleted.
    dyn += '\nhistory.timerProcessorCachedQueueReaderMode:\n  - value: disabled\n'
    # Override the pinned development settings without duplicating YAML keys.
    for key, seconds in (
        ('history.standbyClusterDelay', 5),
        ('history.standbyTaskMissingEventsResendDelay', 15),
    ):
        rust_dyn, count = re.subn(
            rf'(?m)^{re.escape(key)}:\n([ \t]*- value:[ \t]*)[^\n]+',
            lambda match: f'{key}:\n{match[1]}{seconds}s',
            rust_dyn,
        )
        assert count == 1, f'expected exactly one {key} setting'
    rust_dyn += f"""
history.historyTaskDLQMode:
  - value: enabled
    constraints:
      domainName: {dom}
history.historyTaskDLQProcessorEnabled:
  - value: true
history.historyTaskDLQProcessorInterval:
  - value: 1h
history.historyTaskDLQProcessorFailoverJitterMaxDelay:
  - value: 1s
history.standbyTaskMissingEventsDiscardDelay:
  - value: 35s
history.shardSyncMinInterval:
  - value: 2s
"""
(work / 'dynamic-config.yaml').write_text(dyn)
(work / 'rust-dynamic-config.yaml').write_text(rust_dyn)

def persistence(db, vis):
    if plugin == 'cassandra':
        def store(name, ks):
            return (f'    {name}:\n      nosql:\n        pluginName: cassandra\n        hosts: {json.dumps(cass_host)}\n        port: {cass_port}\n'
                    f'        keyspace: {json.dumps(ks)}\n        connectTimeout: 2s\n        timeout: 5s\n'
                    '        consistency: LOCAL_QUORUM\n        serialConsistency: LOCAL_SERIAL\n')
        return ('persistence:\n  defaultStore: cass-default\n  visibilityStore: cass-visibility\n  numHistoryShards: 4\n  datastores:\n'
                + store('cass-default', db) + store('cass-visibility', vis))
    def store(name, d, conns):
        return (f'    {name}:\n      sql:\n        pluginName: {plugin}\n        databaseName: {json.dumps(d)}\n'
                f'        connectAddr: {json.dumps(db_addr)}\n        connectProtocol: tcp\n        user: {json.dumps(db_user)}\n'
                f'        password: {json.dumps(db_pass)}\n        nShards: 1\n        maxConns: {conns}\n        maxIdleConns: {conns}\n')
    return (f'persistence:\n  defaultStore: {plugin}-default\n  visibilityStore: {plugin}-visibility\n  numHistoryShards: 4\n  datastores:\n'
            + store(plugin + '-default', db, 20) + store(plugin + '-visibility', vis, 2))

def group_block(current):
    return ('clusterGroupMetadata:\n  failoverVersionIncrement: 10\n  primaryClusterName: "cluster1"\n'
            f'  currentClusterName: "{current}"\n  clusterGroup:\n'
            '    cluster0:\n      enabled: true\n      initialFailoverVersion: 0\n      rpcName: "cadence-frontend"\n'
            f'      rpcAddress: "127.0.0.1:{P["A_FE_GRPC"]}"\n      rpcTransport: "grpc"\n'
            '    cluster1:\n      enabled: true\n      initialFailoverVersion: 1\n      rpcName: "cadence-frontend"\n'
            f'      rpcAddress: "127.0.0.1:{P["B_FE_GRPC"]}"\n      rpcTransport: "grpc"\n'
            '  clusterRedirectionPolicy:\n    policy: "noop"\n    allDomainApisForwardingTargetCluster: ""\n\n')

DB = {'A': ('cadence_a', 'cadence_a_visibility'), 'B': ('cadence_b', 'cadence_b_visibility')}
DYNAMODB_TABLES = {'A': 'cadence_cluster0', 'B': 'cadence_cluster1'}
seed_services = ['FE', 'HIST', 'MATCH']
if not (args.dynamodb_failover or args.worker_rebalance or args.worker_domain_replication
        or args.worker_cassandra_purge):
    seed_services.append('WORKER')
seeds = {c: ', '.join(f'"127.0.0.1:{P[c + "_" + k]}"' for k in seed_services) for c in 'AB'}
cur = {'A': 'cluster0', 'B': 'cluster1'}

def go_config(c):
    d = work / f'config-{c.lower()}'; d.mkdir(exist_ok=True)
    (d / 'base.yaml').write_text((root / 'go/config/base.yaml').read_text())
    text = (root / 'go/config/development.yaml').read_text()
    ren = {'FRONTEND_PORT': 'FE', 'FRONTEND_PORT_GRPC': 'FE_GRPC', 'MATCHING_PORT': 'MATCH', 'MATCHING_PORT_GRPC': 'MATCH_GRPC',
           'HISTORY_PORT': 'HIST', 'HISTORY_PORT_GRPC': 'HIST_GRPC', 'WORKER_PORT': 'WORKER', 'FRONTEND_PORT_PPROF': 'PPROF1',
           'MATCHING_PORT_PPROF': 'PPROF2', 'HISTORY_PORT_PPROF': 'PPROF3', 'WORKER_PORT_PPROF': 'PPROF4'}
    for k, v in ren.items():
        text = re.sub(r'\$\{' + k + r':\d+\}', P[c + '_' + v], text)
    text = text.replace('"127.0.0.1:7933", "127.0.0.1:7934", "127.0.0.1:7935"', seeds[c])
    if c == 'B':
        text = text.replace('name: cadence\n', 'name: cadence-b\n', 1)
    text = text.replace('"config/dynamicconfig/development.yaml"', json.dumps(str(work / 'dynamic-config.yaml')))
    if args.worker_rebalance and c == 'A':
        text, count = re.subn(r'(?m)^    metrics:\n      statsd:\n        hostPort: .*\n        prefix: .*\n',
                              f'    metrics:\n      prometheus:\n        timerType: histogram\n'
                              f'        listenAddress: "127.0.0.1:{P["A_FE_METRICS"]}"\n', text, count=1)
        assert count == 1
    text, n = re.subn(r'(?ms)^clusterGroupMetadata:.*?(?=^archival:)', group_block(cur[c]), text, count=1); assert n == 1
    text, n = re.subn(r'(?ms)^persistence:\n.*?(?=^ringpop:\n)', persistence(*DB[c]), text, count=1); assert n == 1
    text = text.replace('/tmp/cadence_archival/development', str(work / 'arch-h')).replace('/tmp/cadence_vis_archival/development', str(work / 'arch-v')).replace('/tmp/blobstore', str(work / 'blob'))
    (d / 'development.yaml').write_text(text)
    (d / f'development_{plugin}.yaml').write_text(persistence(*DB[c]))
    return d
cfg = {} if args.dynamodb_failover else {c: go_config(c) for c in 'AB'}

def dynamodb_persistence(table):
    return f"""persistence:
  defaultStore: dynamodb-workflow
  visibilityStore: dynamodb-workflow
  numHistoryShards: 4
  datastores:
    dynamodb-workflow:
      nosql:
        pluginName: dynamodb
        keyspace: {table}
        dynamodbBootstrap: true

"""

def rust_yaml(c):
    rt = (args.rust_root / 'rust/config/development.yaml').read_text()
    ren = {'FRONTEND_PORT': 'FE', 'FRONTEND_PORT_GRPC': 'FE_GRPC', 'MATCHING_PORT': 'MATCH', 'MATCHING_PORT_GRPC': 'MATCH_GRPC',
           'HISTORY_PORT': 'HIST', 'HISTORY_PORT_GRPC': 'HIST_GRPC', 'WORKER_PORT': 'WORKER', 'FRONTEND_PORT_PPROF': 'PPROF1',
           'MATCHING_PORT_PPROF': 'PPROF2', 'HISTORY_PORT_PPROF': 'PPROF3', 'WORKER_PORT_PPROF': 'PPROF4'}
    for k, v in ren.items():
        rt = re.sub(r'\$\{' + k + r':\d+\}', P[c + '_' + v], rt)
    storage = dynamodb_persistence(DYNAMODB_TABLES[c]) if args.dynamodb_failover else persistence(*DB[c])
    rt, n = re.subn(r'(?ms)^persistence:\n.*?(?=^ringpop:\n)', storage, rt, count=1); assert n == 1
    rt, n = re.subn(r'(?m)^  bootstrapHosts: \[.*\]$', f'  bootstrapHosts: [{seeds[c]}]', rt, count=1); assert n == 1
    if c == 'B':
        rt = rt.replace('name: cadence\n', 'name: cadence-b\n', 1)
    rt = rt.replace('filepath: "config/dynamicconfig/development.yaml"', 'filepath: ' + json.dumps(str(work / 'rust-dynamic-config.yaml')))
    rt = rt.replace('/tmp/cadence_archival/development', str(work / 'arch-h')).replace('/tmp/cadence_vis_archival/development', str(work / 'arch-v')).replace('/tmp/blobstore', str(work / 'blob'))
    rt, n = re.subn(r'(?ms)^clusterGroupMetadata:.*?(?=^archival:)', group_block(cur[c]), rt, count=1); assert n == 1
    return rt

procs = {}
def start(name, cmd, env=None):
    with (work / f'{name}.log').open('ab') as log:
        procs[name] = subprocess.Popen([str(c) for c in cmd], cwd=work, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
def kill(name):
    p = procs.get(name)
    if p and p.poll() is None:
        os.killpg(p.pid, signal.SIGKILL); p.wait(timeout=60)
def wait_port(port, secs, name=None):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        if name and procs[name].poll() is not None:
            return False
        try:
            socket.create_connection(('127.0.0.1', int(port)), timeout=0.5).close(); return True
        except OSError:
            time.sleep(0.5)
    return False
steps = []
def record(name, ok, detail=''):
    steps.append({'step': name, 'ok': bool(ok), 'detail': detail[-3000:]})
    print(f'GATE {"ok  " if ok else "FAIL"} {name} {detail[-600:] if not ok else ""}', flush=True)
    (work / 'steps.json').write_text(json.dumps(steps, indent=2))
def cli(addr, *a, timeout=120):
    r = subprocess.run([str(args.go_cli), '--address', addr, '--transport', 'tchannel', *a], capture_output=True, text=True, timeout=timeout)
    return r.returncode, r.stdout + r.stderr
def poll(name, fn, secs=240, every=5):
    end = time.monotonic() + secs; last = ''
    while time.monotonic() < end:
        ok, last = fn()
        if ok:
            record(name, True, last); return True
        time.sleep(every)
    record(name, False, last); return False

A_T, B_T = f'127.0.0.1:{P["A_FE"]}', f'127.0.0.1:{P["B_FE"]}'
ADDR = {'A': A_T, 'B': B_T}
ANSI = re.compile(r'\x1b\[[0-9;]*m')

def show(side, wid, rid, domain=dom, capture='show'):
    """(rc, [(eventId, eventType, version)], raw) via `workflow show --output_filename` JSON."""
    f = work / f'{capture}-{side}-{wid}.json'
    if f.exists():
        f.unlink()
    rc, out = cli(ADDR[side], '--domain', domain, 'workflow', 'show', '--wid', wid, '--rid', rid, '--output_filename', str(f))
    evs, raw = [], None
    if rc == 0 and f.exists():
        try:
            raw = json.loads(f.read_text())
            lst = raw['events'] if isinstance(raw, dict) else raw
            if isinstance(lst, dict):
                lst = lst.get('events') or lst.get('Events')
            for e in lst:
                low = {k.lower(): v for k, v in e.items()}
                evs.append((low.get('eventid', low.get('id')), low.get('eventtype'), low.get('version', 0)))
        except Exception as ex:
            return rc, [], out + ' parse: ' + repr(ex)
    return rc, evs, raw if raw is not None else out

def version_histories(side, wid, rid, domain=dom):
    rc, out = cli(ADDR[side], '--domain', domain, 'admin', 'workflow', 'describe', '--wid', wid, '--rid', rid)
    if rc != 0:
        return None, out
    try:
        i = out.index('{')
        obj, _ = json.JSONDecoder().raw_decode(out[i:])
        low = {k.lower(): v for k, v in obj.items()}
        ms = json.loads(low['mutablestateindatabase'])
        for k, v in ms.items():
            if k.lower() == 'versionhistories':
                return v, ''
        return None, 'no VersionHistories in mutable state: ' + str(list(ms)[:20])
    except Exception as ex:
        return None, repr(ex) + ' ' + out[:500]

def norm(value):
    """Branch UUIDs are cluster-local; preserve every other key and value."""
    if isinstance(value, dict):
        return {key: norm(item) for key, item in value.items() if key != 'BranchToken'}
    if isinstance(value, list):
        return [norm(item) for item in value]
    return value

def compare(tag, name, wid, rid, active, standby, domain=dom, capture='show', minimum_events=5):
    """Poll until standby events equal active events, then compare version histories."""
    state = {}
    def f():
        rc1, ea, raw1 = show(active, wid, rid, domain, capture)
        rc2, es, raw2 = show(standby, wid, rid, domain, capture)
        state['ea'], state['es'] = ea, es
        ok = rc1 == 0 and rc2 == 0 and len(ea) > 0 and ea == es
        if not ok and (rc1 != 0 or rc2 != 0):
            state['cliout'] = f'rc1={rc1} rc2={rc2} out1={str(raw1)[:300]} out2={str(raw2)[:300]}'
        return ok, state.get('cliout', '') + f' {active}: n={len(ea)} last={ea[-1] if ea else None} | {standby}: n={len(es)} last={es[-1] if es else None}'
    ok = poll(f'{tag}-{name}-history-equal({active}->{standby})', f, 300)
    if not ok:
        failures_path = work / 'failure-workflows.json'
        failures = json.loads(failures_path.read_text()) if failures_path.exists() else []
        failure = {'workflow_id': wid, 'run_id': rid, 'domain': domain, 'active': active, 'standby': standby, 'step': f'{tag}-{name}'}
        if failure not in failures:
            failures.append(failure)
        failures_path.write_text(json.dumps(failures, indent=2))
    if ok:
        ea = state['ea']
        record(f'{tag}-{name}-event-count-and-last-id', len(ea) >= minimum_events and ea[-1][0] == len(ea), f'count={len(ea)} last={ea[-1]}')
    def vf():
        va, ma = version_histories(active, wid, rid, domain)
        vs, ms_ = version_histories(standby, wid, rid, domain)
        if capture != 'show':
            (work / f'{capture}-{wid}-version-histories.json').write_text(json.dumps({active: va, standby: vs}, indent=2))
        return va is not None and norm(va) == norm(vs), f'{active}={json.dumps(va)[:600]} {standby}={json.dumps(vs)[:600]} {ma} {ms_}'
    poll(f'{tag}-{name}-version-histories-equal', vf, 120)
    return state.get('ea', [])

def child_ids(side, wid, rid):
    rc, ea, raw = show(side, wid, rid)
    out = []
    lst = raw['events'] if isinstance(raw, dict) and 'events' in raw else (raw if isinstance(raw, list) else [])
    for e in lst if isinstance(lst, list) else []:
        low = {k.lower(): v for k, v in e.items()}
        if low.get('eventtype') == 'ChildWorkflowExecutionStarted':
            attrs = next((v for k, v in e.items() if k.lower().endswith('attributes') and isinstance(v, dict)), {})
            we = next((v for k, v in attrs.items() if k.lower() == 'workflowexecution'), {})
            w = next((v for k, v in we.items() if k.lower() == 'workflowid'), None)
            r = next((v for k, v in we.items() if k.lower() == 'runid'), None)
            if w and r:
                out.append((w, r))
    return out

def sdk_env(side, cmd, domain, **extra):
    return {**os.environ, 'FE_TCHANNEL': ADDR[side], 'FE_DOMAIN': domain, 'REPL_TL': 'repl-tl', 'REPL_CMD': cmd, **extra}

def run_driver(name, cmd, extra, side, domain=dom):
    env = sdk_env(side, cmd, domain, **extra)
    r = subprocess.run([str(args.driver)], capture_output=True, text=True, timeout=720, env=env)
    out = r.stdout + r.stderr
    (work / f'driver-{name}.log').write_text(out)
    wfs = {m.group(1): (m.group(2), m.group(3)) for m in re.finditer(r'^WF (\S+) (\S+) (\S+)$', out, re.M)}
    for m in re.finditer(r'^STEP (\S+) (ok|FAIL)(.*)$', out, re.M):
        record(f'{name}-{m.group(1)}', m.group(2) == 'ok', m.group(3))
    record(f'{name}-driver-exit', r.returncode == 0, out[-800:])
    return wfs

def worker_rebalance_gate():
    arm = args.worker_rebalance
    names = ['live-rebalance-a', 'live-rebalance-b']
    fixed = ['go-core-a', 'go-core-b', 'go-worker-a']
    original, replacement = 'original-go-worker-b', f'replacement-{arm}-worker-b'
    go_binary = args.go_server.resolve()
    task_list = 'repl-tl'

    def go_cmd(side):
        return [go_binary, '--config', cfg[side], '--zone', plugin, 'start']

    def go_ready(name, services):
        markers = [f'"msg":"{service} started"' for service in services]

        def started():
            log = (work / f'{name}.log').read_text(errors='replace')
            missing = [marker for marker in markers if marker not in log]
            exit_code = procs[name].poll()
            return exit_code is None and not missing, f'pid={procs[name].pid} exit={exit_code} missing={missing}'
        return poll(f'{name}-ready', started, 120, 1)

    def inventory(phase, live_go):
        found = []
        for exe in Path('/proc').glob('[0-9]*/exe'):
            try:
                if exe.readlink() == go_binary:
                    found.append(int(exe.parent.name))
            except OSError:
                continue
        expected = {name: procs[name].pid for name in live_go}
        report = {'expected': expected, 'observed': sorted(found)}
        (work / f'{phase}-go-pids.json').write_text(json.dumps(report, indent=2))
        ok = set(found) == set(expected.values())
        record(f'{phase}-go-processes', ok, str(report))
        return ok

    def rebalance(phase, worker):
        env = {**os.environ, 'REBALANCE_CAPTURE_OUT': str(work), 'REBALANCE_LIVE_ARM': arm,
               'REBALANCE_CAPTURE_TCHANNEL': ADDR['B'], 'REBALANCE_CAPTURE_GRPC': f'127.0.0.1:{P["B_FE_GRPC"]}',
               'REBALANCE_LIVE_SOURCE_CLUSTER': cur['B'], 'REBALANCE_LIVE_PHASE': phase,
               'REBALANCE_WORKER_PID': str(procs[worker].pid)}
        log = work / f'{phase}.log'
        with log.open('wb') as output:
            try:
                code = subprocess.run([args.rebalance_driver], env=env, stdout=output,
                                      stderr=subprocess.STDOUT, timeout=260).returncode
            except subprocess.TimeoutExpired:
                code = 124
        (work / f'{phase}.exit').write_text(f'{code}\n')
        record(phase, code == 0, log.read_text(errors='replace'))
        return code == 0

    def observe(side, name, phase, pollers=False):
        env = sdk_env(side, 'inspect', name, REPL_INSPECT_POLLERS=str(int(pollers)))
        r = subprocess.run([args.driver], env=env, capture_output=True, text=True, timeout=15)
        if r.returncode:
            return {}, r.stderr
        (work / f'{phase}-{side}-{name}.json').write_text(r.stdout)
        return json.loads(r.stdout), ''

    def start_v2(workflow_id, params):
        rc, output = cli(ADDR['B'], '--domain', 'cadence-system', 'workflow', 'start',
                         '--wid', workflow_id, '--workflow_type', 'cadence-sys-failover-v2-workflow',
                         '--tasklist', 'cadence-sys-failoverManager-tasklist', '--execution_timeout', '180',
                         '--decision_timeout', '10', '--input', json.dumps(params))
        match = re.search(r'run Id: ([a-f0-9-]+)', output, re.IGNORECASE)
        record(f'{workflow_id}-started', rc == 0 and match is not None, output)
        return match[1] if rc == 0 and match else None

    def mysql(query):
        result = subprocess.run(
            ['docker', 'exec', '-i', os.environ['CADENCE_REPL_MYSQL_CONTAINER'],
             'mysql', '-uroot', '-pcadence', '--batch', '--skip-column-names', DB['B'][0]],
            input=query, text=True, capture_output=True, timeout=40, check=True,
        )
        return result.stdout.strip()

    def failover_activity_checkpoint(workflow_id, run_id):
        rc, output = cli(ADDR['B'], '--domain', 'cadence-system', 'workflow', 'describe',
                         '--wid', workflow_id, '--rid', run_id, timeout=8)
        if rc != 0:
            return False, output
        description = json.loads(ANSI.sub('', output))
        pending = next((activity for activity in description.get('PendingActivities') or []
                        if activity.get('ActivityType', {}).get('name') == 'cadence-sys-failover-v2-activity'), {})
        heartbeat = json.loads(pending.get('HeartbeatDetails') or '{}')
        if heartbeat.get('NextIndex') != 1 or heartbeat.get('FailedDomains'):
            return False, output
        blocked = mysql("SELECT COUNT(*) FROM information_schema.processlist "
                        "WHERE db = DATABASE() AND state = 'User sleep';")
        if blocked != '1':
            return False, f'blocked updates={blocked}; {output}'
        (work / 'v2-activity-checkpoint.json').write_text(json.dumps(pending, indent=2))
        return True, output

    def domain_state(name, phase, active, version, initial=None):
        left, err_a = observe('A', name, phase)
        right, err_b = observe('B', name, phase)
        a, b = left.get('domain', {}), right.get('domain', {})
        info = b.get('domainInfo', {})
        replication = b.get('replicationConfiguration', {})
        comparable = [a, b]
        if initial is not None:
            # Go writes the legacy history on the cluster handling the failover.
            # Failover-version replication can leave that cluster-local data entry behind.
            for index, domain in enumerate(comparable):
                domain_info = domain.get('domainInfo', {})
                data = dict(domain_info.get('data', {}))
                data.pop('FailoverHistory', None)
                comparable[index] = {**domain, 'domainInfo': {**domain_info, 'data': data}}
        valid = (comparable[0] == comparable[1] and info.get('uuid') and info.get('name') == name
                 and b.get('isGlobalDomain')
                 and b.get('configuration') and b.get('failoverVersion') == version
                 and replication.get('activeClusterName') == active
                 and {c['clusterName'] for c in replication.get('clusters', [])} == set(cur.values())
                 and info.get('data', {}).get('IsManagedByCadence') == 'true'
                 and info['data'].get('PreferredCluster') == cur['A'])
        if initial is not None:
            valid = (valid and initial['domainInfo']['uuid'] == info.get('uuid')
                     and initial['configuration'] == b.get('configuration'))
        return valid, b, f'A={a} B={b} {err_a} {err_b}'

    def identity(side, name):
        return f'rebalance-sdk-{side}-{name}'

    def poller_state(name):
        observed = {}
        for side in 'AB':
            report, err = observe(side, name, 'pollers', pollers=True)
            if err:
                return False, f'{side} {err}'
            observed[side] = {
                kind: {task: {p['identity'] for p in entry.get('pollers', [])}
                       for task, entry in report.get('polls', {}).get(kind, {}).items() if entry.get('pollers')}
                for kind in ('decisionTaskListMap', 'activityTaskListMap')
            }
        for kind, local in observed['B'].items():
            remote = observed['A'][kind]
            if (local.get(task_list) != {identity('B', name)} or remote.get(task_list) != {identity('A', name)}
                    or not local.keys() <= remote.keys()):
                return False, str(observed)
        return True, str(observed)

    def destination_requests(phase):
        with urlopen(f'http://127.0.0.1:{P["A_FE_METRICS"]}/metrics', timeout=5) as response:
            matching = [
                line for line in response.read().decode().splitlines()
                if re.match(r'^cadence_requests(?:_total)?\{', line)
                and 'operation="FrontendGetTaskListsByDomain"' in line
            ]
        (work / f'destination-poller-rpc-{phase}.prom').write_text('\n'.join(matching) + '\n')
        return {name: sum(float(line.split()[-1]) for line in matching
                          if f'domain="{name.replace("-", "_")}"' in line or f'domain="{name}"' in line)
                for name in names}

    for side in 'AB':
        start(f'go-core-{side.lower()}', [*go_cmd(side), '--auto-setup', '--services', 'frontend,matching,history'])
    if not all(go_ready(f'go-core-{s.lower()}', ('frontend', 'matching', 'history')) for s in 'AB'):
        return
    start(fixed[2], [*go_cmd('A'), '--services', 'worker'])
    start(original, [*go_cmd('B'), '--services', 'worker'])
    if not all(go_ready(worker, ('worker',)) for worker in (fixed[2], original)):
        return
    if not inventory('initial', fixed + [original]) or not rebalance('register', original):
        return

    initial = {}
    parked = {}
    before = {}
    for name in names:
        def registered():
            ok, desc, detail = domain_state(name, 'initial-domain', cur['B'], 1)
            if ok:
                initial[name] = desc
            return ok, detail
        if not poll(f'{name}-registration-converged', registered):
            return

        source_sdk = f'sdk-b-{name}'
        start(source_sdk, [args.driver], sdk_env('B', 'park-and-poll', name, REPL_POLLER_IDENTITY=identity('B', name)))
        start(f'sdk-a-{name}', [args.driver], sdk_env('A', 'poll', name, REPL_POLLER_IDENTITY=identity('A', name)))

        def park_ready():
            log = (work / f'{source_sdk}.log').read_text(errors='replace')
            match = re.search(r'^WF B (\S+) (\S+)$', log, re.M)
            if match and 'STEP B-parked-waiting-finish ok' in log and procs[source_sdk].poll() is None:
                parked[name] = match.groups()
                return True, log
            return False, log
        if not poll(f'{name}-workflow-parked-on-B', park_ready, 180, 2):
            return
        before[name] = compare('before', name, *parked[name], 'B', 'A', name, 'parked')
        if not before[name] or any(not step['ok'] for step in steps):
            return

    for name in names:
        if not poll(f'{name}-source-and-destination-pollers', lambda: poller_state(name), 90, 2):
            return
    (work / 'parked-runs.json').write_text(json.dumps(parked, indent=2))

    # These domains have no preferred cluster, so the legacy rebalance skips
    # them while the V2 workflow moves them explicitly in two batches.
    v2_domains = ['live-failover-v2-a', 'live-failover-v2-b']
    checkpoint_domains = ['live-failover-heartbeat-a', 'live-failover-heartbeat-b']
    for name in v2_domains + checkpoint_domains:
        rc, output = cli(ADDR['B'], '--domain', name, 'domain', 'register', '--rd', '1',
                         '--global_domain', 'true', '--active_cluster', cur['A'],
                         '--clusters', ','.join(cur.values()), '--domain_data', 'IsManagedByCadence=true')
        record(f'{name}-registered', rc == 0, output)
        if rc:
            return
    time.sleep(2)  # Let the pinned one-second domain update cooldown expire.
    v2_id = 'worker-failover-v2-handoff'
    v2_run = start_v2(v2_id, {
        'SourceClusters': [cur['A']], 'TargetCluster': cur['B'],
        'Domains': v2_domains, 'BatchSize': 1, 'WaitBetweenBatchSeconds': 60,
    })
    if not v2_run:
        return
    v2_prefix = []

    def v2_waiting_between_batches():
        rc, events, _ = show('B', v2_id, v2_run, 'cadence-system', 'v2-before')
        types = [event[1] for event in events]
        waiting = rc == 0 and types[-1:] == ['TimerStarted'] and types.count('ActivityTaskCompleted') == 2
        if waiting:
            v2_prefix[:] = events
        return waiting, str(events[-6:])

    if not poll('go-v2-waiting-after-first-batch', v2_waiting_between_batches, 60, 1):
        return

    # Tally reports once per second. Drain the last observer samples before
    # the rebalance, then issue no more task-list probes from the harness.
    time.sleep(3)
    baseline = destination_requests('before')
    record('destination-poller-rpc-counter-present', all(baseline.values()), str(baseline))
    if not all(baseline.values()) or not rebalance('checkpoint', original):
        return
    waiting, detail = v2_waiting_between_batches()
    record('go-v2-still-waiting-at-handoff', waiting, detail)
    if not waiting:
        return
    # Go lists SQL domains by ID, so delay the second preference by that
    # order. The failed update rolls back even if the client disconnects.
    first, second = mysql(
        "SELECT name FROM domains WHERE name IN ('live-failover-heartbeat-a', 'live-failover-heartbeat-b') ORDER BY id;"
    ).splitlines()
    checkpoint_id = 'worker-failover-v2-activity-handoff'
    mysql(f"""DELIMITER //
CREATE TRIGGER pause_second_failover BEFORE UPDATE ON domains FOR EACH ROW
BEGIN
  IF OLD.name = '{second}' THEN
    DO SLEEP(20);
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'injected interrupted failover';
  END IF;
END//
DELIMITER ;
""")
    try:
        checkpoint_run = start_v2(checkpoint_id, {
            'SourceClusters': [cur['A']], 'TargetCluster': cur['B'], 'Domains': checkpoint_domains,
        })
        if not checkpoint_run or not poll(
            'go-v2-mid-activity-heartbeat',
            lambda: failover_activity_checkpoint(checkpoint_id, checkpoint_run), 45, 0.25,
        ):
            return
        kill(original)
    finally:
        mysql('DROP TRIGGER pause_second_failover;')
    stopped = procs[original].returncode == -signal.SIGKILL
    record('original-go-worker-b-sigkill', stopped, f'pid={procs[original].pid} exit={procs[original].returncode}')
    if not stopped or not inventory('handoff', fixed):
        return

    if arm == 'rust':
        config = work / 'rust-worker.yaml'
        config.write_text(rust_yaml('B'))
        start(replacement, [args.rust_worker_binary, '--config', config, '--root', work, 'start', '--services', 'worker'])
        built = subprocess.check_output(['sha256sum', args.rust_worker_binary], text=True)
        launched = subprocess.check_output(['sha256sum', f'/proc/{procs[replacement].pid}/exe'], text=True)
        (work / 'rust-built.sha256').write_text(built)
        (work / 'rust-launched.sha256').write_text(launched)
        same = built.split()[0] == launched.split()[0]
        record('rust-worker-executable', same, launched.strip())
        if not same:
            return
    else:
        start(replacement, [*go_cmd('B'), '--services', 'worker'])
    live_go = fixed + ([replacement] if arm == 'go' else [])
    if not inventory('replacement', live_go) or not rebalance('resume', replacement):
        return

    def v2_resumed():
        rc, events, _ = show('B', v2_id, v2_run, 'cadence-system', 'v2-after')
        types = [event[1] for event in events]
        resumed = (rc == 0 and events[:len(v2_prefix)] == v2_prefix
                   and types[-1:] == ['WorkflowExecutionCompleted']
                   and types.count('ActivityTaskCompleted') == 3)
        return resumed, str(events[-6:])

    if not poll('replacement-resumed-go-v2-run', v2_resumed, 120, 2):
        return

    def recovered_activity():
        rc, _, history = show('B', checkpoint_id, checkpoint_run, 'cadence-system', 'v2-activity-resumed')
        if rc != 0 or not isinstance(history, list) or not history:
            return False, str(history)
        close = history[-1].get('workflowExecutionCompletedEventAttributes')
        if close is None:
            return False, str(history[-3:])
        result = json.loads(base64.b64decode(close['result']))
        applied = [entry['DomainName'] for entry in result['SuccessDomains'] or []]
        schedules = {event['eventId'] for event in history if event.get('activityTaskScheduledEventAttributes', {})
                     .get('activityType', {}).get('name') == 'cadence-sys-failover-v2-activity'}
        attempts = [event.get('activityTaskStartedEventAttributes', {}) for event in history]
        retried = any(event.get('scheduledEventId') in schedules and event.get('attempt', 0) > 0
                      for event in attempts)
        return applied == [first, second] and not result['FailedDomains'] and retried, json.dumps(result)

    if not poll('replacement-recovered-v2-activity-heartbeat', recovered_activity, 140, 2):
        return
    v2_history = json.loads((work / f'v2-after-B-{v2_id}.json').read_text())
    result_bytes = v2_history[-1]['workflowExecutionCompletedEventAttributes']['result']
    result = json.loads(base64.b64decode(result_bytes))
    applied = sorted(item['DomainName'] for item in result['SuccessDomains'] or [])
    successful = applied == v2_domains and not result['FailedDomains']
    record('v2-applied-both-domains', successful, json.dumps(result))
    if not successful:
        return

    def v2_domain_active(side, name):
        report, error = observe(side, name, 'v2-finished')
        domain = report.get('domain', {})
        active = domain.get('replicationConfiguration', {}).get('activeClusterName')
        return active == cur['B'] and domain.get('failoverVersion') == 1, f'{domain} {error}'

    for name in v2_domains:
        for side in 'AB':
            if not poll(f'{name}-active-on-{side}', lambda: v2_domain_active(side, name)):
                return

    selected = (work / 'post-handoff-domain.txt').read_text().strip()
    if selected not in parked:
        record('post-handoff-domain-known', False, selected)
        return

    def remote_called():
        after = destination_requests('after')
        return after[selected] > baseline[selected], f'{selected}: before={baseline[selected]} after={after[selected]}'
    if not poll('replacement-called-A-task-list-api', remote_called, 15, 1):
        return

    version = 10  # cluster0's next version after cluster1's starting version 1

    def failed_over():
        ok, _, detail = domain_state(selected, 'failed-over-domain', cur['A'], version, initial[selected])
        return ok, detail
    if not poll('replacement-failover-converged', failed_over):
        return
    wid, rid = parked[selected]
    run_driver('continued', 'continue-parked', {'REPL_WID_B': wid, 'REPL_RID_B': rid}, 'A', selected)
    final = compare('after', selected, wid, rid, 'A', 'B', selected, 'continued')
    previous = before[selected]
    resumed = (bool(final) and final[:len(previous)] == previous
               and any(t == 'WorkflowExecutionSignaled' and v == version for _, t, v in final[len(previous):])
               and final[-1][1:] == ('WorkflowExecutionCompleted', version))
    record('original-sdk-run-finished-at-destination-version', resumed,
           f'{selected} workflow={wid} run={rid} parked_tail={previous[-1:]} continued_tail={final[-6:]}')
    if not resumed:
        return

    # Publish from A after replacing B's Worker so B must fetch and apply
    # a new domain replication task from the remote Go Admin service.
    time.sleep(1)  # The pinned development failover cooldown is one second.
    rc, output = cli(ADDR['A'], '--domain', selected, 'domain', 'update', '--active_cluster', cur['B'])
    record('go-destination-published-failback', rc == 0, output)
    if rc != 0:
        return

    def replicated_back():
        ok, _, detail = domain_state(selected, 'failed-back-domain', cur['B'], 11, initial[selected])
        return ok, detail

    if not poll('replacement-applied-remote-domain-task', replicated_back):
        return

    failover_id = 'worker-failover-v2-destination-rejection'
    failover_run = start_v2(failover_id, {
        'SourceClusters': [cur['B']], 'TargetCluster': cur['A'], 'Domains': [selected],
    })
    if not failover_run:
        return

    def rejected_outside_destination():
        rc, _, history = show('B', failover_id, failover_run, 'cadence-system', 'v2-destination')
        if rc != 0 or not isinstance(history, list) or not history:
            return False, str(history)
        close = history[-1].get('workflowExecutionFailedEventAttributes', {})
        scheduled = [
            event['activityTaskScheduledEventAttributes']['activityType']['name']
            for event in history if event['eventType'] == 'ActivityTaskScheduled'
        ]
        return (close.get('reason') == (
            'failover must be run from the destination cluster (targetCluster); '
            'set skipDestinationClusterCheck to run it from elsewhere'
        ) and scheduled == ['cadence-sys-getDomainsForFailoverV2-activity'], str(history[-2:]))

    if not poll('v2-failover-rejected-before-apply', rejected_outside_destination, 120, 2):
        return
    ok, _, detail = domain_state(selected, 'after-v2-rejection', cur['B'], 11, initial[selected])
    record('v2-rejection-kept-replicated-domain', ok, detail)
    inventory('finished', live_go)
    for name, process in procs.items():
        if name != original:
            record(f'{name}-alive-at-end', process.poll() is None, f'pid={process.pid} exit={process.poll()}')


def worker_domain_replication_gate():
    arm = args.worker_domain_replication
    worker = f'{arm}-worker-a'
    bad_domain = 'worker-replication-conflict'
    good_domain = 'worker-replication-following-task'
    failure = 'fixture blocks replication DLQ writes'

    def go_cmd(side):
        return [args.go_server, '--config', cfg[side], '--zone', plugin, 'start']

    def mysql(side, query):
        command = ['docker', 'exec', '-i', os.environ['CADENCE_REPL_MYSQL_CONTAINER'],
                   'mysql', '-uroot', '-pcadence', '--batch', '--skip-column-names', DB[side][0]]
        return subprocess.run(command, input=query, text=True, capture_output=True,
                              timeout=30, check=True).stdout.strip()

    def register(side, domain, global_domain):
        # The Go CLI defaults to global registration, which the secondary rejects.
        options = ['--global_domain', 'true' if global_domain else 'false']
        if global_domain:
            options.extend(['--active_cluster', 'cluster1', '--clusters', 'cluster0,cluster1'])
        rc, output = cli(ADDR[side], '--domain', domain, 'domain', 'register',
                         '--retention', '1', *options)
        record(f'register-{side}-{domain}', rc == 0, output)
        return rc == 0

    for side in 'AB':
        start(f'go-core-{side}', [*go_cmd(side), '--auto-setup', '--services', 'frontend,matching,history'])
    for side in 'AB':
        def ready():
            log = (work / f'go-core-{side}.log').read_text(errors='replace')
            missing = [service for service in ('frontend', 'matching', 'history')
                       if f'"msg":"{service} started"' not in log]
            return not missing, str(missing)
        if not poll(f'go-core-{side}-ready', ready, 150, 1):
            return
    if not (register('A', bad_domain, False) and register('B', bad_domain, True)
            and register('B', good_domain, True)):
        return
    source_payload = mysql(
        'B', f"SELECT HEX(message_payload) FROM queue WHERE queue_type=1 "
             f"AND INSTR(message_payload, '{bad_domain}') > 0;"
    )
    if not source_payload:
        record('conflicting-replication-task-in-source-queue', False)
        return

    mysql('A', f"""DELIMITER //
CREATE TRIGGER block_dlq BEFORE INSERT ON queue FOR EACH ROW
BEGIN
  IF NEW.queue_type = -1 THEN
    SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = '{failure}';
  END IF;
END//
""")
    try:
        if arm == 'rust':
            config = work / 'rust-worker.yaml'
            config.write_text(rust_yaml('A'))
            start(worker, [args.rust_worker_binary, '--config', config,
                           '--root', work, 'start', '--services', 'worker'])
            built = subprocess.check_output(['sha256sum', args.rust_worker_binary], text=True)
            launched = subprocess.check_output(
                ['sha256sum', f'/proc/{procs[worker].pid}/exe'], text=True)
            (work / 'rust-built.sha256').write_text(built)
            (work / 'rust-launched.sha256').write_text(launched)
            record('rust-worker-executable', built.split()[0] == launched.split()[0], launched)
        else:
            start(worker, [*go_cmd('A'), '--services', 'worker'])

        def failed_write():
            log = (work / f'{worker}.log').read_text(errors='replace')
            return failure in log, log[-3000:]

        if not poll('worker-observed-dlq-write-failure', failed_write, 150, 1):
            return
        blocked = mysql('A', f"SELECT name FROM domains WHERE name = '{good_domain}';")
        dlq = mysql('A', 'SELECT message_id FROM queue WHERE queue_type=-1;')
        record('failed-dlq-write-blocked-following-task', not blocked and not dlq)
    finally:
        mysql('A', 'DROP TRIGGER block_dlq;')

    expected_id = mysql('B', f"SELECT HEX(id) FROM domains WHERE name = '{good_domain}';")

    evidence_path = work / 'domain-replication-dlq.json'

    def recovered():
        actual_id = mysql('A', f"SELECT HEX(id) FROM domains WHERE name = '{good_domain}';")
        dlq_payload = mysql('A', 'SELECT HEX(message_payload) FROM queue WHERE queue_type=-1;')
        evidence = {'expectedDomainId': expected_id, 'replicatedDomainId': actual_id,
                    'sourcePayload': source_payload, 'dlqPayload': dlq_payload}
        evidence_path.write_text(json.dumps(evidence, indent=2))
        return bool(expected_id and expected_id == actual_id and dlq_payload), str(evidence)

    if poll('dlq-recovered-and-replicated-following-task', recovered, 120, 1):
        # Admin RPC round-tripping normalizes empty fields before the Go Worker writes its DLQ.
        result = subprocess.run([args.replication_payload_oracle], input=evidence_path.read_text(),
                                text=True, capture_output=True, timeout=15)
        record('dlq-matches-source-task-after-admin-rpc', result.returncode == 0, result.stderr)
    for name, process in procs.items():
        record(f'{name}-alive-at-end', process.poll() is None, f'pid={process.pid} exit={process.poll()}')


def cassandra_query(tag, keyspace, query):
    result = subprocess.run(
        ['docker', 'exec', os.environ['CADENCE_REPL_CASSANDRA_CONTAINER'], 'cqlsh',
         '-k', keyspace, '-e', f'PAGING OFF; CONSISTENCY LOCAL_QUORUM; {query}'],
        capture_output=True, text=True, timeout=30, check=False,
    )
    (work / f'{tag}.log').write_text(query + '\n' + result.stdout + result.stderr)
    result.check_returncode()
    return [json.loads(line) for line in result.stdout.splitlines() if line.lstrip().startswith('{')]


def worker_cassandra_purge_gate():
    arm = args.worker_cassandra_purge
    guarded = arm == 'fenced'
    standby_keyspace, source_keyspace = DB['A'][0], DB['B'][0]
    worker = 'go-source-worker' if arm == 'go' else 'rust-source-worker'

    def go_cmd(side, services, *, setup=False):
        return [args.go_server, '--config', cfg[side], '--zone', plugin, 'start',
                *(['--auto-setup'] if setup else []), '--services', services]

    def rust_config():
        config = rust_yaml('B')
        if guarded:
            config = config.replace(
                '    cass-default:\n      nosql:\n',
                '    cass-default:\n      nosql:\n        domainReplicationQueueFencing: true\n',
                1,
            )
            assert 'domainReplicationQueueFencing: true' in config
        path = work / 'rust-source.yaml'
        path.write_text(config)
        return path

    def verify_binary(name, binary):
        built = subprocess.check_output(['sha256sum', binary], text=True)
        launched = subprocess.check_output(['sha256sum', f'/proc/{procs[name].pid}/exe'], text=True)
        (work / f'{name}-built.sha256').write_text(built)
        (work / f'{name}-launched.sha256').write_text(launched)
        record(f'{name}-executable', built.split()[0] == launched.split()[0], launched)

    def rows(tag, keyspace, queue_type):
        entries = cassandra_query(tag, keyspace, 'SELECT JSON message_id FROM queue '
                                  f'WHERE queue_type = {queue_type} AND message_id >= 0;')
        return [row['message_id'] for row in entries]

    def acks(tag):
        entries = cassandra_query(tag, source_keyspace, 'SELECT JSON cluster_ack_level FROM '
                                  'queue_metadata WHERE queue_type = 1;')
        return (entries[0]['cluster_ack_level'] or {}) if entries else {}

    migration = (root / 'rust/sql/cassandra-domain-replication-queue-fence.cql').read_text().strip()
    if guarded:
        # Reuse the pinned CQL, the compiled production Rust persistence adapter
        # and an isolated keyspace to deterministically pause between allocation and LWT.
        regression_keyspace = 'cadence_fenced_queue_regression'
        cassandra_query('regression-create-keyspace', source_keyspace,
                        f"CREATE KEYSPACE {regression_keyspace} WITH replication = "
                        "{'class': 'SimpleStrategy', 'replication_factor': 1};")
        schema = (root / 'go/schema/cassandra/cadence/schema.cql').read_text()
        for table in ('queue', 'queue_metadata'):
            ddl = re.search(rf'^CREATE TABLE {table} \([\s\S]+?;', schema, re.MULTILINE)
            cassandra_query(f'regression-create-{table}', regression_keyspace, ddl.group())
        cassandra_query('regression-add-fence', regression_keyspace, migration)
        result = subprocess.run(
            [args.fenced_queue_test_binary, 'fenced_queue_reallocates_delayed_writer_after_purge',
             '--ignored', '--nocapture'],
            env={**os.environ, 'CADENCE_FENCED_QUEUE_TEST_KEYSPACE': regression_keyspace},
            capture_output=True, text=True, timeout=120,
        )
        output = result.stdout + result.stderr
        (work / 'fenced-queue-regression.log').write_text(output)
        if result.returncode or '1 passed' not in output:
            record('delayed-writer-rust-persistence-regression', False, output)
            return
        record('delayed-writer-rust-persistence-regression', True, output)

    start('go-core-A', go_cmd('A', 'frontend,matching,history,worker', setup=True))
    services = 'matching,history' if guarded else 'frontend,matching,history'
    start('go-core-B', go_cmd('B', services, setup=True))
    ready = all(wait_port(P[port], 180, process) for port, process in (
        ('A_FE_GRPC', 'go-core-A'), ('B_HIST_GRPC', 'go-core-B'), ('B_MATCH_GRPC', 'go-core-B'),
    ))
    record('go-core-services-listening', ready)
    if not ready:
        return
    if guarded:
        cassandra_query('source-add-fence', source_keyspace, migration)
        start('rust-source-frontend', [args.rust_frontend_binary, 'start', '--config', rust_config(),
                                     '--root', work, '--services', 'frontend',
                                     '--history-grpc-port', P['B_HIST_GRPC'],
                                     '--data-dir', work / 'rust-frontend-data'],
              env={**os.environ, 'CADENCE_HISTORY_TCHANNEL_ADDR': f'127.0.0.1:{P["B_HIST"]}',
                   'CADENCE_MATCHING_TCHANNEL_ADDR': f'127.0.0.1:{P["B_MATCH"]}'})
        frontend = 'rust-source-frontend'
    else:
        frontend = 'go-core-B'
    ready = wait_port(P['B_FE'], 120, frontend) and wait_port(P['B_FE_GRPC'], 10, frontend)
    record('source-frontend-listening', ready, frontend)
    if not ready:
        return
    if guarded:
        verify_binary(frontend, args.rust_frontend_binary)

    def publish(index):
        name = f'{dom}-{index}'
        rc, output = cli(B_T, '--domain', name, 'domain', 'register', '--retention', '1',
                         '--global_domain', 'true', '--active_cluster', 'cluster1',
                         '--cl', 'cluster0', '--cl', 'cluster1', '--description', name)
        record(f'publish-{index}', rc == 0, output)
        if rc:
            return False
        def standby_applied():
            rc, output = cli(A_T, '--domain', name, 'domain', 'describe', timeout=15)
            return rc == 0 and name in output, output
        return poll(f'standby-applied-{index}', standby_applied, 120, 2)

    for index in range(4):
        if not publish(index):
            return
    before = rows('outbound-before', source_keyspace, 1)
    record('four-published-queue-rows', before == [0, 1, 2, 3], str(before))
    if before != [0, 1, 2, 3]:
        return

    def acked_through(message_id):
        levels = acks(f'ack-through-{message_id}')
        return levels.get('cluster0') == message_id, str(levels)

    if not poll('consumer-persisted-ack', lambda: acked_through(3), 120, 2):
        return
    cassandra_query('fixture-slower-ack', source_keyspace, "UPDATE queue_metadata "
                    "SET cluster_ack_level['gate-slow'] = 1 WHERE queue_type = 1;")
    cassandra_query('fixture-source-dlq', source_keyspace, 'INSERT INTO queue '
                    '(queue_type, message_id, message_payload, created_time) '
                    'VALUES (-1, 0, 0x42, toTimestamp(now()));')

    start_time = time.monotonic()
    if arm == 'go':
        start(worker, go_cmd('B', 'worker'))
    else:
        start(worker, [args.rust_worker_binary, '--config', rust_config(), '--root', work,
                       'start', '--services', 'worker'])
    def worker_started():
        log = (work / f'{worker}.log').read_text(errors='replace')
        needle = '"msg":"worker started"' if arm == 'go' else 'worker started'
        return needle in log, log[-3000:]
    if not poll('source-worker-started', worker_started, 120, 1):
        return
    if arm != 'go':
        verify_binary(worker, args.rust_worker_binary)

    expected = before if arm == 'legacy-writer' else [1, 2, 3]
    def range_matches():
        actual = rows('outbound-after', source_keyspace, 1)
        elapsed = time.monotonic() - start_time
        if procs[worker].poll() is not None:
            raise RuntimeError(f'{worker} exited before purge interval')
        if elapsed < 295 and actual != before:
            raise AssertionError(f'queue changed before first five-minute tick: {actual} at {elapsed}s')
        return elapsed >= 310 and actual == expected, f'{elapsed:.1f}s: {actual}'
    if not poll('queue-rows-after-first-purge-interval', range_matches, 380, 5):
        return
    retained = rows('outbound-retained', source_keyspace, 1)
    levels = acks('ack-after-purge')
    record('ack-metadata-unchanged', levels == {'cluster0': 3, 'gate-slow': 1}, str(levels))
    dlq = rows('source-dlq-after', source_keyspace, -1)
    record('source-dlq-unchanged', dlq == [0], str(dlq))

    if not publish(4) or not poll('consumer-acked-post-purge-write', lambda: acked_through(4), 120, 2):
        return
    final = rows('outbound-post-purge-publish', source_keyspace, 1)
    record('writer-appended-above-ack', final == [*expected, 4], str(final))
    standby_dlq = rows('standby-dlq', standby_keyspace, -1)
    record('no-standby-dead-lettered-messages', not standby_dlq, str(standby_dlq))
    (work / 'purge-oracle.json').write_text(json.dumps({
        'before': before,
        'retained': retained,
        'after_next_write': final,
        'acks_after_purge': levels,
        'source_dlq': dlq,
        'standby_dlq': standby_dlq,
    }, indent=2) + '\n')
    for name, process in procs.items():
        record(f'{name}-alive-at-end', process.poll() is None, f'pid={process.pid} exit={process.poll()}')


def fail_over_to_a():
    rc, out = cli(B_T, '--domain', dom, 'domain', 'update', '--active_cluster', 'cluster0')
    record('failover-update-on-B', rc == 0, out)
    if rc:
        return False
    def active_is_a(side):
        def f():
            rc, out = cli(ADDR[side], '--domain', dom, 'domain', 'describe')
            return rc == 0 and re.search(r'ActiveClusterName:\s*cluster0', out) is not None, out
        return f
    on_b = poll('failover-visible-on-B', active_is_a('B'), 120)
    on_a = poll('failover-replicated-to-A', active_is_a('A'), 240)
    return on_b and on_a


def task_dlq_failover_gate():
    source_poller = 'sdk-poller-b'
    start(source_poller, [args.driver], sdk_env('B', 'poll', dom))
    workflow = run_driver('dlq-start', 'dlq-start', {}, 'B').get('DLQ')
    if not workflow:
        record('dlq-workflow-id', False)
        return
    wid, rid = workflow

    def pending_timer():
        rc, events, _ = show('A', wid, rid, capture='dlq-standby-before')
        kinds = [kind for _, kind, _ in events]
        return rc == 0 and 'TimerStarted' in kinds and 'TimerFired' not in kinds, str(events)

    if not poll('sdk-user-timer-replicated-to-standby', pending_timer, secs=90, every=2):
        return
    kill(source_poller)

    # Timer rows use the timer queue's sentinel IDs. The timer UDT records
    # the actual workflow identity. Only delete the exact user timer row.
    timer_partition = (
        "type = 3 AND domain_id = 10000000-4000-f000-f000-000000000000 "
        "AND workflow_id = '20000000-4000-f000-f000-000000000000' "
        "AND run_id = 30000000-4000-f000-f000-000000000000"
    )
    timers = []
    for shard in range(4):
        rows = cassandra_query(f'dlq-source-timers-{shard}', DB['B'][0],
                               f'SELECT JSON visibility_ts, task_id, timer FROM executions '
                               f'WHERE shard_id = {shard} AND {timer_partition};')
        timers.extend((shard, row) for row in rows
                      if row.get('timer') and row['timer']['workflow_id'] == wid
                      and row['timer']['run_id'] == rid and row['timer']['type'] == 2)
    if len(timers) != 1:
        record('identify-source-user-timer', False, str(timers))
        return
    shard, timer = timers[0]
    visibility = timer['visibility_ts']
    domain_id = timer['timer']['domain_id']
    before_due = datetime.fromisoformat(visibility.replace('Z', '+00:00')).timestamp() > time.time() + 5
    record('identify-source-user-timer-before-due', before_due, str(timer))
    if not before_due:
        return
    standby_timers = cassandra_query(
        'dlq-standby-timers', DB['A'][0],
        f'SELECT JSON visibility_ts, task_id, timer FROM executions '
        f'WHERE shard_id = {shard} AND {timer_partition};',
    )
    standby_user_timers = [row for row in standby_timers
                           if row.get('timer') and row['timer']['workflow_id'] == wid
                           and row['timer']['run_id'] == rid and row['timer']['type'] == 2]
    record('standby-user-timer-queued', len(standby_user_timers) == 1, str(standby_user_timers))
    if len(standby_user_timers) != 1:
        return
    standby_timer = standby_user_timers[0]
    exact_key = (f"shard_id = {shard} AND {timer_partition} "
                 f"AND visibility_ts = '{visibility}' AND task_id = {timer['task_id']}")
    cassandra_query('dlq-delete-source-timer', DB['B'][0], f'DELETE FROM executions WHERE {exact_key};')
    deleted = not cassandra_query('dlq-verify-source-deletion', DB['B'][0],
                                  f'SELECT JSON task_id FROM executions WHERE {exact_key};')
    record('source-timer-queue-entry-removed', deleted, exact_key)
    if not deleted:
        return

    dlq_partition = (f"shard_id = {shard} AND domain_id = '{domain_id}' "
                     "AND cluster_attribute_scope = '' AND cluster_attribute_name = '' "
                     "AND task_category = 2")

    def snapshot(stage):
        rows = cassandra_query(f'dlq-{stage}-rows', DB['A'][0],
                               f'SELECT JSON workflow_id, run_id, visibility_ts, task_id, version, '
                               f'task_payload_encoding, task_payload FROM history_task_dlq WHERE {dlq_partition};')
        matching = [row for row in rows if row['workflow_id'] == wid and row['run_id'] == rid]
        acks = cassandra_query(f'dlq-{stage}-ack', DB['A'][0],
                               f'SELECT JSON ack_level_task_id, ack_level_visibility_ts '
                               f'FROM history_task_dlq_ack_level WHERE {dlq_partition};')
        return matching, acks

    persisted = None

    def standby_dlq():
        nonlocal persisted
        rows, acks = snapshot('standby')
        if (len(rows) == 1 and rows[0]['task_payload']
                and rows[0]['task_id'] == standby_timer['task_id']
                and rows[0]['visibility_ts'] == standby_timer['visibility_ts']
                and rows[0]['version'] == standby_timer['timer']['version']
                and len(acks) == 1 and acks[0]['ack_level_task_id'] == 0):
            persisted = rows[0]
            return True, str(persisted)
        return False, f'rows={rows} ack={acks}'

    dlq_written = poll('rust-standby-persisted-user-timer-dlq-and-initial-ack', standby_dlq, 360, 5)
    rc, events, _ = show('B', wid, rid, capture='dlq-source-before-failover')
    source_pending = rc == 0 and bool(events) and all(kind != 'TimerFired' for _, kind, _ in events)
    record('go-source-timer-did-not-fire', source_pending, str(events))
    if not (dlq_written and source_pending and fail_over_to_a()):
        return

    def reinjected():
        rows, acks = snapshot('after-failover')
        ack_matches = any(ack['ack_level_task_id'] == persisted['task_id'] and
                          ack['ack_level_visibility_ts'] == persisted['visibility_ts'] for ack in acks)
        return not rows and ack_matches, f'rows={rows} ack={acks}'

    if not poll('rust-failover-reinjected-timer-and-acknowledged-dlq', reinjected, 240, 5):
        return
    start('sdk-poller-a', [args.driver], sdk_env('A', 'poll', dom))
    run_driver('dlq-await', 'dlq-await', {'REPL_WID_B': wid, 'REPL_RID_B': rid}, 'A')
    rc, events, _ = show('A', wid, rid, capture='dlq-destination-after-failover')
    fired = [version for _, kind, version in events if kind == 'TimerFired']
    record('timer-fired-on-new-active-version',
           rc == 0 and len(fired) == 1 and fired[0] != persisted['version']
           and events[-1][1] == 'WorkflowExecutionCompleted', str(events))
    for name in ('go-all-b', 'go-fmw-a', 'rust-history'):
        record(f'{name}-alive-at-end', procs[name].poll() is None, f'exit={procs[name].poll()}')


def dynamodb_failover_gate():
    services = {
        'history': (args.rust_history_binary, 'HIST_GRPC'),
        'matching': (args.rust_server_binary, 'MATCH_GRPC'),
        'frontend': (args.rust_server_binary, 'FE_GRPC'),
        'worker': (args.rust_worker_binary, 'WORKER'),
    }
    clusters = {}
    for side in 'BA':
        cluster = work / f'cluster-{side.lower()}'
        clusters[side] = cluster
        config = cluster / 'config'
        config.mkdir(parents=True)
        (config / 'base.yaml').write_text((root / 'go/config/base.yaml').read_text())
        (config / 'development.yaml').write_text(rust_yaml(side))
    hashes = {}
    for side in 'BA':
        for service, (binary, port) in services.items():
            name = f'{side}-{service}'
            command = [binary, '--root', clusters[side], '--env', 'development',
                       'start', '--services', service]
            if service == 'frontend':
                command.extend(['--port', P[f'{side}_FE_HTTP']])
            start(name, command, env={**os.environ, 'RUST_LOG': 'info'})
            ready = wait_port(P[f'{side}_{port}'], 90, name)
            record(f'{name}-ready', ready, f'exit={procs[name].poll()}')
            if not ready:
                return
            built, launched = [line.split()[0] for line in subprocess.check_output(
                ['sha256sum', binary, f'/proc/{procs[name].pid}/exe'], text=True).splitlines()]
            hashes[name] = {'binary': binary.name, 'built': built, 'launched': launched}
            record(f'{name}-executable-matches-build', built == launched, launched)
            (work / 'rust-launched-sha256.json').write_text(json.dumps(hashes, indent=2) + '\n')

    def domain_state(side):
        result = subprocess.run([args.driver], env=sdk_env(side, 'inspect', dom),
                                capture_output=True, text=True, timeout=15)
        if result.returncode:
            return {}, result.stderr.strip()
        return json.loads(result.stdout)['domain'], ''

    def converged(phase, active, version, expected_id=None):
        def check():
            observed = {side: domain_state(side) for side in 'BA'}
            (work / f'{phase}-domains.json').write_text(json.dumps(observed, indent=2) + '\n')
            ids = set()
            for domain, error in observed.values():
                info = domain.get('domainInfo', {})
                repl = domain.get('replicationConfiguration', {})
                if (error or info.get('name') != dom or not info.get('uuid')
                        or not domain.get('isGlobalDomain') or domain.get('failoverVersion') != version
                        or repl.get('activeClusterName') != active
                        or {c['clusterName'] for c in repl.get('clusters', [])} != set(cur.values())):
                    return False, json.dumps(observed)
                ids.add(info['uuid'])
            return len(ids) == 1 and (expected_id is None or expected_id in ids), json.dumps(observed)
        return poll(f'{phase}-domain-converged', check, 100, 2)

    def storage_snapshot(phase, run_id=None):
        snapshots = {}
        for side, table in DYNAMODB_TABLES.items():
            scan = subprocess.run(
                ['aws', 'dynamodb', 'scan', '--table-name', table, '--consistent-read',
                 '--projection-expression', 'pk, sk, #revision, acks',
                 '--expression-attribute-names', '{"#revision":"revision"}', '--output', 'json'],
                capture_output=True, text=True, timeout=25,
            )
            snapshots[side] = (json.loads(scan.stdout)['Items'] if scan.returncode == 0
                               else {'table': table, 'error': scan.stderr})
        (work / f'{phase}-dynamodb-keys.json').write_text(json.dumps(snapshots, indent=2) + '\n')
        if run_id:
            for side, rows in snapshots.items():
                present = isinstance(rows, list) and any(
                    row['pk']['S'].startswith('history-execution#') and row['sk']['S'] == f'run#{run_id}'
                    for row in rows
                )
                record(f'{phase}-{side}-native-run-row', present, f'{DYNAMODB_TABLES[side]}/run#{run_id}')

    try:
        missing, error = domain_state('A')
        record('destination-domain-absent-before-register', not missing and 'not' in error.lower(), error)
        rc, out = cli(B_T, '--domain', dom, 'domain', 'register', '--retention', '1', '--global_domain', 'true',
                      '--active_cluster', 'cluster1', '--cl', 'cluster0', '--cl', 'cluster1')
        record('register-global-domain-on-source', rc == 0, out)
        if rc or not converged('registered', 'cluster1', 1):
            return
        domain, _ = domain_state('B')
        domain_id = domain['domainInfo']['uuid']
        start('sdk-source', [args.driver], sdk_env('B', 'failover-start', dom))

        def sdk_started():
            log = (work / 'sdk-source.log').read_text(errors='replace')
            return bool(re.search(r'^WF B \S+ \S+$', log, re.M)), log[-2000:]

        if not poll('sdk-started-original-run', sdk_started, 60, 2):
            return
        wid, rid = re.search(r'^WF B (\S+) (\S+)$', (work / 'sdk-source.log').read_text(), re.M).groups()
        (work / 'sdk-run.json').write_text(json.dumps({'domain': dom, 'domainId': domain_id,
                                                      'workflowId': wid, 'runId': rid}, indent=2) + '\n')

        def parked():
            rc, events, raw = show('B', wid, rid, capture='parked')
            return rc == 0 and bool(events) and events[-1][1] == 'DecisionTaskCompleted', str(raw)[-2400:]

        if not poll('source-sdk-parked', parked, 90, 2):
            return
        kill('sdk-source')
        before = compare('before', 'same-run', wid, rid, 'B', 'A', capture='before', minimum_events=4)
        storage_snapshot('before-failover', rid)
        if not before or any(not step['ok'] for step in steps):
            return
        rc, out = cli(B_T, '--domain', dom, 'domain', 'update', '--active_cluster', 'cluster0')
        record('failover-update-on-source', rc == 0, out)
        if rc or not converged('failed-over', 'cluster0', 10, domain_id):
            return
        # Frontend's domain API reads persistence. Allow History and Matching caches to refresh.
        time.sleep(35)
        result = run_driver('destination', 'failover-finish', {'REPL_WID_B': wid, 'REPL_RID_B': rid}, 'A')
        record('destination-sdk-completed-original-run', result.get('B') == (wid, rid), str(result))
        after = compare('after', 'same-run', wid, rid, 'A', 'B', capture='after')
        record('original-history-continued-in-destination-version',
               bool(after) and after[:len(before)] == before
               and (after[-1][1], after[-1][2]) == ('WorkflowExecutionCompleted', 10),
               str(after))
        storage_snapshot('after-failover', rid)
    finally:
        storage_snapshot('final')
        sqlite = [str(p.relative_to(work)) for p in work.rglob('*')
                  if p.is_file() and ('.sqlite' in p.name.lower() or p.suffix in {'.db', '.db-wal', '.db-shm'})]
        record('no-sqlite-files', not sqlite, str(sqlite))
        for side in 'BA':
            for service in services:
                name = f'{side}-{service}'
                record(f'{name}-alive-at-end', procs[name].poll() is None, f'exit={procs[name].poll()}')


def history_replication_gate():
    rc_name = 'rust-history'
    (work / 'rust-history-binary.sha256').write_text(subprocess.run(['sha256sum', str(args.rust_history_binary)], capture_output=True, text=True).stdout)
    rust_c, go_c = args.rust_cluster, ('B' if args.rust_cluster == 'A' else 'A')
    record('mode', True, f'rust History on cluster {rust_c} ({"standby" if rust_c == "A" else "active"} first); db={plugin}')
    # create the per-cluster databases for sql lanes handled by the lane script; cassandra keyspaces too.
    start('go-all-' + go_c.lower(), [args.go_server, '--config', cfg[go_c], '--zone', plugin, 'start', '--auto-setup'])
    start('go-fmw-' + rust_c.lower(), [args.go_server, '--config', cfg[rust_c], '--zone', plugin, 'start', '--auto-setup', '--services', 'frontend,matching,worker'])
    ok = all(wait_port(P[f'{c}_FE_GRPC'], 300, n) for c, n in [(go_c, 'go-all-' + go_c.lower()), (rust_c, 'go-fmw-' + rust_c.lower())])
    ok = ok and wait_port(P[go_c + '_WORKER'], 300) and wait_port(P[rust_c + '_WORKER'], 300)
    (work / 'rust-history.yaml').write_text(rust_yaml(rust_c))
    rust_log = 'info,cadence_history::engine=debug,cadence_matching::matching_domain_cache=info'
    if args.task_dlq_failover:
        rust_log += ',cadence_history::task=debug,cadence_history::wiring::assembly::queue_v2_wiring=debug'
    start(rc_name, [args.rust_history_binary, '--config', work / 'rust-history.yaml', '--root', work, 'start', '--services', 'history'],
          env={**os.environ, 'RUST_LOG': rust_log})
    ok = ok and wait_port(P[rust_c + '_HIST_GRPC'], 240, rc_name)
    record('clusters-listening', ok)
    if not ok:
        raise SystemExit(1)
    launched = subprocess.check_output(['sha256sum', f'/proc/{procs[rc_name].pid}/exe'], text=True)
    (work / 'rust-history-launched.sha256').write_text(launched)
    same = launched.split()[0] == (work / 'rust-history-binary.sha256').read_text().split()[0]
    record('rust-history-executable-matches-build', same, launched.strip())
    if not same:
        return
    time.sleep(25)
    rc, out = cli(B_T, '--domain', dom, 'domain', 'register', '--retention', '1', '--global_domain', 'true',
                  '--active_cluster', 'cluster1', '--cl', 'cluster0', '--cl', 'cluster1')
    record('register-global-domain-on-B', rc == 0, out)
    def a_dom():
        rc, out = cli(A_T, '--domain', dom, 'domain', 'describe')
        return rc == 0 and 'cluster1' in out, out
    if not poll('domain-replicated-to-A', a_dom, 240):
        raise SystemExit(1)
    time.sleep(15)
    if args.task_dlq_failover:
        task_dlq_failover_gate()
        return

    # ---- phase 1: workload on active B, compare with standby A
    w1 = run_driver('phase1', 'phase1', {}, 'B')
    wA, wB = w1.get('A'), w1.get('B')
    if not (wA and wB):
        record('phase1-workflows-started', False, str(w1)); raise SystemExit(1)
    evA = compare('p1', 'A-completed', wA[0], wA[1], 'B', 'A')
    compare('p1', 'B-parked', wB[0], wB[1], 'B', 'A')
    record('p1-A-has-all-event-kinds', all(any(t == k for _, t, _ in evA) for k in
           ['WorkflowExecutionSignaled', 'ActivityTaskCompleted', 'TimerFired', 'ChildWorkflowExecutionCompleted', 'WorkflowExecutionCompleted']),
           str(sorted({t for _, t, _ in evA})))
    kids = child_ids('B', *wA)
    record('p1-child-found', len(kids) == 1, str(kids))
    for i, (cw, cr) in enumerate(kids):
        compare('p1', f'A-child{i}', cw, cr, 'B', 'A')

    # ---- failover: plain domain update on the active cluster B -> cluster0
    if not fail_over_to_a():
        return
    time.sleep(35)  # domain caches refresh, standby timer/transfer queues flip to active

    # ---- phase 2: workflow B continues on new active A; new workflow C; histories equal with A active, B standby
    w2 = run_driver('phase2', 'phase2', {'REPL_WID_B': wB[0], 'REPL_RID_B': wB[1]}, 'A')
    evB = compare('p2', 'B-continued', wB[0], wB[1], 'A', 'B')
    record('p2-B-completed', bool(evB) and evB[-1][1] == 'WorkflowExecutionCompleted', str(evB[-1:]))
    record('p2-B-has-failover-version', len({v for _, _, v in evB}) >= 2, f'versions={sorted({v for _, _, v in evB})}')
    wC = w2.get('C')
    if wC:
        compare('p2', 'C-new-on-A', wC[0], wC[1], 'A', 'B')
    else:
        record('p2-C-started', False, str(w2))
    compare('p2', 'A-old-completed-still-equal', wA[0], wA[1], 'A', 'B')
    for n in procs:
        record(f'{n}-alive-at-end', procs[n].poll() is None, f'exit={procs[n].poll()}')


try:
    if args.dynamodb_failover:
        dynamodb_failover_gate()
    elif args.worker_domain_replication:
        worker_domain_replication_gate()
    elif args.worker_cassandra_purge:
        worker_cassandra_purge_gate()
    elif args.worker_rebalance:
        worker_rebalance_gate()
    else:
        history_replication_gate()
except SystemExit:
    pass
except Exception as e:
    record('harness-exception', False, repr(e))
finally:
    for n in list(procs):
        kill(n)
    if args.worker_rebalance:
        (work / 'processes.json').write_text(json.dumps({
            name: {'pid': proc.pid, 'exit': proc.returncode} for name, proc in procs.items()
        }, indent=2))
    for n in procs:
        lp = work / f'{n}.log'
        print(f'--- {n}.log tail', flush=True)
        print('\n'.join(lp.read_text(errors='replace').splitlines()[-25:]) if lp.exists() else '(none)', flush=True)
    failed = [s['step'] for s in steps if not s['ok']]
    (work / 'summary.json').write_text(json.dumps({'failedSteps': failed, 'stepCount': len(steps)}, indent=2))
    print('GATE SUMMARY failed:', failed, flush=True)
    status = 1 if failed or (args.worker_cassandra_purge and not (work / 'purge-oracle.json').exists()) else 0
sys.exit(status)
