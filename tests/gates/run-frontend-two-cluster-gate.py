#!/usr/bin/env python3
"""Two-cluster Frontend redirection gate (MySQL).

Cluster A (cluster0): Rust Frontend + Rust Matching + Go History + Go Worker.
Cluster B (cluster1): all-Go server (frontend, matching, history, worker).
Both clusters share one MySQL container but use distinct schemas
(cadence_a*, cadence_b*), distinct ringpop seeds and ports. A global domain is
registered on B (active cluster1) and replicated to A by A's Go worker.

Phases (A's Rust Frontend is restarted with a different config for each):
  forward-selected : selected-apis-forwarding -> request on A is forwarded to B
                     (workflow start/signal and schedule create/pause)
  forward-all      : all-domain-apis-forwarding (target cluster1)
  noop             : DomainNotActiveError with Go's message
  failover         : domain made active in A (updated on B, replicated to A) -> runs locally
  resend           : remote cluster1 over gRPC; admin kafka rereplicate against A
Steps land in OUT/steps.json. Usage:
  run-frontend-two-cluster-gate.py --out DIR --rust-binary P --go-server P --go-cli P --rust-root DIR
MySQL: CADENCE_MYSQL_{ADDR,USER,PASSWORD}; databases cadence_a, cadence_a_visibility,
cadence_b, cadence_b_visibility must exist.
"""
import argparse, importlib, json, os, re, secrets, signal, socket, subprocess, sys, time, uuid
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument('--out', type=Path, required=True)
ap.add_argument('--rust-binary', type=Path, required=True)
ap.add_argument('--go-server', type=Path, required=True)
ap.add_argument('--go-cli', type=Path, required=True)
ap.add_argument('--rust-root', type=Path, required=True)
ap.add_argument('--database', choices=['mysql', 'postgres', 'cassandra'], default='mysql')
ap.add_argument('--rust-history-binary', type=Path, help='run cluster A History as Rust History (replication from Go cluster B)')
ap.add_argument('--rust-history-side', choices=['standby', 'active'], default='standby', help='with --rust-history-binary: Rust History on standby cluster A (default) or on active cluster B (A all Go)')
ap.add_argument('--two-history-graceful', action='store_true', help='with --rust-history-side active: run TWO Rust History hosts on active cluster B, do a graceful failover to A and assert cross-host failover markers')
ap.add_argument('--rust-frontend-active', action='store_true', help='Rust Frontend serves ACTIVE/source cluster B (Go history/matching/worker); cluster A all Go. Asserts domain register+update replicate B->A')
args = ap.parse_args()
if args.two_history_graceful and not (args.rust_history_binary and args.rust_history_side == 'active'):
    ap.error('--two-history-graceful needs --rust-history-binary and --rust-history-side active')
root = Path(__file__).resolve().parents[2]
work = args.out.resolve(); work.mkdir(parents=True, exist_ok=True)
plugin = args.database
history_shards = 16 if args.two_history_graceful else 4
_pfx = 'CADENCE_' + plugin.upper()
my_addr = os.environ.get(_pfx + '_ADDR', '127.0.0.1:5432' if plugin == 'postgres' else '127.0.0.1:3306')
my_user = os.environ.get(_pfx + '_USER', 'postgres' if plugin == 'postgres' else 'root')
my_pass = os.environ.get(_pfx + '_PASSWORD', 'cadence')
cass_host = os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS', '127.0.0.1')
cass_port = int(os.environ.get('CADENCE_CASSANDRA_PORT', '9042'))

keys = ['A_FE', 'A_FE_GRPC', 'A_HIST', 'A_HIST_GRPC', 'A_WORKER', 'A_RMATCH', 'A_RMATCH_GRPC', 'A_MATCH', 'A_MATCH_GRPC',
        'A_PPROF1', 'A_PPROF2', 'A_PPROF3', 'A_PPROF4',
        'B_FE', 'B_FE_GRPC', 'B_MATCH', 'B_MATCH_GRPC', 'B_HIST', 'B_HIST_GRPC', 'B_WORKER',
        'B_PPROF1', 'B_PPROF2', 'B_PPROF3', 'B_PPROF4', 'B_HIST2', 'B_HIST2_GRPC', 'B_PPROF5']
socks = [socket.socket() for _ in keys]
for s in socks:
    s.bind(('127.0.0.1', 0))
P = {k: str(s.getsockname()[1]) for k, s in zip(keys, socks)}
for s in socks:
    s.close()
(work / 'ports.json').write_text(json.dumps(P, indent=2))
_ms = socket.socket(); _ms.bind(('127.0.0.1', 0)); prom_port = _ms.getsockname()[1]; _ms.close()

dyn = (root / 'go/config/dynamicconfig/development.yaml').read_text()
if 'worker.enableScheduler' not in dyn:
    dyn += '\nworker.enableScheduler:\n  - value: true\n'
if plugin == 'cassandra' and args.rust_frontend_active:
    dyn += '\nsystem.enableDistributedSemaphore:\n  - value: true\n'
(work / 'dynamic-config.yaml').write_text(dyn)
(work / 'rust-dynamic-config.yaml').write_text(dyn + '\nsystem.enableGRPCOutbound:\n  - value: true\n')

def persistence(db, vis):
    if plugin == 'cassandra':
        def cstore(name, ks):
            return (f'    {name}:\n      nosql:\n        pluginName: cassandra\n'
                    f'        hosts: {json.dumps(cass_host)}\n        port: {cass_port}\n'
                    f'        keyspace: {json.dumps(ks)}\n        connectTimeout: 2s\n        timeout: 5s\n'
                    '        consistency: LOCAL_QUORUM\n        serialConsistency: LOCAL_SERIAL\n')
        return (f'persistence:\n  defaultStore: cass-default\n  visibilityStore: cass-visibility\n  numHistoryShards: {history_shards}\n  datastores:\n'
                + cstore('cass-default', db) + cstore('cass-visibility', vis))
    def store(name, d, conns):
        return (f'    {name}:\n      sql:\n        pluginName: {plugin}\n        databaseName: {json.dumps(d)}\n'
                f'        connectAddr: {json.dumps(my_addr)}\n        connectProtocol: tcp\n        user: {json.dumps(my_user)}\n'
                f'        password: {json.dumps(my_pass)}\n        nShards: 1\n        maxConns: {conns}\n        maxIdleConns: {conns}\n')
    return (f'persistence:\n  defaultStore: {plugin}-default\n  visibilityStore: {plugin}-visibility\n  numHistoryShards: {history_shards}\n  datastores:\n'
            + store(plugin + '-default', db, 20) + store(plugin + '-visibility', vis, 2))

def group_block(current, a_transport, b_transport, policy, target=''):
    """clusterGroupMetadata for a process; Go always sees gRPC, Rust Frontend gets the variant."""
    return ('clusterGroupMetadata:\n  failoverVersionIncrement: 10\n  primaryClusterName: "cluster1"\n'
            f'  currentClusterName: "{current}"\n  clusterGroup:\n'
            '    cluster0:\n      enabled: true\n      initialFailoverVersion: 0\n      rpcName: "cadence-frontend"\n'
            f'      rpcAddress: "127.0.0.1:{P["A_FE_GRPC"] if a_transport == "grpc" else P["A_FE"]}"\n      rpcTransport: "{a_transport}"\n'
            '    cluster1:\n      enabled: true\n      initialFailoverVersion: 1\n      rpcName: "cadence-frontend"\n'
            f'      rpcAddress: "127.0.0.1:{P["B_FE_GRPC"] if b_transport == "grpc" else P["B_FE"]}"\n      rpcTransport: "{b_transport}"\n'
            f'  clusterRedirectionPolicy:\n    policy: "{policy}"\n    allDomainApisForwardingTargetCluster: "{target}"\n\n')

def go_config(dirname, prefix, db, vis, seeds, current):
    d = work / dirname; d.mkdir(exist_ok=True)
    (d / 'base.yaml').write_text((root / 'go/config/base.yaml').read_text())
    text = (root / 'go/config/development.yaml').read_text()
    text = text.replace('numHistoryShards: 4', f'numHistoryShards: {history_shards}', 1)
    ren = {'FRONTEND_PORT': prefix + 'FE', 'FRONTEND_PORT_GRPC': prefix + 'FE_GRPC', 'MATCHING_PORT': prefix + 'MATCH',
           'MATCHING_PORT_GRPC': prefix + 'MATCH_GRPC', 'HISTORY_PORT': prefix + 'HIST', 'HISTORY_PORT_GRPC': prefix + 'HIST_GRPC',
           'WORKER_PORT': prefix + 'WORKER', 'FRONTEND_PORT_PPROF': prefix + 'PPROF1', 'MATCHING_PORT_PPROF': prefix + 'PPROF2',
           'HISTORY_PORT_PPROF': prefix + 'PPROF3', 'WORKER_PORT_PPROF': prefix + 'PPROF4'}
    for k, v in ren.items():
        text = re.sub(r'\$\{' + k + r':\d+\}', P.get(v, '1'), text)
    text = text.replace('"127.0.0.1:7933", "127.0.0.1:7934", "127.0.0.1:7935"', seeds)
    if prefix == 'B_':
        text = text.replace('name: cadence\n', 'name: cadence-b\n', 1)
    text = text.replace('"config/dynamicconfig/development.yaml"', json.dumps(str(work / 'dynamic-config.yaml')))
    text = re.sub(r'(?ms)^clusterGroupMetadata:.*?(?=^archival:)', group_block(current, 'grpc', 'grpc', 'noop'), text, count=1)
    text = text.replace('/tmp/cadence_archival/development', str(work / 'arch-h')).replace('/tmp/cadence_vis_archival/development', str(work / 'arch-v')).replace('/tmp/blobstore', str(work / 'blob'))
    (d / 'development.yaml').write_text(text)
    if plugin == 'cassandra':
        g = text.replace('hosts: "127.0.0.1"', f'hosts: {json.dumps(cass_host)}')
        g = g.replace('keyspace: "cadence_visibility"', f'keyspace: {json.dumps(vis)}').replace('keyspace: "cadence"', f'keyspace: {json.dumps(db)}')
        g = re.sub(r'(?m)^(\s+port:) 9042$', rf'\1 {cass_port}', g)
        (d / 'development_cassandra.yaml').write_text(g)
    else:
        (d / f'development_{plugin}.yaml').write_text(persistence(db, vis))
    return d, text

a_seeds = ', '.join(f'"127.0.0.1:{P[k]}"' for k in ['A_FE', 'A_HIST', 'A_WORKER', 'A_MATCH' if ((args.rust_history_binary and args.rust_history_side == 'active') or args.rust_frontend_active) else 'A_RMATCH'])
b_seeds = ', '.join(f'"127.0.0.1:{P[k]}"' for k in ['B_FE', 'B_HIST', 'B_MATCH', 'B_WORKER'] + (['B_HIST2'] if args.two_history_graceful else []))
a_dir, _ = go_config('config-a', 'A_', 'cadence_a', 'cadence_a_visibility', a_seeds, 'cluster0')
b_dir, _ = go_config('config-b', 'B_', 'cadence_b', 'cadence_b_visibility', b_seeds, 'cluster1')

def rust_yaml(policy, target, b_transport, pre='A_', db=('cadence_a', 'cadence_a_visibility'), seeds=None, current='cluster0'):
    seeds = seeds or a_seeds
    rt = (args.rust_root / 'rust/config/development.yaml').read_text()
    ren = {'FRONTEND_PORT': 'FE', 'FRONTEND_PORT_GRPC': 'FE_GRPC', 'MATCHING_PORT': 'RMATCH' if pre == 'A_' else 'MATCH', 'MATCHING_PORT_GRPC': 'RMATCH_GRPC' if pre == 'A_' else 'MATCH_GRPC',
           'HISTORY_PORT': 'HIST', 'HISTORY_PORT_GRPC': 'HIST_GRPC', 'WORKER_PORT': 'WORKER', 'FRONTEND_PORT_PPROF': 'PPROF1',
           'MATCHING_PORT_PPROF': 'PPROF2', 'HISTORY_PORT_PPROF': 'PPROF3', 'WORKER_PORT_PPROF': 'PPROF4'}
    for k, v in ren.items():
        rt = re.sub(r'\$\{' + k + r':\d+\}', P[pre + v], rt)
    rt, n = re.subn(r'(?ms)^persistence:\n.*?(?=^ringpop:\n)', persistence(*db), rt, count=1); assert n == 1
    rt, n = re.subn(r'(?m)^  bootstrapHosts: \[.*\]$', f'  bootstrapHosts: [{seeds}]', rt, count=1); assert n == 1
    if pre == 'B_':
        rt = rt.replace('name: cadence\n', 'name: cadence-b\n', 1)
    rt = rt.replace('filepath: "config/dynamicconfig/development.yaml"', 'filepath: ' + json.dumps(str(work / 'rust-dynamic-config.yaml')))
    rt = rt.replace('/tmp/cadence_archival/development', str(work / 'arch-h')).replace('/tmp/cadence_vis_archival/development', str(work / 'arch-v')).replace('/tmp/blobstore', str(work / 'blob'))
    rt, n = re.subn(r'(?ms)^clusterGroupMetadata:.*?(?=^archival:)', group_block(current, 'grpc', b_transport, policy, target), rt, count=1); assert n == 1
    rt, n = re.subn(r'(?m)^(  frontend:\n(?:.*\n)*?    metrics:\n)      statsd:\n        hostPort: "127.0.0.1:8125"\n        prefix: "cadence"\n',
                    lambda m: m.group(1) + f'      prometheus:\n        timerType: histogram\n        listenAddress: "127.0.0.1:{prom_port}"\n', rt, count=1)
    assert n == 1
    return rt.rstrip('\n') + '\nhistograms:\n  default: both\n'

procs = {}
def start(name, cmd, env=None):
    log = (work / f'{name}.log').open('ab')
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
    print(f'GATE {"ok  " if ok else "FAIL"} {name} {detail[-400:] if not ok else ""}', flush=True)
    (work / 'steps.json').write_text(json.dumps(steps, indent=2))
def cli(addr, transport, *a, timeout=90, inp=None):
    r = subprocess.run([str(args.go_cli), '--address', addr, '--transport', transport, *a], capture_output=True, text=True, timeout=timeout, input=inp)
    return r.returncode, r.stdout + r.stderr
A_T, A_G = f'127.0.0.1:{P["A_FE"]}', f'127.0.0.1:{P["A_FE_GRPC"]}'
B_T, B_G = f'127.0.0.1:{P["B_FE"]}', f'127.0.0.1:{P["B_FE_GRPC"]}'
def poll(name, fn, secs=180, every=4):
    end = time.monotonic() + secs; last = ''
    while time.monotonic() < end:
        ok, last = fn()
        if ok:
            record(name, True, last); return True
        time.sleep(every)
    record(name, False, last); return False

def verify_global_semaphore_metadata(domain):
    import grpc

    idl = root / 'go' / 'idls' / 'proto'
    gen = work / 'semaphore-probe-gen'
    gen.mkdir(exist_ok=True)
    files = sorted((idl / 'uber/cadence/api/v1').glob('*.proto'))
    subprocess.run([sys.executable, '-m', 'grpc_tools.protoc', f'-I{idl}', f'--python_out={gen}',
                    f'--grpc_python_out={gen}', *files], check=True, timeout=20)
    sys.path.insert(0, str(gen))
    semaphore = importlib.import_module('uber.cadence.api.v1.service_semaphore_pb2')
    semaphore_grpc = importlib.import_module('uber.cadence.api.v1.service_semaphore_pb2_grpc')
    domains = importlib.import_module('uber.cadence.api.v1.service_domain_pb2')
    domains_grpc = importlib.import_module('uber.cadence.api.v1.service_domain_pb2_grpc')
    name = 'replicated-' + secrets.token_hex(5)
    metadata = (('rpc-caller', 'semaphore-replication-gate'), ('rpc-service', 'cadence-frontend'),
                ('rpc-encoding', 'proto'))
    rpc = {'timeout': 15, 'metadata': metadata}
    request = semaphore.CreateSemaphoreRequest(domain=domain, semaphore_name=name, capacity=7, bucket_capacity=2)
    with grpc.insecure_channel(B_G) as source, grpc.insecure_channel(A_G) as destination:
        domain_info = domains_grpc.DomainAPIStub(source).DescribeDomain(domains.DescribeDomainRequest(name=domain), **rpc)
        domain_id = str(uuid.UUID(domain_info.domain.id))
        primary = semaphore_grpc.SemaphoreAPIStub(source)
        first = primary.CreateSemaphore(request, **rpc).semaphore
        replay = primary.CreateSemaphore(request, **rpc).semaphore
        record('global-semaphore-created-idempotently',
               first == replay and (first.semaphore_name, first.capacity, first.bucket_capacity) == (name, 7, 2),
               str(first))
        non_primary = semaphore_grpc.SemaphoreAPIStub(destination)
        try:
            non_primary.CreateSemaphore(request, **rpc)
        except grpc.RpcError as error:
            record('go-non-primary-rejects-global-semaphore-create',
                   error.code() == grpc.StatusCode.INVALID_ARGUMENT and 'not primary cluster' in (error.details() or ''),
                   str(error))
        else:
            record('go-non-primary-rejects-global-semaphore-create', False, 'unexpected success')

    container = os.environ['CADENCE_CASSANDRA_DOCKER_CONTAINER']
    def read_metadata(keyspace):
        query = (f"SELECT JSON size, bucket_size FROM {keyspace}.semaphore_metadata "
                 f"WHERE domain_id = {domain_id} AND semaphore_name = '{name}'")
        result = subprocess.run(['docker', 'exec', container, 'cqlsh', '-e', query],
                                capture_output=True, text=True, timeout=15)
        rows = [json.loads(line.strip()) for line in result.stdout.splitlines() if line.strip().startswith('{')]
        return result.returncode == 0 and rows == [{'size': 7, 'bucket_size': 2}], result.stdout + result.stderr

    source_ok, source_row = read_metadata('cadence_b')
    record('global-semaphore-metadata-in-source', source_ok, source_row)
    poll('global-semaphore-metadata-applied-by-go-worker', lambda: read_metadata('cadence_a'), 120)

rust_env = {**os.environ, 'CADENCE_HISTORY_TCHANNEL_ADDR': f'127.0.0.1:{P["A_HIST"]}', 'CADENCE_MATCHING_TCHANNEL_ADDR': f'127.0.0.1:{P["A_RMATCH"]}'}
def start_rust_frontend(tag, policy, target, b_transport):
    kill('rust-frontend')
    cfg = work / f'rust-{tag}.yaml'; cfg.write_text(rust_yaml(policy, target, b_transport))
    start('rust-frontend', [args.rust_binary, 'start', '--config', cfg, '--root', work, '--services', 'frontend',
                            '--history-grpc-port', P['A_HIST_GRPC'], '--data-dir', work / 'rust-frontend-data'], env=rust_env)
    ok = wait_port(P['A_FE'], 120, 'rust-frontend') and wait_port(P['A_FE_GRPC'], 10, 'rust-frontend')
    record(f'rust-frontend-start-{tag}', ok)
    time.sleep(15)
    return ok

def prom():
    import urllib.request
    try:
        return urllib.request.urlopen(f'http://127.0.0.1:{prom_port}/metrics', timeout=15).read().decode()
    except Exception as e:
        return repr(e)

status = 0
try:
    (work / 'rust-binary.sha256').write_text(subprocess.run(['sha256sum', str(args.rust_binary)], capture_output=True, text=True).stdout)
    if args.rust_frontend_active:
        # Rust Frontend is the domain-replication SOURCE (cluster B frontend); everything else is Go.
        start('go-a', [args.go_server, '--config', a_dir, '--zone', plugin, 'start', '--auto-setup'])
        start('go-b-hmw', [args.go_server, '--config', b_dir, '--zone', plugin, 'start', '--auto-setup', '--services', 'history,matching,worker'])
        ok = wait_port(P['A_FE_GRPC'], 300, 'go-a') and wait_port(P['B_HIST_GRPC'], 300, 'go-b-hmw') and wait_port(P['B_MATCH_GRPC'], 300, 'go-b-hmw')
        (work / 'rust-frontend-b.yaml').write_text(rust_yaml('noop', '', 'grpc', 'B_', ('cadence_b', 'cadence_b_visibility'), b_seeds, 'cluster1'))
        env_b = {**os.environ, 'CADENCE_HISTORY_TCHANNEL_ADDR': f'127.0.0.1:{P["B_HIST"]}', 'CADENCE_MATCHING_TCHANNEL_ADDR': f'127.0.0.1:{P["B_MATCH"]}'}
        env_b.setdefault('RUST_LOG', 'warn,cadence_service_core=info')
        start('rust-frontend-b', [args.rust_binary, 'start', '--config', work / 'rust-frontend-b.yaml', '--root', work, '--services', 'frontend',
                                  '--history-grpc-port', P['B_HIST_GRPC'], '--data-dir', work / 'rust-frontend-b-data'], env=env_b)
        ok = ok and wait_port(P['B_FE'], 120, 'rust-frontend-b') and wait_port(P['B_FE_GRPC'], 10, 'rust-frontend-b')
        record('go-clusters-and-rust-frontend-b-listening', ok)
        if not ok:
            raise SystemExit(1)
        time.sleep(20)
        dom = 'fr-src-' + secrets.token_hex(3)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'register', '--retention', '1', '--global_domain', 'true', '--description', 'd0',
                      '--active_cluster', 'cluster1', '--cl', 'cluster0', '--cl', 'cluster1')
        record('register-global-domain-on-rust-frontend-B', rc == 0, out)
        def a_dom(token):
            def f():
                rc, out = cli(A_T, 'tchannel', '--domain', dom, 'domain', 'describe')
                return rc == 0 and token in out, out
            return f
        poll('domain-registered-replicated-to-A', a_dom('d0'), 240)
        if plugin == 'cassandra':
            try:
                verify_global_semaphore_metadata(dom)
            except Exception as error:
                record('global-semaphore-metadata-probe', False, repr(error))
        def retry_cooldown(*a):
            # Go domain handler rejects updates inside FailoverCoolDown ("Domain update too frequent")
            for _ in range(20):
                rc, out = cli(B_T, 'tchannel', '--domain', dom, *a)
                if rc == 0 or 'too frequent' not in out:
                    break
                time.sleep(5)
            return rc, out
        rc, out = retry_cooldown('domain', 'update', '--description', 'd1-updated', '--retention', '2')
        record('update-global-domain-on-rust-frontend-B', rc == 0, out)
        poll('domain-update-replicated-to-A', a_dom('d1-updated'), 240)
        # Isolation-group + async-workflow config set on Rust Frontend B must replicate to A
        # (Go UpdateIsolationGroups / UpdateAsyncWorkflowConfiguraton publish Update tasks;
        # Go FromDescribeDomainResponseDomain maps both into the Domain proto).
        # The development cooldown is one second. These Thrift methods do not
        # declare ServiceBusyError, so wait past the cooldown before each write.
        time.sleep(1)
        rc, out = retry_cooldown('admin', 'isolation-groups', 'update-domain', '--set-drains', 'zone-gate-1')
        record('set-isolation-groups-on-rust-frontend-B', rc == 0, out)
        def a_ig():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'admin', 'isolation-groups', 'get-domain')
            return rc == 0 and 'zone-gate-1' in out, out
        poll('isolation-groups-replicated-to-A', a_ig, 240)
        time.sleep(1)
        rc, out = retry_cooldown('admin', 'async-wf-queue', 'update', '--json',
                      '{"Enabled":false,"PredefinedQueueName":"gate-queue","QueueType":"kafka"}')
        record('set-async-workflow-config-on-rust-frontend-B', rc == 0, out)
        def a_async():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'admin', 'async-wf-queue', 'get')
            return rc == 0 and 'gate-queue' in out, out
        poll('async-workflow-config-replicated-to-A', a_async, 240)
        # Domain-type DLQ admin calls against the Rust Frontend (Go common/domain/dlq_message_handler.go).
        for op in ('read', 'purge', 'merge'):
            rc, out = cli(B_T, 'tchannel', 'admin', 'dlq', op, '--dlq_type', 'domain', '--source_cluster', 'cluster1', inp='0\n')
            record(f'domain-dlq-{op}-on-rust-frontend-B', rc == 0, out)
        for n in ['go-a', 'go-b-hmw', 'rust-frontend-b']:
            record(f'{n}-alive-at-end', procs[n].poll() is None, f'exit={procs[n].poll()}')
        raise SystemExit(0)
    if args.rust_history_binary and args.rust_history_side == 'active':
        # Rust History is the ACTIVE source (cluster B); cluster A is all Go (standby).
        start('go-a', [args.go_server, '--config', a_dir, '--zone', plugin, 'start', '--auto-setup'])
        start('go-b-fmw', [args.go_server, '--config', b_dir, '--zone', plugin, 'start', '--auto-setup', '--services', 'frontend,matching,worker'])
        ok = wait_port(P['A_FE_GRPC'], 300, 'go-a') and wait_port(P['B_FE_GRPC'], 300, 'go-b-fmw') and wait_port(P['B_WORKER'], 300, 'go-b-fmw')
        (work / 'rust-history.yaml').write_text(rust_yaml('noop', '', 'grpc', 'B_', ('cadence_b', 'cadence_b_visibility'), b_seeds, 'cluster1'))
        (work / 'rust-history-binary.sha256').write_text(subprocess.run(['sha256sum', str(args.rust_history_binary)], capture_output=True, text=True).stdout)
        start('rust-history', [args.rust_history_binary, '--config', work / 'rust-history.yaml', '--root', work, 'start', '--services', 'history'], env={**os.environ, 'RUST_LOG': 'info'})
        ok = ok and wait_port(P['B_HIST_GRPC'], 240, 'rust-history')
        record('go-clusters-listening', ok)
        if not ok:
            raise SystemExit(1)
        if args.two_history_graceful:
            y2 = (work / 'rust-history.yaml').read_text()
            for a, b in [('B_HIST_GRPC', 'B_HIST2_GRPC'), ('B_PPROF3', 'B_PPROF5'), ('B_HIST', 'B_HIST2')]:
                y2 = re.sub(r'(?m)^(      (?:port|grpcPort): )' + P[a] + r'$', lambda m: m.group(1) + P[b], y2)
            (work / 'rust-history2.yaml').write_text(y2)
            start('rust-history-2', [args.rust_history_binary, '--config', work / 'rust-history2.yaml', '--root', work, 'start', '--services', 'history'], env={**os.environ, 'RUST_LOG': 'info'})
            ok = ok and wait_port(P['B_HIST2_GRPC'], 240, 'rust-history-2')
            record('rust-history-2-listening', ok)
        time.sleep(20)
        dom = 'tc-act-' + secrets.token_hex(3)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'register', '--retention', '1', '--global_domain', 'true',
                      '--active_cluster', 'cluster0' if args.two_history_graceful else 'cluster1', '--cl', 'cluster0', '--cl', 'cluster1')
        record('register-global-domain-on-B', rc == 0, out)
        def a_dom():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'domain', 'describe')
            return rc == 0 and 'cluster1' in out, out
        if not poll('domain-replicated-to-A', a_dom, 240):
            raise SystemExit(1)
        time.sleep(12)
        if args.two_history_graceful:
            def both_rust_history_hosts_own_shards():
                hosts = {
                    'rust-history': f'127.0.0.1:{P["B_HIST"]}',
                    'rust-history-2': f'127.0.0.1:{P["B_HIST2"]}',
                }
                owned = {}
                details = []
                for name, address in hosts.items():
                    rc, out = cli(B_T, 'tchannel', 'admin', 'history_host', 'describe',
                                  '--had', address, '--pf')
                    try:
                        response = json.loads(out) if rc == 0 else {}
                        shard_ids = response.get('shardIDs', response.get('shardIds', []))
                    except (json.JSONDecodeError, AttributeError):
                        shard_ids = []
                    owned[name] = bool(shard_ids)
                    details.append(f'{name} address={address} shards={shard_ids} rc={rc} output={out[-300:]}')
                return all(owned.values()), '; '.join(details)

            if not poll('grace-both-hosts-own-shards', both_rust_history_hosts_own_shards, 240):
                raise SystemExit(1)
            # domain is active on Go cluster A; graceful failover to Rust-History cluster B (to-be-active) is requested on B
            for i in range(4):
                rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', f'tc-grace-{i}-' + secrets.token_hex(2), '--et', '600', '--dt', '10')
                record(f'grace-start-{i}-on-A', rc == 0, out)
            time.sleep(10)
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'update', '--active_cluster', 'cluster1', '--failover_type', 'grace', '--failover_timeout_seconds', '300')
            record('grace-failover-update-on-B', rc == 0, out)
            def done_on(addr):
                def f():
                    rc, out = cli(addr, 'tchannel', '--domain', dom, 'domain', 'describe')
                    return rc == 0 and re.search(r'ActiveClusterName:\s*cluster1', out) is not None and 'pending' not in out.lower(), out
                return f
            poll('grace-failover-complete-on-B', done_on(B_T), 300)
            poll('grace-failover-complete-on-A', done_on(A_T), 300)
            time.sleep(10)
            def rd(n):
                p = work / f'{n}.log'
                return p.read_text(errors='replace').splitlines() if p.exists() else []
            sends, recvs = [], []
            for n in ['rust-history', 'rust-history-2']:
                for l in rd(n):
                    if 'failover-marker-send' in l: sends.append((n, l))
                    if 'failover-marker-recv' in l: recvs.append((n, l))
            (work / 'failover-marker-lines.txt').write_text('\n'.join(f'{n}: {l}' for n, l in sends + recvs))
            self_host = {'rust-history': P['B_HIST_GRPC'], 'rust-history-2': P['B_HIST2_GRPC']}
            cross = [(n, l) for n, l in sends if (m := re.search(r'target_grpc[=:"\s]+([\w.:\[\]-]+)', l)) and m.group(1).strip('"') != f'127.0.0.1:{self_host[n]}']
            recv_hosts = {n for n, _ in recvs}
            other = {'rust-history': 'rust-history-2', 'rust-history-2': 'rust-history'}
            record('grace-marker-send-cross-host', bool(cross), f'sends={len(sends)} cross={len(cross)} e.g. {(cross or sends or [("", "none")])[0][1][-300:]}')
            record('grace-marker-recv-on-other-host', any(other[n] in recv_hosts for n, _ in cross), f'recv hosts={sorted(recv_hosts)} count={len(recvs)}')
            wid = 'tc-grace-after-' + secrets.token_hex(2)
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', wid, '--et', '600', '--dt', '10')
            record('grace-after-start-on-new-active-B', rc == 0, out)
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', wid, '--name', 'sig', '--input', '"y"')
            record('grace-after-signal-on-B', rc == 0, out)
            def a_sig():
                rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', wid)
                return rc == 0 and 'WorkflowExecutionSignaled' in out, out
            poll('grace-after-signal-replicated-to-A', a_sig, 240)
            for n in ['go-a', 'go-b-fmw', 'rust-history', 'rust-history-2']:
                record(f'{n}-alive-at-end', procs[n].poll() is None, f'exit={procs[n].poll()}')
            raise SystemExit(0)
        rwid = 'tc-act-wf-' + secrets.token_hex(3)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', rwid, '--et', '600', '--dt', '10')
        record('act-start-on-rust-active-B', rc == 0, out)
        m = re.search(r'run Id:\s*(\S+)', out, re.I); rrid = m.group(1) if m else ''
        def a_show(token):
            def f():
                rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', rwid, '--rid', rrid)
                return rc == 0 and token in out, out
            return f
        poll('act-go-standby-A-received-started', a_show('WorkflowExecutionStarted'), 240)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', rwid, '--name', 'sig', '--input', '"x"')
        record('act-signal-on-rust-active-B', rc == 0, out)
        poll('act-go-standby-A-received-signal', a_show('WorkflowExecutionSignaled'), 240)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'terminate', '--wid', rwid, '--reason', 'act-gate')
        record('act-terminate-on-rust-active-B', rc == 0, out)
        poll('act-go-standby-A-received-terminated', a_show('WorkflowExecutionTerminated'), 240)
        def a_closed_act():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', rwid, '--rid', rrid)
            return rc == 0 and 'terminated' in out.lower(), out
        poll('act-go-standby-A-describe-terminated', a_closed_act, 240)
        def ev(addr):
            rc, out = cli(addr, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', rwid, '--rid', rrid)
            return re.findall(r'WorkflowExecution\w+|DecisionTask\w+', out)
        ea, eb = ev(A_T), ev(B_T)
        record('act-standby-history-equals-active', ea == eb and len(ea) >= 3, f'A={ea} B={eb}')
        if args.two_history_graceful:
            gw = []
            for i in range(4):
                rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', f'tc-grace-{i}-' + secrets.token_hex(2), '--et', '600', '--dt', '10')
                record(f'grace-start-{i}-on-B', rc == 0, out)
            time.sleep(10)
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'update', '--active_cluster', 'cluster0', '--failover_type', 'grace', '--failover_timeout_seconds', '300')
            record('grace-failover-update-on-B', rc == 0, out)
            def done_on(addr):
                def f():
                    rc, out = cli(addr, 'tchannel', '--domain', dom, 'domain', 'describe')
                    return rc == 0 and re.search(r'ActiveClusterName:\s*cluster0', out) is not None and 'pending' not in out.lower(), out
                return f
            poll('grace-failover-complete-on-A', done_on(A_T), 300)
            poll('grace-failover-complete-on-B', done_on(B_T), 300)
            def rd(n):
                p = work / f'{n}.log'
                return p.read_text(errors='replace').splitlines() if p.exists() else []
            sends, recvs = [], []
            for n in ['rust-history', 'rust-history-2']:
                for l in rd(n):
                    if 'failover-marker-send' in l: sends.append((n, l))
                    if 'failover-marker-recv' in l: recvs.append((n, l))
            (work / 'failover-marker-lines.txt').write_text('\n'.join(f'{n}: {l}' for n, l in sends + recvs))
            self_host = {'rust-history': P['B_HIST_GRPC'], 'rust-history-2': P['B_HIST2_GRPC']}
            cross = [(n, l) for n, l in sends if (m := re.search(r'target_grpc[=:"\s]+([\w.:\[\]-]+)', l)) and m.group(1).strip('"') != f'127.0.0.1:{self_host[n]}']
            recv_hosts = {n for n, _ in recvs}
            other = {'rust-history': 'rust-history-2', 'rust-history-2': 'rust-history'}
            record('grace-marker-send-cross-host', bool(cross), f'sends={len(sends)} cross={len(cross)} e.g. {(cross or sends or [("", "none")])[0][1][-300:]}')
            record('grace-marker-recv-on-other-host', any(other[n] in recv_hosts for n, _ in cross), f'recv hosts={sorted(recv_hosts)} count={len(recvs)}')
            # workflows continue on the new active side A
            wid = 'tc-grace-after-' + secrets.token_hex(2)
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', wid, '--et', '600', '--dt', '10')
            record('grace-after-start-on-new-active-A', rc == 0, out)
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', wid, '--name', 'sig', '--input', '"y"')
            record('grace-after-signal-on-A', rc == 0, out)
            def b_sig():
                rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', wid)
                return rc == 0 and 'WorkflowExecutionSignaled' in out, out
            poll('grace-after-signal-replicated-to-B', b_sig, 240)
        for n in ['go-a', 'go-b-fmw', 'rust-history'] + (['rust-history-2'] if args.two_history_graceful else []):
            record(f'{n}-alive-at-end', procs[n].poll() is None, f'exit={procs[n].poll()}')
        raise SystemExit(0)
    start('go-b', [args.go_server, '--config', b_dir, '--zone', plugin, 'start', '--auto-setup'])
    start('go-a-history-worker', [args.go_server, '--config', a_dir, '--zone', plugin, 'start', '--auto-setup', '--services', 'worker' if args.rust_history_binary else 'history,worker'])
    if args.rust_history_binary:
        # schema is created by go-a's --auto-setup before its worker listens; then Rust History serves cluster A
        ok = wait_port(P['B_FE_GRPC'], 300, 'go-b') and wait_port(P['A_WORKER'], 300, 'go-a-history-worker')
        (work / 'rust-history.yaml').write_text(rust_yaml('noop', '', 'grpc'))  # Rust History replication fetchers need grpc remotes
        (work / 'rust-history-binary.sha256').write_text(subprocess.run(['sha256sum', str(args.rust_history_binary)], capture_output=True, text=True).stdout)
        start('rust-history', [args.rust_history_binary, '--config', work / 'rust-history.yaml', '--root', work, 'start', '--services', 'history'])
        ok = ok and wait_port(P['A_HIST_GRPC'], 240, 'rust-history')
    else:
        ok = wait_port(P['B_FE_GRPC'], 300, 'go-b') and wait_port(P['A_HIST_GRPC'], 300, 'go-a-history-worker')
    record('go-clusters-listening', ok)
    if not ok:
        raise SystemExit(1)
    (work / 'rust-matching.yaml').write_text(rust_yaml('noop', '', 'tchannel'))
    start('rust-matching', [args.rust_binary, 'start', '--config', work / 'rust-matching.yaml', '--root', work, '--services', 'matching', '--port', '0',
                            '--history-grpc-port', P['A_HIST_GRPC'], '--matching-grpc-port', P['A_RMATCH_GRPC'],
                            '--matching-tchannel-port', P['A_RMATCH'], '--data-dir', work / 'rust-matching-data'])
    if not start_rust_frontend('forward-selected', 'selected-apis-forwarding', '', 'tchannel'):
        raise SystemExit(1)
    record('rust-matching-listening', wait_port(P['A_RMATCH_GRPC'], 120, 'rust-matching'))
    time.sleep(20)
    dom = 'tc-gate-' + secrets.token_hex(3)
    rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'register', '--retention', '1', '--global_domain', 'true',
                  '--active_cluster', 'cluster1', '--cl', 'cluster0', '--cl', 'cluster1')
    record('register-global-domain-on-B', rc == 0, out)
    def a_has_domain():
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'domain', 'describe')
        return rc == 0 and 'cluster1' in out, out
    if not poll('domain-replicated-to-A', a_has_domain, 240):
        raise SystemExit(1)
    time.sleep(12)
    domain_id = ''
    rc, out = cli(A_T, 'tchannel', '--domain', dom, 'domain', 'describe')
    m = re.search(r'UUID:\s*(\S+)', out); domain_id = m.group(1) if m else ''
    record('domain-uuid', bool(domain_id), out)
    wids = {}
    if args.rust_history_binary:
        # Replication row: workflow runs on active B (Go), standby A (Rust History) must receive its history.
        rwid = 'tc-repl-' + secrets.token_hex(3)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', rwid, '--et', '600', '--dt', '10')
        record('repl-start-on-active-B', rc == 0, out)
        m = re.search(r'run Id:\s*(\S+)', out, re.I); rrid = m.group(1) if m else ''
        def a_has_started():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', rwid, '--rid', rrid)
            return rc == 0 and 'WorkflowExecutionStarted' in out, out
        poll('repl-standby-A-received-started-history', a_has_started, 240)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', rwid, '--name', 'sig', '--input', '"x"')
        record('repl-signal-on-active-B', rc == 0, out)
        def a_has_signal():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', rwid, '--rid', rrid)
            return rc == 0 and 'WorkflowExecutionSignaled' in out, out
        poll('repl-standby-A-received-signal-event', a_has_signal, 240)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'terminate', '--wid', rwid, '--reason', 'repl-gate')
        record('repl-terminate-on-active-B', rc == 0, out)
        def a_closed():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', rwid, '--rid', rrid)
            return rc == 0 and 'terminated' in out.lower(), out
        poll('repl-standby-A-sees-closed-terminated', a_closed, 240)
    def start_wf(tag, addr='A'):
        wid = f'tc-{tag}-{secrets.token_hex(3)}'
        rc, out = cli(A_T if addr == 'A' else B_T, 'tchannel', '--domain', dom, 'workflow', 'start', '--tl', 'tc-tl', '--wt', 'TcType', '--wid', wid, '--et', '600', '--dt', '10')
        m = re.search(r'run Id:\s*(\S+)', out, re.I)
        return rc, out, wid, (m.group(1) if m else '')
    # (a1) selected-apis-forwarding
    rc, out, wid, rid = start_wf('sel')
    record('selected-forward-start-on-A', rc == 0, out)
    wids['sel'] = (wid, rid)
    rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid)
    record('selected-forward-workflow-lives-on-B', rc == 0 and wid in out, out)
    body = prom()
    (work / 'frontend-metrics-selected.prom').write_text(body)
    record('selected-forward-metric', 'cluster_forwarding_policy_requests' in body and 'cadence_client_requests_redirection' in body,
           ' | '.join(l for l in body.splitlines() if 'redirection' in l or 'forwarding_policy' in l)[:800])
    rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', wid, '--name', 'sig', '--input', '"x"')
    record('selected-forward-signal', rc == 0, out)
    # Schedule writes go through Redirect too (Go api_generated.go); reads
    # (DescribeSchedule) stay local under selected-apis-forwarding.
    # The Go CLI schedule commands dial gRPC only.
    sid = 'tc-sched-' + secrets.token_hex(3)
    rc, out = cli(A_G, 'grpc', '--domain', dom, 'schedule', 'create', '--sid', sid, '--ce', '0 0 1 1 *',
                  '--wt', 'TcType', '--tl', 'tc-tl', '--et', '600')
    record('selected-forward-schedule-create-on-A', rc == 0, out)
    def b_has_schedule():
        rc, out = cli(B_G, 'grpc', '--domain', dom, 'schedule', 'describe', '--sid', sid)
        return rc == 0 and '0 0 1 1 *' in out, out
    poll('selected-forward-schedule-lives-on-B', b_has_schedule, 60)
    rc, out = cli(A_G, 'grpc', '--domain', dom, 'schedule', 'pause', '--sid', sid, '--reason', 'gate')
    record('selected-forward-schedule-pause-on-A', rc == 0, out)
    def b_paused():
        rc, out = cli(B_G, 'grpc', '--domain', dom, 'schedule', 'describe', '--sid', sid)
        return rc == 0 and re.search(r'paused', out, re.I) is not None, out
    poll('selected-forward-schedule-paused-on-B', b_paused, 60)
    # (a2) all-domain-apis-forwarding
    if start_rust_frontend('forward-all', 'all-domain-apis-forwarding', 'cluster1', 'tchannel'):
        rc, out, wid2, rid2 = start_wf('all')
        record('all-domain-forward-start-on-A', rc == 0, out)
        wids['all'] = (wid2, rid2)
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid2)
        record('all-domain-forward-workflow-lives-on-B', rc == 0 and wid2 in out, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'list', '--open')
        record('all-domain-forward-list-sees-B-workflow', rc == 0 and wid2 in out, out)
    # (a3) forwarding over gRPC: cluster B is configured with rpcTransport grpc
    if start_rust_frontend('forward-grpc', 'selected-apis-forwarding', '', 'grpc'):
        rc, out, wid5, rid5 = start_wf('grpc')
        record('grpc-forward-start-on-A', rc == 0, out)
        wids['grpc'] = (wid5, rid5)
        def on_b():
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid5)
            return rc == 0 and wid5 in out, out
        poll('grpc-forward-workflow-lives-on-B', on_b, 60)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', wid5, '--name', 'sig', '--input', '"x"')
        record('grpc-forward-signal', rc == 0, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'terminate', '--wid', wid5, '--reason', 'gate')
        record('grpc-forward-terminate', rc == 0, out)
        def terminated():
            rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid5)
            return rc == 0 and 'terminated' in out.lower(), out
        poll('grpc-forward-terminated-on-B', terminated, 60)
    # (a3b) all-domain-apis-forwarding over gRPC: read APIs go to B and the converters decode its replies
    if start_rust_frontend('forward-all-grpc', 'all-domain-apis-forwarding', 'cluster1', 'grpc'):
        rc, out, wid6, rid6 = start_wf('allgrpc')
        record('grpc-all-start-on-A', rc == 0, out)
        wids['allgrpc'] = (wid6, rid6)
        def sig6():
            rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'signal', '--wid', wid6, '--name', 'sig', '--input', '"x"')
            return rc == 0, out
        poll('grpc-all-signal', sig6, 60)
        # Further APIs the Rust Frontend on A routes over gRPC when B is the target
        # (describe / history / list / query); success means the converters decode B's reply.
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid6)
        record('grpc-forward-describe', rc == 0 and wid6 in out, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'show', '--wid', wid6)
        record('grpc-forward-history', rc == 0 and 'WorkflowExecutionSignaled' in out, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'list', '--open')
        record('grpc-forward-list', rc == 0 and wid6 in out, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'query', '--wid', wid6, '--qt', '__stack_trace')
        record('grpc-forward-query-reaches-B', 'not supported' not in out.lower(), out)

    # (b) noop
    if start_rust_frontend('noop', 'noop', '', 'tchannel'):
        rc, out, wid3, _ = start_wf('noop')
        record('noop-start-domain-not-active', rc != 0 and 'cluster1' in out and 'standby cluster' in out and 'cluster0' in out, f'rc={rc} {out}')
        rc, out = cli(B_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid3)
        record('noop-nothing-created-on-B', rc != 0, out)
    # (c) failover to A (done on B, replicated to A)
    rc, out = cli(B_T, 'tchannel', '--domain', dom, 'domain', 'update', '--active_cluster', 'cluster0')
    record('failover-update-on-B', rc == 0, out)
    def a_active():
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'domain', 'describe')
        return rc == 0 and re.search(r'ActiveClusterName:\s*cluster0', out) is not None, out
    time.sleep(30)
    # restart Rust Frontend so its domain cache is fresh, then wait for replication
    if start_rust_frontend('after-failover', 'selected-apis-forwarding', '', 'tchannel'):
        poll('failover-replicated-to-A', a_active, 240)
        time.sleep(12)
        before = prom()
        rc, out, wid4, rid4 = start_wf('local')
        record('after-failover-start-runs-locally-on-A', rc == 0, out)
        rc, out = cli(A_T, 'tchannel', '--domain', dom, 'workflow', 'describe', '--wid', wid4)
        record('after-failover-describe-on-A', rc == 0 and wid4 in out, out)
        after = prom()
        def fwd_count(b):
            return sum(float(l.rsplit(' ', 1)[1]) for l in b.splitlines() if l.startswith('cluster_forwarding_policy_requests') and 'target_cluster="cluster1"' in l)
        record('after-failover-no-new-forward', fwd_count(after) == fwd_count(before), f'{fwd_count(before)} -> {fwd_count(after)}')
        # request to B (now standby) with its own noop policy must say cluster0 is active
        rc, out, _, _ = start_wf('onB', 'B')
        record('standby-B-rejects-with-domain-not-active', rc != 0 and 'cluster0' in out, f'rc={rc} {out}')
    # (d) ResendReplicationTasks from A against B over gRPC
    if start_rust_frontend('resend', 'noop', '', 'grpc'):
        wid, rid = wids.get('sel', ('', ''))
        rc, out = cli(A_G, 'grpc', 'admin', 'kafka', 'rereplicate', '--source_cluster', 'cluster1', '--domain_id', domain_id, '--wid', wid, '--rid', rid)
        record('resend-replication-tasks-grpc-remote', rc == 0, out)
        rc, out = cli(A_G, 'grpc', '--domain', dom, 'workflow', 'show', '--wid', wid, '--rid', rid)
        record('resend-history-visible-on-A', rc == 0 and 'WorkflowExecutionStarted' in out, out)
        rc, out = cli(A_G, 'grpc', 'admin', 'kafka', 'rereplicate', '--source_cluster', 'no-such-cluster', '--domain_id', domain_id, '--wid', wid, '--rid', rid)
        record('resend-unknown-cluster-fails', rc != 0, out)
        # Thrift/TChannel admin ResendReplicationTasks (was "unknown method" before the yarpc arm)
        rc, out = cli(A_T, 'tchannel', 'admin', 'kafka', 'rereplicate', '--source_cluster', 'cluster1', '--domain_id', domain_id, '--wid', wid, '--rid', rid)
        record('resend-replication-tasks-thrift-remote', rc == 0 and 'unknown method' not in out.lower(), out)
        rc, out = cli(A_T, 'tchannel', 'admin', 'kafka', 'rereplicate', '--source_cluster', 'no-such-cluster', '--domain_id', domain_id, '--wid', wid, '--rid', rid)
        record('resend-unknown-cluster-fails-thrift', rc != 0 and 'unknown method' not in out.lower(), out)
    for n in ['go-b', 'go-a-history-worker', 'rust-matching', 'rust-frontend'] + (['rust-history'] if args.rust_history_binary else []):
        record(f'{n}-alive-at-end', procs[n].poll() is None, f'exit={procs[n].poll()}')
except SystemExit:
    pass
except Exception as e:
    record('harness-exception', False, repr(e))
finally:
    for n in list(procs):
        kill(n)
    for n in procs:
        lp = work / f'{n}.log'
        print(f'--- {n}.log tail', flush=True)
        print('\n'.join(lp.read_text(errors='replace').splitlines()[-25:]) if lp.exists() else '(none)', flush=True)
    failed = [s['step'] for s in steps if not s['ok']]
    (work / 'summary.json').write_text(json.dumps({'failedSteps': failed, 'stepCount': len(steps)}, indent=2))
    print('GATE SUMMARY failed:', failed, flush=True)
    status = 1 if failed else 0
sys.exit(status)
