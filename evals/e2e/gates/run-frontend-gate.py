#!/usr/bin/env python3
"""SDK mixed gate: Rust Matching/Frontend, Go Worker, and selectable Go or Rust History.

No Go Frontend or Go Matching runs. Steps are recorded in OUT/steps.json; every failing step
keeps its error text, so Rust Frontend gaps are reported precisely instead of aborting the run.
Usage: run-frontend-gate.py --out DIR --rust-binary P --go-server P --go-cli P --driver P --rust-root DIR
MySQL comes from CADENCE_MYSQL_{ADDR,USER,PASSWORD} (databases cadence and cadence_visibility exist).
"""
import argparse, concurrent.futures, json, os, re, secrets, signal, socket, subprocess, sys, time
from pathlib import Path

ap = argparse.ArgumentParser()
ap.add_argument('--database', choices=['mysql', 'postgres', 'cassandra'], default='mysql')
ap.add_argument('--out', type=Path, required=True)
ap.add_argument('--rust-binary', type=Path)
ap.add_argument('--rust-history-binary', type=Path,
                help='replace every Go History host with the standalone Rust History binary; Go runs Worker only')
ap.add_argument('--all-rust-recovery', action='store_true',
                help='also crash Matching and Frontend with in-flight SDK recovery workflows')
ap.add_argument('--go-server', type=Path, help='Go cadence-server (worker/history); not needed with --rust-worker-binary and --rust-history-binary')
ap.add_argument('--rust-worker-binary', type=Path, help='Rust cadence-worker; replaces the Go worker. Schema is set up with rust/docker/cadence-auto-setup.sh (cadence-sql-tool/cadence-cassandra-tool must be in PATH)')
ap.add_argument('--go-cli', type=Path)
ap.add_argument('--driver', type=Path)
ap.add_argument('--rust-root', type=Path, help='checkout of rust_ref (for rust/config/development.yaml)')
ap.add_argument('--go-rebalance-capture', action='store_true',
                help='run an all-Go cluster only for the Worker rebalance history capture driver')
ap.add_argument('--worker-rebalance-live', choices=['go', 'rust'],
                help='replace only the Go Worker during a persisted legacy rebalance timer')
ap.add_argument('--worker-rebalance-failed-batch', action='store_true',
                help='persist the Go replay fixture error before the live rebalance handoff')
ap.add_argument('--worker-parent-close', choices=['go', 'rust'],
                help='run only the async parent-close SDK scenario with two Go History hosts')
ap.add_argument('--worker-parent-close-transfer', action='store_true',
                help='gracefully move the terminate child shard while the SDK parent is open')
ap.add_argument('--worker-domain-deprecation', choices=['go', 'rust'],
                help='run only the domain deprecation workflow with Go Frontend, Matching and History')
ap.add_argument('--worker-cassandra-scanner', choices=['go', 'rust'],
                help='run concrete execution scan/fix with only the selected Worker on Cassandra')
ap.add_argument('--rust-outbound', choices=['grpc', 'tchannel'], default='grpc')
ap.add_argument('--sdk-timeout-seconds', type=int, default=900,
                help='SDK driver wall-clock limit, including restart and shutdown (default: 900)')
ap.add_argument('--kafka-broker', help='host:port of a plaintext Kafka broker; enables the async workflow acceptance steps')
ap.add_argument('--kafka-container', help='docker container name of that broker (stopped/started for the broker-down step)')
ap.add_argument('--two-history', action='store_true', help='run a second History host and kill/restart it while SDK workflows run')
ap.add_argument('--kafka-topic', default='cadence-async-gate')
ap.add_argument('--worker-async-recovery', choices=['go', 'rust'],
                help='run only the async Kafka restart gate, with Go Frontend, Matching and History')
ap.add_argument('--worker-s3-redelivery', action='store_true',
                help='replace Go Worker during a live history upload to S3 on a running Go core')
ap.add_argument('--worker-s3-multipart-checkpoint', action='store_true',
                help='hold part 1 and require reuse of the Go History heartbeat for part 0')
ap.add_argument('--worker-gcs-multipart-checkpoint', action='store_true',
                help='replace Go Worker during a live multipart GCS upload with a persisted heartbeat')
ap.add_argument('--worker-filestore-restart', type=Path,
                help='interrupt Rust Worker filestore writes with this test-only shared library')
ap.add_argument('--worker-cloud-rust-restart', action='store_true',
                help='kill and restart Rust Worker during a multipart cloud history upload')
ap.add_argument('--worker-scheduler', choices=['go', 'rust'],
                help='run the scheduler timer restart gate, with Go Frontend, Matching and History')
ap.add_argument('--es-url', help='http://host:port of Elasticsearch; enables advanced visibility (needs --kafka-broker for the Go indexer)')
ap.add_argument('--go-matching', action='store_true', help='run only Rust Frontend with Go Matching, History and Worker')
ap.add_argument('--pinot-parity', action='store_true', help='compare Kafka-backed Pinot visibility on all-Go and all-Rust clusters')
ap.add_argument('--scan-count-parity', action='store_true',
                help='compare the same visibility data before and after replacing Go Frontend')
ap.add_argument('--history-semaphore', choices=['go', 'rust'],
                help='run only the Cassandra workflow semaphore probe with Go Frontend, Matching and Worker')
ap.add_argument('--history-visibility-fixture', type=Path,
                help='run the isolated Cassandra visibility queue probe using this pinned Go serializer')
ap.add_argument('--history-preparing', action='store_true',
                help='seed Go Cassandra Preparing state and compare Go and standalone Rust History')
ap.add_argument('--es-index', default='cadence-visibility-dev')
ap.add_argument('--es-version', default='v7')
ap.add_argument('--es-container', help='docker container of the ES/OpenSearch node; enables the restart-resilience steps')
ap.add_argument('--s3-endpoint', help='http://host:port of MinIO; enables the S3 archival (s3store) steps')
ap.add_argument('--s3-bucket', default='cadence-archival-gate')
ap.add_argument('--s3-reader', help='path of the s3-reader Go helper (reads archives with the Go s3store archivers)')
ap.add_argument('--rust-s3-archival-only', action='store_true',
                help='after services start, run only the Rust History S3 archival end-to-end phase (needs --s3-endpoint and --rust-history-binary)')
ap.add_argument('--gcs-endpoint', help='http://host:port of fake-gcs-server; enables the GCS archival (gstorage) steps')
ap.add_argument('--gcs-bucket', default='cadence-archival-gate-gcs')
ap.add_argument('--gcs-seed', help='path of the gcs-seed Go helper (prints Go gstorage history filenames)')
ap.add_argument('--gcs-reader', help='path of the pinned Go gstorage history reader')
args = ap.parse_args()
if args.pinot_parity and (args.database != 'mysql' or not args.kafka_broker or args.es_url or
                          not all((args.go_server, args.go_cli, args.rust_binary,
                                   args.rust_history_binary, args.rust_worker_binary))):
    ap.error('--pinot-parity requires MySQL, Kafka, pinned Go server/CLI and the three Rust service binaries')
if args.scan_count_parity and (args.database != 'postgres' or not args.go_matching or args.two_history):
    ap.error('--scan-count-parity requires PostgreSQL and single-host Go peers')
if args.go_matching and (args.rust_history_binary or args.rust_worker_binary):
    ap.error('--go-matching requires Go History and Worker')
isolated_history = args.history_visibility_fixture or args.history_semaphore or args.history_preparing
if sum(map(bool, (args.go_rebalance_capture, args.worker_rebalance_live,
                  args.worker_parent_close, args.worker_domain_deprecation, args.worker_cassandra_scanner,
                  args.worker_async_recovery, args.worker_s3_redelivery,
                  args.worker_gcs_multipart_checkpoint, args.worker_filestore_restart, args.worker_scheduler,
                  args.history_semaphore, args.history_visibility_fixture, args.history_preparing))) > 1:
    ap.error('choose one focused gate')
if args.history_semaphore:
    if args.database != 'cassandra' or args.two_history or args.go_matching or args.rust_worker_binary:
        ap.error('--history-semaphore requires Cassandra and a single History host with Go peers')
    if not args.go_server:
        ap.error('--history-semaphore requires --go-server')
    if (args.history_semaphore == 'rust') != bool(args.rust_history_binary):
        ap.error('--rust-history-binary is required only for the Rust History semaphore arm')
if args.history_visibility_fixture or args.history_preparing:
    if (args.database != 'cassandra' or args.two_history or args.go_matching
            or args.rust_worker_binary or args.es_url or args.kafka_broker):
        ap.error('the focused probe requires basic Cassandra visibility and one Rust History with Go peers')
    if not (args.go_server and args.rust_history_binary):
        ap.error('the focused probe requires --go-server and --rust-history-binary')
    if (not os.environ.get('CADENCE_CASSANDRA_DOCKER_CONTAINER')
            or os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS') != '127.0.0.1'):
        ap.error('run the focused probe with the disposable Cassandra lane')
if args.worker_cloud_rust_restart and not (args.worker_s3_multipart_checkpoint or args.worker_gcs_multipart_checkpoint):
    ap.error('--worker-cloud-rust-restart requires a multipart cloud checkpoint gate')
if args.worker_s3_multipart_checkpoint and not args.worker_s3_redelivery:
    ap.error('--worker-s3-multipart-checkpoint requires --worker-s3-redelivery')
if args.worker_s3_redelivery:
    if not (args.database == 'mysql' and args.s3_endpoint and args.s3_reader):
        ap.error('--worker-s3-redelivery requires MySQL, --s3-endpoint and --s3-reader')
elif args.worker_gcs_multipart_checkpoint:
    if not (args.database == 'mysql' and args.gcs_endpoint and args.gcs_seed and args.gcs_reader):
        ap.error('--worker-gcs-multipart-checkpoint requires MySQL and the GCS endpoint, seed and reader')
elif args.worker_filestore_restart:
    if not (args.database == 'mysql' and args.rust_binary and args.go_server and args.go_cli):
        ap.error('--worker-filestore-restart requires MySQL, the Rust Worker and Go server/CLI')
elif not args.driver and not (isolated_history or args.worker_cassandra_scanner):
    ap.error('--driver is required')
if args.go_rebalance_capture and not args.go_server:
    ap.error('--go-rebalance-capture requires --go-server')
if args.worker_rebalance_failed_batch and not args.worker_rebalance_live:
    ap.error('--worker-rebalance-failed-batch requires --worker-rebalance-live')
if args.worker_rebalance_live:
    if not args.go_server or args.database != 'mysql':
        ap.error('--worker-rebalance-live requires --go-server and MySQL')
    if args.worker_rebalance_live == 'rust' and not args.rust_binary:
        ap.error('the Rust rebalance arm requires --rust-binary (cadence-worker)')
if args.worker_parent_close_transfer and not args.worker_parent_close:
    ap.error('--worker-parent-close-transfer requires --worker-parent-close')
if args.worker_parent_close and not args.go_server:
    ap.error('--worker-parent-close requires --go-server')
if args.worker_parent_close:
    if not (args.two_history and args.database == 'mysql' and args.go_cli):
        ap.error('--worker-parent-close needs --two-history, MySQL and --go-cli')
    if args.worker_parent_close == 'rust' and not (args.rust_binary and args.rust_root):
        ap.error('the Rust Worker arm needs --rust-binary (cadence-worker) and --rust-root')
elif args.worker_domain_deprecation:
    if not (args.database == 'mysql' and args.go_server and args.go_cli and args.es_url) or args.two_history:
        ap.error('--worker-domain-deprecation needs MySQL, --go-server, --go-cli and Elasticsearch with one History host')
    if args.worker_domain_deprecation == 'rust' and not (args.rust_binary and args.rust_root):
        ap.error('the Rust Worker arm needs --rust-binary (cadence-worker) and --rust-root')
elif args.worker_cassandra_scanner:
    if not (args.database == 'cassandra' and args.go_server and args.go_cli) or args.two_history:
        ap.error('--worker-cassandra-scanner requires the disposable Cassandra lane and Go core')
    if (not os.environ.get('CADENCE_CASSANDRA_DOCKER_CONTAINER')
            or os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS') != '127.0.0.1'):
        ap.error('run --worker-cassandra-scanner with run-frontend-cassandra-lane.sh')
    if args.worker_cassandra_scanner == 'rust' and not (args.rust_binary and args.rust_root):
        ap.error('the Rust Worker arm needs --rust-binary (cadence-worker) and --rust-root')
elif not (args.go_rebalance_capture or args.worker_rebalance_live or isolated_history) and not (args.rust_binary and args.go_cli and args.rust_root):
    ap.error('the mixed gate needs --rust-binary, --go-cli and --rust-root')
if args.rust_worker_binary and not args.rust_history_binary:
    ap.error('--rust-worker-binary requires --rust-history-binary')
if not args.go_server and not (args.rust_worker_binary and args.rust_history_binary):
    ap.error('--go-server is required unless --rust-worker-binary and --rust-history-binary are given')
if args.all_rust_recovery and not args.rust_history_binary:
    ap.error('--all-rust-recovery requires --rust-history-binary')
if args.gcs_endpoint:
    # Go (storage client) and the Rust Frontend honour STORAGE_EMULATOR_HOST and skip authentication.
    os.environ['STORAGE_EMULATOR_HOST'] = args.gcs_endpoint.replace('http://', '')
S3_KEY, S3_SECRET = 'cadencegate', 'cadencegate-secret'
if args.s3_endpoint:
    # Go History/Worker and the Rust Frontend read AWS credentials from the environment.
    os.environ.update({'AWS_ACCESS_KEY_ID': S3_KEY, 'AWS_SECRET_ACCESS_KEY': S3_SECRET, 'AWS_REGION': 'us-east-1'})
if args.rust_s3_archival_only and not (args.s3_endpoint and args.rust_history_binary):
    ap.error('--rust-s3-archival-only needs --s3-endpoint and --rust-history-binary')
if args.es_url and not args.kafka_broker:
    ap.error('--es-url requires --kafka-broker')
if args.kafka_broker and not args.kafka_container:
    ap.error('--kafka-broker requires --kafka-container')
if args.worker_async_recovery and not args.kafka_broker:
    ap.error('--worker-async-recovery requires Kafka')
if args.worker_scheduler and (args.database != 'postgres' or args.two_history
                              or args.rust_history_binary):
    ap.error('--worker-scheduler requires the standalone PostgreSQL Worker lane')
ASYNC_QUEUE = 'gate-async-queue'
async_yaml = ''
kafka_sasl_tls = os.environ.get('CADENCE_GATE_KAFKA_SASL_TLS') == 'true'
if args.kafka_broker:
    auth_config = ''
    kafka_sasl = ''
    if kafka_sasl_tls or os.environ.get('CADENCE_GATE_KAFKA_AUTH', '').lower() in ('true', '1'):
        auth_config = ('        sasl:\n          enabled: true\n          user: cadence\n'
                       '          password: cadence-password\n          algorithm: plain\n')
        kafka_sasl = ('  sasl:\n    enabled: true\n    user: cadence\n'
                      '    password: cadence-password\n    algorithm: plain\n')
    kafka_tls = '  tls:\n    enabled: false\n'
    tls_async = ''
    if kafka_sasl_tls or os.environ.get('CADENCE_GATE_KAFKA_TLS', '').lower() in ('true', '1'):
        td = os.environ['CADENCE_KAFKA_TLS_DIR']
        kafka_tls = (f'  tls:\n    enabled: true\n    caFile: {td}/ca.pem\n'
                     '    enableHostVerification: true\n    serverName: localhost\n')
        if not kafka_sasl_tls:
            kafka_tls += f'    certFile: {td}/client.pem\n    keyFile: {td}/client.key\n'
        tls_async = kafka_tls.replace('  tls:', '        tls:', 1).replace('\n    ', '\n          ')
    async_yaml = (f'\nasyncWorkflowQueues:\n  {ASYNC_QUEUE}:\n    type: "kafka"\n    config:\n'
                  f'      connection:\n        brokers:\n          - "{args.kafka_broker}"\n'
                  f'{auth_config}{tls_async}      topic: "{args.kafka_topic}"\n')
if args.sdk_timeout_seconds <= 0:
    ap.error('--sdk-timeout-seconds must be positive')
root = Path(__file__).resolve().parents[3]
work = args.out.resolve(); work.mkdir(parents=True, exist_ok=True)
(work / 'config').mkdir(exist_ok=True)
plugin = args.database
prefix = 'CADENCE_' + plugin.upper()
my_addr = os.environ.get(prefix + '_ADDR', '127.0.0.1:5432' if plugin == 'postgres' else '127.0.0.1:3306')
my_user = os.environ.get(prefix + '_USER', 'postgres' if plugin == 'postgres' else 'root')
my_pass = os.environ.get(prefix + '_PASSWORD', 'cadence')

keys = ['FRONTEND_PORT', 'MATCHING_PORT', 'HISTORY_PORT', 'WORKER_PORT', 'FRONTEND_PORT_GRPC', 'MATCHING_PORT_GRPC',
        'HISTORY_PORT_GRPC', 'FRONTEND_PORT_PPROF', 'MATCHING_PORT_PPROF', 'HISTORY_PORT_PPROF', 'WORKER_PORT_PPROF',
        'RUST_MATCHING_PORT', 'RUST_MATCHING_PORT_GRPC', 'HISTORY2_PORT', 'HISTORY2_PORT_GRPC', 'HISTORY2_PORT_PPROF',
        'FRONTEND_METRICS_PORT']
worker_archival_recovery = (args.worker_s3_redelivery or args.worker_gcs_multipart_checkpoint
                            or args.worker_filestore_restart)
if worker_archival_recovery:
    keys.append('ARCHIVE_HOLD_PORT')
socks = [socket.socket() for _ in keys]
for s in socks:
    # Retry on collision with a port already in use (observed flake: EADDRINUSE).
    for _ in range(100):
        try:
            s.bind(('127.0.0.1', 10000 + secrets.randbelow(18000)))
            break
        except OSError:
            continue
    else:
        raise RuntimeError('no free port found')
ports = {k: str(s.getsockname()[1]) for k, s in zip(keys, socks)}
for s in socks:
    s.close()
(work / 'ports.json').write_text(json.dumps(ports, indent=2))

# ---- configs
dyn = (root / 'go/config/dynamicconfig/development.yaml').read_text()
if worker_archival_recovery:
    # Force History's signal path and a predictable archiver workflow ID.
    dyn += ('\nhistory.timerProcessorHistoryArchivalSizeLimit:\n  - value: 0\n'
            'history.numArchiveSystemWorkflows:\n  - value: 1\n'
            'worker.historyScannerEnabled:\n  - value: false\n')
if args.worker_cloud_rust_restart or args.worker_filestore_restart:
    dyn += '\nhistory.archiveInlineVisibilityRPS:\n  - value: 0\n'
if args.go_rebalance_capture and os.getenv('WORKER_SYSTEM_CAPTURE') == 'true':
    dyn += '\nworker.ArchivalsPerIteration:\n  - value: 1\n'
if args.worker_parent_close:
    dyn += ('\nsystem.enableParentClosePolicyWorker:\n  - value: true\n'
            'history.parentClosePolicyThreshold:\n  - value: 1\n'
            'history.numParentClosePolicySystemWorkflows:\n  - value: 1\n')
if args.worker_parent_close_transfer:
    dyn += ('\nhistory.shutdownDrainDuration:\n  - value: "8s"\n'
            'history.acquireShardInterval:\n  - value: "2s"\n')
if args.worker_rebalance_live and 'system.enableFailoverManager:' not in dyn:
    dyn += '\nsystem.enableFailoverManager:\n  - value: true\n'
if args.worker_scheduler:
    dyn += '\nworker.schedulerRefreshInterval:\n  - value: "2s"\n'
if args.worker_domain_deprecation:
    # The SDK driver updates the domain just before starting deprecation.
    # Frontend rejects global domain updates until this cooldown expires.
    cooldown = 'frontend.failoverCoolDown:\n- value: 1s\n'
    assert cooldown in dyn
    dyn = dyn.replace(cooldown, 'frontend.failoverCoolDown:\n- value: 30s\n', 1)
if args.worker_cassandra_scanner:
    from worker_cassandra_scanner import DOMAIN
    dyn += ('\nworker.executionsScannerEnabled:\n  - value: true\n'
            'worker.concreteExecutionFixerEnabled:\n  - value: true\n'
            'worker.concreteExecutionFixerDomainAllow:\n'
            f'  - value: true\n    constraints: {{domainName: "{DOMAIN}"}}\n')
if args.history_semaphore:
    dyn += '\nsystem.enableDistributedSemaphore:\n  - value: true\n'
if args.pinot_parity:
    dyn = (root / 'go/config/dynamicconfig/development_pinot.yaml').read_text()
elif args.es_url:
    assert 'value: "db"' in dyn
    dyn = dyn.replace('value: "db"', 'value: "es"')
# development.yaml already sets system.minRetentionDays=0 and system.workflowDeletionJitterRange=1 (retention-0 archival scenario).
go_dyn = dyn
if args.rust_outbound == 'tchannel':
    # Whole cluster (Go services too, as Go would be configured) uses TChannel/Thrift outbound.
    go_dyn = dyn + ('' if dyn.endswith('\n') else '\n') + '\nsystem.enableGRPCOutbound:\n  - value: false\n'
(work / 'dynamic-config.yaml').write_text(go_dyn)
rust_dyn = dyn
if args.history_visibility_fixture:
    rust_dyn += ('\nhistory.visibilityProcessorMaxPollInterval:\n  - value: "2s"\n'
                 'history.visibilityProcessorUpdateAckInterval:\n  - value: "2s"\n'
                 'history.transferProcessorUpdateAckInterval:\n  - value: "2s"\n'
                 'history.shardUpdateMinInterval:\n  - value: "1s"\n')
isolation_poll_seconds = 2
if plugin in ('mysql', 'postgres'):
    rust_dyn += '\n' if not rust_dyn.endswith('\n') else ''
    rust_dyn += f'system.isolationGroupStateRefreshInterval:\n  - value: "{isolation_poll_seconds}s"\n'
if os.environ.get('CADENCE_GATE_QUEUE_V2') == 'off':
    # Force queue v1 in Rust History (history.enable{Timer,Transfer}QueueV2 = false).
    for k in ('history.enableTimerQueueV2', 'history.enableTransferQueueV2'):
        rust_dyn, n = re.subn(rf'^{re.escape(k)}:\n- value: true$', f'{k}:\n- value: false', rust_dyn, flags=re.M)
        if n == 0:
            rust_dyn += f'\n{k}:\n  - value: false\n'
(work / 'rust-dynamic-config.yaml').write_text(rust_dyn + f'\nsystem.enableGRPCOutbound:\n  - value: {str(args.rust_outbound == "grpc").lower()}\nfrontend.sendRawWorkflowHistory:\n  - value: true\n' + (''.join(f'\n{k}:\n  - value: true\n' for k in ('history.enableTimerQueueV2', 'history.enableTransferQueueV2') if k + ':' not in dyn) if os.environ.get('CADENCE_GATE_QUEUE_V2') == 'true' else ''))
(work / 'config/base.yaml').write_text((root / 'go/config/base.yaml').read_text())
matching_seed = 'MATCHING_PORT' if args.go_matching or args.go_rebalance_capture or args.worker_parent_close or isolated_history else 'RUST_MATCHING_PORT'
if (args.worker_async_recovery or args.worker_rebalance_live or worker_archival_recovery
        or args.worker_scheduler or args.worker_domain_deprecation or args.worker_cassandra_scanner):
    # Ringpop sizes bootstrap quorum from the seed list. The core has to be
    # ready before the independently managed Worker joins it.
    seed_keys = ['FRONTEND_PORT', 'HISTORY_PORT', 'MATCHING_PORT']
else:
    seed_keys = ['FRONTEND_PORT', 'HISTORY_PORT', 'WORKER_PORT', matching_seed]
if args.two_history:
    seed_keys.append('HISTORY2_PORT')
seeds = ', '.join(f'"127.0.0.1:{ports[k]}"' for k in seed_keys)
text = (root / 'go/config/development.yaml').read_text()
for k, v in ports.items():
    text = re.sub(r'\$\{' + k + r':\d+\}', v, text)
go_seeds = seeds
if args.pinot_parity:
    go_seeds = seeds.replace(f'127.0.0.1:{ports["RUST_MATCHING_PORT"]}', f'127.0.0.1:{ports["MATCHING_PORT"]}')
text = text.replace('"127.0.0.1:7933", "127.0.0.1:7934", "127.0.0.1:7935"', go_seeds)
text = text.replace('localhost:7833', f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}')
text = text.replace('"config/dynamicconfig/development.yaml"', json.dumps(str(work / 'dynamic-config.yaml')))
text = text.replace('/tmp/cadence_archival/development', str(work / 'history-archive'))
text = text.replace('/tmp/cadence_vis_archival/development', str(work / 'visibility-archive'))
text = text.replace('/tmp/blobstore', str(work / 'blobstore'))
def rebalance_peer(cfg):
    # The workflow moves seeded domains from a logical source into cluster0.
    # Both metadata entries point to the same Frontend. There is one physical core.
    if not args.worker_rebalance_live:
        return cfg
    peer = ('    rebalance-source:\n      enabled: true\n      initialFailoverVersion: 2\n'
            f'      rpcAddress: "127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}"\n'
            '      rpcTransport: "grpc"\n')
    cfg, count = re.subn(r'(?m)^dcRedirectionPolicy:', peer + '\ndcRedirectionPolicy:', cfg)
    assert count == 1, 'rebalance source peer insertion point missing'
    return cfg

text = rebalance_peer(text)
s3_provider = (f'      s3store:\n        region: us-east-1\n        endpoint: {json.dumps(args.s3_endpoint)}\n        s3ForcePathStyle: true\n'
               if args.s3_endpoint else '')
def add_s3(cfg):
    return cfg.replace('        dirMode: "0766"\n', '        dirMode: "0766"\n' + s3_provider) if s3_provider else cfg
def add_gcs(cfg):
    # development.yaml already has gstorage for history only; add it where missing (visibility)
    return re.sub(r'(        dirMode: "0766"\n)(?!      gstorage)', r'\1      gstorage:\n        credentialsPath: ""\n', cfg) if args.gcs_endpoint else cfg
text = add_s3(add_gcs(text))
if args.worker_s3_redelivery:
    text = text.replace(json.dumps(args.s3_endpoint),
                        json.dumps('http://127.0.0.1:' + ports['ARCHIVE_HOLD_PORT']))
text = text.rstrip('\n') + '\n' + async_yaml
(work / 'config/development.yaml').write_text(text)
if args.two_history:
    # Second History host: same cluster/ringpop, distinct History ports (sees the same persistence config).
    (work / 'config2').mkdir(exist_ok=True)
    (work / 'config2/base.yaml').write_text((work / 'config/base.yaml').read_text())
    t2 = text
    for a, b in [('HISTORY_PORT_GRPC', 'HISTORY2_PORT_GRPC'), ('HISTORY_PORT_PPROF', 'HISTORY2_PORT_PPROF'), ('HISTORY_PORT', 'HISTORY2_PORT')]:
        t2 = t2.replace(ports[a], ports[b])
    (work / 'config2/development.yaml').write_text(t2)
def sql_store(name, db, conns):
    return (f'    {name}:\n      sql:\n        pluginName: {plugin}\n        databaseName: {json.dumps(db)}\n'
            f'        connectAddr: {json.dumps(my_addr)}\n        connectProtocol: tcp\n        user: {json.dumps(my_user)}\n'
            f'        password: {json.dumps(my_pass)}\n        nShards: 1\n        maxConns: {conns}\n        maxIdleConns: {conns}\n')
verify_go_history_owners = args.two_history and not args.rust_history_binary
history_shards = 16 if args.worker_parent_close or verify_go_history_owners else 4
if plugin == 'cassandra':
    cassandra_hosts = os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS', '127.0.0.1')
    cassandra_port = int(os.environ.get('CADENCE_CASSANDRA_PORT', '9042'))
    cassandra_keyspace = os.environ.get('CADENCE_CASSANDRA_KEYSPACE', 'cadence')
    cassandra_visibility_keyspace = os.environ.get('CADENCE_CASSANDRA_VISIBILITY_KEYSPACE', 'cadence_visibility')
    go_cassandra = text.replace('hosts: "127.0.0.1"', f'hosts: {json.dumps(cassandra_hosts)}')
    go_cassandra = go_cassandra.replace('keyspace: "cadence_visibility"', f'keyspace: {json.dumps(cassandra_visibility_keyspace)}')
    go_cassandra = go_cassandra.replace('keyspace: "cadence"', f'keyspace: {json.dumps(cassandra_keyspace)}')
    # The Go development config's Cassandra port is the default 9042; keep
    # generated configs reproducible when the disposable container uses another port.
    go_cassandra = re.sub(r'(?m)^(\s+port:) 9042$', rf'\1 {cassandra_port}', go_cassandra)
    (work / 'config/development_cassandra.yaml').write_text(go_cassandra)
    def cassandra_store(name, keyspace):
        return (f'    {name}:\n      nosql:\n        pluginName: cassandra\n'
                f'        hosts: {json.dumps(cassandra_hosts)}\n        port: {cassandra_port}\n'
                f'        keyspace: {json.dumps(keyspace)}\n        connectTimeout: 2s\n        timeout: 5s\n'
                '        consistency: LOCAL_QUORUM\n        serialConsistency: LOCAL_SERIAL\n')
    persistence = ('persistence:\n  defaultStore: cass-default\n  visibilityStore: cass-visibility\n'
                   f'  numHistoryShards: {history_shards}\n  datastores:\n'
                   + cassandra_store('cass-default', cassandra_keyspace)
                   + cassandra_store('cass-visibility', cassandra_visibility_keyspace))
else:
    persistence = (f'persistence:\n  defaultStore: {plugin}-default\n  visibilityStore: {plugin}-visibility\n  numHistoryShards: {history_shards}\n  datastores:\n'
                   + sql_store(plugin + '-default', 'cadence', 20) + sql_store(plugin + '-visibility', 'cadence_visibility', 2))
    (work / f'config/development_{plugin}.yaml').write_text(persistence)
    if args.two_history:
        (work / f'config2/development_{plugin}.yaml').write_text(persistence)
if args.es_url:
    from urllib.parse import urlparse
    u = urlparse(args.es_url)
    es_yaml = (f'    es-visibility:\n      elasticsearch:\n        disableSniff: true\n        version: "{args.es_version}"\n'
               f'        url:\n          scheme: "{u.scheme}"\n          host: "{u.netloc}"\n        indices:\n          visibility: {args.es_index}\n')
    vis_topic = args.es_index
    kafka_yaml = ('kafka:\n' + kafka_tls + kafka_sasl + '  clusters:\n    test:\n      brokers:\n'
                  f'        - {args.kafka_broker}\n  topics:\n    {vis_topic}:\n      cluster: test\n    {vis_topic}-dlq:\n      cluster: test\n'
                  f'  applications:\n    visibility:\n      topic: {vis_topic}\n      dlq-topic: {vis_topic}-dlq\n')
    persistence = persistence.replace('  numHistoryShards:', '  advancedVisibilityStore: es-visibility\n  numHistoryShards:', 1) + es_yaml + kafka_yaml
    (work / f'config/development_{plugin}.yaml').write_text(persistence)
    if args.two_history:
        (work / f'config2/development_{plugin}.yaml').write_text(persistence)
if args.pinot_parity:
    # Use the same broker/topic application and the same direct realtime
    # ingestion mode as Go's development_pinot config.
    pinot = (root / 'go/config/development_pinot.yaml').read_text()
    pinot_stores = pinot.split('    es-visibility:', 1)[0].split('  datastores:\n', 1)[1]
    kafka = pinot.split('\nkafka:', 1)[1].split('\ndynamicconfig:', 1)[0]
    persistence = persistence.replace('  numHistoryShards:', '  advancedVisibilityStore: pinot-visibility\n  numHistoryShards:', 1)
    persistence += pinot_stores + '\nkafka:' + kafka.replace('127.0.0.1:9092', args.kafka_broker)
    (work / f'config/development_{plugin}.yaml').write_text(persistence)
# Capture consumes only the Go configuration and exits before the mixed lane.
if args.go_rebalance_capture:
    cmd = [args.go_server, '--config', work / 'config', '--zone', plugin,
           'start', '--auto-setup', '--services', 'history,matching,frontend,worker']
    (work / 'go-capture-server.cmd').write_text(json.dumps([str(c) for c in cmd]))
    with (work / 'go-capture-server.log').open('wb') as log:
        server = subprocess.Popen(cmd, cwd=work, stdout=log, stderr=subprocess.STDOUT)
        try:
            env = {**os.environ,
                   'REBALANCE_CAPTURE_TCHANNEL': '127.0.0.1:' + ports['FRONTEND_PORT'],
                   'REBALANCE_CAPTURE_GRPC': '127.0.0.1:' + ports['FRONTEND_PORT_GRPC'],
                   'REBALANCE_CAPTURE_OUT': str(work)}
            with (work / 'go-rebalance-capture.log').open('wb') as capture_log:
                result = subprocess.run([args.driver], env=env, stdout=capture_log,
                                        stderr=subprocess.STDOUT, timeout=300)
            (work / 'go-rebalance-capture.exit').write_text(f'{result.returncode}\n')
            sys.exit(result.returncode)
        finally:
            server.kill()
            server.wait(timeout=60)

rt = ((args.rust_root or root) / 'rust/config/development.yaml').read_text()
for k, v in ports.items():
    rt = re.sub(r'\$\{' + k + r':\d+\}', v, rt)
rt, n = re.subn(r'(?ms)^persistence:\n.*?(?=^ringpop:\n)', persistence, rt, count=1); assert n == 1
rt, n = re.subn(r'(?m)^  bootstrapHosts: \[.*\]$', f'  bootstrapHosts: [{seeds}]', rt, count=1); assert n == 1
rt = rt.replace('filepath: "config/dynamicconfig/development.yaml"', 'filepath: ' + json.dumps(str(work / 'rust-dynamic-config.yaml')))
rt = rt.replace('localhost:7833', f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}')
rt = rt.replace('/tmp/cadence_archival/development', str(work / 'history-archive'))
rt = rt.replace('/tmp/cadence_vis_archival/development', str(work / 'visibility-archive'))
rt = rt.replace('/tmp/blobstore', str(work / 'blobstore'))
rt = rebalance_peer(rt)
rt = add_s3(add_gcs(rt))
if args.worker_s3_multipart_checkpoint:
    rt = rt.replace(json.dumps(args.s3_endpoint),
                    json.dumps('http://127.0.0.1:' + ports['ARCHIVE_HOLD_PORT']))
# Keep the metrics listener out of the runner's ephemeral client port range.
prom_port = ports['FRONTEND_METRICS_PORT']
rt, n = re.subn(r'(?m)^(  frontend:\n(?:.*\n)*?    metrics:\n)      statsd:\n        hostPort: "127.0.0.1:8125"\n        prefix: "cadence"\n',
                lambda m: m.group(1) + f'      prometheus:\n        timerType: histogram\n        listenAddress: "127.0.0.1:{prom_port}"\n', rt, count=1)
assert n == 1, 'frontend metrics block not found'
assert not re.search(r'(?m)^histograms:', rt)
# Go emits cadence_latency_ns only when histogram migration allows it (default "timer").
rt = rt.rstrip('\n') + '\nhistograms:\n  default: both\n' + async_yaml
(work / 'rust.yaml').write_text(rt)
if args.rust_history_binary and args.two_history:
    rt2 = rt
    for a, b in [('HISTORY_PORT_GRPC', 'HISTORY2_PORT_GRPC'), ('HISTORY_PORT_PPROF', 'HISTORY2_PORT_PPROF'), ('HISTORY_PORT', 'HISTORY2_PORT')]:
        # Change this host's listener only; bootstrap seeds must still include both hosts.
        rt2 = re.sub(r'(?m)^(      (?:port|grpcPort): )' + ports[a] + r'$',
                     lambda m: m.group(1) + ports[b], rt2)
    (work / 'rust-history2.yaml').write_text(rt2)
worker_name = ('rust-worker' if args.rust_worker_binary else 'go-worker') if args.rust_history_binary else 'go-history-worker'
history_name = 'rust-history' if args.rust_history_binary else worker_name
history2_name = 'rust-history-2' if args.rust_history_binary else 'go-history-2'
matching_name = worker_name if args.go_matching else 'rust-matching'
matching_grpc = ports[matching_seed + '_GRPC']
service_names = [worker_name, 'rust-frontend']
if not args.go_matching:
    service_names.insert(1, matching_name)
if args.rust_history_binary:
    service_names.append(history_name)
if args.two_history:
    service_names.append(history2_name)


# ---- process helpers
procs = {}
def start(name, cmd, env=None):
    log = (work / f'{name}.log').open('ab')
    procs[name] = subprocess.Popen(cmd, cwd=work, stdout=log, stderr=subprocess.STDOUT, env=env, start_new_session=True)
    (work / f'{name}.cmd').write_text(json.dumps([str(c) for c in cmd]))
def kill(name, sig=signal.SIGKILL):
    p = procs.get(name)
    if p and p.poll() is None:
        os.killpg(p.pid, sig)
        p.wait(timeout=60)
def wait_port(port, secs, name=None):
    end = time.monotonic() + secs
    while time.monotonic() < end:
        if name and procs[name].poll() is not None:
            return False
        try:
            socket.create_connection(('127.0.0.1', int(port)), timeout=0.5).close()
            return True
        except OSError:
            time.sleep(0.5)
    return False

steps = []
def record(name, ok, detail=''):
    steps.append({'step': name, 'ok': ok, 'detail': detail[-3000:]})
    print(f'GATE {"ok  " if ok else "FAIL"} {name} {detail[-300:] if not ok else ""}', flush=True)
    (work / 'steps.json').write_text(json.dumps(steps, indent=2))
def dump_domain_rows(tag):
    """Diagnostics: persisted domain rows + notification version as Go History sees them."""
    try:
        c = os.environ.get(prefix + '_DOCKER_CONTAINER')
        if not c:
            return
        if plugin == 'mysql':
            stmts = ["SELECT HEX(id), name, shard_id FROM cadence.domains", "SELECT * FROM cadence.domain_metadata"]
            cmds = [['docker', 'exec', c, 'mysql', '-uroot', f'-p{my_pass}', '-h127.0.0.1', '-N', '-B', '-e', q] for q in stmts]
        elif plugin == 'postgres':
            stmts = ["SELECT encode(id,'hex'), name, shard_id FROM domains", "SELECT * FROM domain_metadata"]
            cmds = [['docker', 'exec', c, 'psql', '-U', my_user, '-d', 'cadence', '-At', '-c', q] for q in stmts]
        else:
            stmts = ["SELECT * FROM domains_by_name_v2 LIMIT 50", "SELECT * FROM domains LIMIT 50"]
            cmds = [['docker', 'exec', c, 'cqlsh', '-k', cassandra_keyspace, '-e', q] for q in stmts]
        out = ''
        for cmd in cmds:
            r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
            out += r.stdout + r.stderr + '\n'
        (work / f'db-domains-{tag}.log').write_text(out)
    except Exception as e:
        (work / f'db-domains-{tag}.log').write_text(repr(e))

def record_services_alive(phase):
    for name in service_names:
        exit_code = procs[name].poll()
        record(f'{name}-alive-{phase}', exit_code is None, f'exit={exit_code}')
def wait_service_markers(name, markers, step=None):
    deadline = time.monotonic() + 120
    with (work / f'{name}.log').open() as log:
        while markers and procs[name].poll() is None and time.monotonic() < deadline:
            for line in log:
                markers = {marker for marker in markers if marker not in line}
            if markers:
                time.sleep(0.5)
    exit_code = procs[name].poll()
    ready = not markers and exit_code is None
    record(step or f'{name}-ready', ready, f'exit={exit_code}, missing={sorted(markers)}')
    return ready

def wait_go_services(name, services, step=None):
    # RPC listeners open before Ringpop bootstrap completes.
    return wait_service_markers(name, {f'"msg":"{service} started"' for service in services}, step)

def run(name, cmd, timeout=120, env=None):
    r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout, env=env)
    out = (r.stdout + r.stderr)
    (work / f'{name}.log').write_text(out)
    record(name, r.returncode == 0, out.strip())
    return r.returncode == 0

rust_matching = lambda: [args.rust_binary, 'start', '--config', work / 'rust.yaml', '--root', work, '--services', 'matching', '--port', '0',
    '--history-grpc-port', ports['HISTORY_PORT_GRPC'], '--matching-grpc-port', ports['RUST_MATCHING_PORT_GRPC'],
    '--matching-tchannel-port', ports['RUST_MATCHING_PORT'], '--data-dir', work / 'rust-matching-data']
rust_frontend = lambda: [args.rust_binary, 'start', '--config', work / 'rust.yaml', '--root', work, '--services', 'frontend',
    '--history-grpc-port', ports['HISTORY_PORT_GRPC'], '--data-dir', work / 'rust-frontend-data']
frontend_env = {
    **os.environ,
    'CADENCE_HISTORY_TCHANNEL_ADDR': f'127.0.0.1:{ports["HISTORY_PORT"]}',
    'CADENCE_MATCHING_TCHANNEL_ADDR': f'127.0.0.1:{ports[matching_seed]}',
    'CADENCE_HISTORY_GRPC_PORT': ports['HISTORY_PORT_GRPC'],
    'CADENCE_MATCHING_GRPC_PORT': matching_grpc,
}
cli_t = [args.go_cli, '--address', f'127.0.0.1:{ports["FRONTEND_PORT"]}', '--transport', 'tchannel']
cli_g = [args.go_cli, '--address', f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', '--transport', 'grpc']


def wait_history_owners(phase, port_names):
    addresses = {f'127.0.0.1:{ports[name]}' for name in port_names}
    deadline = time.monotonic() + 90
    snapshot = {}
    detail = ''
    ready = False
    while time.monotonic() < deadline:
        try:
            snapshot = {}
            for shard in range(history_shards):
                # Go's local inventory can retain an old engine after a peer
                # acquired its lease. Ask Frontend where each shard routes,
                # then require the routed host to report that shard locally.
                raw = subprocess.check_output(
                    [*cli_t, 'admin', 'history_host', 'describe', '--shard_id', str(shard), '--pf'],
                    text=True, stderr=subprocess.STDOUT, timeout=10,
                )
                response = json.loads(raw)
                snapshot[shard] = response
                if response.get('address') not in addresses or shard not in (response.get('shardIDs') or []):
                    break
            else:
                ready = {response['address'] for response in snapshot.values()} == addresses
                if ready:
                    break
            detail = json.dumps({shard: response.get('address') for shard, response in snapshot.items()})
        except subprocess.CalledProcessError as error:
            detail = error.output
        except (ValueError, subprocess.TimeoutExpired) as error:
            detail = str(error)
        time.sleep(2)
    (work / f'history-owners-{phase}.json').write_text(json.dumps(snapshot, indent=2))
    owners = {shard: response.get('address') for shard, response in snapshot.items()}
    record(f'history-owners-{phase}', ready, json.dumps(owners) if ready else detail)


def worker_rebalance_gate():
    arm = args.worker_rebalance_live
    core, original, replacement = ('go-frontend-matching-history', 'original-go-worker',
                                   f'replacement-{arm}-worker')
    service_names[:] = [core, original, replacement]
    bootstrap = 'bootstrap-go-worker'
    if args.worker_rebalance_failed_batch:
        service_names.insert(1, bootstrap)
    go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
    core_services = ['frontend', 'matching', 'history']
    go_worker = [*go_cmd, '--services', 'worker']
    rust_worker = [args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                   'start', '--services', 'worker']
    env = {**os.environ, 'REBALANCE_CAPTURE_OUT': str(work), 'REBALANCE_LIVE_ARM': arm,
           'REBALANCE_FAILED_BATCH': str(int(args.worker_rebalance_failed_batch)),
           'REBALANCE_CAPTURE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
           'REBALANCE_CAPTURE_GRPC': f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}'}

    def driver(phase, worker):
        probe_env = {**env, 'REBALANCE_LIVE_PHASE': phase,
                     'REBALANCE_WORKER_PID': str(procs[worker].pid)}
        with (work / f'{phase}.log').open('wb') as log:
            try:
                code = subprocess.run([args.driver], env=probe_env, stdout=log,
                                      stderr=subprocess.STDOUT, timeout=260).returncode
            except subprocess.TimeoutExpired:
                code = 124
        (work / f'{phase}.exit').write_text(f'{code}\n')
        record(phase, code == 0, (work / f'{phase}.log').read_text(errors='replace'))
        return code == 0

    def go_processes(phase, expected):
        binaries = {args.go_server.resolve(), args.driver.resolve()}
        pids = []
        for exe in Path('/proc').glob('[0-9]*/exe'):
            try:
                if exe.readlink() in binaries:
                    pids.append(int(exe.parent.name))
            except OSError:
                continue  # Processes may exit or belong to another user.
        (work / f'{phase}-go-pids.json').write_text(json.dumps(sorted(pids)))
        record(f'{phase}-go-processes', set(pids) == set(expected), f'expected={expected}, found={pids}')
        return set(pids) == set(expected)

    try:
        start(core, [*go_cmd, '--auto-setup', '--services', ','.join(core_services)])
        if not wait_go_services(core, core_services):
            return
        if args.worker_rebalance_failed_batch:
            # Go Worker startup creates cadence-system. Reap the bootstrap
            # Worker before the SDK stub starts polling the same task list.
            start(bootstrap, go_worker)
            if not wait_go_services(bootstrap, ['worker']):
                return
            kill(bootstrap)
            if not go_processes('before-stub', [procs[core].pid]):
                return
            start(original, [args.driver], {**env, 'REBALANCE_LIVE_PHASE': 'failed-batch-worker'})
        else:
            start(original, go_worker)
            if not wait_go_services(original, ['worker']):
                return
        if not driver('checkpoint', original):
            return
        kill(original)
        exit_code = procs[original].returncode
        record('original-go-worker-sigkill', exit_code == -signal.SIGKILL,
               f'pid={procs[original].pid}, exit={exit_code}')
        if exit_code != -signal.SIGKILL or not go_processes('handoff', [procs[core].pid]):
            return
        start(replacement, rust_worker if arm == 'rust' else go_worker)
        expected = [procs[core].pid]
        if arm == 'rust':
            exe = f'/proc/{procs[replacement].pid}/exe'
            built = subprocess.check_output(['sha256sum', args.rust_binary], text=True)
            launched = subprocess.check_output(['sha256sum', exe], text=True)
            (work / 'rust-built.sha256').write_text(built)
            (work / 'rust-launched.sha256').write_text(launched)
            same = built.split()[0] == launched.split()[0]
            record('rust-worker-executable', same, launched.strip())
            if not same:
                return
        else:
            expected.append(procs[replacement].pid)
        if not go_processes('replacement', expected):
            return
        driver('resume', replacement)
        go_processes('finished', expected)
        for name in [core, replacement]:
            record(f'{name}-alive-after', procs[name].poll() is None, f'pid={procs[name].pid}')
    finally:
        for name in reversed(service_names):
            if name in procs:
                kill(name)
        (work / 'processes.json').write_text(json.dumps({
            name: {'pid': proc.pid, 'exit': proc.returncode} for name, proc in procs.items()
        }, indent=2))


def worker_parent_close_gate():
    arm = args.worker_parent_close
    worker = f'{arm}-worker'
    primary = 'go-frontend-matching-history'
    secondary = 'go-history-2'
    transfer = args.worker_parent_close_transfer
    service_names[:] = [primary, secondary, worker]

    def go_cmd(config, services, *flags):
        return [args.go_server, '--config', work / config, '--zone', plugin,
                'start', '--services', services, *flags]

    start(primary, go_cmd('config', 'frontend,matching,history', '--auto-setup'))
    ready = wait_port(ports['HISTORY_PORT_GRPC'], 240, primary)
    record('go-history-1-listening', ready)
    if not ready:
        return
    start(secondary, go_cmd('config2', 'history'))
    if arm == 'rust':
        (work / 'rust-binary.sha256').write_text(subprocess.check_output(
            ['sha256sum', str(args.rust_binary)], text=True))
        start(worker, [args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                       'start', '--services', 'worker'])
    else:
        start(worker, go_cmd('config', 'worker'))
    (work / 'service-stack.json').write_text(json.dumps({
        'worker': arm, 'frontend': 'go', 'matching': 'go', 'history': 'go', 'historyHosts': 2,
        'historyTransfer': transfer,
    }, indent=2))
    for port, name in [('FRONTEND_PORT', primary), ('MATCHING_PORT_GRPC', primary),
                       ('HISTORY2_PORT_GRPC', secondary), ('WORKER_PORT', worker)]:
        ready = wait_port(ports[port], 120, name)
        record(f'{port}-listening', ready)
        if not ready:
            return

    # Ask Go Frontend to route each lookup by child workflow ID. The response
    # includes the History address and its live shard inventory.
    def owners(parent):
        result = {}
        for suffix in ('-terminate', '-cancel'):
            wid = parent + suffix
            raw = subprocess.check_output([*cli_t, 'admin', 'history_host', 'describe',
                                           '--workflow_id', wid, '--pf'],
                                          text=True, timeout=15, stderr=subprocess.STDOUT)
            result[wid] = json.loads(raw)
        return result

    primary_addr = f'127.0.0.1:{ports["HISTORY_PORT"]}'
    secondary_addr = f'127.0.0.1:{ports["HISTORY2_PORT"]}'
    expected_hosts = {primary_addr, secondary_addr}
    all_shards = set(range(history_shards))

    def routed_to_split(parent, snapshot):
        return (snapshot[parent + '-terminate'].get('address') == secondary_addr
                and snapshot[parent + '-cancel'].get('address') == primary_addr)

    def child_shards(snapshot):
        result = {}
        for wid in snapshot:
            raw = subprocess.check_output([*cli_t, 'admin', 'history_host', 'getshard',
                                           '--workflow_id', wid, '--number_of_shards', str(history_shards)],
                                          text=True, timeout=15, stderr=subprocess.STDOUT)
            result[wid] = int(raw.strip().removeprefix(f'ShardID for workflowID: {wid} is '))
        return result

    def split_owners(parent, snapshot, shards):
        # Go reports local shard items, which can overlap after membership changes.
        # Check each child's shard on the host Go Frontend actually routes it to.
        return (routed_to_split(parent, snapshot) and len(set(shards.values())) == len(shards)
                and all(shard in (snapshot[wid].get('shardIDs') or []) for wid, shard in shards.items()))

    def acquired(snapshot):
        return all(info.get('address') == primary_addr and set(info.get('shardIDs') or []) == all_shards
                   for info in snapshot.values())

    selection_deadline = time.monotonic() + 120
    i = 0
    detail = ''
    while time.monotonic() < selection_deadline:
        parent = f'pcp-{i}'
        i += 1
        try:
            before = owners(parent)
            detail = json.dumps(before)
            if transfer and routed_to_split(parent, before):
                shards = child_shards(before)
                detail = json.dumps({'childShards': shards, 'owners': before})
                if split_owners(parent, before, shards):
                    break
            if not transfer and {info.get('address') for info in before.values() if info.get('shardIDs')} == expected_hosts:
                break
        except subprocess.CalledProcessError as exc:
            detail = exc.output
        except (subprocess.TimeoutExpired, ValueError) as exc:
            detail = str(exc)
        time.sleep(2)
    else:
        record('children-on-distinct-history-owners', False, detail)
        return
    (work / 'owners-before.json').write_text(json.dumps(before, indent=2))
    record('children-on-distinct-history-owners', True, detail)
    domain = 'parent-close-gate'
    if not run('register-domain', [*cli_t, '--domain', domain, 'domain', 'register', '--retention', '1']):
        return
    env = {**os.environ, 'FE_MODE': 'parent-close', 'FE_DOMAIN': domain,
           'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}', 'FE_PARENT_CLOSE_ID': parent,
           'FE_PARENT_CLOSE_MARK_DIR': str(work) if transfer else ''}
    if transfer:
        (work / 'child-shards.json').write_text(json.dumps(shards, indent=2))
        sdk = 'sdk-parent-close-processor'
        request = work / 'history-transfer-request'
        done = work / 'history-transfer-done'
        request.unlink(missing_ok=True)
        done.unlink(missing_ok=True)
        start(sdk, [args.driver.resolve()], env=env)
        deadline = time.monotonic() + 90
        while not request.exists() and procs[sdk].poll() is None and time.monotonic() < deadline:
            time.sleep(1)
        ready = request.exists() and procs[sdk].poll() is None
        record('sdk-children-started-before-transfer', ready, f'exit={procs[sdk].poll()}')
        if not ready:
            return
        before = owners(parent)
        (work / 'owners-before-transfer.json').write_text(json.dumps(before, indent=2))
        split = split_owners(parent, before, shards)
        record('live-children-on-distinct-history-owners', split, json.dumps(before))
        if not split:
            return
        # The second process runs History only. SIGTERM exercises Go's eviction
        # and shard drain path while the core and the sole server Worker stay up.
        kill(secondary, signal.SIGTERM)
        shutdown_log = (work / f'{secondary}.log').read_text(errors='replace')
        stopped = (procs[secondary].returncode == 0
                   and 'ShutdownHandler: Evicting self from membership ring' in shutdown_log
                   and 'ShutdownHandler: Waiting for traffic to drain' in shutdown_log
                   and '"msg":"history stopped"' in shutdown_log)
        record('go-history-2-gracefully-stopped', stopped, f'exit={procs[secondary].returncode}')
        if not stopped:
            return

        deadline = time.monotonic() + 90
        after = {}
        while procs[sdk].poll() is None and time.monotonic() < deadline:
            try:
                after = owners(parent)
                detail = json.dumps(after)
            except subprocess.CalledProcessError as exc:
                detail = exc.output
            except (subprocess.TimeoutExpired, ValueError) as exc:
                detail = str(exc)
            else:
                if acquired(after):
                    break
            time.sleep(2)
        else:
            record('child-history-shards-transferred', False, detail)
            return
        (work / 'owners-after-transfer.json').write_text(json.dumps(after, indent=2))
        record('child-history-shards-transferred', True, detail)
        done.touch()
        exit_code = procs[sdk].wait(timeout=180)
        record(sdk, exit_code == 0, f'exit={exit_code}')
        after = owners(parent)
        (work / 'owners-after.json').write_text(json.dumps(after, indent=2))
        record('child-history-owners-after-policies', acquired(after), json.dumps(after))
        record('go-history-2-still-stopped', procs[secondary].poll() == 0)
        for name in (primary, worker):
            record(f'{name}-alive-after', procs[name].poll() is None, f'pid={procs[name].pid}')
        return
    run('sdk-parent-close-processor', [args.driver], timeout=360, env=env)
    after = owners(parent)
    (work / 'owners-after.json').write_text(json.dumps(after, indent=2))
    record('child-history-owners-stable', all(
        after[wid].get('address') == info['address'] and bool(after[wid].get('shardIDs'))
        for wid, info in before.items()), json.dumps(after))
    record_services_alive('after')


def worker_scheduler_gate():
    arm = args.worker_scheduler
    core = 'go-frontend-matching-history'
    worker = f'{arm}-worker'
    service_names[:] = [core, worker]
    go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
    core_services = ['frontend', 'matching', 'history']
    core_cmd = [*go_cmd, '--auto-setup', '--services', ','.join(core_services)]
    worker_cmd = ([*go_cmd, '--services', 'worker'] if arm == 'go' else
                  [args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                   'start', '--services', 'worker'])
    domain = 'worker-scheduler-gate'
    sdk_env = {**os.environ, 'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
               'FE_GRPC': f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}',
               'FE_CLI': str(args.go_cli.resolve()), 'FE_DOMAIN': domain, 'FE_MARK_DIR': str(work)}
    if arm == 'rust':
        built = subprocess.check_output(['sha256sum', args.rust_binary], text=True)
        (work / 'rust-binary.sha256').write_text(built)

    def sdk(phase):
        return run(f'sdk-scheduler-{phase}', [args.driver], timeout=420,
                   env={**sdk_env, 'FE_MODE': f'worker-scheduler-{phase}'})

    def check_stack(phase, worker_running):
        def server_pids(path):
            pids = []
            for exe in Path('/proc').glob('[0-9]*/exe'):
                try:
                    if exe.readlink() == path.resolve():
                        pids.append(int(exe.parent.name))
                except OSError:
                    continue
            return sorted(pids)

        go_pids = server_pids(args.go_server)
        rust_pids = server_pids(args.rust_binary)
        evidence = {'goPids': go_pids, 'rustPids': rust_pids,
                    'corePid': procs[core].pid, 'workerPid': procs[worker].pid}
        expected_go = [procs[core].pid]
        if worker_running and arm == 'go':
            expected_go.append(procs[worker].pid)
        expected_rust = [procs[worker].pid] if worker_running and arm == 'rust' else []
        (work / f'{phase}-processes.json').write_text(json.dumps(evidence, indent=2))
        matches = go_pids == sorted(expected_go) and rust_pids == expected_rust
        record(f'{phase}-sole-worker-stack', matches, json.dumps(evidence))
        return matches

    def start_worker(phase):
        start(worker, worker_cmd)
        ready = wait_port(ports['WORKER_PORT'], 120, worker)
        record(f'{phase}-worker-listening', ready)
        if not ready or not check_stack(phase, True):
            return False
        if arm == 'rust':
            launched = subprocess.check_output(
                ['sha256sum', f'/proc/{procs[worker].pid}/exe'], text=True)
            (work / f'{phase}-rust-binary.sha256').write_text(launched)
            matches = launched.split()[0] == built.split()[0]
            record(f'{phase}-rust-worker-executable', matches, launched.strip())
            return matches
        return True

    start(core, core_cmd)
    if not wait_go_services(core, core_services):
        return
    if not run('register-scheduler-domain', [*cli_g, '--domain', domain, 'domain', 'register', '--retention', '1']):
        return
    if not start_worker('before-crash') or not sdk('checkpoint'):
        return
    kill(worker)
    crashed = procs[worker].returncode == -signal.SIGKILL
    record('worker-sigkill', crashed, f'pid={procs[worker].pid} exit={procs[worker].returncode}')
    if not crashed or not check_stack('worker-stopped', False) or not sdk('offline'):
        return
    if not start_worker('after-restart') or not sdk('resume'):
        return
    check_stack('finished', True)


def prepare_worker_only_stack(arm):
    go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
    go_core = ['frontend', 'matching', 'history']
    core_name = 'go-frontend-matching-history'
    worker_name = f'{arm}-worker'
    service_names[:] = [core_name, worker_name]
    core_cmd = [*go_cmd, '--auto-setup', '--services', ','.join(go_core)]
    worker_cmd = ([*go_cmd, '--services', 'worker'] if arm == 'go' else
                  [args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                   'start', '--services', 'worker'])
    (work / 'service-stack.json').write_text(json.dumps({
        'goCoreServices': go_core, 'worker': arm,
        'coreCommand': list(map(str, core_cmd)), 'workerCommand': list(map(str, worker_cmd)),
    }, indent=2))
    if arm == 'rust':
        (work / 'rust-binary.sha256').write_text(subprocess.check_output(
            ['sha256sum', str(args.rust_binary)], text=True))
    start(core_name, core_cmd)
    if not wait_go_services(core_name, go_core, 'go-core-ready'):
        raise SystemExit(1)
    return worker_name, worker_cmd


def scan_count_parity_gate():
    domain = 'scan-count-parity'
    go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
    all_go = 'scan-count-all-go'
    peers = ('history', 'matching', 'worker')
    service_names[:] = [all_go]
    start(all_go, [*go_cmd, '--auto-setup', '--services', ','.join((*peers, 'frontend'))])
    if not wait_go_services(all_go, (*peers, 'frontend')):
        return
    if not run('scan-count-register-domain', [*cli_t, '--domain', domain, 'domain', 'register', '--retention', '1']):
        return

    env = {
        **os.environ,
        'FE_MODE': 'scan-count',
        'FE_DOMAIN': domain,
        'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
        'FE_SCAN_COUNT_ES': str(bool(args.es_url)).lower(),
    }
    go_result = work / 'scan-count-go.json'
    rust_result = work / 'scan-count-rust.json'
    if not run('scan-count-go', [args.driver], timeout=250,
               env={**env, 'FE_SCAN_COUNT_SEED': 'true', 'FE_SCAN_COUNT_OUT': str(go_result)}):
        return
    kill(all_go, signal.SIGTERM)
    (work / 'rust-binary.sha256').write_text(subprocess.run(
        ['sha256sum', str(args.rust_binary)], check=True, capture_output=True, text=True).stdout)
    service_names[:] = [worker_name, 'rust-frontend']
    start(worker_name, [*go_cmd, '--services', ','.join(peers)])
    start('rust-frontend', rust_frontend(), env=frontend_env)
    if not wait_go_services(worker_name, peers):
        return
    ready = wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend')
    record('scan-count-rust-listening', ready)
    if not ready:
        return
    if not run('scan-count-rust', [args.driver], timeout=250,
               env={**env, 'FE_SCAN_COUNT_OUT': str(rust_result)}):
        return

    expected = json.loads(go_result.read_text())
    actual = json.loads(rust_result.read_text())
    for case in sorted(expected.keys() | actual.keys()):
        equal = expected.get(case) == actual.get(case)
        record(case, equal, '' if equal else f'Go={expected.get(case)!r} Rust={actual.get(case)!r}')
    if args.es_url:
        record('es-count-and-pagination-exercised',
               expected['count-custom'].get('count') == 3
               and expected['scan-custom'].get('pageSizes') == [1, 1, 1, 0]
               and expected['scan-custom-range'].get('pageSizes') == [1, 1, 0])
    else:
        record('postgres-unsupported-and-token-path-exercised',
               expected['count-custom'].get('message') == 'Operation is not supported'
               and expected['scan-custom'].get('message') == 'Operation is not supported'
               and 'looking for beginning of object key string'
               in expected['list-open-bad-sql-token'].get('message', ''))
    record_services_alive('after-scan-count')


def pinot_parity_gate():
    services = ('frontend', 'history', 'matching', 'worker')
    go_server = [args.go_server, '--config', work / 'config', '--zone', plugin,
                 'start', '--auto-setup', '--services', ','.join(services)]
    def standalone(binary, role):
        return [binary, '--config', work / 'rust.yaml', '--root', work, 'start', '--services', role]

    rust_commands = {
        'pinot-rust-worker': standalone(args.rust_worker_binary, 'worker'),
        'pinot-rust-history': standalone(args.rust_history_binary, 'history'),
        'pinot-rust-matching': rust_matching(),
        'pinot-rust-frontend': [*rust_frontend(), '--port', '0'],
    }
    observations = {}
    for arm in ('go', 'rust'):
        service = f'pinot-{arm}'
        domain = f'pinot-visibility-{arm}'
        if arm == 'go':
            service_names[:] = [service]
            start(service, go_server)
            if not wait_go_services(service, services):
                return
        else:
            # Start the Ringpop peers before waiting for any of them to join.
            service_names[:] = list(rust_commands)
            for name, command in rust_commands.items():
                start(name, command, env={**frontend_env, 'RUST_LOG': 'info'})
            for key, name in (('HISTORY_PORT_GRPC', 'history'), ('RUST_MATCHING_PORT_GRPC', 'matching'),
                              ('FRONTEND_PORT_GRPC', 'frontend'), ('FRONTEND_PORT', 'frontend')):
                process = f'pinot-rust-{name}'
                ready = wait_port(ports[key], 120, process)
                record(f'{process}-{key}-ready', ready)
                if not ready:
                    return
            if not wait_service_markers('pinot-rust-worker', {'worker started'}):
                return
        for name in service_names:
            running_binary = Path(f'/proc/{procs[name].pid}/exe')
            digest = subprocess.check_output(['sha256sum', running_binary], text=True)
            (work / f'{name}-running.sha256').write_text(digest)
        if not run(f'{service}-register', [*cli_t, '--domain', domain, 'domain', 'register', '--retention', '1']):
            return
        output = work / f'{service}-observation.json'
        if not run(f'{service}-sdk', [args.driver], timeout=250, env={
            **os.environ, 'FE_MODE': 'pinot', 'FE_DOMAIN': domain,
            'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
            'FE_SCAN_COUNT_OUT': str(output),
        }):
            return
        observations[arm] = json.loads(output.read_text())
        record_services_alive('after-pinot-probe')
        if arm == 'go':
            kill(service, signal.SIGTERM)
            record(f'{service}-stopped', procs[service].poll() is not None)
    for key, expected in observations['go'].items():
        actual = observations['rust'].get(key)
        record(f'pinot-{key}-parity', actual == expected, f'Go={expected!r} Rust={actual!r}')


status = 0
try:
    if args.pinot_parity:
        pinot_parity_gate()
        raise SystemExit(1 if any(not step['ok'] for step in steps) else 0)
    if args.scan_count_parity:
        scan_count_parity_gate()
        raise SystemExit(1 if any(not step['ok'] for step in steps) else 0)
    if args.history_preparing:
        from history_preparing_probe import run_probe

        go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
        peers = ['frontend', 'matching', 'worker']
        go_core = [*peers, 'history']
        rust_name = 'rust-history'
        rust_cmd = [args.rust_history_binary, '--config', work / 'rust.yaml',
                    '--root', work, 'start', '--services', 'history']

        def start_go(phase, services, setup=False):
            service_names[:] = [phase]
            cmd = [*go_cmd, '--services', ','.join(services)]
            if setup:
                cmd.append('--auto-setup')
            start(phase, cmd)
            if setup or 'history' in services:
                assert wait_go_services(phase, services), phase

        def start_rust():
            start_go('go-peers', peers)
            start(rust_name, rust_cmd)
            service_names.append(rust_name)
            assert wait_port(ports['HISTORY_PORT_GRPC'], 240, rust_name)
            assert wait_go_services('go-peers', peers)
            executable = f'/proc/{procs[rust_name].pid}/exe'
            launched = subprocess.check_output(['sha256sum', executable], text=True)
            (work / 'rust-history-runtime.sha256').write_text(launched)
            built = subprocess.check_output(['sha256sum', args.rust_history_binary], text=True)
            assert launched.split()[0] == built.split()[0], (launched, built)
            assert all(procs[name].poll() is not None for name in ('go-seed', 'go-reference'))
            (work / 'preparing-service-stack.json').write_text(json.dumps({
                'goPeers': peers, 'goPeersPID': procs['go-peers'].pid,
                'goHistoryExitCodes': {name: procs[name].returncode for name in ('go-seed', 'go-reference')},
                'rustHistoryPID': procs[rust_name].pid, 'historyHosts': 1,
            }, indent=2))
            record('preparing-standalone-rust-history', True, launched)

        start_go('go-seed', go_core, setup=True)
        run_probe(
            f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}',
            f'127.0.0.1:{ports["HISTORY_PORT_GRPC"]}', root / 'go', work,
            lambda: kill('go-seed'), lambda: start_go('go-reference', go_core),
            lambda: kill('go-reference'), start_rust, record,
        )
        record_services_alive('after-preparing-probe')
        raise SystemExit(0)
    if isolated_history:
        go_name = 'go-services'
        go_services = ['frontend', 'matching', 'worker']
        service_names[:] = [go_name]
        if args.history_semaphore == 'go':
            go_services.append('history')
        else:
            service_names.append('rust-history')
        (work / 'service-stack.json').write_text(json.dumps({
            'frontend': 'go', 'matching': 'go', 'worker': 'go',
            'history': args.history_semaphore or 'rust', 'goServices': go_services, 'historyHosts': 1,
        }, indent=2))
        start(go_name, [args.go_server, '--config', work / 'config', '--zone', plugin,
                        'start', '--auto-setup', '--services', ','.join(go_services)])
        def launch_history():
            start('rust-history', [args.rust_history_binary, '--config', work / 'rust.yaml',
                                   '--root', work, 'start', '--services', 'history'])
            ready = wait_port(ports['HISTORY_PORT_GRPC'], 240, 'rust-history')
            record('rust-history-listening', ready)
            if not ready:
                raise SystemExit(1)

        if args.rust_history_binary:
            ready = wait_port(ports['WORKER_PORT'], 240, go_name)
            record('go-schema-ready', ready)
            if not ready:
                raise SystemExit(1)
            (work / 'rust-history-binary.sha256').write_text(subprocess.check_output(
                ['sha256sum', str(args.rust_history_binary)], text=True))
            launch_history()
        if not wait_go_services(go_name, go_services):
            raise SystemExit(1)
        if args.history_visibility_fixture:
            from history_visibility_probe import run_probe

            built = (work / 'rust-history-binary.sha256').read_text().split()[0]

            def record_history_executable(phase):
                executable = f'/proc/{procs["rust-history"].pid}/exe'
                launched = subprocess.check_output(['sha256sum', executable], text=True)
                (work / f'rust-history-{phase}.sha256').write_text(launched)
                assert launched.split()[0] == built, launched
                record(f'rust-history-{phase}-executable', True, launched.strip())

            def restart_history():
                # The normal workflow phase leaves the category 4 processor disabled,
                # so any accidental writes would still be present during fixture setup.
                with (work / 'rust-dynamic-config.yaml').open('a') as config:
                    config.write('\nhistory.enableVisibilityQueue:\n  - value: true\n')
                launch_history()
                record_history_executable('restarted')

            record_history_executable('initial')
            run_probe(
                f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', root / 'go/idls/proto', work,
                args.history_visibility_fixture, lambda: kill('rust-history'), restart_history, record,
            )
            record_services_alive('after-visibility-probe')
            raise SystemExit(0)
        run('history-semaphore-probe', [
            sys.executable, str(Path(__file__).with_name('history_semaphore_probe.py')),
            f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', str(root / 'go/idls/proto'), str(work),
        ], timeout=600)
        record_services_alive('after-semaphore-probe')
        raise SystemExit(0)
    if args.worker_scheduler:
        worker_scheduler_gate()
        raise SystemExit(0)
    if args.worker_rebalance_live:
        worker_rebalance_gate()
        raise SystemExit(0)
    if args.worker_filestore_restart:
        from worker_filestore_restart import verify_filestore

        go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
        core = 'go-frontend-matching-history'
        peers = ['frontend', 'matching', 'history']
        service_names = [core, 'go-worker', 'rust-worker-initial', 'rust-worker']
        start(core, [*go_cmd, '--auto-setup', '--services', ','.join(peers)])
        if not wait_go_services(core, peers):
            raise SystemExit(1)
        verify_filestore(
            work=work, cli=cli_g, start=start, stop=kill, procs=procs, record=record,
            go_worker=[*go_cmd, '--services', 'worker'],
            rust_worker=[args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                         'start', '--services', 'worker'],
            hold_library=args.worker_filestore_restart,
        )
        service_names = [core, 'rust-worker']
        record_services_alive('after-filestore-restart')
        raise SystemExit(1 if any(not step['ok'] for step in steps) else 0)
    if worker_archival_recovery:
        from worker_s3_redelivery import verify_redelivery

        go_cmd = [args.go_server, '--config', work / 'config', '--zone', plugin, 'start']
        go_core = ['frontend', 'matching', 'history']
        core_name = 'go-frontend-matching-history'
        initial_worker_name = 'rust-worker-initial' if args.worker_cloud_rust_restart else 'go-worker'
        service_names = [core_name, initial_worker_name, 'rust-worker']
        gcs = args.worker_gcs_multipart_checkpoint
        hold_port = ports['ARCHIVE_HOLD_PORT']
        service_env = None
        if gcs:
            # Only Cadence services use the proxy. The reader sees storage directly.
            service_env = {**os.environ, 'STORAGE_EMULATOR_HOST': f'127.0.0.1:{hold_port}'}

        def start_core():
            start(core_name, [*go_cmd, '--auto-setup', '--services', ','.join(go_core)], env=service_env)
            if not wait_go_services(core_name, go_core, 'go-core-ready'):
                raise RuntimeError('Go core did not start')
            return procs[core_name]

        worker_cmd = [args.rust_binary, '--config', work / 'rust.yaml', '--root', work,
                      'start', '--services', 'worker']

        def start_rust_worker(name):
            start(name, worker_cmd, env=service_env)
            return procs[name]

        verify_redelivery(
            work=work, cli=cli_g, endpoint=args.gcs_endpoint if gcs else args.s3_endpoint,
            bucket=args.gcs_bucket if gcs else args.s3_bucket,
            reader=args.gcs_reader if gcs else args.s3_reader, hold_port=int(hold_port), start_core=start_core,
            mysql=['docker', 'exec', os.environ['CADENCE_MYSQL_DOCKER_CONTAINER'], 'mysql',
                   '-uroot', f'-p{my_pass}', '-h127.0.0.1', '-N', '-B', '-e'],
            start_worker=lambda: start('go-worker', [*go_cmd, '--services', 'worker'], env=service_env),
            stop_worker=lambda: kill(initial_worker_name),
            start_rust=lambda: start_rust_worker('rust-worker'),
            restart_worker=start_rust_worker if args.worker_cloud_rust_restart else None,
            procs=procs, record=record, multipart=gcs or args.worker_s3_multipart_checkpoint,
            gcs_seed=args.gcs_seed if gcs else None,
        )
        record('rust-worker-alive-after-redelivery', procs['rust-worker'].poll() is None)
        raise SystemExit(0)
    if args.worker_parent_close:
        worker_parent_close_gate()
        raise SystemExit(0)
    if args.worker_cassandra_scanner:
        from worker_cassandra_scanner import verify_scanner

        arm = args.worker_cassandra_scanner
        worker_name, worker_cmd = prepare_worker_only_stack(arm)

        def start_scanner_worker(phase):
            process = f'{worker_name}-{phase}'
            service_names[-1] = process
            start(process, worker_cmd)
            if arm == 'go':
                ready = wait_go_services(process, ['worker'], f'{phase}-go-worker-ready')
            else:
                ready = wait_service_markers(process, {'worker started\n'}, f'{phase}-rust-worker-ready')
                if not ready:
                    raise RuntimeError(f'{phase} Worker did not start')
                runtime = subprocess.check_output(
                    ['sha256sum', f'/proc/{procs[process].pid}/exe'], text=True)
                (work / f'{phase}-rust-runtime.sha256').write_text(runtime)
                built = (work / 'rust-binary.sha256').read_text()
                record(f'{phase}-rust-worker-executable', runtime.split()[0] == built.split()[0])
            if not ready:
                raise RuntimeError(f'{phase} Worker did not start')

        verify_scanner(
            work=work, cli=cli_g, start_worker=start_scanner_worker,
            stop_worker=lambda: kill(service_names[-1]), record=record,
            cassandra=['docker', 'exec', os.environ['CADENCE_CASSANDRA_DOCKER_CONTAINER'],
                       'cqlsh', '-k', cassandra_keyspace],
        )
        record_services_alive('after')
        raise SystemExit(0)
    if args.worker_domain_deprecation:
        worker_name, worker_cmd = prepare_worker_only_stack(args.worker_domain_deprecation)
        start(worker_name, worker_cmd)
        # The Worker creates its system domains during startup. Creating the
        # fixture domain concurrently can invalidate its MySQL metadata version.
        if args.worker_domain_deprecation == 'go':
            worker_ready = wait_go_services(worker_name, ['worker'])
        else:
            worker_ready = wait_service_markers(worker_name, {'worker started\n'})
        if not worker_ready:
            raise SystemExit(1)
        domain = 'worker-deprecation-gate-' + secrets.token_hex(4)
        register = [*cli_t, '--domain', domain, 'domain', 'register', '--retention', '1',
                    '--global_domain', 'true', '--active_cluster', 'cluster0', '--clusters', 'cluster0',
                    '--history_archival_status', 'enabled',
                    '--visibility_archival_status', 'enabled']
        if run('register-disposable-domain', register):
            run('sdk-domain-deprecation', [args.driver], timeout=480, env={
                **os.environ, 'FE_MODE': 'worker-domain-deprecation', 'FE_DOMAIN': domain,
                'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
            })
        record_services_alive('after-deprecation')
        raise SystemExit(0)
    if args.worker_async_recovery:
        from worker_async_recovery import verify_recovery

        worker_name, worker_cmd = prepare_worker_only_stack(args.worker_async_recovery)
        domain = 'worker-async-recovery'
        domain_cli = [*cli_g, '--domain', domain]
        if not run('register-async-domain', [*domain_cli, 'domain', 'register', '--retention', '1']):
            raise SystemExit(1)
        time.sleep(2)  # Go Frontend's domain update cooldown.
        cfg = json.dumps({'Enabled': True, 'PredefinedQueueName': ASYNC_QUEUE})
        if not run('configure-async-domain', [*domain_cli, 'admin', 'async-wf-queue', 'update', '--json', cfg]):
            raise SystemExit(1)
        time.sleep(12)  # Allow Go's ten-second domain cache refresh after the config update.
        sdk_env = {**os.environ, 'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}',
                   'FE_DOMAIN': domain}

        def sdk(phase):
            if not run(f'sdk-{phase}', [args.driver], timeout=160,
                       env={**sdk_env, 'FE_MODE': f'worker-async-{phase}'}):
                raise SystemExit(1)

        def crash_worker():
            worker = procs[worker_name]
            kill(worker_name)
            killed = worker.returncode == -signal.SIGKILL
            record('worker-sigkill', killed, f'pid={worker.pid} exit={worker.returncode}')
            if not killed:
                raise SystemExit(1)

        def start_async_worker():
            start(worker_name, worker_cmd)
            if args.worker_async_recovery == 'rust':
                executable = f'/proc/{procs[worker_name].pid}/exe'
                runtime = subprocess.check_output(['sha256sum', executable], text=True)
                (work / 'rust-worker-runtime.sha256').write_text(runtime)
                built = (work / 'rust-binary.sha256').read_text()
                if runtime.split()[0] != built.split()[0]:
                    raise RuntimeError(f'Unexpected Worker executable: {runtime}')

        broker_config = {'bootstrap.servers': args.kafka_broker}
        if kafka_sasl_tls:
            broker_config.update({
                'security.protocol': 'sasl_ssl',
                'sasl.mechanism': 'PLAIN',
                'sasl.username': 'cadence',
                'sasl.password': 'cadence-password',
                'ssl.ca.location': str(Path(os.environ['CADENCE_KAFKA_TLS_DIR']) / 'ca.pem'),
                # The oracle uses stock librdkafka with CA verification. The
                # Cadence clients also verify the configured DNS identity.
                'ssl.endpoint.identification.algorithm': 'none',
            })

        verify_recovery(
            config=broker_config, topic=args.kafka_topic, work=work,
            start_worker=start_async_worker,
            stop_worker=crash_worker, sdk=sdk, record=record,
            wait_for_decode=(lambda: wait_service_markers(
                worker_name, {'Failed to decode message'}, 'rejected-record-without-dlq'
            )) if kafka_sasl_tls else None,
        )
        record_services_alive('after-restart')
        raise SystemExit(0)
    (work / 'rust-binary.sha256').write_text(subprocess.run(['sha256sum', str(args.rust_binary)], capture_output=True, text=True).stdout)
    go_services = 'worker' if args.rust_history_binary else 'history,worker'
    if args.go_matching:
        go_services += ',matching'
    if args.rust_worker_binary:
        # Go `--auto-setup` equivalent (the Go server is not part of this stack).
        go_services = ''
        env = {**os.environ, 'DB': plugin, 'SCHEMA_DIR': str(root / 'go/schema')}
        if plugin == 'cassandra':
            env.update(CASSANDRA_SEEDS=cassandra_hosts, CASSANDRA_PORT=str(cassandra_port), KEYSPACE=cassandra_keyspace,
                       VISIBILITY_KEYSPACE=cassandra_visibility_keyspace)
        else:
            host, _, dbport = my_addr.rpartition(':')
            env.update(DB_PORT=dbport, DBNAME='cadence', VISIBILITY_DBNAME='cadence_visibility')
            if plugin == 'mysql':
                env.update(MYSQL_SEEDS=host, MYSQL_USER=my_user, MYSQL_PWD=my_pass)
            else:
                env.update(POSTGRES_SEEDS=host, POSTGRES_USER=my_user, POSTGRES_PWD=my_pass)
        if plugin != 'cassandra':
            # The lane pre-creates EMPTY databases; the helper treats an existing database as initialized.
            for db in ('cadence', 'cadence_visibility'):
                subprocess.run(['cadence-sql-tool', '--plugin', plugin, '--ep', host, '-p', dbport, '-u', my_user, '--pw', my_pass,
                                '--db', db, 'setup-schema', '-v', '0.0'], capture_output=True, text=True, timeout=120)
        r = subprocess.run(['bash', str(root / 'rust/docker/cadence-auto-setup.sh')], capture_output=True, text=True, env=env, timeout=600)
        (work / 'schema-setup.log').write_text(r.stdout + r.stderr)
        record('schema-setup', r.returncode == 0, r.stdout + r.stderr)
        if r.returncode != 0:
            raise SystemExit(1)
        (work / 'rust-worker-binary.sha256').write_text(subprocess.run(
            ['sha256sum', str(args.rust_worker_binary)], check=True, capture_output=True, text=True).stdout)
        start(worker_name, [args.rust_worker_binary, '--config', work / 'rust.yaml', '--root', work, 'start', '--services', 'worker'])
    else:
        start(worker_name, [args.go_server, '--config', work / 'config', '--zone', plugin, 'start', '--auto-setup', '--services', go_services])
    if args.rust_history_binary:
        (work / 'rust-history-binary.sha256').write_text(subprocess.run(
            ['sha256sum', str(args.rust_history_binary)], check=True, capture_output=True, text=True).stdout)
        # Worker initializes the original Go schema before the Rust stores open it.
        if not args.rust_worker_binary:
            ready = wait_port(ports['WORKER_PORT'], 240, worker_name)
            record('go-worker-schema-ready', ready)
            if not ready:
                raise SystemExit(1)
        history_cmd = lambda cfg: [args.rust_history_binary, '--config', cfg, '--root', work, 'start', '--services', 'history']
        start(history_name, history_cmd(work / 'rust.yaml'))
        history2_cmd = lambda: history_cmd(work / 'rust-history2.yaml')
    else:
        ready = wait_port(ports['HISTORY_PORT_GRPC'], 240, history_name)
        record('go-history-listening', ready)
        if not ready:
            raise SystemExit(1)
        history2_cmd = lambda: [args.go_server, '--config', work / 'config2', '--zone', plugin, 'start', '--services', 'history']
    if args.two_history:
        start(history2_name, history2_cmd())
    (work / 'service-stack.json').write_text(json.dumps({
        'history': 'rust' if args.rust_history_binary else 'go', 'frontend': 'rust',
        'matching': 'go' if args.go_matching else 'rust', 'worker': 'rust' if args.rust_worker_binary else 'go',
        'goServices': go_services, 'historyHosts': 2 if args.two_history else 1,
    }, indent=2))
    # Matching opens gRPC only after Ringpop bootstrap. Launch its Frontend
    # seed before waiting for Matching readiness so both can join the ring.
    if not args.go_matching:
        start(matching_name, rust_matching())
    start('rust-frontend', rust_frontend(), env=frontend_env)
    history_ready = wait_port(ports['HISTORY_PORT_GRPC'], 240, history_name)
    record(f'{history_name}-listening', history_ready)
    if args.two_history:
        h2 = wait_port(ports['HISTORY2_PORT_GRPC'], 240, history2_name)
        record(f'{history2_name}-listening', h2)
    else:
        h2 = True
    matching_ready = wait_port(matching_grpc, 120, matching_name)
    record('go-matching-listening' if args.go_matching else 'rust-matching-listening', matching_ready)
    fe_t = wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend')
    fe_g = wait_port(ports['FRONTEND_PORT_GRPC'], 10, 'rust-frontend')
    record('rust-frontend-tchannel-listening', fe_t)
    record('rust-frontend-grpc-listening', fe_g)
    if not (history_ready and h2 and matching_ready and fe_t and fe_g):
        raise SystemExit(1)
    if not args.go_matching:
        executable = f'/proc/{procs[matching_name].pid}/exe'
        built, runtime = [subprocess.check_output(['sha256sum', str(path)], text=True)
                          for path in (args.rust_binary, executable)]
        (work / 'matching-runtime.sha256').write_text(built + runtime)
        if built.split()[0] != runtime.split()[0]:
            raise RuntimeError('running Matching executable differs from the gate binary')
    time.sleep(20)  # ring convergence
    if args.rust_s3_archival_only:
        # ---- Rust History S3 archival end-to-end (MinIO): Rust History archives to s3store at close, Rust Frontend
        # reads the archive (history after retention deletion, visibility), Go s3store archivers parse the blobs.
        import hashlib, hmac, urllib.request, urllib.error, urllib.parse, datetime
        def s3c(method, path, query='', body=b''):
            u = urllib.parse.urlparse(args.s3_endpoint)
            now = datetime.datetime.now(datetime.timezone.utc)
            amz, day = now.strftime('%Y%m%dT%H%M%SZ'), now.strftime('%Y%m%d')
            ph = hashlib.sha256(body).hexdigest()
            canon_q = '&'.join(sorted(query.split('&'))) if query else ''
            canon = f'{method}\n{urllib.parse.quote(path)}\n{canon_q}\nhost:{u.netloc}\nx-amz-content-sha256:{ph}\nx-amz-date:{amz}\n\nhost;x-amz-content-sha256;x-amz-date\n{ph}'
            scope = f'{day}/us-east-1/s3/aws4_request'
            sts = f'AWS4-HMAC-SHA256\n{amz}\n{scope}\n' + hashlib.sha256(canon.encode()).hexdigest()
            k = ('AWS4' + S3_SECRET).encode()
            for part in (day, 'us-east-1', 's3', 'aws4_request'):
                k = hmac.new(k, part.encode(), hashlib.sha256).digest()
            sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
            req = urllib.request.Request(args.s3_endpoint + path + ('?' + query if query else ''), data=body or None, method=method, headers={
                'x-amz-date': amz, 'x-amz-content-sha256': ph,
                'Authorization': f'AWS4-HMAC-SHA256 Credential={S3_KEY}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}'})
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    return r.status, r.read().decode()
            except urllib.error.HTTPError as e:
                return e.code, e.read().decode()
        bkt = args.s3_bucket
        st, body = s3c('PUT', f'/{bkt}')
        record('rs3-create-bucket', st == 200, f'{st} {body}')
        rs_hist, rs_vis = f's3://{bkt}/rust-history', f's3://{bkt}/rust-visibility'
        dom_r = 'rs3-gate-' + secrets.token_hex(3)
        cli_r = lambda *a: [*cli_t, '--domain', dom_r, *a]
        # retention 0 (system.minRetentionDays=0): the run is deleted shortly after close, so the history read below
        # can only be served from the S3 archive.
        run('rs3-register-domain', cli_r('domain', 'register', '--retention', '0', '--history_archival_status', 'enabled', '--history_uri', rs_hist,
                                         '--visibility_archival_status', 'enabled', '--visibility_uri', rs_vis))
        time.sleep(12)
        d = subprocess.run(cli_r('domain', 'describe'), capture_output=True, text=True, timeout=60)
        (work / 'rs3-describe-domain.log').write_text(d.stdout + d.stderr)
        mm = re.search(r'UUID:\s*(\S+)', d.stdout)
        record('rs3-describe-domain', d.returncode == 0 and rs_hist in d.stdout and rs_vis in d.stdout and mm is not None, d.stdout + d.stderr)
        if mm:
            dom_id = mm.group(1)
            wtype, runs = 'Rs3GateType', {}
            for i in range(3):
                wid = f'rs3-wf-{secrets.token_hex(3)}'
                r = subprocess.run(cli_r('workflow', 'start', '--tl', 'rs3-gate-tl', '--wt', wtype, '--wid', wid, '--et', '600', '--dt', '10'), capture_output=True, text=True, timeout=60)
                rm = re.search(r'run Id:\s*(\S+)', r.stdout)
                record(f'rs3-start-{i}', r.returncode == 0 and rm is not None, r.stdout + r.stderr)
                if rm:
                    runs[wid] = rm.group(1)
                    run(f'rs3-terminate-{i}', cli_r('workflow', 'terminate', '--wid', wid, '--rid', rm.group(1), '--reason', 'rs3-gate'))
            # 1) archived objects appear in MinIO (written by Rust History)
            hist_keys, vis_keys = {}, []
            for _ in range(36):
                hist_keys = {}
                for wid, rid in runs.items():
                    pfx = urllib.parse.quote(f'rust-history/{dom_id}/history/{wid}/{rid}/', safe='')
                    st, listing = s3c('GET', f'/{bkt}', f'list-type=2&prefix={pfx}')
                    hist_keys[wid] = re.findall(r'<Key>([^<]+)</Key>', listing) if st == 200 else []
                st, listing = s3c('GET', f'/{bkt}', 'list-type=2&prefix=rust-visibility%2F')
                vis_keys = re.findall(r'<Key>([^<]+)</Key>', listing) if st == 200 else []
                if runs and all(hist_keys.values()) and all(any(f'/workflowID/{w}/closeTimeout/' in k for k in vis_keys) for w in runs) \
                        and len([k for k in vis_keys if '/workflowTypeName/' in k and '/closeTimeout/' in k]) >= len(runs):
                    break
                time.sleep(5)
            (work / 'rs3-objects.log').write_text(json.dumps({'history': hist_keys, 'visibility': vis_keys}, indent=1))
            for wid, keys in hist_keys.items():
                for kx in keys:
                    st, blob = s3c('GET', f'/{bkt}/{kx}')
                    (work / f'rs3-blob-{wid}-{kx.rsplit("/", 1)[-1]}.json').write_text(blob)
            record('rs3-rust-wrote-history-blobs', bool(runs) and all(hist_keys.values()), json.dumps(hist_keys)[:500])
            # retention 0 races the close transfer task against the delete timer (same in Go): a run deleted before its
            # CloseExecutionTask is processed gets no visibility archive. Require visibility for >= 2 of the runs.
            vis_runs = {w: r_ for w, r_ in runs.items() if any(f'/workflowID/{w}/closeTimeout/' in k for k in vis_keys)}
            record('rs3-rust-wrote-visibility-records', len(vis_runs) >= 2 and len(vis_keys) >= 4 * len(vis_runs), f'{sorted(vis_runs)}\n' + '\n'.join(vis_keys[:10]))
            # 2) wait for retention deletion (describe fails once the run left persistence)
            gone = {}
            for wid, rid in runs.items():
                for _ in range(40):
                    r = subprocess.run(cli_r('workflow', 'describe', '--wid', wid, '--rid', rid), capture_output=True, text=True, timeout=60)
                    if r.returncode != 0:
                        gone[wid] = True
                        break
                    time.sleep(5)
            record('rs3-retention-deleted-from-persistence', len(gone) == len(runs) > 0, str(gone))
            # 3) Frontend GetWorkflowExecutionHistory served from the archive (tchannel + grpc)
            for tag, cli in (('tchannel', cli_t), ('grpc', cli_g)):
                for wid, rid in runs.items():
                    out_f = work / f'rs3-history-{tag}-{wid}.json'
                    r = subprocess.run([*cli, '--domain', dom_r, 'workflow', 'show', '--wid', wid, '--rid', rid, '--output_filename', str(out_f)], capture_output=True, text=True, timeout=60)
                    exported = out_f.read_text() if out_f.exists() else ''
                    record(f'rs3-frontend-archived-history-{tag}-{wid}', 'WorkflowExecutionStarted' in exported and 'WorkflowExecutionTerminated' in exported, exported[-500:] + r.stdout + r.stderr)
            # 4) ListArchivedWorkflowExecutions through Frontend
            for tag, cli in (('tchannel', cli_t), ('grpc', cli_g)):
                found, out = False, ''
                for _ in range(12):
                    r = subprocess.run([*cli, '--domain', dom_r, 'workflow', 'listarchived', '--query', f"WorkflowTypeName = '{wtype}'", '--all'], capture_output=True, text=True, timeout=60)
                    out = r.stdout + r.stderr
                    if r.returncode == 0 and all(w in out for w in vis_runs):
                        found = True
                        break
                    time.sleep(5)
                (work / f'rs3-listarchived-{tag}.log').write_text(out)
                record(f'rs3-frontend-list-archived-{tag}', found, out)
            # 5) Go s3store archivers parse the Rust-written blobs
            if args.s3_reader:
                rd = os.path.abspath(args.s3_reader)
                for wid, rid in runs.items():
                    r = subprocess.run([rd, 'history', args.s3_endpoint, rs_hist, dom_id, wid, rid], capture_output=True, text=True, timeout=60)
                    (work / f'rs3-go-reader-history-{wid}.log').write_text(r.stdout + r.stderr)
                    record(f'rs3-go-reads-rust-history-{wid}', r.returncode == 0 and 'WorkflowExecutionStarted' in r.stdout and 'WorkflowExecutionTerminated' in r.stdout, r.stdout + r.stderr)
                r = subprocess.run([rd, 'visibility', args.s3_endpoint, rs_vis, dom_id, f"WorkflowTypeName = '{wtype}'"], capture_output=True, text=True, timeout=60)
                (work / 'rs3-go-reader-visibility.log').write_text(r.stdout + r.stderr)
                record('rs3-go-reads-rust-visibility', r.returncode == 0 and all(w in r.stdout for w in vis_runs), r.stdout + r.stderr)
        if args.gcs_endpoint:
            # ---- Rust History GCS (gstorage) archival against fake-gcs-server: Rust History archives at close, retention 0
            # deletes the run, Rust Frontend serves history and visibility from the archive.
            def gcs_rc(method, path, body=b''):
                rq = urllib.request.Request(args.gcs_endpoint + path, data=body or None, method=method, headers={'Content-Type': 'application/json'})
                try:
                    with urllib.request.urlopen(rq, timeout=30) as rr:
                        return rr.status, rr.read().decode()
                except urllib.error.HTTPError as e:
                    return e.code, e.read().decode()
            gb = args.gcs_bucket
            st, body = gcs_rc('POST', '/storage/v1/b?project=cadence-gate', json.dumps({'name': gb}).encode())
            record('rgcs-create-bucket', st == 200, f'{st} {body}')
            rg_hist, rg_vis = f'gs://{gb}/rust-history', f'gs://{gb}/rust-visibility'
            dom_rg = 'rgcs-gate-' + secrets.token_hex(3)
            cli_rg = lambda *a: [*cli_t, '--domain', dom_rg, *a]
            run('rgcs-register-domain', cli_rg('domain', 'register', '--retention', '0', '--history_archival_status', 'enabled', '--history_uri', rg_hist,
                                               '--visibility_archival_status', 'enabled', '--visibility_uri', rg_vis))
            time.sleep(12)
            d = subprocess.run(cli_rg('domain', 'describe'), capture_output=True, text=True, timeout=60)
            (work / 'rgcs-describe-domain.log').write_text(d.stdout + d.stderr)
            record('rgcs-describe-domain', d.returncode == 0 and rg_hist in d.stdout and rg_vis in d.stdout, d.stdout + d.stderr)
            gruns = {}
            for i in range(3):
                wid = f'rgcs-wf-{secrets.token_hex(3)}'
                r = subprocess.run(cli_rg('workflow', 'start', '--tl', 'rgcs-gate-tl', '--wt', 'RgcsGateType', '--wid', wid, '--et', '600', '--dt', '10'), capture_output=True, text=True, timeout=60)
                rm = re.search(r'run Id:\s*(\S+)', r.stdout)
                record(f'rgcs-start-{i}', r.returncode == 0 and rm is not None, r.stdout + r.stderr)
                if rm:
                    gruns[wid] = rm.group(1)
                    run(f'rgcs-terminate-{i}', cli_rg('workflow', 'terminate', '--wid', wid, '--rid', rm.group(1), '--reason', 'rgcs-gate'))
            hnames, vnames = [], []
            for _ in range(36):
                st, listing = gcs_rc('GET', f'/storage/v1/b/{gb}/o?prefix=' + urllib.parse.quote('rust-history/', safe=''))
                hnames = [o['name'] for o in json.loads(listing).get('items', [])] if st == 200 else []
                st, listing = gcs_rc('GET', f'/storage/v1/b/{gb}/o?prefix=' + urllib.parse.quote('rust-visibility/', safe=''))
                vnames = [o['name'] for o in json.loads(listing).get('items', [])] if st == 200 else []
                if len(hnames) >= len(gruns) > 0 and len(vnames) >= 2:
                    break
                time.sleep(5)
            (work / 'rgcs-objects.log').write_text(json.dumps({'history': hnames, 'visibility': vnames}, indent=1))
            record('rgcs-rust-wrote-history-objects', len(gruns) > 0 and len(hnames) >= len(gruns), '\n'.join(hnames[:10]))
            record('rgcs-rust-wrote-visibility-objects', len(vnames) >= 2, '\n'.join(vnames[:10]))
            gone_g = {}
            for wid, rid in gruns.items():
                for _ in range(40):
                    r = subprocess.run(cli_rg('workflow', 'describe', '--wid', wid, '--rid', rid), capture_output=True, text=True, timeout=60)
                    if r.returncode != 0:
                        gone_g[wid] = True
                        break
                    time.sleep(5)
            record('rgcs-retention-deleted-from-persistence', len(gone_g) == len(gruns) > 0, str(gone_g))
            for tag, cli in (('tchannel', cli_t), ('grpc', cli_g)):
                for wid, rid in gruns.items():
                    out_f = work / f'rgcs-history-{tag}-{wid}.json'
                    r = subprocess.run([*cli, '--domain', dom_rg, 'workflow', 'show', '--wid', wid, '--rid', rid, '--output_filename', str(out_f)], capture_output=True, text=True, timeout=60)
                    exported = out_f.read_text() if out_f.exists() else ''
                    record(f'rgcs-frontend-archived-history-{tag}-{wid}', 'WorkflowExecutionStarted' in exported and 'WorkflowExecutionTerminated' in exported, exported[-500:] + r.stdout + r.stderr)
        raise SystemExit(0)
    dom_t, dom_g = 'fe-gate-t-' + secrets.token_hex(3), 'fe-gate-g-' + secrets.token_hex(3)
    run('cli-register-domain-tchannel', [*cli_t, '--domain', dom_t, 'domain', 'register', '--retention', '1'])
    run('cli-register-domain-grpc', [*cli_g, '--domain', dom_g, 'domain', 'register', '--retention', '1'])
    dom_a = dom_n = None
    if args.kafka_broker:
        dom_a, dom_n = 'fe-gate-async-' + secrets.token_hex(3), 'fe-gate-noasync-' + secrets.token_hex(3)
        run('cli-register-domain-async', [*cli_t, '--domain', dom_a, 'domain', 'register', '--retention', '1'])
        run('cli-register-domain-noasync', [*cli_t, '--domain', dom_n, 'domain', 'register', '--retention', '1'])
        cfg = json.dumps({'Enabled': True, 'PredefinedQueueName': ASYNC_QUEUE})
        time.sleep(2)  # Go UpdateAsyncWorkflowConfiguraton honours frontend.failoverCoolDown (1s in dev config)
        ok = run('cli-admin-async-config-update-grpc', [*cli_g, '--domain', dom_a, 'admin', 'async-wf-queue', 'update', '--json', cfg])
        if not ok:
            run('cli-admin-async-config-update-tchannel', [*cli_t, '--domain', dom_a, 'admin', 'async-wf-queue', 'update', '--json', cfg])
        run('cli-admin-async-config-get', [*cli_g, '--domain', dom_a, 'admin', 'async-wf-queue', 'get'])
    time.sleep(12)  # domain cache refresh in Go History/Worker
    run('cli-describe-domain-tchannel', [*cli_t, '--domain', dom_t, 'domain', 'describe'])
    run('cli-describe-domain-grpc', [*cli_g, '--domain', dom_g, 'domain', 'describe'])
    if plugin in ('mysql', 'postgres'):
        group = 'gate-drain-' + secrets.token_hex(4)
        admin = ['admin', 'isolation-groups']
        if run('isolation-groups-update-global', [*cli_g, *admin, 'update-global', '--set-drains', group]):
            time.sleep(isolation_poll_seconds + 1)
            # A separate CLI process for each read opens a fresh Frontend connection.
            for transport, cli in [('grpc', cli_g), ('tchannel', cli_t)]:
                result = subprocess.run([*cli, *admin, 'get-global', '--format', 'json'],
                                        capture_output=True, text=True, timeout=60)
                expected = [{'Name': group, 'State': 2}]
                try:
                    actual = json.loads(result.stdout)
                except ValueError:
                    actual = None
                record(f'isolation-groups-get-global-{transport}',
                       result.returncode == 0 and actual == expected,
                       result.stdout + result.stderr)
    dump_domain_rows('before-sdk')
    _want = 'false' if args.rust_outbound == 'tchannel' else 'true'
    _cfgs = {f: (work / f).read_text() for f in ('dynamic-config.yaml', 'rust-dynamic-config.yaml')}
    record(f'outbound-transport-{args.rust_outbound}-configured',
           all(f'system.enableGRPCOutbound:\n  - value: {_want}' in t or (_want == 'true' and 'enableGRPCOutbound:\n  - value: false' not in t) for t in _cfgs.values())
           and (args.rust_outbound != 'tchannel' or all('system.enableGRPCOutbound:\n  - value: false' in t for t in _cfgs.values())))
    _fe_log = (work / 'rust-frontend.log').read_text(errors='replace')
    _label = 'Tchannel' if args.rust_outbound == 'tchannel' else 'Grpc'
    record(f'rust-frontend-outbound-runtime-{args.rust_outbound}',
           f'outbound transport to History/Matching: {_label} ' in _fe_log)
    record_services_alive('before-sdk')
    if verify_go_history_owners:
        go_history_paths = [args.go_server, *(f'/proc/{procs[name].pid}/exe'
                            for name in (history_name, history2_name))]
        hashes = [subprocess.check_output(['sha256sum', str(path)], text=True)
                  for path in go_history_paths]
        (work / 'go-history-live-before.sha256').write_text(''.join(hashes))
        record('go-history-original-binaries', len({line.split()[0] for line in hashes}) == 1)
        wait_history_owners('before-kill', ['HISTORY_PORT', 'HISTORY2_PORT'])
    marks = work / 'marks'; marks.mkdir(exist_ok=True)
    env = {**os.environ, **({'FE_CHURN': '1'} if args.two_history else {}), 'FE_TCHANNEL': f'127.0.0.1:{ports["FRONTEND_PORT"]}', 'FE_DOMAIN': dom_t, 'FE_MARK_DIR': str(marks), 'FE_CLI': str(args.go_cli), 'FE_GRPC': f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}'}
    drv = subprocess.Popen([str(args.driver)], cwd=work, stdout=(work / 'sdk.log').open('w'), stderr=subprocess.STDOUT, env=env, start_new_session=True)
    procs['sdk-driver'] = drv
    sdk_deadline = time.monotonic() + args.sdk_timeout_seconds
    restarted = False
    churned = False
    while drv.poll() is None:
        if (marks / 'history-churn-request').exists() and not churned:
            churned = True
            victim = procs[history2_name]
            kill(history2_name)
            record(f'{history2_name}-killed', victim.returncode == -signal.SIGKILL)
            time.sleep(20)  # shard ownership moves to the surviving host while SDK traffic continues
            if verify_go_history_owners:
                wait_history_owners('survivor', ['HISTORY_PORT'])
            record(f'{history_name}-alive-during-churn', procs[history_name].poll() is None)
            record('rust-frontend-alive-during-churn', procs['rust-frontend'].poll() is None)
            start(history2_name, history2_cmd())
            ok = wait_port(ports['HISTORY2_PORT_GRPC'], 240, history2_name)
            record(f'{history2_name}-restarted-listening', ok)
            time.sleep(30)  # ring reconvergence, shards move back
            if verify_go_history_owners and ok:
                restarted_pid = procs[history2_name].pid
                runtime_hash = subprocess.check_output(['sha256sum', f'/proc/{restarted_pid}/exe'], text=True)
                (work / 'go-history-live-restarted.sha256').write_text(runtime_hash)
                record('go-history-restarted-original-binary',
                       restarted_pid != victim.pid and runtime_hash.split()[0] == hashes[0].split()[0])
                wait_history_owners('after-restart', ['HISTORY_PORT', 'HISTORY2_PORT'])
            (marks / 'history-churn-done').write_text('x')
        if time.monotonic() >= sdk_deadline:
            record('sdk-driver-timeout', False, f'exceeded {args.sdk_timeout_seconds}s wall-clock limit')
            kill('sdk-driver')
            break
        if (marks / 'restart-request').exists() and not restarted:
            restarted = True
            kill('rust-frontend')
            record('rust-frontend-killed', True)
            time.sleep(3)
            start('rust-frontend', rust_frontend(), env=frontend_env)
            ok = wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend') and wait_port(ports['FRONTEND_PORT_GRPC'], 10, 'rust-frontend')
            record('rust-frontend-restarted-listening', ok)
            time.sleep(15)
            (marks / 'restart-done').write_text('x')
        time.sleep(1)
    dump_domain_rows('after-sdk')
    for line in (work / 'sdk.log').read_text().splitlines():
        m = re.match(r'STEP (\S+) (ok|FAIL)\s*(.*)', line)
        if m:
            record('sdk-' + m.group(1), m.group(2) == 'ok', m.group(3))
    print('SDK LOG TAIL\n' + '\n'.join((work / 'sdk.log').read_text().splitlines()[-40:]), flush=True)
    record('sdk-driver-exit', drv.returncode == 0, f'exit={drv.returncode}')
    record_services_alive('after-sdk')
    # ---- metrics parity: scrape Rust Frontend Prometheus, compare names/tags with Go's metered wrapper
    # (go/service/frontend/wrappers/metered: scope tagged operation=<Scope>+domain; cadence_requests,
    # cadence_latency timer, cadence_latency_ns histogram, cadence_errors* counters).
    run('metrics-probe-start', [*cli_g, '--domain', dom_t, 'workflow', 'start', '--tl', 'metrics-probe-tl', '--wt', 'MetricsProbe', '--wid', 'metrics-probe-' + secrets.token_hex(3), '--et', '60', '--dt', '10'])
    try:
        import http.client
        import urllib.error
        import urllib.request

        for attempt in range(3):
            try:
                with urllib.request.urlopen(f'http://127.0.0.1:{prom_port}/metrics', timeout=3) as response:
                    body = response.read().decode()
                break
            except urllib.error.HTTPError:
                raise
            except (urllib.error.URLError, ConnectionError, TimeoutError, http.client.IncompleteRead) as error:
                if attempt == 2:
                    raise
                print(f'Metrics scrape attempt {attempt + 1} failed: {error!r}', flush=True)
                time.sleep(0.5)
        (work / 'frontend-metrics.prom').write_text(body)
        def has(prefix, *must):
            return any(l.startswith(prefix) and all(m in l for m in must) for l in body.splitlines())
        dom = 'domain="' + dom_t.replace('-', '_') + '"'  # Prometheus label values keep tally's sanitised form
        for nm, pre, must in [
            ('requests-start', 'cadence_requests', ('operation="StartWorkflowExecution"', dom)),
            ('requests-poll-decision', 'cadence_requests', ('operation="PollForDecisionTask"', dom)),
            ('latency-start', 'cadence_latency', ('operation="StartWorkflowExecution"', dom)),
            ('latency-ns-start', 'cadence_latency_ns', ('operation="StartWorkflowExecution"', dom)),
        ]:
            record('metrics-' + nm, has(pre, *must), '' if has(pre, *must) else f'want domain {dom_t}; ' + ' | '.join(l[:200] for l in body.splitlines() if l.startswith(pre) and 'operation="' + must[0].split('"')[1] + '"' in l)[:1500] + f' || names={sorted({l.split("{")[0].split(" ")[0] for l in body.splitlines() if l and l[0] != "#"})[:40]}')
    except Exception as e:
        record('metrics-scrape', False, repr(e))
    if args.kafka_broker:
        amarks = work / 'async-marks'; amarks.mkdir(exist_ok=True)
        aenv = {**env, 'FE_MODE': 'async', 'FE_DOMAIN': dom_a, 'FE_DOMAIN_NOASYNC': dom_n, 'FE_MARK_DIR': str(amarks)}
        adrv = subprocess.Popen([str(args.driver)], cwd=work, stdout=(work / 'sdk-async.log').open('w'), stderr=subprocess.STDOUT, env=aenv, start_new_session=True)
        procs['sdk-async-driver'] = adrv
        adeadline = time.monotonic() + 900
        done_down = done_up = done_fe = False
        while adrv.poll() is None:
            if time.monotonic() >= adeadline:
                record('sdk-async-driver-timeout', False, 'exceeded 900s')
                kill('sdk-async-driver')
                break
            if (amarks / 'broker-down-request').exists() and not done_down:
                done_down = True
                r = subprocess.run(['docker', 'stop', '-t', '5', args.kafka_container], capture_output=True, text=True)
                record('kafka-broker-stopped', r.returncode == 0, r.stdout + r.stderr)
                (amarks / 'broker-down-done').write_text('x')
            if (amarks / 'frontend-restart-request').exists() and not done_fe:
                done_fe = True
                kill('rust-frontend')
                record('async-rust-frontend-killed', True)
                time.sleep(3)
                start('rust-frontend', rust_frontend(), env=frontend_env)
                ok = wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend') and wait_port(ports['FRONTEND_PORT_GRPC'], 10, 'rust-frontend')
                record('async-rust-frontend-restarted-listening', ok)
                time.sleep(15)
                (amarks / 'frontend-restart-done').write_text('x')
            if (amarks / 'broker-up-request').exists() and not done_up:
                done_up = True
                r = subprocess.run(['docker', 'start', args.kafka_container], capture_output=True, text=True)
                broker_port = args.kafka_broker.rsplit(':', 1)[1]
                ok = r.returncode == 0 and wait_port(broker_port, 120)
                record('kafka-broker-restarted', ok, r.stdout + r.stderr)
                time.sleep(20)  # KRaft leader election / group coordinator
                (amarks / 'broker-up-done').write_text('x')
            time.sleep(1)
        for line in (work / 'sdk-async.log').read_text().splitlines():
            m = re.match(r'STEP (\S+) (ok|FAIL)\s*(.*)', line)
            if m:
                record('sdk-' + m.group(1), m.group(2) == 'ok', m.group(3))
        print('ASYNC SDK LOG TAIL\n' + '\n'.join((work / 'sdk-async.log').read_text().splitlines()[-40:]), flush=True)
        # Diagnostics for async message loss: the Go consumer retries the Frontend call for only 15s
        # (CreateFrontendServiceRetryPolicy) and then Nacks the message to the DLQ.
        try:
            wl = (work / f'{worker_name}.log').read_text(errors='replace').splitlines()
            hits = [l for l in wl if 'Failed to process message' in l or 'nack message' in l or 'fe-restart' in l and ('rror' in l or 'arn' in l)]
            print('ASYNC CONSUMER FAILURE LINES (%d)\n' % len(hits) + '\n'.join(h[:600] for h in hits[:40]), flush=True)
        except Exception as e:
            print(f'ASYNC CONSUMER DIAG unavailable: {e}', flush=True)
        record('sdk-async-driver-exit', adrv.returncode == 0, f'exit={adrv.returncode}')
        record_services_alive('after-async-sdk')
    if args.es_url:
        # ---- advanced visibility phase: real Elasticsearch, Go indexer (Kafka) in the Go Worker, Rust Frontend reads
        import urllib.request
        def es_get(path):
            return urllib.request.urlopen(args.es_url + path, timeout=30).read().decode()
        dom_es = 'fe-gate-es-' + secrets.token_hex(3)
        run('cli-register-domain-es', [*cli_t, '--domain', dom_es, 'domain', 'register', '--retention', '1'])
        time.sleep(3)
        es_key = 'GateAdded' + secrets.token_hex(2)
        for tname, base in (('grpc', cli_g),):
            r = subprocess.run([*base, 'admin', 'cluster', 'add-search-attr', '--search_attr_key', es_key, '--search_attr_type', '1'],
                               input='y\n', capture_output=True, text=True, timeout=60)
            (work / f'cli-add-search-attr-{tname}.log').write_text(r.stdout + r.stderr)
            record(f'cli-add-search-attr-{tname}', r.returncode == 0, r.stdout + r.stderr)
        try:
            mapping = es_get(f'/{args.es_index}/_mapping')
            (work / 'es-mapping.json').write_text(mapping)
            record('es-mapping-has-added-attribute', ('Attr' in mapping and es_key in mapping), mapping[:1500])
        except Exception as e:
            record('es-mapping-has-added-attribute', False, repr(e))
        emarks = work / 'es-marks'; emarks.mkdir(exist_ok=True)
        eenv = {**env, 'FE_MODE': 'es', 'FE_DOMAIN': dom_es, 'FE_ES_KEY': es_key, 'FE_MARK_DIR': str(emarks)}
        edrv = subprocess.Popen([str(args.driver)], cwd=work, stdout=(work / 'sdk-es.log').open('w'), stderr=subprocess.STDOUT, env=eenv, start_new_session=True)
        procs['sdk-es-driver'] = edrv
        try:
            edrv.wait(timeout=900)
        except subprocess.TimeoutExpired:
            record('sdk-es-driver-timeout', False, 'exceeded 900s')
            kill('sdk-es-driver')
        for line in (work / 'sdk-es.log').read_text().splitlines():
            m = re.match(r'STEP (\S+) (ok|FAIL)\s*(.*)', line)
            if m:
                record('sdk-' + m.group(1), m.group(2) == 'ok', m.group(3))
        print('ES SDK LOG TAIL\n' + '\n'.join((work / 'sdk-es.log').read_text().splitlines()[-40:]), flush=True)
        record('sdk-es-driver-exit', edrv.returncode == 0, f'exit={edrv.returncode}')
        try:
            docs = es_get(f'/{args.es_index}/_count')
            (work / 'es-doc-count.json').write_text(docs)
            record('es-index-has-documents', json.loads(docs).get('count', 0) >= 2, docs)
        except Exception as e:
            record('es-index-has-documents', False, repr(e))
        record_services_alive('after-es-sdk')
        if args.es_container:
            # ---- ES restart resilience: visibility reads error while ES is down and recover after it is back.
            probes = {'list': [*cli_t, '--domain', dom_es, 'workflow', 'list', '--open'],
                      'count': [*cli_t, '--domain', dom_es, 'workflow', 'count'],
                      'scan': [*cli_t, '--domain', dom_es, 'workflow', 'scan'],
                      'list-grpc': [*cli_g, '--domain', dom_es, 'workflow', 'list', '--open']}
            def probe(n):
                r = subprocess.run(probes[n], capture_output=True, text=True, timeout=90)
                return r.returncode == 0, (r.stdout + r.stderr).strip()
            for n in probes:
                ok, out = probe(n)
                record(f'es-restart-before-{n}', ok, out[:300])
            r = subprocess.run(['docker', 'stop', '--time', '5', args.es_container], capture_output=True, text=True, timeout=120)
            record('es-restart-stop', r.returncode == 0, r.stdout + r.stderr)
            for n in probes:
                ok, out = probe(n)
                (work / f'es-restart-down-{n}.log').write_text(out)
                record(f'es-restart-down-{n}-errors', not ok, out[:300])
            record_services_alive('es-down')
            r = subprocess.run(['docker', 'start', args.es_container], capture_output=True, text=True, timeout=120)
            record('es-restart-start', r.returncode == 0, r.stdout + r.stderr)
            healthy = False
            for _ in range(60):
                try:
                    es_get('/_cluster/health?wait_for_status=yellow&timeout=5s'); healthy = True; break
                except Exception:
                    time.sleep(5)
            record('es-restart-healthy', healthy, '')
            for n in probes:
                ok, out = False, ''
                for _ in range(24):
                    ok, out = probe(n)
                    if ok: break
                    time.sleep(5)
                (work / f'es-restart-after-{n}.log').write_text(out)
                record(f'es-restart-after-{n}-recovers', ok, out[:300])
            try:
                cnt = json.loads(es_get(f'/{args.es_index}/_count')).get('count', 0)
                record('es-restart-data-retained', cnt >= 2, str(cnt))
            except Exception as e:
                record('es-restart-data-retained', False, repr(e))
            record_services_alive('after-es-restart')
    run('cli-list-workflows-grpc', [*cli_g, '--domain', dom_t, 'workflow', 'list', '--open'])
    run('cli-list-workflows-tchannel', [*cli_t, '--domain', dom_t, 'workflow', 'list', '--open'])
    # ---- admin probe: ReapplyEvents / GetCrossClusterTasks via Rust Frontend (Go History behind it)
    try:
        pr = subprocess.run([sys.executable, str(Path(__file__).resolve().parent / 'admin_probe.py'), f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', dom_t,
                             str(Path(__file__).resolve().parents[3] / 'go' / 'idls' / 'proto'), str(work)], capture_output=True, text=True, timeout=240,
                            env={**os.environ, 'ADMIN_PROBE_DB': plugin, 'ADMIN_PROBE_BATCH': '1' if args.es_url else '0'})
        (work / 'admin-probe.log').write_text(pr.stdout + pr.stderr)
        for line in pr.stdout.splitlines():
            try:
                item = json.loads(line)
            except ValueError:
                continue
            record('admin-probe-' + item['name'], item['ok'], item['detail'])
        if pr.returncode != 0 and not any(l.startswith('{') for l in pr.stdout.splitlines()):
            record('admin-probe-run', False, pr.stdout + pr.stderr)
    except Exception as e:
        record('admin-probe-run', False, repr(e))
    # ---- History admin APIs through the Go CLI (only meaningful with Rust History)
    if args.rust_history_binary:
        try:
            adm_wid = 'admin-gate-' + secrets.token_hex(3)
            run('admin-gate-start-wf', [*cli_g, '--domain', dom_t, 'workflow', 'start', '--tl', 'admin-gate-tl', '--wt', 'AdminGate', '--wid', adm_wid, '--et', '600', '--dt', '10'])
            pr = subprocess.run([sys.executable, str(Path(__file__).resolve().parent / 'history_admin_cli.py'), str(args.go_cli),
                                 f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["FRONTEND_PORT"]}', dom_t, 'cluster0', adm_wid, str(work)],
                                capture_output=True, text=True, timeout=900)
            (work / 'history-admin-cli.log').write_text(pr.stdout + pr.stderr)
            for line in pr.stdout.splitlines():
                try:
                    item = json.loads(line)
                except ValueError:
                    continue
                record('history-admin-' + item['name'], item['ok'], item['detail'])
            if not any(l.startswith('{') for l in pr.stdout.splitlines()):
                record('history-admin-run', False, pr.stdout + pr.stderr)
            time.sleep(5)
        except Exception as e:
            record('history-admin-run', False, repr(e))
    # ---- history scenarios phase: retry/cron timeout, strong idempotency, retention-0 archival, bad-binary auto-reset
    dom_sc = 'fe-gate-scen-' + secrets.token_hex(3)
    scen_hist_uri, scen_vis_uri = f'file://{work / "scen-history-archive"}', f'file://{work / "scen-visibility-archive"}'
    ok_sc = run('scen-register-archival-domain', [*cli_t, '--domain', dom_sc, 'domain', 'register', '--retention', '0',
        '--history_archival_status', 'enabled', '--history_uri', scen_hist_uri,
        '--visibility_archival_status', 'disabled'])
    time.sleep(12)  # domain cache refresh in Go History/Worker
    senv = {**env, 'FE_MODE': 'scen', 'FE_DOMAIN_ARCH': dom_sc if ok_sc else '', 'FE_ARCH_DIR': str(work / 'scen-history-archive')}
    sdrv = subprocess.Popen([str(args.driver)], cwd=work, stdout=(work / 'sdk-scen.log').open('w'), stderr=subprocess.STDOUT, env=senv, start_new_session=True)
    procs['sdk-scen-driver'] = sdrv
    try:
        sdrv.wait(timeout=1500)
    except subprocess.TimeoutExpired:
        record('sdk-scen-driver-timeout', False, 'exceeded 1500s')
        kill('sdk-scen-driver')
    for line in (work / 'sdk-scen.log').read_text().splitlines():
        m = re.match(r'STEP (\S+) (ok|FAIL)\s*(.*)', line)
        if m:
            record('sdk-' + m.group(1), m.group(2) == 'ok', m.group(3))
    print('SCEN SDK LOG TAIL\n' + '\n'.join((work / 'sdk-scen.log').read_text().splitlines()[-40:]), flush=True)
    record('sdk-scen-driver-exit', sdrv.returncode == 0, f'exit={sdrv.returncode}')
    record_services_alive('after-scen-sdk')
    # ---- recovery phase: kill all History hosts / restart the DB / kill the primary host with in-flight
    # timers, activities, activity timeouts, signals and a started decision; every SDK workflow must still complete.
    if args.rust_history_binary:
        db_container = os.environ.get(prefix + '_DOCKER_CONTAINER')
        rounds = ['killall'] + (['dbrestart'] if db_container else []) + (['killprimary'] if args.two_history else [])
        if args.all_rust_recovery:
            rounds += ['matching', 'frontend']
        dom_rc = 'fe-gate-recover-' + secrets.token_hex(3)
        run('recover-register-domain', [*cli_t, '--domain', dom_rc, 'domain', 'register', '--retention', '1'])
        time.sleep(12)  # domain cache refresh
        rmarks = work / 'recover-marks'; rmarks.mkdir(exist_ok=True)
        renv = {**env, 'FE_MODE': 'recover', 'FE_DOMAIN': dom_rc, 'FE_MARK_DIR': str(rmarks), 'FE_RECOVER_ROUNDS': ','.join(rounds)}
        rdrv = subprocess.Popen([str(args.driver)], cwd=work, stdout=(work / 'sdk-recover.log').open('w'), stderr=subprocess.STDOUT, env=renv, start_new_session=True)
        procs['sdk-recover-driver'] = rdrv
        rdeadline = time.monotonic() + 2400
        def start_history(name, cmd):
            start(name, cmd)
            return wait_port(ports['HISTORY_PORT_GRPC' if name == history_name else 'HISTORY2_PORT_GRPC'], 240, name)
        def db_ready():
            for _ in range(90):
                if plugin == 'mysql':
                    q = ['docker', 'exec', db_container, 'mysql', '-uroot', f'-p{my_pass}', '-h127.0.0.1', '-e', 'SELECT 1']
                elif plugin == 'postgres':
                    q = ['docker', 'exec', db_container, 'pg_isready', '-U', my_user]
                else:
                    q = ['docker', 'exec', db_container, 'cqlsh', '-e', 'DESCRIBE CLUSTER']
                if subprocess.run(q, capture_output=True, timeout=60).returncode == 0:
                    return True
                time.sleep(5)
            return False
        done_rounds = set()
        while rdrv.poll() is None:
            if time.monotonic() >= rdeadline:
                record('sdk-recover-driver-timeout', False, 'exceeded 2400s')
                kill('sdk-recover-driver')
                break
            for rd in rounds:
                if rd in done_rounds or not (rmarks / f'{rd}-request').exists():
                    continue
                done_rounds.add(rd)
                if rd == 'killall':
                    kill(history_name)
                    if args.two_history:
                        kill(history2_name)
                    record('recover-killall-history-killed', True)
                    time.sleep(5)
                    ok = start_history(history_name, history_cmd(work / 'rust.yaml'))
                    if args.two_history:
                        ok = start_history(history2_name, history2_cmd()) and ok
                    record('recover-killall-history-restarted-listening', ok)
                    time.sleep(30)
                elif rd in ('matching', 'frontend'):
                    name = 'rust-' + rd
                    kill(name)
                    record(f'recover-{rd}-killed', procs[name].returncode == -signal.SIGKILL)
                    time.sleep(5)
                    if rd == 'matching':
                        start(name, rust_matching())
                        ok = wait_port(ports['RUST_MATCHING_PORT_GRPC'], 240, name)
                    else:
                        start(name, rust_frontend(), env=frontend_env)
                        ok = wait_port(ports['FRONTEND_PORT_GRPC'], 240, name)
                    record(f'recover-{rd}-restarted-listening', ok)
                    time.sleep(30)
                elif rd == 'dbrestart':
                    r = subprocess.run(['docker', 'restart', '-t', '5', db_container], capture_output=True, text=True, timeout=300)
                    record('recover-dbrestart-docker-restart', r.returncode == 0, r.stdout + r.stderr)
                    record('recover-dbrestart-db-ready', db_ready())
                    time.sleep(30)  # services reconnect
                    record_services_alive('after-recover-dbrestart')
                elif rd == 'killprimary':
                    kill(history_name)
                    record('recover-killprimary-killed', True)
                    time.sleep(25)  # shards move to the surviving host
                    record(f'{history2_name}-alive-during-killprimary', procs[history2_name].poll() is None)
                    ok = start_history(history_name, history_cmd(work / 'rust.yaml'))
                    record('recover-killprimary-restarted-listening', ok)
                    time.sleep(30)
                (rmarks / f'{rd}-done').write_text('x')
            time.sleep(1)
        for line in (work / 'sdk-recover.log').read_text().splitlines():
            m = re.match(r'STEP (\S+) (ok|FAIL)\s*(.*)', line)
            if m:
                record('sdk-' + m.group(1), m.group(2) == 'ok', m.group(3))
        print('RECOVER SDK LOG TAIL\n' + '\n'.join((work / 'sdk-recover.log').read_text().splitlines()[-40:]), flush=True)
        record('sdk-recover-all-rounds-exercised', done_rounds == set(rounds), str(sorted(done_rounds)))
        record('sdk-recover-driver-exit', rdrv.returncode == 0, f'exit={rdrv.returncode}')
        record_services_alive('after-recover-sdk')
    # ---- archival phase: Go History/Worker archive (filestore), Rust Frontend registers/reads
    hist_uri, vis_uri = f'file://{work / "history-archive"}', f'file://{work / "visibility-archive"}'
    dom_ar = 'fe-gate-arch-' + secrets.token_hex(3)
    arch_flags = ['--history_archival_status', 'enabled', '--history_uri', hist_uri,
                  '--visibility_archival_status', 'enabled', '--visibility_uri', vis_uri]
    cli_ar = lambda t, *a: [*(cli_t if t else cli_g), '--domain', dom_ar, *a]
    ok_reg = run('archival-register-domain', cli_ar(True, 'domain', 'register', '--retention', '1', *arch_flags))
    if ok_reg:
        time.sleep(12)  # domain cache refresh in Go History/Worker
        d = subprocess.run(cli_ar(True, 'domain', 'describe'), capture_output=True, text=True, timeout=60)
        (work / 'archival-describe-domain.log').write_text(d.stdout + d.stderr)
        record('archival-describe-domain', d.returncode == 0 and hist_uri in d.stdout and vis_uri in d.stdout and d.stdout.count('ENABLED') >= 2, d.stdout + d.stderr)
        d = subprocess.run(cli_ar(False, 'domain', 'describe'), capture_output=True, text=True, timeout=60)
        record('archival-describe-domain-grpc', d.returncode == 0 and hist_uri in d.stdout and vis_uri in d.stdout, d.stdout + d.stderr)
        wtype = 'ArchGateType'
        arch_ids = []
        for i in range(2):
            wid = f'arch-wf-{secrets.token_hex(3)}'
            arch_ids.append(wid)
            run(f'archival-start-{i}', cli_ar(True, 'workflow', 'start', '--tl', 'arch-gate-tl', '--wt', wtype, '--wid', wid, '--et', '600', '--dt', '10'))
            run(f'archival-terminate-{i}', cli_ar(True, 'workflow', 'terminate', '--wid', wid, '--reason', 'archive-gate'))
        # Archival is asynchronous (Go worker archiver): poll the visibility archive through Rust Frontend.
        found = False
        out = ''
        end = time.monotonic() + 240
        while time.monotonic() < end and not found:
            for t in (True, False):
                r = subprocess.run(cli_ar(t, 'workflow', 'listarchived', '--query', f"WorkflowType = '{wtype}'", '--all'), capture_output=True, text=True, timeout=60)
                out = r.stdout + r.stderr
                if r.returncode == 0 and all(w in out for w in arch_ids):
                    found = True
                else:
                    found = False
                    break
            if not found:
                time.sleep(5)
        (work / 'archival-listarchived.log').write_text(out)
        record('archival-list-archived-visibility', found, out)
        r = subprocess.run(cli_ar(True, 'workflow', 'listarchived', '--query', f"WorkflowType = '{wtype}'", '--ps', '1'), input='q\n', capture_output=True, text=True, timeout=60)
        record('archival-list-archived-paged', r.returncode == 0 and any(w in r.stdout for w in arch_ids), r.stdout + r.stderr)
        # Go archives visibility at close; history is archived at retention expiry (not reachable in a gate run).
        files = sorted(str(f.relative_to(work)) for f in (work / 'visibility-archive').rglob('*') if f.is_file()) if (work / 'visibility-archive').exists() else []
        record('archival-go-visibility-wrote-archive', len(files) >= 2, str(files[:10]))
        # Domain update validation errors must match Go (state machine in Rust Frontend).
        r = subprocess.run(cli_ar(True, 'domain', 'update', '--history_uri', f'file://{work / "other-archive"}'), capture_output=True, text=True, timeout=60)
        (work / 'archival-update-uri.log').write_text(r.stdout + r.stderr)
        record('archival-update-uri-rejected', r.returncode != 0 and 'Cannot update existing archival URI' in r.stdout + r.stderr, r.stdout + r.stderr)
        r = subprocess.run(cli_ar(True, 'domain', 'update', '--history_archival_status', 'disabled'), capture_output=True, text=True, timeout=60)
        record('archival-update-disable-history', r.returncode == 0, r.stdout + r.stderr)
        r = subprocess.run(cli_ar(True, 'domain', 'describe'), capture_output=True, text=True, timeout=60)
        record('archival-describe-after-disable', r.returncode == 0 and 'HistoryArchivalStatus: DISABLED' in r.stdout and 'VisibilityArchivalStatus: ENABLED' in r.stdout and vis_uri in r.stdout, r.stdout + r.stderr)
        # Domain without archival: ListArchived must fail with Go's domain gating error.
        dom_off = 'fe-gate-noarch-' + secrets.token_hex(3)
        run('archival-register-disabled-domain', [*cli_t, '--domain', dom_off, 'domain', 'register', '--retention', '1',
            '--history_archival_status', 'disabled', '--visibility_archival_status', 'disabled'])
        time.sleep(3)
        r = subprocess.run([*cli_t, '--domain', dom_off, 'workflow', 'listarchived', '--query', "WorkflowType = 'x'"], capture_output=True, text=True, timeout=60)
        record('archival-list-archived-domain-not-configured', r.returncode != 0 and 'Domain is not configured for visibility archival' in r.stdout + r.stderr, r.stdout + r.stderr)
        # Invalid status flag handled client-side by Go CLI; invalid cluster-state errors come from the frontend above.
    # ---- S3 archival phase (MinIO): Go History/Worker archive to s3store, Rust Frontend reads/validates
    if args.s3_endpoint:
        import hashlib, hmac, urllib.request, urllib.error, urllib.parse, datetime, uuid
        def s3_call(method, path, query='', body=b''):
            u = urllib.parse.urlparse(args.s3_endpoint)
            now = datetime.datetime.now(datetime.timezone.utc)
            amz, day = now.strftime('%Y%m%dT%H%M%SZ'), now.strftime('%Y%m%d')
            ph = hashlib.sha256(body).hexdigest()
            canon_q = '&'.join(sorted(query.split('&'))) if query else ''
            hdrs = f'host:{u.netloc}\nx-amz-content-sha256:{ph}\nx-amz-date:{amz}\n'
            canon = f'{method}\n{urllib.parse.quote(path)}\n{canon_q}\n{hdrs}\nhost;x-amz-content-sha256;x-amz-date\n{ph}'
            scope = f'{day}/us-east-1/s3/aws4_request'
            sts = f'AWS4-HMAC-SHA256\n{amz}\n{scope}\n' + hashlib.sha256(canon.encode()).hexdigest()
            k = ('AWS4' + S3_SECRET).encode()
            for part in (day, 'us-east-1', 's3', 'aws4_request'):
                k = hmac.new(k, part.encode(), hashlib.sha256).digest()
            sig = hmac.new(k, sts.encode(), hashlib.sha256).hexdigest()
            req = urllib.request.Request(args.s3_endpoint + path + ('?' + query if query else ''), data=body or None, method=method, headers={
                'x-amz-date': amz, 'x-amz-content-sha256': ph,
                'Authorization': f'AWS4-HMAC-SHA256 Credential={S3_KEY}/{scope}, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature={sig}'})
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    return r.status, r.read().decode()
            except urllib.error.HTTPError as e:
                return e.code, e.read().decode()
        bucket = args.s3_bucket
        st, body = s3_call('PUT', f'/{bucket}')
        record('s3-create-bucket', st == 200, f'{st} {body}')
        s3_hist, s3_vis = f's3://{bucket}/gate-history', f's3://{bucket}/gate-visibility'
        dom_s3 = 'fe-gate-s3-' + secrets.token_hex(3)
        cli_s3 = lambda *a: [*cli_t, '--domain', dom_s3, *a]
        r = subprocess.run(cli_s3('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled',
                                  '--history_uri', f's3://no-such-bucket-{secrets.token_hex(3)}/x', '--visibility_archival_status', 'disabled'),
                           capture_output=True, text=True, timeout=60)
        (work / 's3-register-missing-bucket.log').write_text(r.stdout + r.stderr)
        record('s3-register-missing-bucket-rejected', r.returncode != 0 and 'bucket does not exist' in r.stdout + r.stderr, r.stdout + r.stderr)
        r = subprocess.run(cli_s3('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled', '--history_uri', 'gs://x/y',
                                  '--visibility_archival_status', 'disabled'), capture_output=True, text=True, timeout=60)
        (work / 's3-register-wrong-scheme.log').write_text(r.stdout + r.stderr)
        record('s3-register-gcs-uri-rejected', r.returncode != 0, r.stdout + r.stderr)
        ok_reg = run('s3-register-domain', cli_s3('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled',
                                                  '--history_uri', s3_hist, '--visibility_archival_status', 'enabled', '--visibility_uri', s3_vis))
        if ok_reg:
            time.sleep(12)  # domain cache refresh in Go History/Worker
            d = subprocess.run(cli_s3('domain', 'describe'), capture_output=True, text=True, timeout=60)
            (work / 's3-describe-domain.log').write_text(d.stdout + d.stderr)
            record('s3-describe-domain', d.returncode == 0 and s3_hist in d.stdout and s3_vis in d.stdout, d.stdout + d.stderr)
            m = re.search(r'UUID:\s*(\S+)', d.stdout)
            wtype3, ids3 = 'S3GateType', []
            for i in range(2):
                wid = f's3-wf-{secrets.token_hex(3)}'
                ids3.append(wid)
                run(f's3-start-{i}', cli_s3('workflow', 'start', '--tl', 's3-gate-tl', '--wt', wtype3, '--wid', wid, '--et', '600', '--dt', '10'))
                run(f's3-terminate-{i}', cli_s3('workflow', 'terminate', '--wid', wid, '--reason', 's3-gate'))
            found3, out3 = False, ''
            for _ in range(24):
                r = subprocess.run(cli_s3('workflow', 'listarchived', '--query', f"WorkflowTypeName = '{wtype3}'", '--all'), capture_output=True, text=True, timeout=60)
                out3 = r.stdout + r.stderr
                if r.returncode == 0 and all(w in out3 for w in ids3):
                    found3 = True
                    break
                time.sleep(5)
            (work / 's3-listarchived.log').write_text(out3)
            record('s3-list-archived-visibility', found3, out3)
            st, listing = s3_call('GET', f'/{bucket}', 'list-type=2&prefix=gate-visibility%2F')
            keys = re.findall(r'<Key>([^<]+)</Key>', listing)
            (work / 's3-visibility-objects.log').write_text('\n'.join(keys))
            record('s3-go-visibility-wrote-archive', st == 200 and len(keys) >= 2, '\n'.join(keys[:10]))
            # Archived-only history: Go archives history at retention expiry (not reachable in a gate run), so a
            # Go-format blob (header/body JSON at <path>/<domainID>/history/<wid>/<runID>/<version>/<batch>) is uploaded.
            if m:
                hwid, hrun = 's3-archived-' + secrets.token_hex(3), str(uuid.uuid4())
                ev = lambda i, t, a: {'eventId': i, 'timestamp': 1700000000000000000 + i, 'eventType': t, 'version': 0, 'taskId': i, a[0]: a[1]}
                started = ev(1, 'WorkflowExecutionStarted', ('workflowExecutionStartedEventAttributes',
                    {'workflowType': {'name': 'S3Archived'}, 'taskList': {'name': 's3-gate-tl'}, 'executionStartToCloseTimeoutSeconds': 60,
                     'taskStartToCloseTimeoutSeconds': 10, 'originalExecutionRunId': hrun, 'firstExecutionRunId': hrun,
                     'initiator': 'CronSchedule', 'attempt': 0}))
                closed = ev(2, 'WorkflowExecutionTerminated', ('workflowExecutionTerminatedEventAttributes', {'reason': 'archived-only'}))
                for idx, (events, last) in enumerate([([started], False), ([closed], True)]):
                    blob = json.dumps({'header': {'domain_name': dom_s3, 'domain_id': m.group(1), 'workflow_id': hwid, 'run_id': hrun,
                                                  'current_event_batch_version': 0, 'close_failover_version': 0, 'is_last': last},
                                       'body': [{'events': events}]}).encode()
                    st, resp = s3_call('PUT', f'/{bucket}/gate-history/{m.group(1)}/history/{hwid}/{hrun}/0/{idx}', body=blob)
                    record(f's3-upload-history-batch-{idx}', st == 200, f'{st} {resp}')
                pfx = urllib.parse.quote(f'gate-history/{m.group(1)}/history/{hwid}/{hrun}/', safe='')
                for tag, extra in (('delim', '&delimiter=%2F'), ('plain', '')):
                    st, listing = s3_call('GET', f'/{bucket}', f'list-type=2{extra}&prefix={pfx}')
                    (work / f's3-history-list-{tag}.log').write_text(f'{st}\n{listing}')
                hist_out = work / 's3-archived-history.json'
                r = subprocess.run(cli_s3('workflow', 'show', '--wid', hwid, '--rid', hrun, '--output_filename', str(hist_out)), capture_output=True, text=True, timeout=60)
                (work / 's3-show-archived.log').write_text(r.stdout + r.stderr)
                # The CLI writes the fetched history, then calls DescribeWorkflowExecution (which Go also fails for an
                # archived-only run), so success is judged on the exported events, not the exit code.
                exported = hist_out.read_text() if hist_out.exists() else ''
                record('s3-archived-only-history', 'WorkflowExecutionStarted' in exported and 'WorkflowExecutionTerminated' in exported, exported + r.stdout + r.stderr)
                hist_out_g = work / 's3-archived-history-grpc.json'
                rg = subprocess.run([*cli_g, '--domain', dom_s3, 'workflow', 'show', '--wid', hwid, '--rid', hrun, '--output_filename', str(hist_out_g)], capture_output=True, text=True, timeout=60)
                (work / 's3-show-archived-grpc.log').write_text(rg.stdout + rg.stderr)
                exported_g = hist_out_g.read_text() if hist_out_g.exists() else ''
                record('s3-archived-only-history-grpc', 'WorkflowExecutionStarted' in exported_g and 'WorkflowExecutionTerminated' in exported_g, exported_g + rg.stdout + rg.stderr)
                r = subprocess.run(cli_s3('workflow', 'show', '--wid', hwid, '--rid', str(uuid.uuid4())), capture_output=True, text=True, timeout=60)
                record('s3-archived-history-missing-run', r.returncode != 0, r.stdout + r.stderr)
            else:
                record('s3-describe-has-uuid', False, d.stdout)
    # ---- GCS archival phase (fake-gcs-server): Go History/Worker archive to gstorage, Rust Frontend reads/validates
    if args.gcs_endpoint:
        import urllib.request, urllib.error, urllib.parse, uuid
        def gcs_call(method, path, body=b'', ctype='application/json'):
            req = urllib.request.Request(args.gcs_endpoint + path, data=body or None, method=method, headers={'Content-Type': ctype})
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    return r.status, r.read().decode()
            except urllib.error.HTTPError as e:
                return e.code, e.read().decode()
        gb = args.gcs_bucket
        st, body = gcs_call('POST', '/storage/v1/b?project=cadence-gate', json.dumps({'name': gb}).encode())
        record('gcs-create-bucket', st == 200, f'{st} {body}')
        gcs_hist, gcs_vis = f'gs://{gb}/gate-history', f'gs://{gb}/gate-visibility'
        dom_g = 'fe-gate-gcs-' + secrets.token_hex(3)
        cli_gc = lambda *a: [*cli_t, '--domain', dom_g, *a]
        r = subprocess.run(cli_gc('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled',
                                  '--history_uri', f'gs://no-such-bucket-{secrets.token_hex(3)}/x', '--visibility_archival_status', 'disabled'),
                           capture_output=True, text=True, timeout=60)
        (work / 'gcs-register-missing-bucket.log').write_text(r.stdout + r.stderr)
        record('gcs-register-missing-bucket-rejected', r.returncode != 0, r.stdout + r.stderr)
        r = subprocess.run(cli_gc('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled', '--history_uri', 's3://x/y',
                                  '--visibility_archival_status', 'disabled'), capture_output=True, text=True, timeout=60)
        (work / 'gcs-register-wrong-scheme.log').write_text(r.stdout + r.stderr)
        record('gcs-register-s3-uri-rejected', r.returncode != 0, r.stdout + r.stderr)
        ok_reg = run('gcs-register-domain', cli_gc('domain', 'register', '--retention', '1', '--history_archival_status', 'enabled',
                                                   '--history_uri', gcs_hist, '--visibility_archival_status', 'enabled', '--visibility_uri', gcs_vis))
        if ok_reg:
            time.sleep(12)  # domain cache refresh in Go History/Worker
            d = subprocess.run(cli_gc('domain', 'describe'), capture_output=True, text=True, timeout=60)
            (work / 'gcs-describe-domain.log').write_text(d.stdout + d.stderr)
            record('gcs-describe-domain', d.returncode == 0 and gcs_hist in d.stdout and gcs_vis in d.stdout, d.stdout + d.stderr)
            m = re.search(r'UUID:\s*(\S+)', d.stdout)
            wtypeg, idsg = 'GcsGateType', []
            for i in range(2):
                wid = f'gcs-wf-{secrets.token_hex(3)}'
                idsg.append(wid)
                run(f'gcs-start-{i}', cli_gc('workflow', 'start', '--tl', 'gcs-gate-tl', '--wt', wtypeg, '--wid', wid, '--et', '600', '--dt', '10'))
                run(f'gcs-terminate-{i}', cli_gc('workflow', 'terminate', '--wid', wid, '--reason', 'gcs-gate'))
            foundg, outg, names = False, '', []
            for _ in range(24):
                st, listing = gcs_call('GET', f'/storage/v1/b/{gb}/o?prefix=' + urllib.parse.quote('gate-visibility/', safe=''))
                names = [o['name'] for o in json.loads(listing).get('items', [])] if st == 200 else []
                if len([n for n in names if '/close' in n]) >= 2:
                    break
                time.sleep(5)
            (work / 'gcs-visibility-objects.log').write_text('\n'.join(names))
            record('gcs-go-visibility-wrote-archive', len(names) >= 2, '\n'.join(names[:10]))
            tm = next((re.search(r'_(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)_', n) for n in names if '/close' in n), None)
            ts = tm.group(1) if tm else '1970-01-01T00:00:00Z'
            # Go gstorage queries need CloseTime/StartTime (=) and SearchPrecision; the timestamp comes from the object names.
            for _ in range(6):
                r = subprocess.run(cli_gc('workflow', 'listarchived', '--query', f"CloseTime = '{ts}' AND SearchPrecision = 'Day' AND WorkflowType = '{wtypeg}'", '--all'), capture_output=True, text=True, timeout=60)
                outg = r.stdout + r.stderr
                if r.returncode == 0 and all(w in outg for w in idsg):
                    foundg = True
                    break
                time.sleep(5)
            (work / 'gcs-listarchived.log').write_text(outg)
            record('gcs-list-archived-visibility', foundg, outg)
            # Archived-only history: Go archives history at retention expiry (not reachable here), so Go-format
            # multipart files (<fingerprint hashes>_<version>_<part>.history, JSON array of batches) are uploaded.
            if m and args.gcs_seed:
                hwid, hrun = 'gcs-archived-' + secrets.token_hex(3), str(uuid.uuid4())
                ev = lambda i, t, a: {'eventId': i, 'timestamp': 1700000000000000000 + i, 'eventType': t, 'version': 0, 'taskId': i, a[0]: a[1]}
                started = ev(1, 'WorkflowExecutionStarted', ('workflowExecutionStartedEventAttributes',
                    {'workflowType': {'name': 'GcsArchived'}, 'taskList': {'name': 'gcs-gate-tl'}, 'executionStartToCloseTimeoutSeconds': 60,
                     'taskStartToCloseTimeoutSeconds': 10, 'originalExecutionRunId': hrun, 'firstExecutionRunId': hrun,
                     'initiator': 'CronSchedule', 'attempt': 0}))
                closed = ev(2, 'WorkflowExecutionTerminated', ('workflowExecutionTerminatedEventAttributes', {'reason': 'archived-only'}))
                for part, events in enumerate([[started], [closed]]):
                    fname = subprocess.run([os.path.abspath(args.gcs_seed), m.group(1), hwid, hrun, '0', str(part)], capture_output=True, text=True, timeout=30).stdout.strip()
                    obj = urllib.parse.quote(f'gate-history/{fname}', safe='')
                    st, resp = gcs_call('POST', f'/upload/storage/v1/b/{gb}/o?uploadType=media&name={obj}', json.dumps([{'events': events}]).encode())
                    record(f'gcs-upload-history-part-{part}', st == 200 and bool(fname), f'{st} {fname} {resp}')
                hist_out = work / 'gcs-archived-history.json'
                r = subprocess.run(cli_gc('workflow', 'show', '--wid', hwid, '--rid', hrun, '--output_filename', str(hist_out)), capture_output=True, text=True, timeout=60)
                (work / 'gcs-show-archived.log').write_text(r.stdout + r.stderr)
                exported = hist_out.read_text() if hist_out.exists() else ''
                record('gcs-archived-only-history', 'WorkflowExecutionStarted' in exported and 'WorkflowExecutionTerminated' in exported, exported + r.stdout + r.stderr)
                hist_out_g = work / 'gcs-archived-history-grpc.json'
                rg = subprocess.run([*cli_g, '--domain', dom_g, 'workflow', 'show', '--wid', hwid, '--rid', hrun, '--output_filename', str(hist_out_g)], capture_output=True, text=True, timeout=60)
                (work / 'gcs-show-archived-grpc.log').write_text(rg.stdout + rg.stderr)
                exported_g = hist_out_g.read_text() if hist_out_g.exists() else ''
                record('gcs-archived-only-history-grpc', 'WorkflowExecutionStarted' in exported_g and 'WorkflowExecutionTerminated' in exported_g, exported_g + rg.stdout + rg.stderr)
                r = subprocess.run(cli_gc('workflow', 'show', '--wid', hwid, '--rid', str(uuid.uuid4())), capture_output=True, text=True, timeout=60)
                record('gcs-archived-history-missing-run', r.returncode != 0, r.stdout + r.stderr)
            else:
                record('gcs-describe-has-uuid-and-seed', False, d.stdout)
    # ---- durable dynamic config / search attribute phase (config-store insert_config on this lane)
    def dbq(stmt):
        c = os.environ.get(prefix + '_DOCKER_CONTAINER')
        if plugin == 'mysql':
            cmd = ['docker', 'exec', c, 'mysql', '-uroot', f'-p{my_pass}', '-h127.0.0.1', '-N', '-B', '-e', stmt]
        elif plugin == 'postgres':
            cmd = ['docker', 'exec', c, 'psql', '-U', my_user, '-d', 'cadence', '-At', '-c', stmt]
        else:
            cmd = ['docker', 'exec', c, 'cqlsh', '-k', cassandra_keyspace, '-e', stmt]
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        return r.stdout + r.stderr
    def versions():
        q = 'SELECT row_type, version FROM ' + ('cadence.' if plugin == 'mysql' else '') + 'cluster_config'
        out = dbq(q)
        if plugin == 'cassandra':
            return [tuple(int(x) for x in re.findall(r'-?\d+', l)[:2]) for l in out.splitlines() if re.match(r'^\s*-?\d+\s*\|\s*-?\d+\s*$', l)]
        return [tuple(int(x) for x in re.split(r'[\t|]', l)) for l in out.splitlines() if re.match(r'^-?\d+[\t|]-?\d+$', l)]
    def cli_out(name, cmd, expect=None, absent=None, timeout=60):
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
        out = r.stdout + r.stderr
        (work / f'{name}.log').write_text(out)
        ok = r.returncode == 0 and (expect is None or expect in out) and (absent is None or absent not in out)
        record(name, ok, out.strip())
        return ok
    def restart_frontend(cfg_path):
        kill('rust-frontend')
        start('rust-frontend', [str(c) if c != work / 'rust.yaml' else str(cfg_path) for c in rust_frontend()], env=frontend_env)
        return wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend') and wait_port(ports['FRONTEND_PORT_GRPC'], 10, 'rust-frontend')
    cs_cfg = rt.replace('client: filebased', 'client: configstore', 1)
    (work / 'rust-configstore.yaml').write_text(cs_cfg)
    record('dynconfig-restart-with-configstore', restart_frontend(work / 'rust-configstore.yaml'))
    time.sleep(10)
    key = 'frontend.visibilityMaxPageSize'
    admin_t = [*cli_t, 'admin', 'config']
    val = '{"Value":777,"Filters":[]}'
    cli_out('dyncfg-update', [*admin_t, 'update', '--name', key, '--value', val])
    cli_out('dyncfg-get', [*admin_t, 'get', '--name', key], expect='777')
    cli_out('dyncfg-list', [*admin_t, 'list', '--name', key], expect='777')
    vs1 = versions()
    record('dyncfg-db-row-written', len(vs1) >= 1, str(vs1))
    cli_out('dyncfg-restore', [*admin_t, 'restore', '--name', key])
    # Go GetDynamicConfig returns EntityNotExists ("unable to find key") once restored: the CLI must fail without the value.
    r = subprocess.run([*admin_t, 'get', '--name', key], capture_output=True, text=True, timeout=60)
    (work / 'dyncfg-get-after-restore.log').write_text(r.stdout + r.stderr)
    record('dyncfg-get-after-restore', r.returncode != 0 and '777' not in r.stdout + r.stderr, r.stdout + r.stderr)
    cli_out('dyncfg-list-after-restore', [*admin_t, 'list', '--name', key], absent='777')
    vs2 = versions()
    record('dyncfg-db-version-advanced', len(vs2) > len(vs1), f'{vs1} -> {vs2}')
    cli_out('dyncfg-update-again', [*admin_t, 'update', '--name', key, '--value', '{"Value":888,"Filters":[]}'])
    # Seed a second "Go-written" row at the next version (same Go thriftrw blob format) and require it to be readable.
    latest = max(versions(), key=lambda t: abs(t[1]))
    if plugin == 'mysql':
        dbq(f"INSERT INTO cadence.cluster_config (row_type, version, timestamp, data, data_encoding) SELECT row_type, version-1, NOW(6), data, data_encoding FROM cadence.cluster_config WHERE row_type={latest[0]} ORDER BY version LIMIT 1")
    elif plugin == 'postgres':
        dbq(f"INSERT INTO cluster_config (row_type, version, timestamp, data, data_encoding) SELECT row_type, version-1, now(), data, data_encoding FROM cluster_config WHERE row_type={latest[0]} ORDER BY version LIMIT 1")
    else:
        o = dbq(f'SELECT values, encoding FROM cluster_config WHERE row_type={latest[0]} AND version={latest[1]}')
        m = re.search(r'(0x[0-9a-fA-F]+)\s*\|\s*(\S+)', o)
        if m:
            dbq(f"INSERT INTO cluster_config (row_type, version, timestamp, values, encoding) VALUES ({latest[0]}, {latest[1] + 1}, toTimestamp(now()), {m.group(1)}, '{m.group(2)}')")
    vs3 = versions()
    record('dyncfg-seeded-go-row', len(vs3) == len(versions()) and len(vs3) > len(vs2), f'{vs2} -> {vs3}')
    record('dynconfig-restart-persistence', restart_frontend(work / 'rust-configstore.yaml'))
    time.sleep(10)
    cli_out('dyncfg-get-after-restart', [*admin_t, 'get', '--name', key], expect='888')
    cli_out('dyncfg-update-after-seed', [*admin_t, 'update', '--name', key, '--value', '{"Value":999,"Filters":[]}'])
    cli_out('dyncfg-get-after-seed-update', [*admin_t, 'get', '--name', key], expect='999')
    vs4 = versions()
    record('dyncfg-db-version-after-seed', len(vs4) > len(vs3), f'{vs3} -> {vs4}')
    sa = 'GateAttr' + secrets.token_hex(2)
    r = subprocess.run([*cli_t, 'admin', 'cluster', 'add-search-attr', '--search_attr_key', sa, '--search_attr_type', '2'],
                       input='y\n', capture_output=True, text=True, timeout=60)
    (work / 'add-search-attr.log').write_text(r.stdout + r.stderr)
    record('dyncfg-add-search-attr', r.returncode == 0, r.stdout + r.stderr)
    vs5 = versions()
    record('dyncfg-add-search-attr-persisted', len(vs5) > len(vs4), f'{vs4} -> {vs5}')
    record('dynconfig-restart-search-attr', restart_frontend(work / 'rust-configstore.yaml'))
    time.sleep(10)
    cli_out('dyncfg-list-search-attr-after-restart', [*admin_t, 'list'], expect=sa)
    (work / 'rust.yaml').write_text(rt)
    record('dynconfig-restart-filebased', restart_frontend(work / 'rust.yaml'))
    # Exercise the configured IPv6 listener with an actual gRPC request, not a TCP-only probe.
    ipv6_available = True
    try:
        with socket.socket(socket.AF_INET6, socket.SOCK_STREAM) as probe:
            probe.bind(('::1', 0))
    except OSError as e:
        import errno
        if e.errno in (errno.EAFNOSUPPORT, errno.EADDRNOTAVAIL, errno.EPROTONOSUPPORT):
            ipv6_available = False
            print('SKIPPED ipv6 unavailable', flush=True)
            record('cli-describe-domain-grpc-ipv6', True, 'SKIPPED ipv6 unavailable')
        else:
            raise
    if ipv6_available:
        kill('rust-frontend')
        ipv6_config = rt
        ipv6_config, n = re.subn(r'(?s)(  frontend:\n    rpc:\n.*?)(      bindOnLocalHost: true)',
                                r'\1      bindOnLocalHost: false\n      bindOnIP: "::1"', ipv6_config, count=1)
        assert n == 1, 'Frontend bind config not found'
        (work / 'rust.yaml').write_text(ipv6_config)
        start('rust-frontend', rust_frontend(), env=frontend_env)
        # CLI retries allow startup/ring convergence; any IPv6 RPC failure is fatal.
        ipv6_cli = [args.go_cli, '--address', f'[::1]:{ports["FRONTEND_PORT_GRPC"]}', '--transport', 'grpc', '--domain', dom_t, 'domain', 'describe']
        last = ''
        ok = False
        for attempt in range(30):
            r = subprocess.run(ipv6_cli, capture_output=True, text=True, timeout=20)
            last = r.stdout + r.stderr
            if r.returncode == 0:
                ok = True
                break
            if procs['rust-frontend'].poll() is not None:
                break
            time.sleep(2)
        (work / 'cli-describe-domain-grpc-ipv6.log').write_text(last)
        record('cli-describe-domain-grpc-ipv6', ok, last)

    # ---- OAuth phase: Rust Frontend with authorization.oauthAuthorizer enabled.
    # Runs after the normal phase: the Go Worker/History cannot send a JWT to the
    # Frontend, so all client calls here come from the Go CLI (--jwt) through
    # TChannel and gRPC (`cadence-authorization` header).
    import base64, hashlib
    keydir = work / 'oauth'; keydir.mkdir(exist_ok=True)
    priv, pub = keydir / 'private.pem', keydir / 'public.pem'
    subprocess.run(['openssl', 'genrsa', '-out', str(priv), '2048'], check=True, capture_output=True)
    subprocess.run(['openssl', 'rsa', '-in', str(priv), '-pubout', '-out', str(pub)], check=True, capture_output=True)
    def b64(b):
        return base64.urlsafe_b64encode(b).rstrip(b'=').decode()
    def mint(claims, key=priv):
        signing = b64(json.dumps({'alg': 'RS256', 'typ': 'JWT'}).encode()) + '.' + b64(json.dumps(claims).encode())
        sig = subprocess.run(['openssl', 'dgst', '-sha256', '-sign', str(key)], input=signing.encode(), capture_output=True, check=True).stdout
        return signing + '.' + b64(sig)
    now = int(time.time())
    t_admin = mint({'admin': True, 'iat': now, 'ttl': 600})
    t_reader = mint({'groups': 'gate-readers', 'iat': now, 'ttl': 600})
    t_expired = mint({'admin': True, 'iat': now - 7200, 'exp': now - 3600})
    other = keydir / 'other.pem'
    subprocess.run(['openssl', 'genrsa', '-out', str(other), '2048'], check=True, capture_output=True)
    t_badsig = mint({'admin': True, 'iat': now, 'ttl': 600}, other)
    oauth_cfg = (rt.rstrip('\n') + '\nauthorization:\n  oauthAuthorizer:\n    enable: true\n    maxJwtTTL: 3600\n'
                 f'    jwtCredentials:\n      algorithm: "RS256"\n      publicKey: {json.dumps(str(pub))}\n')
    (work / 'rust.yaml').write_text(oauth_cfg)
    kill('rust-frontend')
    start('rust-frontend', rust_frontend(), env=frontend_env)
    record('oauth-frontend-listening', wait_port(ports['FRONTEND_PORT'], 120, 'rust-frontend') and wait_port(ports['FRONTEND_PORT_GRPC'], 10, 'rust-frontend'))
    def cli_expect(name, cmd, ok, expect=None):
        r = subprocess.run(cmd, capture_output=True, text=True, timeout=60)
        out = r.stdout + r.stderr
        (work / f'{name}.log').write_text(out)
        good = (r.returncode == 0) == ok and (expect is None or expect in out)
        record(name, good, out.strip()[:500])
        return good
    desc = ['--domain', dom_t, 'domain', 'describe']
    for tname, base in (('tchannel', cli_t), ('grpc', cli_g)):
        cli_expect(f'oauth-{tname}-no-token-denied', [*base, *desc], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-garbage-token-denied', [*base, '--jwt', 'x.y.z', *desc], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-expired-token-denied', [*base, '--jwt', t_expired, *desc], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-wrong-key-denied', [*base, '--jwt', t_badsig, *desc], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-admin-token-allowed', [*base, '--jwt', t_admin, *desc], True)
    # Domain-group permissions: reader group on the domain.
    cli_expect('oauth-domain-update-groups', [*cli_t, '--jwt', t_admin, '--domain', dom_t, 'domain', 'update', '--domain_data', 'READ_GROUPS=gate-readers'], True)
    time.sleep(3)
    for tname, base in (('tchannel', cli_t), ('grpc', cli_g)):
        cli_expect(f'oauth-{tname}-reader-describe-allowed', [*base, '--jwt', t_reader, *desc], True)
        cli_expect(f'oauth-{tname}-reader-write-denied', [*base, '--jwt', t_reader, '--domain', dom_t, 'workflow', 'start', '--tl', 'oauth-tl', '--wt', 'OauthProbe', '--et', '60', '--dt', '10'], False, 'Request unauthorized')
    # Admin API (Go accesscontrolled.NewAdminHandler): admin claim required.
    for tname, base in (('tchannel', cli_t), ('grpc', cli_g)):
        cli_expect(f'oauth-{tname}-admin-api-no-token-denied', [*base, 'admin', 'config', 'list'], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-admin-api-expired-denied', [*base, '--jwt', t_expired, 'admin', 'config', 'list'], False, 'Request unauthorized')
        cli_expect(f'oauth-{tname}-admin-api-non-admin-denied', [*base, '--jwt', t_reader, 'admin', 'config', 'list'], False)
        cli_expect(f'oauth-{tname}-admin-api-admin-allowed', [*base, '--jwt', t_admin, 'admin', 'config', 'list'], True)

    # ---- rate limiting (frontend.rps) and rpc.http (YARPC thrift over HTTP) on a non-OAuth config
    import urllib.request, urllib.error
    http_sock = socket.socket(); http_sock.bind(('127.0.0.1', 0)); http_port = http_sock.getsockname()[1]; http_sock.close()
    (work / 'rust-dynamic-config.yaml').write_text(
        dyn + f'\nsystem.enableGRPCOutbound:\n  - value: {str(args.rust_outbound == "grpc").lower()}\n'
        'frontend.rps:\n  - value: 1\n')
    http_cfg, n = re.subn(r'(?m)^(  frontend:\n(?:.*\n)*?      grpcMaxMsgSize: \d+\n)',
                          lambda m: m.group(1) + f'      http:\n        port: {http_port}\n        procedures:\n          - "WorkflowService::GetSearchAttributes"\n', rt, count=1)
    record('ratelimit-http-config-generated', n == 1)
    (work / 'rust-ratelimit.yaml').write_text(http_cfg)
    record('ratelimit-http-restart', restart_frontend(work / 'rust-ratelimit.yaml') and wait_port(http_port, 30, 'rust-frontend'))
    time.sleep(5)
    def http_call(proc):
        req = urllib.request.Request(f'http://127.0.0.1:{http_port}/', data=b'\x00', method='POST', headers={
            'Rpc-Service': 'cadence-frontend', 'Rpc-Encoding': 'thrift', 'Rpc-Procedure': proc,
            'Rpc-Caller': 'gate', 'Content-Type': 'application/x-thrift'})
        try:
            with urllib.request.urlopen(req, timeout=20) as resp:
                return resp.status, resp.read()
        except urllib.error.HTTPError as e:
            return e.code, e.read()
    st, body = http_call('WorkflowService::GetSearchAttributes')
    record('rpc-http-allowed-procedure', st == 200, f'{st} {body[:200]!r}')
    st, body = http_call('WorkflowService::DescribeDomain')
    record('rpc-http-disallowed-procedure-rejected', st == 404, f'{st} {body[:200]!r}')
    busy = False
    outs = []
    with concurrent.futures.ThreadPoolExecutor(8) as pool:
        for _ in range(4):
            futs = [pool.submit(subprocess.run, [*cli_t, '--domain', dom_t, 'workflow', 'start', '--tl', 'rl-tl', '--wt', 'RlProbe', '--et', '60', '--dt', '10'], capture_output=True, text=True, timeout=60) for _ in range(8)]
            for f in futs:
                r = f.result()
                outs.append(r.stdout + r.stderr)
            if any('Too many outstanding requests to the cadence service' in o for o in outs):
                busy = True
                break
    record('ratelimit-frontend-rps-service-busy', busy, (outs[-1] if outs else '')[:500])

    # ---- global ratelimiter modes (Go common/quotas/global) via dynamic config
    def burst_busy(tag):
        outs, busy = [], False
        with concurrent.futures.ThreadPoolExecutor(8) as pool:
            for _ in range(4):
                futs = [pool.submit(subprocess.run, [*cli_t, '--domain', dom_t, 'workflow', 'start', '--tl', f'grl-{tag}', '--wt', 'GrlProbe', '--et', '60', '--dt', '10'], capture_output=True, text=True, timeout=60) for _ in range(8)]
                for f in futs:
                    r = f.result()
                    outs.append(r.stdout + r.stderr)
                if any('Too many outstanding requests to the cadence service' in o for o in outs):
                    busy = True
                    break
        return busy, (outs[-1] if outs else '')[:500]
    def set_grl(extra):
        base = re.sub(r'(?m)^frontend\.(globalRatelimiterMode|globalDomainrps|domainrps):\n(?:[- ].*\n?)*', '', dyn)
        (work / 'rust-dynamic-config.yaml').write_text(
            base + f'\nsystem.enableGRPCOutbound:\n  - value: {str(args.rust_outbound == "grpc").lower()}\n' + extra)
        return restart_frontend(work / 'rust-ratelimit.yaml')
    for mode, limit_key in (('global', 'frontend.globalDomainrps'), ('local-shadow-global', 'frontend.domainrps'), ('global-shadow-local', 'frontend.globalDomainrps')):
        tag = mode.replace('-', '')
        # generous limit: requests still served
        ok = set_grl(f'frontend.globalRatelimiterMode:\n  - value: {mode}\n{limit_key}:\n  - value: 100000\n')
        time.sleep(5)
        r = subprocess.run([*cli_t, '--domain', dom_t, 'workflow', 'start', '--tl', f'grl-ok-{tag}', '--wt', 'GrlProbe', '--et', '60', '--dt', '10'], capture_output=True, text=True, timeout=60)
        record(f'global-ratelimiter-{mode}-serves-requests', ok and r.returncode == 0, (r.stdout + r.stderr)[:300])
        # low limit: ServiceBusy enforced
        ok = set_grl(f'frontend.globalRatelimiterMode:\n  - value: {mode}\n{limit_key}:\n  - value: 1\n')
        time.sleep(5)
        busy, last = burst_busy(tag)
        record(f'global-ratelimiter-{mode}-enforces-service-busy', ok and busy, last)
    # Disruptive admin APIs run last (CloseShard/ResetQueue make History re-acquire shards).
    # Success or a typed server error is accepted; routing failures/panics are not.
    time.sleep(3)
    for transport, cli in (('tchannel', cli_t), ('grpc', cli_g)):
        for nm, extra in (('queue-reset-timer', ['queue', 'reset', '--shard_id', '0', '--cluster', 'test', '--queue_type', '3']),
                          ('shard-remove-task', ['shard', 'removeTask', '--shard_id', '0', '--task_id', '999999999', '--task_type', '2']),
                          ('shard-close', ['shard', 'closeShard', '--shard_id', '0'])):
            r = subprocess.run([*cli, '--domain', dom_t, 'admin', *extra], capture_output=True, text=True, timeout=90)
            o = (r.stdout + r.stderr)
            low = o.lower()
            bad = any(b in low for b in ('unknown method', 'unimplemented', 'not implemented', 'unsupported', 'panic', 'internalservice'))
            record(f'admin-{nm}-{transport}', not bad and (r.returncode == 0 or 'error' in low), o.strip()[:300])
            if nm == 'shard-close':
                time.sleep(5)

except SystemExit:
    pass
except Exception as e:
    record('harness-exception', False, repr(e))
finally:
    for n in list(procs):
        kill(n)
    for n in service_names:
        lp = work / f'{n}.log'
        print(f'--- {n}.log tail', flush=True)
        print('\n'.join(lp.read_text(errors='replace').splitlines()[-25:]) if lp.exists() else '(none)', flush=True)
    failed = [s['step'] for s in steps if not s['ok']]
    (work / 'summary.json').write_text(json.dumps({'failedSteps': failed, 'stepCount': len(steps)}, indent=2))
    print('GATE SUMMARY failed:', failed, flush=True)
    status = 1 if failed else 0
sys.exit(status)
