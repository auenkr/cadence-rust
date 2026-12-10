#!/usr/bin/env python3
"""Boot the original Go services with SQLite and check the shared service probe.

Run in tmux cadence-rust. Default mode is an all-Go baseline.
--rust-services selects which services run as their Rust cadence-<service>
binaries; the rest stay on the original Go server (see evals/e2e/gates/README.md).
--matching-delivery checks the Rust Matching RPC/History boundary.
--rust-matching replaces Go Matching with Rust using test-only Fx discovery.
--history-transport selects Rust Matching's outbound History transport in the
production Ringpop lane (grpc or tchannel).
--matching-transport thrift makes the original Go Frontend/History/Worker call
Rust Matching over TChannel/Thrift (system.enableGRPCOutbound=false in the Go
dynamic config); the default grpc keeps today's gRPC path.
"""
import argparse
import base64
import errno
import gzip
import json
import os
import secrets
from pathlib import Path
import re
import shlex
import shutil
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--artifacts-dir', type=Path)
parser.add_argument('--rust-matching', action='store_true', help='route original Go Frontend/History/Worker to Rust Matching via test-only Fx discovery')
parser.add_argument('--matching-delivery', action='store_true', help='run Rust durable queue delivery against original Go History')
parser.add_argument('--matching-dynamodb', metavar='TABLE', help='run the focused Go SDK restart gate with Rust Matching queues on DynamoDB Local and Go peers on SQLite')
parser.add_argument('--matching-restart', action='store_true', help='restart Rust Matching over the same SQLite queue while Go services stay up')
parser.add_argument('--binary', type=Path, help='use an already built Go server')
parser.add_argument('--go-mixed-server-bin', type=Path, help='reuse a Go test binary built with the Rust Matching discovery overlay')
parser.add_argument('--rust-services', help='comma list of services to run as Rust cadence-<service> binaries; others run as original Go. Default: none (all-Go). "matching" selects the production Ringpop lane. Only names with rustSupported=true in evals/e2e/gates/services.json are accepted')
parser.add_argument('--rust-production-binary', type=Path, help='use an already built cadence-matching binary instead of building it with cargo-safe (implies --rust-services matching when --rust-services is omitted)')
parser.add_argument('--build-only', action='store_true', help='build the selected Go and Rust gate binaries (one cargo-safe build), record them in build-only.json, then exit without starting any service')
parser.add_argument('--dry-run', action='store_true', help='write the planned config and commands into the artifacts directory, then exit without building or starting any service')
parser.add_argument('--history-transport', choices=('grpc', 'tchannel'), default='grpc',
    help='Rust Matching outbound History transport for --rust-production-binary (default: grpc)')
parser.add_argument('--matching-transport', choices=('grpc', 'thrift'), default='grpc',
    help='transport the original Go services use for Matching calls: grpc (default) or thrift (TChannel/Thrift via system.enableGRPCOutbound=false in the Go dynamic config; also moves Go-to-Go History calls to TChannel)')
parser.add_argument('--matching-rpc-tls', action='store_true', help='enable verified TLS on the production Rust Matching gRPC listener and Go Matching outbound using an ephemeral test CA')
parser.add_argument('--matching-exporter', choices=('prometheus', 'statsd', 'm3'),
    help='configure and capture one Rust Matching exporter in the production Ringpop lane')
parser.add_argument('--matching-cold-domain-metric-probe', action='store_true', help='opt-in production Prometheus probe for late-domain name lookups, exact-domain quota rejection, and canonical request metric')
parser.add_argument('--mysql', action='store_true', help='run production Rust Matching and Go services on the same MySQL schema')
parser.add_argument('--postgres', action='store_true', help='run production Rust Matching and original Go services against the same Go-configured PostgreSQL schema; requires CADENCE_POSTGRES_* settings')
parser.add_argument('--cassandra', action='store_true', help='run production Rust Matching and original Go services on the same Go-schema Cassandra keyspaces (container managed by evals/e2e/gates/run-cassandra-lane.sh; implies the two-node failure-recovery probe)')
parser.add_argument('--cassandra-hosts', default=os.environ.get('CADENCE_CASSANDRA_CONTACT_POINTS', '127.0.0.1'))
parser.add_argument('--cassandra-port', type=int, default=int(os.environ.get('CADENCE_CASSANDRA_PORT', '9042')))
parser.add_argument('--cassandra-keyspace', default=os.environ.get('CADENCE_CASSANDRA_KEYSPACE', 'cadence'))
parser.add_argument('--cassandra-visibility-keyspace', default=os.environ.get('CADENCE_CASSANDRA_VISIBILITY_KEYSPACE', 'cadence_visibility'))
parser.add_argument('--shard-distributor', action='store_true', help='run Rust Matching with shard-distributor-matching namespaces against the pinned Go shard-manager handlers (go/tests/shard-distributor-interoperability fixture, in-memory store; NOT a full etcd-backed Go shard-distributor service); the harness starts, restarts and stops the fixture')
parser.add_argument('--real-shard-distributor', action='store_true', help='like --shard-distributor but runs the REAL Go shard-distributor (go/tests/shard-distributor-real: sharddistributorfx over a single-node etcd docker container cadence-rust-gate-etcd-*, ephemeral namespace "matching", real leader loop with heartbeat TTL); adds a SIGKILL executor-expiry-by-TTL check')
parser.add_argument('--etcd-image', default=os.environ.get('CADENCE_ETCD_IMAGE', 'quay.io/coreos/etcd:v3.5.5'), help='etcd image for --real-shard-distributor')
parser.add_argument('--matching-failure-recovery', action='store_true', help='run a two-instance production Matching failure/recovery probe')
parser.add_argument('--matching-idle-check-seconds', type=int, help='override the Matching idle-task-list check interval in seconds')
parser.add_argument('--matching-configstore', action='store_true', help='Rust Matching uses dynamicconfig.client: configstore; before the probe a Go helper (go/tests/configstore-seed) writes the dynamic-config row into the Go MySQL cluster_config table, and the probe checks a seeded matching.longPollExpirationInterval is applied (requires --mysql)')
parser.add_argument('--configstore-seed-binary', type=Path, help='prebuilt go/tests/configstore-seed binary')
parser.add_argument('--matching-backlog-forward', action='store_true', help='probe backlog forward-to-parent on a two-partition native config: a child backlog task reaches a root-only poller, and a root backlog task reaches a child-only poller (requires --rust-services matching)')
parser.add_argument('--probe-pg-gc-domain', action='store_true', help='probe scenario: PostgreSQL task GC convergence and domain metadata checks (requires --postgres)')
parser.add_argument('--probe-query-standby', action='store_true', help='probe scenario: QueryWorkflow answered by a poller that only polls the parent partition (requires --rust-services matching)')
parser.add_argument('--probe-list-partitions', action='store_true', help='probe scenario: ListTaskListPartitions/DescribeTaskList compared with Go semantics on every Rust node and through the Go Frontend; sets matching.numTasklistWritePartitions=3 (requires --rust-services matching)')
parser.add_argument('--probe-adaptive-scaler', action='store_true', help='probe adaptive Matching scaling with Go SDK completion on a scaled queue (requires --rust-services matching)')
parser.add_argument('--adaptive-go-control', action='store_true', help='diagnostic-only adaptive scaler control against original Go Matching with all four Go services')
parser.add_argument('--probe-adaptive-retry-only', action='store_true', help='run an additional fresh-process workflow-task-retry SDK probe on the adaptive scaler queue (requires --probe-adaptive-scaler)')
parser.add_argument('--probe-durable-restart', action='store_true', help='probe scenario: stop Rust Matching with multi-partition backlog rows, restart, drain every partition (requires --rust-services matching)')
parser.add_argument('--probe-auto-config-hint', action='store_true', help='probe scenario: decision and activity polls through Go Frontend carry autoConfigHint with enableAutoConfig=false; sets matching.enableClientAutoConfig=false in the dynamic config (requires --rust-services matching, not with --matching-configstore)')
parser.add_argument('--probe-active-offer', action='store_true', help='probe active decision-task offer: wait for a real Rust Matching poller, then schedule via Go Frontend/History and require task-token delivery without persisted fallback')
parser.add_argument('--evidence-dir', type=Path, help='copy the selected run evidence into this directory before the artifacts directory is removed')
args = parser.parse_args()
root = Path(__file__).resolve().parents[3]
work = (args.artifacts_dir or Path(tempfile.mkdtemp(prefix='cadence-go-baseline-'))).resolve()
work.mkdir(parents=True, exist_ok=True)
print(f'Go baseline artifacts: {work}', flush=True)
sys.path.insert(0, str(Path(__file__).resolve().parent))
import matching_evidence


def mysql_rows(sql):
    """Run one read-only MySQL statement against the shared database."""
    return matching_evidence.mysql_rows(
        sql,
        container=os.environ.get('CADENCE_MYSQL_DOCKER_CONTAINER'),
        password=mysql_password,
        database=mysql_database,
        host=mysql_host,
        port=mysql_port,
        user=mysql_user,
    )


def check_go_schema_only():
    """Confirm the shared database holds Go's schema and no private tables."""
    return matching_evidence.check_go_schema_only(
        root / 'go/schema/mysql/v8/cadence/schema.sql',
        container=os.environ.get('CADENCE_MYSQL_DOCKER_CONTAINER'),
        password=mysql_password,
        database=mysql_database,
        host=mysql_host,
        port=mysql_port,
        user=mysql_user,
    )


def validate_matching_exporter(exporter, work, repository, expected_domain, expected_cold_domain=None,
                               expected_prometheus_endpoints=None):
    """Decode captured exporter output and require SDK-driven Matching metrics."""
    required = ('cadence_requests_per_tl', 'cadence_tasklist_request', 'poll_success_per_tl',
                'cadence_client_requests')
    # The production Ringpop probe sends inbound Matching RPCs through gRPC;
    # system.enableGRPCOutbound selects a separate Rust-to-History path.
    caller = 'cadence-frontend'
    # The mixed SDK probe's Matching requests enter through the production
    # gRPC listener (the outbound History transport setting is independent).
    transport = 'grpc'
    shutdown_path = work / 'rust-matching' / 'matching-shutdown.json'
    if not shutdown_path.is_file():
        shutdown_path = work / 'matching-shutdown.json'
    shutdown = json.loads(shutdown_path.read_text()) if shutdown_path.is_file() else None
    if not shutdown or shutdown.get('exitCode') != 0 or shutdown.get('signal') != 'SIGTERM':
        raise RuntimeError('Rust Matching did not provide a successful SIGTERM shutdown record')
    if exporter == 'prometheus':
        snapshots_path = work / 'prometheus-scrape-samples.jsonl.gz'
        snapshots = gzip.open(snapshots_path, 'rt', encoding='utf-8') if snapshots_path.is_file() else None
        if snapshots is not None:
            scrape_iter = (json.loads(line) for line in snapshots if line.strip())
        else:
            legacy_path = work / 'prometheus-scrape-samples.jsonl'
            scrape_iter = ((json.loads(line) for line in legacy_path.open(encoding='utf-8') if line.strip())
                           if legacy_path.is_file() else iter([{'body': (work / 'prometheus-scrape.txt').read_text(encoding='utf-8')}]))
        sample_count = 0
        scraped_endpoints = set()
        metric_values = {metric: [] for metric in required}
        request_lines = set()
        prometheus_labels = {
            label: re.sub(r'[^A-Za-z0-9_]', '_', value)
            for label, value in {
                'caller': caller,
                'transport': transport,
                'cadence_service': 'cadence-matching',
                'domain': expected_domain,
                'operation': 'RespondQueryTaskCompleted',
            }.items()
        }
        for record in scrape_iter:
            scrape = record['body']
            endpoint = record.get('endpoint')
            if endpoint:
                scraped_endpoints.add(endpoint)
            for line in scrape.splitlines():
                if not line or line.startswith('#'):
                    continue
                sample_count += 1
                for metric in required:
                    if metric in line:
                        match = re.search(r'\s([-+0-9.eE]+)$', line)
                        if match and float(match.group(1)) > 0:
                            metric_values[metric].append(float(match.group(1)))
                if ('cadence_requests_per_tl' in line
                    and f'caller="{prometheus_labels["caller"]}"' in line
                    and f'transport="{prometheus_labels["transport"]}"' in line
                    and f'cadence_service="{prometheus_labels["cadence_service"]}"' in line
                    and f'domain="{prometheus_labels["domain"]}"' in line
                    and f'operation="{prometheus_labels["operation"]}"' in line):
                    match = re.search(r'\s([-+0-9.eE]+)$', line)
                    if match and float(match.group(1)) > 0:
                        request_lines.add(line)
        if snapshots is not None:
            snapshots.close()
        if sample_count == 0:
            raise RuntimeError('Prometheus scrape succeeded but returned no metric samples')
        missing_endpoints = set(expected_prometheus_endpoints or ()) - scraped_endpoints
        if missing_endpoints:
            raise RuntimeError(f'Prometheus did not capture nonempty samples from every expected Matching endpoint: {sorted(missing_endpoints)}')
        for metric in required:
            if not metric_values[metric]:
                raise RuntimeError(f'Prometheus metric {metric} has no positive SDK-driven sample')
        request_lines = sorted(request_lines)
        if not request_lines:
            raise RuntimeError('Prometheus lacks a positive query request sample with the expected domain/caller/transport/service labels')

        cold_probe_path = work / 'rust-matching' / 'matching-cold-domain-metric-probe.json'
        cold_probe = json.loads(cold_probe_path.read_text()) if cold_probe_path.is_file() else None
        if expected_cold_domain and (cold_probe is None or cold_probe.get('domain') != expected_cold_domain):
            raise RuntimeError('requested cold-domain probe evidence is missing or has the wrong domain')
        if cold_probe is not None:
            labels = {
                'caller': 'cadence-cold-domain-metric-probe', 'transport': 'grpc',
                'cadence_service': 'cadence-matching', 'domain': cold_probe['domain'],
                'operation': 'AddDecisionTask', 'tasklist': cold_probe['taskList'],
            }
            cold_samples = []
            cold_snapshots = gzip.open(snapshots_path, 'rt', encoding='utf-8') if snapshots_path.is_file() else None
            cold_scrapes = (json.loads(line)['body'] for line in cold_snapshots if line.strip()) if cold_snapshots else iter([])
            for scrape in cold_scrapes:
                for line in scrape.splitlines():
                    if 'cadence_requests_per_tl' not in line:
                        continue
                    if all(f'{key}="{re.sub(r"[^A-Za-z0-9_]", "_", value)}"' in line for key, value in labels.items()):
                        match = re.search(r'\s([-+0-9.eE]+)$', line)
                        if match and float(match.group(1)) > 0:
                            cold_samples.append(line)
            if cold_snapshots:
                cold_snapshots.close()
            if cold_probe.get('grpcCode') != 8 or not cold_samples:
                raise RuntimeError('cold-domain probe did not record RESOURCE_EXHAUSTED and its positive canonical AddDecisionTask Prometheus sample')
        semantic = {'format': exporter, 'sampleCount': sample_count,
                    'scrapedEndpoints': sorted(scraped_endpoints),
                    'requiredMetrics': list(required), 'expectedDomain': expected_domain,
                    'prometheusExpectedLabels': prometheus_labels,
                    'positiveRequiredMetricSamples': {key: len(value) for key, value in metric_values.items()},
                    'requestSamples': request_lines}
        if cold_probe is not None:
            semantic['coldDomainQuotaProbe'] = {'domain': cold_probe['domain'], 'taskList': cold_probe['taskList'],
                'grpcCode': cold_probe['grpcCode'], 'metricSamples': sorted(set(cold_samples))}
    elif exporter == 'statsd':
        captured = [json.loads(line) for line in (work / 'statsd-packets.json').read_text().splitlines() if line.strip()]
        packets = [item['base64'] for item in captured]
        if not captured:
            raise RuntimeError('StatsD capture received no UDP packets')
        decoded = [base64.b64decode(packet).decode('utf-8') for packet in packets]
        lines = [line for packet in decoded for line in packet.splitlines() if line]
        shutdown_packets = [item for item in captured if item['capturedAtUnixNs'] >= shutdown['sigtermSentUnixNs']]
        if not shutdown_packets:
            raise RuntimeError('StatsD emitted no UDP packets after SIGTERM; shutdown flush was not observed')
        shutdown_lines = [line for item in shutdown_packets
                          for line in base64.b64decode(item['base64']).decode('utf-8').splitlines() if line]
        for metric in required:
            values = [float(match.group(1)) for line in shutdown_lines if metric in line
                      for match in [re.search(r':([-+0-9.eE]+)\|[cgm]', line)] if match]
            if not values or max(values) <= 0:
                raise RuntimeError(f'StatsD SIGTERM flush lacks positive SDK-driven metric {metric}')
        requests = [line for line in lines if 'cadence_requests_per_tl' in line]
        rendered = '\n'.join(lines)
        for metric in required:
            if metric not in rendered:
                raise RuntimeError(f'StatsD output lacks SDK-driven Matching metric {metric}')
            values = [float(match.group(1)) for line in lines if metric in line
                      for match in [re.search(r':([-+0-9.eE]+)\|[cgm]', line)] if match]
            if not values or max(values) <= 0:
                raise RuntimeError(f'StatsD metric {metric} has no positive SDK-driven sample')
        qualified = [line for line in requests if f'.caller.{caller}' in line
                     and f'.transport.{transport}' in line
                     and '.cadence_service.cadence-matching' in line
                     and f'.domain.{expected_domain}' in line
                     and '.operation.RespondQueryTaskCompleted' in line]
        qualified_values = [float(match.group(1)) for line in qualified
                            for match in [re.search(r':([-+0-9.eE]+)\|[cgm]', line)] if match]
        if not qualified_values or max(qualified_values) <= 0:
            raise RuntimeError('StatsD lacks a positive query request sample with the expected domain/caller/transport/service labels')
        semantic = {'format': exporter, 'packetCount': len(packets), 'lineCount': len(lines),
                    'requiredMetrics': list(required), 'expectedDomain': expected_domain,
                    'requestLines': requests, 'qualifiedQueryLines': qualified,
                    'shutdownPacketCount': len(shutdown_packets), 'shutdownPacketLines': shutdown_lines,
                    'shutdownQuerySample': any(line in shutdown_lines for line in qualified)}
        if not semantic['shutdownQuerySample']:
            raise RuntimeError('StatsD SIGTERM flush did not contain the qualified SDK query sample')
    else:
        captured = [json.loads(line) for line in (work / 'm3-packets.json').read_text().splitlines() if line.strip()]
        packets = [base64.b64decode(item['base64']) for item in captured]
        if not captured:
            raise RuntimeError('M3 capture received no UDP packets')
        decoder = subprocess.run(
            ['go', 'run', './tools/matching-metrics-m3-oracle', 'decode-hex'],
            cwd=repository / 'go', input=''.join(packet.hex() + '\n' for packet in packets),
            capture_output=True, text=True, check=False, timeout=120)
        (work / 'm3-decoder-go.log').write_text(
            'command: go run ./tools/matching-metrics-m3-oracle decode-hex\n'
            f'exit: {decoder.returncode}\nstdout:\n{decoder.stdout}\nstderr:\n{decoder.stderr}')
        if decoder.returncode:
            raise RuntimeError(f'pinned Go M3 decoder failed; see {work / "m3-decoder-go.log"}')
        (work / 'm3-decoded.jsonl').write_text(decoder.stdout)
        batches = [json.loads(line) for line in decoder.stdout.splitlines() if line.strip()]
        if not batches:
            raise RuntimeError('M3 Go Compact decoder returned no metric batches')
        shutdown_packets = [packet for packet, item in zip(packets, captured)
                            if item['capturedAtUnixNs'] >= shutdown['sigtermSentUnixNs']]
        if not shutdown_packets:
            raise RuntimeError('M3 emitted no UDP packets after SIGTERM; shutdown flush was not observed')
        shutdown_decoder = subprocess.run(
            ['go', 'run', './tools/matching-metrics-m3-oracle', 'decode-hex'],
            cwd=repository / 'go', input=''.join(packet.hex() + '\n' for packet in shutdown_packets),
            capture_output=True, text=True, check=False, timeout=120)
        (work / 'm3-shutdown-decoder-go.log').write_text(
            'command: go run ./tools/matching-metrics-m3-oracle decode-hex (SIGTERM packets)\n'
            f'exit: {shutdown_decoder.returncode}\nstdout:\n{shutdown_decoder.stdout}\nstderr:\n{shutdown_decoder.stderr}')
        if shutdown_decoder.returncode:
            raise RuntimeError(f'pinned Go M3 shutdown decoder failed; see {work / "m3-shutdown-decoder-go.log"}')
        shutdown_batches = [json.loads(line) for line in shutdown_decoder.stdout.splitlines() if line.strip()]
        shutdown_metric_values = []
        for batch in shutdown_batches:
            for metric in batch.get('metrics', []):
                value = metric['value']
                if isinstance(value, dict):
                    shutdown_metric_values.append((metric['name'], value.get('count', value.get('gauge', value.get('timer', 0)))))
        for required_metric in required:
            if not any(required_metric in name and value > 0 for name, value in shutdown_metric_values):
                raise RuntimeError(f'M3 SIGTERM flush lacks positive SDK-driven metric {required_metric}')
        metrics = []
        for batch in batches:
            common = {tag['name']: tag['value'] for tag in batch.get('commonTags', [])}
            for metric in batch.get('metrics', []):
                tags = {**common, **{tag['name']: tag['value'] for tag in metric.get('tags', [])}}
                metrics.append((metric['name'], tags, metric['value']))
        for required_metric in required:
            matching_values = [value for name, _, value in metrics if required_metric in name]
            if not matching_values:
                raise RuntimeError(f'M3 output lacks SDK-driven Matching metric {required_metric}')
            if not any(value.get('count', value.get('gauge', value.get('timer', 0))) > 0
                       for value in matching_values if isinstance(value, dict)):
                raise RuntimeError(f'M3 metric {required_metric} has no positive SDK-driven value')
        request_metrics = [(name, tags, value) for name, tags, value in metrics
                           if 'cadence_requests_per_tl' in name
                           and tags.get('caller') == caller
                           and tags.get('transport') == transport
                           and tags.get('cadence_service') == 'cadence-matching'
                           and tags.get('domain') == expected_domain
                           and tags.get('operation') == 'RespondQueryTaskCompleted']
        positive_requests = [(name, tags, value) for name, tags, value in request_metrics
                             if isinstance(value, dict)
                             and value.get('count', value.get('gauge', value.get('timer', 0))) > 0]
        if not positive_requests:
            raise RuntimeError('M3 lacks a positive query request sample with the expected domain/caller/transport/service labels')
        shutdown_metrics = []
        for batch in shutdown_batches:
            common = {tag['name']: tag['value'] for tag in batch.get('commonTags', [])}
            for metric in batch.get('metrics', []):
                tags = {**common, **{tag['name']: tag['value'] for tag in metric.get('tags', [])}}
                value = metric['value']
                if ('cadence_requests_per_tl' in metric['name'] and tags.get('caller') == caller
                    and tags.get('transport') == transport
                    and tags.get('cadence_service') == 'cadence-matching'
                    and tags.get('domain') == expected_domain
                    and tags.get('operation') == 'RespondQueryTaskCompleted'
                    and isinstance(value, dict)
                    and value.get('count', value.get('gauge', value.get('timer', 0))) > 0):
                    shutdown_metrics.append({'name': metric['name'], 'tags': tags, 'value': value})
        if not shutdown_metrics:
            raise RuntimeError('M3 SIGTERM flush did not contain the qualified SDK query sample')
        _, tags, value = positive_requests[0]
        semantic = {'format': exporter, 'packetCount': len(packets), 'batchCount': len(batches),
                    'metricCount': len(metrics), 'requiredMetrics': list(required),
                    'expectedDomain': expected_domain,
                    'requestMetric': {'name': positive_requests[0][0], 'tags': tags, 'value': value},
                    'shutdownPacketCount': len(shutdown_packets),
                    'shutdownQuerySamples': shutdown_metrics,
                    'timestampsPreserved': True}
    (work / 'matching-exporter-semantics.json').write_text(json.dumps(semantic, indent=2) + '\n')
    return semantic
services_table = json.loads((root / 'evals/e2e/gates/services.json').read_text())['services']
go_service_names = sorted(services_table)
if args.rust_services is None:
    rust_services = ['matching'] if args.rust_production_binary else []
elif args.rust_services.strip().lower() in ('', 'none'):
    rust_services = []
else:
    rust_services = [name.strip() for name in args.rust_services.split(',')]
for name in rust_services:
    if name not in services_table:
        parser.error(f'--rust-services: unknown service {name!r}; expected one of {go_service_names}')
    if not services_table[name]['rustSupported']:
        parser.error(f'--rust-services {name} is not runnable yet: {services_table[name]["note"]}')
if len(set(rust_services)) != len(rust_services):
    parser.error('--rust-services lists a service more than once')
go_services = [name for name in go_service_names if name not in rust_services]
production_matching = 'matching' in rust_services
if args.rust_production_binary and not production_matching:
    parser.error('--rust-production-binary overrides the Rust matching binary; add matching to --rust-services')
if args.rust_production_binary and args.rust_production_binary.name != 'cadence-matching':
    parser.error(f'--rust-production-binary must be the cadence-matching binary, not {args.rust_production_binary.name!r}')
if args.rust_production_binary and (not args.rust_production_binary.is_file() or not os.access(args.rust_production_binary, os.X_OK)):
    parser.error(f'--rust-production-binary must name an existing executable: {args.rust_production_binary}')
if args.build_only and args.dry_run:
    parser.error('--build-only and --dry-run are exclusive')
if args.matching_failure_recovery and not production_matching:
    parser.error('--matching-failure-recovery requires --rust-services matching')
if args.probe_pg_gc_domain and not args.postgres:
    parser.error('--probe-pg-gc-domain requires --postgres')
if args.adaptive_go_control and (rust_services or args.probe_adaptive_scaler):
    parser.error('--adaptive-go-control requires the all-Go baseline and cannot be combined with Rust service or Matching probe options')
if (args.probe_query_standby or args.probe_list_partitions or args.probe_durable_restart or args.probe_adaptive_scaler) and not production_matching:
    parser.error('Matching probes require --rust-services matching')
if args.probe_adaptive_retry_only and not (args.probe_adaptive_scaler or args.adaptive_go_control):
    parser.error('--probe-adaptive-retry-only requires --probe-adaptive-scaler')
if args.probe_auto_config_hint and not production_matching:
    parser.error('--probe-auto-config-hint requires --rust-services matching')
if args.probe_auto_config_hint and args.matching_configstore:
    parser.error('--probe-auto-config-hint cannot be combined with --matching-configstore, which seeds matching.enableClientAutoConfig=true')
if args.matching_backlog_forward and not production_matching:
    parser.error('--matching-backlog-forward requires --rust-services matching')
if args.matching_idle_check_seconds is not None and (args.matching_idle_check_seconds < 1 or not (production_matching or args.adaptive_go_control)):
    parser.error('--matching-idle-check-seconds must be positive and requires --rust-services matching')
if production_matching and args.matching_delivery:
    parser.error('--matching-delivery is a Go-overlay lane and cannot run with Rust matching in --rust-services')
if production_matching and args.go_mixed_server_bin:
    parser.error('Rust matching cannot use the Go test-binary discovery overlay (--go-mixed-server-bin)')
if args.history_transport != 'grpc' and not production_matching:
    parser.error('--history-transport applies only with --rust-services matching')
if args.matching_rpc_tls and not production_matching:
    parser.error('--matching-rpc-tls requires --rust-services matching')
if args.matching_transport != 'grpc' and not production_matching:
    parser.error('--matching-transport thrift requires --rust-services matching')
if args.mysql and not (production_matching or args.adaptive_go_control):
    parser.error('--mysql requires --rust-services matching')
if args.postgres and not production_matching:
    parser.error('--postgres requires --rust-services matching')
if args.mysql and args.postgres:
    parser.error('--mysql and --postgres select different production databases; choose one')
if args.cassandra and (args.mysql or args.postgres):
    parser.error('--cassandra, --mysql and --postgres select different production databases; choose one')
if args.cassandra and not production_matching:
    parser.error('--cassandra requires --rust-services matching')
if args.cassandra:
    # Same scenario set as the MySQL lane (restart/drain plus two-node recovery).
    args.matching_restart = True
    args.matching_failure_recovery = True
if args.cassandra and not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', args.cassandra_keyspace):
    parser.error('--cassandra-keyspace must be a CQL identifier')
if args.cassandra and not re.fullmatch(r'[A-Za-z][A-Za-z0-9_]*', args.cassandra_visibility_keyspace):
    parser.error('--cassandra-visibility-keyspace must be a CQL identifier')
if args.cassandra and (not args.cassandra_hosts or any(char in args.cassandra_hosts for char in '\r\n"')):
    parser.error('--cassandra-hosts must be a non-empty comma-separated host list without YAML control characters')
if args.cassandra and not 1 <= args.cassandra_port <= 65535:
    parser.error('--cassandra-port must be between 1 and 65535')
if args.real_shard_distributor:
    args.shard_distributor = True
if args.shard_distributor and not production_matching:
    parser.error('--shard-distributor requires --rust-services matching')
if args.shard_distributor and not args.mysql:
    parser.error('--shard-distributor requires --mysql to seed shared operational settings')
if args.shard_distributor:
    # SIGKILL/restart and shard-distributor restart hooks live in the restart flow,
    # the SIGTERM drain hook in the two-node failure-recovery flow.
    args.matching_restart = True
    args.matching_failure_recovery = True
if args.shard_distributor and args.matching_exporter:
    parser.error('--shard-distributor cannot be combined with --matching-exporter')
postgres_addr = os.environ.get('CADENCE_POSTGRES_ADDR', '127.0.0.1:5432')
postgres_user = os.environ.get('CADENCE_POSTGRES_USER', 'postgres')
postgres_password = os.environ.get('CADENCE_POSTGRES_PASSWORD', 'cadence')
postgres_database = os.environ.get('CADENCE_POSTGRES_DATABASE', 'cadence')
postgres_visibility_database = os.environ.get('CADENCE_POSTGRES_VISIBILITY_DATABASE', 'cadence_visibility')
postgres_sslmode = os.environ.get('CADENCE_POSTGRES_SSLMODE', '')
postgres_ca = os.environ.get('CADENCE_POSTGRES_CA_FILE', '')
postgres_cert = os.environ.get('CADENCE_POSTGRES_CERT_FILE', '')
postgres_key = os.environ.get('CADENCE_POSTGRES_KEY_FILE', '')
if args.matching_exporter and not production_matching:
    parser.error('--matching-exporter requires --rust-production-binary')
if args.matching_cold_domain_metric_probe and (not production_matching or args.matching_exporter != 'prometheus'):
    parser.error('--matching-cold-domain-metric-probe requires production Rust Matching with --matching-exporter prometheus')
mysql_addr = os.environ.get('CADENCE_MYSQL_ADDR', '127.0.0.1:3306')
mysql_user = os.environ.get('CADENCE_MYSQL_USER', 'root')
mysql_password = os.environ.get('CADENCE_MYSQL_PASSWORD', 'cadence')
mysql_database = os.environ.get('CADENCE_MYSQL_DATABASE', 'cadence')
mysql_visibility_database = os.environ.get('CADENCE_MYSQL_VISIBILITY_DATABASE', 'cadence_visibility')
mysql_host, _, mysql_port = mysql_addr.rpartition(':')
if not mysql_host or not mysql_port.isdigit():
    parser.error('--mysql requires CADENCE_MYSQL_ADDR in host:port form')
binary = args.go_mixed_server_bin.resolve() if args.go_mixed_server_bin else (args.binary.resolve() if args.binary else work / 'cadence-server')
if args.matching_dynamodb and (not production_matching or args.mysql or args.postgres or args.cassandra or args.matching_failure_recovery):
    parser.error('--matching-dynamodb requires production Rust Matching with Go SQLite peers and one Matching process')
if args.go_mixed_server_bin and not (args.rust_matching or args.matching_restart):
    parser.error('--go-mixed-server-bin requires --rust-matching or --matching-restart')
# Every cargo call goes through cargo-safe (host-wide lock, job cap, memory cap).
# The harness makes at most one cargo invocation per gate, before any service starts.
CARGO_SAFE = os.environ.get('CARGO_SAFE') or shutil.which('cargo-safe') or '/mnt/storage/service/bin/cargo-safe'
CARGO_TARGET = Path(os.environ.get('CARGO_TARGET_DIR', '/mnt/storage/service/cargo-target-shared'))


def cargo_executable(subcommand, extra, target_name, kind):
    """Run one cargo-safe build for cadence-matching and return the single executable for target_name."""
    build = subprocess.run([CARGO_SAFE, subcommand, '--manifest-path', str(root / 'rust/Cargo.toml'),
        '-p', 'cadence-matching', *extra, '--message-format=json'],
        cwd=root, capture_output=True, text=True, timeout=7200)
    (work / 'rust-build.log').write_text(build.stdout + build.stderr)
    if build.returncode:
        raise subprocess.CalledProcessError(build.returncode, build.args)
    artifacts = []
    for line in build.stdout.splitlines():
        try:
            message = json.loads(line)
        except json.JSONDecodeError:
            continue
        target = message.get('target', {})
        executable = message.get('executable')
        if (message.get('reason') == 'compiler-artifact' and target.get('name') == target_name
                and kind in target.get('kind', []) and executable):
            artifacts.append(Path(executable).resolve())
    if len(artifacts) != 1:
        raise RuntimeError(f'Cargo reported {len(artifacts)} {target_name} {kind} executables; expected exactly one. See {work / "rust-build.log"}')
    if not artifacts[0].is_file() or not os.access(artifacts[0], os.X_OK):
        raise RuntimeError(f'Cargo-reported {target_name} executable is missing or not executable: {artifacts[0]}')
    return artifacts[0]


rust_matching_binary = None
if production_matching:
    # Cargo's reported path is authoritative; the shared-target guess is only for --dry-run.
    rust_matching_binary = args.rust_production_binary.resolve() if args.rust_production_binary else CARGO_TARGET / 'debug' / 'cadence-matching'
matching_test_executable = None
legacy_matching_test = args.matching_delivery or ((args.rust_matching or args.matching_restart) and not production_matching)
if not args.dry_run:
    if not args.binary and not args.go_mixed_server_bin:
        with (work / 'build.log').open('w') as output:
            if production_matching:
                build = ['go', 'build', '-p', '1', '-ldflags=-s -w', '-o', str(binary), '.']
            elif args.rust_matching or args.matching_restart:
                overlay = work / 'overlay.json'
                overlay.write_text(json.dumps({'Replace': {str(root / 'go/cmd/server/cadence/rust_matching_peer_test.go'): str(root / 'evals/compat/matching-peer-go_test.go')}}))
                build = ['go', 'test', '-c', '-p', '1', '-ldflags=-s -w', '-overlay', str(overlay), '-o', str(binary), './cadence']
            else:
                build = ['go', 'build', '-p', '1', '-ldflags=-s -w', '-o', str(binary), '.']
            subprocess.run(build, cwd=root / 'go/cmd/server', stdout=output, stderr=subprocess.STDOUT, check=True, timeout=1200)
    if production_matching and not args.rust_production_binary:
        # One cargo-safe build of the new per-service binary; no cargo runs during the gate.
        rust_matching_binary = cargo_executable('build', [], 'cadence-matching', 'bin')
    if legacy_matching_test:
        # Compile before booting Go or starting workflow deadlines. The probe's
        # per-workflow timeout must measure delivery, not linker resource contention.
        matching_test_executable = cargo_executable('test', ['--test', 'matching_delivery', '--no-run'], 'matching_delivery', 'test')
    if args.build_only:
        (work / 'build-only.json').write_text(json.dumps({
            'goBinary': str(binary), 'rustMatchingBinary': str(rust_matching_binary) if production_matching else None,
            'rustMatchingTestExecutable': str(matching_test_executable) if matching_test_executable else None,
            'rustServices': rust_services, 'goServices': go_services, 'cargoSafe': CARGO_SAFE}, indent=2) + '\n')
        print(f'Gate binaries built; no services started. Record: {work / "build-only.json"}', flush=True)
        sys.exit(0)
config = work / 'config'
config.mkdir(exist_ok=True)
dynamic_config = work / 'dynamic-config.yaml'
dynamic_text = (root / 'go/config/dynamicconfig/development.yaml').read_text()
cold_domain_name = f'matching-cold-{secrets.token_hex(8)}' if args.matching_cold_domain_metric_probe else None
if cold_domain_name:
    dynamic_text += ('\nmatching.domainworkerrps:\n'
        '  - value: 1\n'
        f'    constraints: {{domainName: {cold_domain_name}}}\n')
if production_matching or args.rust_matching or args.matching_restart or args.adaptive_go_control:
    dynamic_text += (
        '\nsystem.enableTasklistIsolation:\n'
        '  - value: true\n'
        'system.allIsolationGroups:\n'
        '  - value: ["zone-a", "zone-b"]\n'
    )
if args.cassandra:
    dynamic_text += '\nsystem.enableDistributedSemaphore:\n  - value: true\n'
if args.shard_distributor:
    dynamic_text += (
        '\nsystem.operationalConfigStorePollInterval:\n  - value: 2s\n'
        'system.operationalConfigStoreFetchTimeout:\n  - value: 10s\n'
    )
if args.matching_idle_check_seconds is not None:
    dynamic_text += (
        '\nmatching.idleTasklistCheckInterval:\n'
        f'  - value: {args.matching_idle_check_seconds}s\n'
    )
if args.probe_adaptive_scaler or args.adaptive_go_control:
    # Go's scaler requires both adaptive scaling and cached partition counts.
    # Keep both settings scoped to the probe decision queue; static partition
    # listing remains at its default of one and is independent of adaptive config.
    for key, value in (('matching.enableAdaptiveScaler', 'true'),
                       ('matching.enableGetNumberOfPartitionsFromCache', 'true'),
                       ('matching.partitionUpscaleRPS', '1'),
                       ('matching.partitionUpscaleSustainedDuration', '1s'),
                       ('matching.adaptiveScalerUpdateInterval', '1s'),
                       ('matching.qpsTrackerInterval', '1s')):
        dynamic_text += f'\n{key}:\n  - value: {value}\n    constraints: {{taskListName: production-adaptive-scaler-probe, taskType: 0}}\n'
if args.probe_list_partitions:
    # Go engine.go getAllPartitions reads this key to build the ListTaskListPartitions answer.
    # Only the listing fixture needs three partitions. A global override also
    # routes crash/restart workflows to random child partitions while their
    # persistence checkpoints deliberately observe the root owner.
    for key in ('matching.numTasklistWritePartitions', 'matching.numTasklistReadPartitions'):
        dynamic_text += f'\n{key}:\n'
        for task_list in ('probe-list-partitions-root', 'probe-list-partitions-child', 'probe-durable-restart-root'):
            dynamic_text += f'  - value: 3\n    constraints: {{taskListName: {task_list}}}\n'
if args.probe_auto_config_hint:
    # go/config/dynamicconfig/development.yaml sets matching.enableClientAutoConfig to true; the probe asserts false,
    # so override the shipped value for this run (both Go and Rust read dynamic_text).
    enable_auto_config = 'matching.enableClientAutoConfig:\n- value: true\n'
    if enable_auto_config not in dynamic_text:
        sys.exit('development.yaml no longer sets matching.enableClientAutoConfig to true; update --probe-auto-config-hint')
    dynamic_text = dynamic_text.replace(enable_auto_config, enable_auto_config.replace('value: true', 'value: false'))
go_dynamic_text = dynamic_text
if args.matching_transport == 'thrift':
    # Go's direct outbounds for History and Matching become TChannel/Thrift
    # (common/rpc/params.go EnableGRPCOutbound -> NewDirectOutboundBuilder). The
    # Rust Matching dynamic config below is derived from dynamic_text and keeps
    # its own system.enableGRPCOutbound from --history-transport.
    go_dynamic_text += '\nsystem.enableGRPCOutbound:\n  - value: false\n'
dynamic_config.write_text(go_dynamic_text)
keys = ['FRONTEND_PORT', 'MATCHING_PORT', 'HISTORY_PORT', 'WORKER_PORT',
        'FRONTEND_PORT_GRPC', 'MATCHING_PORT_GRPC', 'HISTORY_PORT_GRPC',
        'FRONTEND_PORT_PPROF', 'MATCHING_PORT_PPROF', 'HISTORY_PORT_PPROF', 'WORKER_PORT_PPROF']
if production_matching or args.rust_matching or args.matching_restart:
    keys.append('RUST_MATCHING_PORT_GRPC')
if production_matching:
    keys.append('RUST_MATCHING_PORT')
    if args.matching_failure_recovery:
        keys.extend(['RUST_MATCHING_SECONDARY_PORT', 'RUST_MATCHING_SECONDARY_PORT_GRPC'])
if args.shard_distributor:
    keys.extend(['SD_FIXTURE_PORT', 'SD_FIXTURE_CONTROL_PORT'])
    if args.real_shard_distributor:
        keys.append('SD_ETCD_PORT')
reservations = [socket.socket() for _ in keys]
try:
    # Keep service listeners outside Linux's ephemeral source-port range.
    # After reservations close, Go startup opens many outbound connections;
    # bind(port=0) could let one consume a future Rust listener's port.
    ephemeral_start = 32768
    port_range = Path('/proc/sys/net/ipv4/ip_local_port_range')
    if port_range.exists():
        ephemeral_start = int(port_range.read_text().split()[0])
    listener_upper = min(30000, ephemeral_start)
    if listener_upper <= 10000:
        raise RuntimeError('no test listener range below ephemeral source ports')
    for listener in reservations:
        for attempt in range(1000):
            try:
                listener.bind(('127.0.0.1', 10000 + secrets.randbelow(listener_upper - 10000)))
                break
            except OSError as error:
                if error.errno != errno.EADDRINUSE:  # EADDRINUSE: choose another test listener.
                    raise
        else:
            raise RuntimeError('could not reserve a test listener port')
    ports = {key: str(listener.getsockname()[1]) for key, listener in zip(keys, reservations)}
finally:
    for listener in reservations:
        listener.close()
(work / 'ports.json').write_text(json.dumps(ports, indent=2) + '\n')
(config / 'base.yaml').write_text((root / 'go/config/base.yaml').read_text())
text = (root / 'go/config/development.yaml').read_text()
for key, value in ports.items():
    text = re.sub(r'\$\{' + key + r':\d+\}', value, text)
text = text.replace('"127.0.0.1:7933", "127.0.0.1:7934", "127.0.0.1:7935"',
    ', '.join(f'"127.0.0.1:{ports[key]}"' for key in ['FRONTEND_PORT', 'HISTORY_PORT', 'WORKER_PORT' if production_matching or args.rust_matching or args.matching_restart else 'MATCHING_PORT']))
text = text.replace('localhost:7833', f'localhost:{ports["FRONTEND_PORT_GRPC"]}')
text = text.replace('"config/dynamicconfig/development.yaml"', json.dumps(str(dynamic_config)))
if args.shard_distributor:
    # Go Frontend/History/Worker use the same shard-distributor endpoint and namespace as Rust Matching.
    text = text.replace('localhost:7943', f'127.0.0.1:{ports["SD_FIXTURE_PORT"]}')
    text = text.replace('namespace: cadence-matching-dev', 'namespace: matching')
# Keep archival outputs in this baseline's artifacts directory as well.
text = text.replace('/tmp/cadence_archival/development', str(work / 'history-archive'))
text = text.replace('/tmp/cadence_vis_archival/development', str(work / 'visibility-archive'))
text = text.replace('/tmp/blobstore', str(work / 'blobstore'))
# Go derives outbound Matching TLS from services.matching.rpc.tls. Keep the
# test CA private to this run and enable chain plus DNS/IP verification.
tls_files = None
if args.matching_rpc_tls:
    tls_dir = config / 'matching-tls'
    tls_dir.mkdir(exist_ok=True)
    ca_cert, ca_key = tls_dir / 'ca.crt', tls_dir / 'ca.key'
    server_cert, server_key, server_csr = tls_dir / 'matching.crt', tls_dir / 'matching.key', tls_dir / 'matching.csr'
    (tls_dir / 'matching.ext').write_text('subjectAltName=DNS:localhost,IP:127.0.0.1\nextendedKeyUsage=serverAuth\n')
    subprocess.run(['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '2', '-subj', '/CN=Cadence Matching Gate CA', '-keyout', str(ca_key), '-out', str(ca_cert)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    subprocess.run(['openssl', 'req', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost', '-keyout', str(server_key), '-out', str(server_csr)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    subprocess.run(['openssl', 'x509', '-req', '-in', str(server_csr), '-CA', str(ca_cert), '-CAkey', str(ca_key), '-CAcreateserial', '-days', '2', '-extfile', str(tls_dir / 'matching.ext'), '-out', str(server_cert)], check=True, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
    tls_files = (ca_cert, server_cert, server_key)
    matching_go_tls = ('      tls:\n        enabled: true\n'
        f'        caFile: {json.dumps(str(ca_cert))}\n'
        '        enableHostVerification: true\n        serverName: localhost\n')
    text, changed = re.subn(r'(?ms)(^  matching:\n    rpc:\n.*?)(?=^    metrics:)',
        lambda m: m.group(1) + matching_go_tls, text, count=1)
    if changed != 1:
        raise RuntimeError('could not configure Go Matching outbound TLS')
(config / 'development.yaml').write_text(text)
if args.cassandra:
    go_config = text
    go_config = re.sub(r'(?m)^(\s+hosts:)\s*.*$',
        lambda match: f'{match.group(1)} {json.dumps(args.cassandra_hosts)}\n{match.group(1)[:-len("hosts:")]}port: {args.cassandra_port}',
        go_config)
    go_config = go_config.replace('keyspace: "cadence"', f'keyspace: "{args.cassandra_keyspace}"')
    go_config = go_config.replace('keyspace: "cadence_visibility"', f'keyspace: "{args.cassandra_visibility_keyspace}"')
    (config / 'development_cassandra.yaml').write_text(go_config)
elif args.postgres:
    text = (root / 'go/config/development_postgres.yaml').read_text()
    text = re.sub(r'(?m)^(\s*databaseName:)\s*"cadence"\s*$', r'\1 ' + json.dumps(postgres_database), text, count=1)
    text = re.sub(r'(?m)^(\s*databaseName:)\s*"cadence_visibility"\s*$', r'\1 ' + json.dumps(postgres_visibility_database), text, count=1)
    text = re.sub(r'(?m)^(\s*connectAddr:)\s*"127\.0\.0\.1:5432"\s*$', r'\1 ' + json.dumps(postgres_addr), text)
    text = re.sub(r'(?m)^(\s*user:)\s*"postgres"\s*$', r'\1 ' + json.dumps(postgres_user), text)
    text = re.sub(r'(?m)^(\s*password:)\s*"cadence"\s*$', r'\1 ' + json.dumps(postgres_password), text)
    if postgres_sslmode:
        tls = '        tls:\n          enabled: true\n          sslmode: ' + json.dumps(postgres_sslmode) + '\n'
        for field, value in [('caFile', postgres_ca), ('certFile', postgres_cert), ('keyFile', postgres_key)]:
            if value: tls += f'          {field}: {json.dumps(value)}\n'
        text = re.sub(r'(?m)^(\s*maxConns:.*)$', r'\1\n' + tls, text)
    (config / 'development_postgres.yaml').write_text(text)
elif args.mysql:
    text = (root / 'go/config/development_mysql.yaml').read_text()
    text = re.sub(r'(?m)^(\s*databaseName:)\s*"cadence"\s*$', r'\1 ' + json.dumps(mysql_database), text, count=1)
    text = re.sub(r'(?m)^(\s*databaseName:)\s*"cadence_visibility"\s*$', r'\1 ' + json.dumps(mysql_visibility_database), text, count=1)
    text = re.sub(r'(?m)^(\s*connectAddr:)\s*"127\.0\.0\.1:3306"\s*$', r'\1 ' + json.dumps(mysql_addr), text)
    text = re.sub(r'(?m)^(\s*user:)\s*"root"\s*$', r'\1 ' + json.dumps(mysql_user), text)
    text = re.sub(r'(?m)^(\s*password:)\s*"cadence"\s*$', r'\1 ' + json.dumps(mysql_password), text)
    (config / 'development_mysql.yaml').write_text(text)
else:
    text = (root / 'go/config/development_sqlite.yaml').read_text()
    text = text.replace('"cadence.db"', json.dumps(str(work / 'cadence.db')))
    text = text.replace('"cadence_visibility.db"', json.dumps(str(work / 'cadence_visibility.db')))
    (config / 'development_sqlite.yaml').write_text(text)
if production_matching:
    rust_config = work / 'rust-matching.yaml'
    rust_dynamic_config = work / 'rust-dynamic-config.yaml'
    rust_dynamic_text = dynamic_text + (
        '\nsystem.enableGRPCOutbound:\n'
        f'  - value: {str(args.history_transport == "grpc").lower()}\n'
    )
    rust_dynamic_config.write_text(rust_dynamic_text)
    rust_text = (root / 'rust/config/development.yaml').read_text()
    if tls_files:
        _, server_cert, server_key = tls_files
        matching_rust_tls = ('      tls:\n        enabled: true\n'
            f'        certFile: {json.dumps(str(server_cert))}\n'
            f'        keyFile: {json.dumps(str(server_key))}\n')
        rust_text, changed = re.subn(r'(?ms)(^  matching:\n    rpc:\n.*?)(?=^    metrics:)',
            lambda m: m.group(1) + matching_rust_tls, rust_text, count=1)
        if changed != 1:
            raise RuntimeError('could not configure Rust Matching listener TLS')
    exporter_address = None
    if args.matching_exporter:
        # Keep exporters confined to Matching. The original Go services remain
        # untouched and no Go Matching process is started in this lane.
        if args.matching_exporter == 'prometheus':
            with socket.socket() as listener:
                listener.bind(('127.0.0.1', 0))
                exporter_address = f'127.0.0.1:{listener.getsockname()[1]}'
            matching_metrics_yaml = (
                '    metrics:\n'
                '      prometheus:\n'
                '        listenAddress: ' + json.dumps(exporter_address) + '\n'
                '        timerType: histogram\n'
            )
        else:
            with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as listener:
                listener.bind(('127.0.0.1', 0))
                exporter_address = f'127.0.0.1:{listener.getsockname()[1]}'
            matching_metrics_yaml = (
                f'    metrics:\n      {args.matching_exporter}:\n'
                '        hostPort: ' + json.dumps(exporter_address) + '\n'
            )
            if args.matching_exporter == 'm3':
                matching_metrics_yaml += '        service: cadence_matching\n        env: test\n'
            else:
                # Go documents 1432 bytes as its default safe UDP payload for
                # local traffic. Keep aggregates pending until SIGTERM through
                # reportingInterval; split their shutdown flush into safe packets.
                matching_metrics_yaml += '        flushInterval: 1h\n        flushBytes: 1432\n'
        matching_metrics_yaml = matching_metrics_yaml.replace(
            '    metrics:\n', '    metrics:\n      reportingInterval: 1h\n', 1)
        rust_text, replaced_metrics = re.subn(
            r'(?ms)^  matching:\n(.*?)(?=^  (?:frontend|history|worker):|\Z)',
            lambda match: '  matching:\n' + re.sub(
                r'(?ms)^    metrics:\n.*?(?=^    [a-zA-Z][\w-]*:|\Z)',
                '', match.group(1)) + matching_metrics_yaml,
            rust_text, count=1)
        if replaced_metrics != 1:
            raise RuntimeError('could not configure isolated Rust Matching exporter')
    database_name = json.dumps(str(work / 'cadence.db'))
    if args.postgres:
        tls_config = ''
        if postgres_sslmode:
            tls_config = '        tls:\n          enabled: true\n          sslmode: ' + json.dumps(postgres_sslmode) + '\n'
            for field, value in [('caFile', postgres_ca), ('certFile', postgres_cert), ('keyFile', postgres_key)]:
                if value: tls_config += f'          {field}: {json.dumps(value)}\n'
        persistence_config = (
            'persistence:\n  defaultStore: postgres-default\n  visibilityStore: postgres-visibility\n  numHistoryShards: 4\n  datastores:\n'
            '    postgres-default:\n      sql:\n        pluginName: postgres\n'
            '        databaseName: ' + json.dumps(postgres_database) + '\n'
            '        connectAddr: ' + json.dumps(postgres_addr) + '\n'
            '        user: ' + json.dumps(postgres_user) + '\n        password: ' + json.dumps(postgres_password) + '\n'
            '        nShards: 1\n        maxConns: 20\n' + tls_config +
            '    postgres-visibility:\n      sql:\n        pluginName: postgres\n'
            '        databaseName: ' + json.dumps(postgres_visibility_database) + '\n'
            '        connectAddr: ' + json.dumps(postgres_addr) + '\n'
            '        user: ' + json.dumps(postgres_user) + '\n        password: ' + json.dumps(postgres_password) + '\n'
            '        nShards: 1\n        maxConns: 2\n' + tls_config)
    elif args.mysql:
        persistence_config = (
            'persistence:\n'
            '  defaultStore: mysql-default\n'
            '  visibilityStore: mysql-visibility\n'
            '  numHistoryShards: 4\n'
            '  datastores:\n'
            '    mysql-default:\n'
            '      sql:\n'
            '        pluginName: mysql\n'
            '        databaseName: ' + json.dumps(mysql_database) + '\n'
            '        connectAddr: ' + json.dumps(mysql_addr) + '\n'
            '        connectProtocol: tcp\n'
            '        user: ' + json.dumps(mysql_user) + '\n'
            '        password: ' + json.dumps(mysql_password) + '\n'
            '        nShards: 1\n'
            '        maxConns: 20\n'
            '        maxIdleConns: 20\n'
            '    mysql-visibility:\n'
            '      sql:\n'
            '        pluginName: mysql\n'
            '        databaseName: ' + json.dumps(mysql_visibility_database) + '\n'
            '        connectAddr: ' + json.dumps(mysql_addr) + '\n'
            '        connectProtocol: tcp\n'
            '        user: ' + json.dumps(mysql_user) + '\n'
            '        password: ' + json.dumps(mysql_password) + '\n'
            '        nShards: 1\n'
            '        maxConns: 2\n'
            '        maxIdleConns: 2\n'
        )
    else:
        persistence_config = (
        'persistence:\n'
        '  defaultStore: sqlite-default\n'
        '  visibilityStore: sqlite-visibility\n'
        '  numHistoryShards: 4\n'
        '  datastores:\n'
        '    sqlite-default:\n'
        '      sql:\n'
        '        pluginName: sqlite\n'
        '        databaseName: ' + database_name + '\n'
        '        nShards: 1\n'
        '    sqlite-visibility:\n'
        '      sql:\n'
        '        pluginName: sqlite\n'
        '        databaseName: ' + json.dumps(str(work / 'cadence_visibility.db')) + '\n'
        )
    if args.cassandra:
        persistence_config = (
            'persistence:\n'
            '  defaultStore: cass-default\n'
            '  visibilityStore: cass-visibility\n'
            '  numHistoryShards: 4\n'
            '  datastores:\n'
            '    cass-default:\n'
            '      nosql:\n'
            '        pluginName: cassandra\n'
            f'        hosts: {json.dumps(args.cassandra_hosts)}\n'
            f'        port: {args.cassandra_port}\n'
            f'        keyspace: {args.cassandra_keyspace}\n'
            '        connectTimeout: 2s\n'
            '        timeout: 5s\n'
            '        consistency: LOCAL_QUORUM\n'
            '        serialConsistency: LOCAL_SERIAL\n'
            '    cass-visibility:\n'
            '      nosql:\n'
            '        pluginName: cassandra\n'
            f'        hosts: {json.dumps(args.cassandra_hosts)}\n'
            f'        port: {args.cassandra_port}\n'
            f'        keyspace: {args.cassandra_visibility_keyspace}\n'
        )
    if args.matching_dynamodb:
        persistence_config = persistence_config.replace('persistence:\n',
            'persistence:\n  matchingQueueDynamoDB:\n    table: ' + json.dumps(args.matching_dynamodb) +
            '\n    bootstrap: true\n', 1)
    if args.shard_distributor:
        rust_text = rust_text.replace('localhost:7943', f'127.0.0.1:{ports["SD_FIXTURE_PORT"]}')
        rust_text = rust_text.replace('namespace: cadence-matching-dev', 'namespace: matching')
    rust_text, replaced = re.subn(r'(?ms)^persistence:\n.*?(?=^ringpop:\n)', persistence_config, rust_text, count=1)
    if replaced != 1:
        raise RuntimeError('could not replace Rust Matching persistence config')
    seeds = ', '.join(json.dumps(f'127.0.0.1:{ports[key]}') for key in
                      ['FRONTEND_PORT', 'HISTORY_PORT', 'WORKER_PORT'])
    if args.matching_failure_recovery:
        seeds += ', ' + ', '.join(json.dumps(f'127.0.0.1:{ports[key]}') for key in
                                  ['RUST_MATCHING_PORT', 'RUST_MATCHING_SECONDARY_PORT'])
    rust_text, replaced = re.subn(r'(?m)^  bootstrapHosts: \[.*\]$', f'  bootstrapHosts: [{seeds}]', rust_text, count=1)
    if replaced != 1:
        raise RuntimeError('could not configure Rust Ringpop bootstrap hosts')
    # The compatibility probe launches Rust from the repository root. Keep
    # this path anchored to the isolated run directory so the transport and
    # isolation settings written above are the ones Rust actually loads.
    rust_text = rust_text.replace('filepath: "config/dynamicconfig/development.yaml"',
        'filepath: ' + json.dumps(str(rust_dynamic_config)))
    if args.matching_configstore:
        if not args.mysql:
            parser.error('--matching-configstore requires --mysql')
        if rust_text.count('  client: filebased') != 1:
            raise RuntimeError('could not switch Rust dynamicconfig.client to configstore')
        rust_text = rust_text.replace('  client: filebased', '  client: configstore')
    rust_config.write_text(rust_text)
    rust_secondary_config = None
    secondary_exporter_address = None
    if args.matching_failure_recovery and args.matching_exporter == 'prometheus':
        with socket.socket() as listener:
            listener.bind(('127.0.0.1', 0))
            secondary_exporter_address = f'127.0.0.1:{listener.getsockname()[1]}'
        secondary_metrics_config = work / 'rust-matching-secondary.yaml'
        secondary_text, replaced_secondary_metrics = re.subn(
            r'(?m)^(\s+listenAddress:)\s*' + re.escape(json.dumps(exporter_address)) + r'\s*$',
            lambda match: match.group(1) + ' ' + json.dumps(secondary_exporter_address),
            rust_text, count=1)
        if replaced_secondary_metrics != 1:
            raise RuntimeError('could not configure secondary Rust Matching Prometheus listener')
        secondary_metrics_config.write_text(secondary_text)
        rust_secondary_config = secondary_metrics_config
    (work / 'rust-matching-command.json').write_text(json.dumps([
        str(rust_matching_binary), 'start', '--config', str(rust_config), '--root', str(work),
        '--services', 'matching', '--port', '0', '--history-grpc-port', ports['HISTORY_PORT_GRPC'],
        '--matching-grpc-port', ports['RUST_MATCHING_PORT_GRPC'],
        '--matching-tchannel-port', ports['RUST_MATCHING_PORT'],
        '--data-dir', str(work / 'rust-matching-data')], indent=2) + '\n')
command = [str(binary), '--config', str(config), '--zone', 'cassandra' if args.cassandra else ('mysql' if args.mysql else ('postgres' if args.postgres else 'sqlite')), 'start',
           '--auto-setup', '--services', ','.join(go_services)]
environment = None
if (args.rust_matching or args.matching_restart) and not production_matching:
    import os
    command = [str(binary), '-test.run=^TestRustMatchingGoServices$', '-test.timeout=15m']
    environment = {**os.environ, 'CADENCE_GO_CONFIG': str(config), 'CADENCE_RUST_MATCHING_ADDR': f'127.0.0.1:{ports["RUST_MATCHING_PORT_GRPC"]}'}
results = {
    'topology': ('Go Frontend/History/Worker with Rust Matching via production Ringpop' if production_matching else ('Go Frontend/History/Worker with Rust Matching RPC' if args.rust_matching or args.matching_restart else ('Go services with Rust queue/History delivery boundary' if args.matching_delivery else 'all-Go'))),
    'goMatchingStarted': not (production_matching or args.rust_matching or args.matching_restart),
    'rustServices': rust_services,
    'goServices': go_services,
    'rustProductionBinary': str(rust_matching_binary) if production_matching else None,
    'ringpopGate': 'original Go PeerProvider is active; the production probe must discover Rust Matching through Go Frontend before SDK operations' if production_matching else 'test-only static PeerProvider overlay in Rust Matching compatibility mode',
    'historyTransport': args.history_transport if production_matching else None,
    'matchingTransport': args.matching_transport,
    'rustDynamicConfigFile': str(rust_dynamic_config) if production_matching else None,
    'historyRoutingGate': ('Rust Matching resolves History peers through its joined Ringpop view and uses the selected gRPC/Thrift-TChannel client' if production_matching else None),
    'acceptanceEligible': bool(args.cassandra) and not args.shard_distributor,
    'persistence': ({'backend': 'cassandra', 'hosts': args.cassandra_hosts, 'port': args.cassandra_port,
                     'defaultKeyspace': args.cassandra_keyspace, 'visibilityKeyspace': args.cassandra_visibility_keyspace}
                    if args.cassandra else ({'backend': 'dynamodb', 'table': args.matching_dynamodb,
                    'goPeersBackend': 'sqlite'} if args.matching_dynamodb else None)),
    'shardDistributor': ({'fixture': 'go/tests/shard-distributor-interoperability (pinned shard-manager handlers, in-memory store)',
                          'address': f'127.0.0.1:{ports["SD_FIXTURE_PORT"]}', 'control': f'http://127.0.0.1:{ports["SD_FIXTURE_CONTROL_PORT"]}',
                          'namespace': 'matching', 'onboardingPercentage': 100,
                          'real': bool(args.real_shard_distributor), 'etcdImage': args.etcd_image if args.real_shard_distributor else None} if args.shard_distributor else None),
    'serverCommand': command,
    'artifactsDirectory': str(work),
}


def copy_evidence(destination, results):
    """Copy the selected run evidence into a durable directory."""
    config_files = sorted(config.glob('*.yaml'))
    if production_matching:
        config_files += [Path(rust_config), Path(rust_dynamic_config)]
        if rust_secondary_config:
            config_files.append(Path(rust_secondary_config))
    binaries = {'goBinary': Path(binary)}
    if production_matching:
        binaries['rustProductionBinary'] = Path(rust_matching_binary)
    return matching_evidence.copy_evidence(
        destination,
        work=work,
        config_files=config_files,
        repository=root,
        binaries=binaries,
        results=results,
    )


environment_note = {key: value for key, value in os.environ.items()
                   if key.startswith('CADENCE_') and 'PASSWORD' not in key.upper()}
(work / 'command.txt').write_text(
    'env ' + ' '.join(f'{key}={value}' for key, value in sorted(environment_note.items())) + '\n'
    + ' '.join([shlex.quote(part) for part in [sys.executable, *sys.argv]]) + '\n')
if args.dry_run:
    (work / 'dry-run.json').write_text(json.dumps({
        'rustServices': rust_services, 'goServices': go_services,
        'goBinary': str(binary), 'rustMatchingBinary': str(rust_matching_binary) if production_matching else None,
        'rustMatchingBinaryIsPlanned': production_matching and not args.rust_production_binary,
        'serverCommand': command, 'rustCommandRecord': str(work / 'rust-matching-command.json') if production_matching else None,
        'matchingTransport': args.matching_transport, 'matchingRpcTls': args.matching_rpc_tls,
        'matchingTlsHostVerification': bool(args.matching_rpc_tls),
        'cassandra': args.cassandra, 'shardDistributor': args.shard_distributor,
        'probe': 'evals/e2e/matching/matching-service-compat.cjs' if production_matching or args.rust_matching or args.matching_restart
                 else ('evals/e2e/matching/matching-history-compat.cjs' if args.matching_delivery else 'evals/compat/service-workflow-compat.cjs')}, indent=2) + '\n')
    print(f'Dry run planned without building or starting services: {work / "dry-run.json"}', flush=True)
    sys.exit(0)
sd_fixture = {'process': None}
etcd = {'name': None}
etcd_prefix = f'gate-{os.getpid()}-{int(time.time())}'
sd_restart_stop = threading.Event()


def start_etcd():
    """Single-node etcd in a uniquely named container; never reuses another container."""
    name = f'cadence-rust-gate-etcd-{os.getpid()}-{int(time.time())}'
    etcd['name'] = name
    subprocess.run(['docker', 'run', '-d', '--name', name, '--memory', '512m', '--memory-swap', '512m', '--cpus', '0.5', '--pids-limit', '512', '-p', f'127.0.0.1:{ports["SD_ETCD_PORT"]}:2379', args.etcd_image,
                    'etcd', '--name', 'gate', '--data-dir', '/tmp/etcd-data',
                    '--listen-client-urls', 'http://0.0.0.0:2379', '--advertise-client-urls', 'http://0.0.0.0:2379'],
                   check=True, stdout=subprocess.DEVNULL)
    deadline = time.monotonic() + 60
    while subprocess.run(['docker', 'exec', name, 'etcdctl', 'endpoint', 'health'], stdout=subprocess.DEVNULL,
                         stderr=subprocess.DEVNULL).returncode != 0:
        if time.monotonic() > deadline:
            raise RuntimeError(f'etcd container {name} did not become healthy')
        time.sleep(1)


def stop_etcd():
    name, etcd['name'] = etcd['name'], None
    if name:
        subprocess.run(['docker', 'rm', '-f', '-v', name], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)


def build_real_sd():
    """One Go build, queued behind cargo on the shared lock; the launcher binary is exec'd afterwards."""
    prebuilt = os.environ.get('CADENCE_SD_REAL_LAUNCHER')
    if prebuilt:  # built beforehand under the cargo lock so a gate can hold the lock for its whole run
        return Path(prebuilt)
    binary = work / 'shard-distributor-real'
    env = {**os.environ, 'GOFLAGS': '-p=2', 'GOMAXPROCS': '2'}
    subprocess.run(['flock', '/tmp/cargo.lock', 'nice', '-n', '10', 'ionice', '-c3', 'go', 'build', '-o', str(binary),
                    './tests/shard-distributor-real'], cwd=root / 'go', env=env, check=True)
    return binary


def start_sd_fixture():
    """Start the shard-manager fixture (or real launcher) on its reserved ports; wait for its ready line."""
    env = {**os.environ, 'SD_FIXTURE_ADDR': f'127.0.0.1:{ports["SD_FIXTURE_PORT"]}',
           'SD_FIXTURE_CONTROL_ADDR': f'127.0.0.1:{ports["SD_FIXTURE_CONTROL_PORT"]}'}
    sd_command = ['go', 'run', './tests/shard-distributor-interoperability']
    if args.real_shard_distributor:
        env.update({'SD_REAL_ADDR': env['SD_FIXTURE_ADDR'], 'SD_REAL_CONTROL_ADDR': env['SD_FIXTURE_CONTROL_ADDR'],
                    'SD_REAL_ETCD': f'127.0.0.1:{ports["SD_ETCD_PORT"]}', 'SD_REAL_PREFIX': etcd_prefix,
                    'SD_REAL_NAMESPACE': 'matching', 'SD_REAL_HEARTBEAT_TTL': '5s'})
        sd_command = [str(sd_fixture['binary'])]
    log = (work / 'shard-distributor-fixture.log').open('a')
    process = subprocess.Popen(sd_command, cwd=root / 'go',
                               stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=log, text=True, env=env,
                               start_new_session=True)
    ready = process.stdout.readline()
    if not ready:
        raise RuntimeError(f'shard-distributor fixture exited during startup; see {work / "shard-distributor-fixture.log"}')
    sd_fixture['process'] = process
    return json.loads(ready)


def stop_sd_fixture(sig=signal.SIGKILL):
    process = sd_fixture['process']
    if process is not None and process.poll() is None:
        try:
            os.killpg(process.pid, sig)
        except ProcessLookupError:
            pass
        process.wait(timeout=20)
    sd_fixture['process'] = None


def watch_sd_restarts():
    """Restart the fixture (empty state, same ports) whenever the probe drops restart.request."""
    request, done = sd_dir / 'restart.request', sd_dir / 'restart.done'
    while not sd_restart_stop.wait(0.25):
        if request.exists():
            request.unlink()
            stop_sd_fixture()
            start_sd_fixture()
            done.write_text('ok\n')


def seed_mysql_config(values, *, operational=False):
    seed_binary = args.configstore_seed_binary or (work / 'configstore-seed')
    if not args.configstore_seed_binary and not seed_binary.exists():
        subprocess.run(
            ['nice', 'ionice', '-c3', 'go', 'build', '-o', str(seed_binary), './tests/configstore-seed'],
            cwd=root / 'go', env={**os.environ, 'GOFLAGS': '-p=2', 'GOMAXPROCS': '2'}, check=True,
        )
    command = [
        str(seed_binary), f'{mysql_user}:{mysql_password}@{mysql_addr}',
        mysql_database, json.dumps(values),
    ]
    if operational:
        command.append('operational')
    seed = subprocess.run(command, capture_output=True, text=True)
    log_name = 'operational-configstore-seed.log' if operational else 'configstore-seed.log'
    (work / log_name).write_text(seed.stdout + seed.stderr)
    if seed.returncode:
        raise RuntimeError(f'configstore seed failed: {seed.stderr}')
    return {'values': values, 'output': seed.stdout.strip()}


exit_code = 0
failure = None
sd_thread = None
# A TERM from the orchestrator must still run the finally block that removes the etcd container.
signal.signal(signal.SIGTERM, lambda *_: sys.exit(143))
try:
    if args.shard_distributor:
        sd_dir = work / 'sd-control'
        sd_dir.mkdir(exist_ok=True)
        if args.real_shard_distributor:
            sd_fixture['binary'] = build_real_sd()
            start_etcd()
            results['etcd'] = {'container': etcd['name'], 'image': args.etcd_image, 'port': ports['SD_ETCD_PORT'], 'prefix': etcd_prefix}
        results['shardDistributorFixture'] = start_sd_fixture()
        sd_thread = threading.Thread(target=watch_sd_restarts, daemon=True)
        sd_thread.start()
    with (work / 'server.log').open('w') as log:
        server = subprocess.Popen(command, cwd=work, stdout=log, stderr=subprocess.STDOUT, env=environment)
        try:
            deadline = time.monotonic() + 90
            wait_for_worker = 'worker' in go_services
            worker_ready_marker = '"msg":"worker started"'
            worker_ready = not wait_for_worker
            frontend_ready = False
            while True:
                if server.poll() is not None:
                    raise RuntimeError(f'Go baseline exited; see {work / "server.log"}')
                if not frontend_ready:
                    try:
                        with socket.create_connection(('127.0.0.1', int(ports['FRONTEND_PORT_GRPC'])), timeout=0.5):
                            frontend_ready = True
                    except OSError:
                        pass
                if wait_for_worker and not worker_ready:
                    worker_ready = worker_ready_marker in (work / 'server.log').read_text(errors='replace')
                if frontend_ready and worker_ready:
                    break
                if time.monotonic() >= deadline:
                    waiting_for = []
                    if not frontend_ready:
                        waiting_for.append('Frontend TCP listener')
                    if not worker_ready:
                        waiting_for.append('Go Worker readiness log (worker started)')
                    raise RuntimeError(f'Go baseline startup timed out waiting for {" and ".join(waiting_for)}')
                time.sleep(0.1)
            if args.shard_distributor:
                # Go auto-setup has now created the operational config table.
                # The fixture assigns ephemeral shards by task-list name.
                results['shardDistributorOperationalConfig'] = seed_mysql_config({
                    'matching.percentageOnboardedToShardManager': 100,
                    'matching.shardTaskListsByHashForShardManager': False,
                }, operational=True)
            results['workerReadiness'] = {
                'required': wait_for_worker,
                'marker': worker_ready_marker if wait_for_worker else None,
                'observed': worker_ready,
            }
            with (work / 'probe.log').open('w') as output:
                if production_matching:
                    probe = ['node', str(root / 'evals/e2e/matching/matching-service-compat.cjs'),
                        f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["HISTORY_PORT_GRPC"]}',
                        f'127.0.0.1:{ports["RUST_MATCHING_PORT_GRPC"]}', str(work / 'rust-matching'), f'127.0.0.1:{ports["FRONTEND_PORT"]}',
                        'restart' if args.matching_restart else '', str(server.pid), 'production']
                elif args.rust_matching or args.matching_restart:
                    probe = ['node', str(root / 'evals/e2e/matching/matching-service-compat.cjs'),
                        f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["HISTORY_PORT_GRPC"]}',
                        f'127.0.0.1:{ports["RUST_MATCHING_PORT_GRPC"]}', str(work / 'rust-matching'), f'127.0.0.1:{ports["FRONTEND_PORT"]}',
                        'restart' if args.matching_restart else '', str(server.pid)]
                elif args.matching_delivery:
                    probe = ['node', str(root / 'evals/e2e/matching/matching-history-compat.cjs'),
                        f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["HISTORY_PORT_GRPC"]}']
                elif args.adaptive_go_control:
                    probe = ['node', str(root / 'evals/e2e/matching/matching-adaptive-go-control.cjs'),
                        f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["MATCHING_PORT_GRPC"]}',
                        f'127.0.0.1:{ports["FRONTEND_PORT"]}', str(work), f'127.0.0.1:{ports["MATCHING_PORT"]}']
                else:
                    probe = ['node', str(root / 'evals/compat/service-workflow-compat.cjs'),
                        f'127.0.0.1:{ports["FRONTEND_PORT_GRPC"]}', f'127.0.0.1:{ports["MATCHING_PORT_GRPC"]}']
                probe_environment = None
                if args.matching_cold_domain_metric_probe:
                    probe_environment = {**os.environ, 'CADENCE_MATCHING_COLD_DOMAIN': cold_domain_name}
                if args.adaptive_go_control and args.probe_adaptive_retry_only:
                    probe_environment = {**(probe_environment or os.environ), 'CADENCE_ADAPTIVE_RETRY_ONLY': '1'}
                udp_capture = None
                udp_thread = None
                udp_packets = []
                udp_stop = threading.Event()
                prometheus_scrape_count = [0]
                prometheus_last_scrape = [None]
                prometheus_thread = None
                if args.matching_exporter in ('statsd', 'm3'):
                    udp_capture = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                    udp_capture.bind(('127.0.0.1', int(exporter_address.rsplit(':', 1)[1])))
                    udp_capture.settimeout(0.1)

                    def collect_udp():
                        while True:
                            try:
                                packet, _ = udp_capture.recvfrom(65535)
                                udp_packets.append((packet, time.time_ns()))
                            except socket.timeout:
                                if udp_stop.is_set():
                                    break

                    udp_thread = threading.Thread(target=collect_udp, daemon=True)
                    udp_thread.start()
                elif args.matching_exporter == 'prometheus':
                    prometheus_capture = gzip.open(
                        work / 'prometheus-scrape-samples.jsonl.gz', 'wt', encoding='utf-8')
                    def scrape_prometheus():
                        while not udp_stop.is_set():
                            addresses = [exporter_address]
                            if secondary_exporter_address:
                                addresses.append(secondary_exporter_address)
                            for address in addresses:
                                try:
                                    with urllib.request.urlopen(f'http://{address}/metrics', timeout=1) as response:
                                        scrape = response.read().decode('utf-8')
                                        if any(line and not line.startswith('#') for line in scrape.splitlines()):
                                            prometheus_capture.write(json.dumps({
                                                'capturedAtUnixNs': time.time_ns(), 'endpoint': address,
                                                'body': scrape}) + '\n')
                                            prometheus_capture.flush()
                                            prometheus_scrape_count[0] += 1
                                            prometheus_last_scrape[0] = scrape
                                except Exception:
                                    pass
                            udp_stop.wait(0.2)

                    prometheus_thread = threading.Thread(target=scrape_prometheus, daemon=True)
                    prometheus_thread.start()
                if matching_test_executable and (args.rust_matching or args.matching_restart):
                    probe_environment = {**os.environ, 'CADENCE_MATCHING_DELIVERY_TEST_EXECUTABLE': str(matching_test_executable)}
                if production_matching:
                    probe_environment = {**os.environ,
                        'CADENCE_RUST_MATCHING_PRODUCTION_BINARY': str(rust_matching_binary),
                        'CADENCE_RUST_MATCHING_PRODUCTION_CONFIG': str(rust_config),
                        'CADENCE_RUST_MATCHING_PRODUCTION_TCHANNEL': ports['RUST_MATCHING_PORT'],
                        'CADENCE_RUST_MATCHING_PRODUCTION_GRPC_PORT': ports['RUST_MATCHING_PORT_GRPC'],
                        'CADENCE_RUST_MATCHING_PRODUCTION_HISTORY_GRPC_PORT': ports['HISTORY_PORT_GRPC'],
                        'CADENCE_RUST_MATCHING_PRODUCTION_DATA_DIR': str(work / 'rust-matching-data'),
                        'CADENCE_MATCHING_SQLITE_DB': str(work / 'cadence.db')}
                    if args.matching_dynamodb:
                        probe_environment['CADENCE_MATCHING_DYNAMODB_TABLE'] = args.matching_dynamodb
                    if rust_secondary_config:
                        probe_environment['CADENCE_RUST_MATCHING_SECONDARY_CONFIG'] = str(rust_secondary_config)
                    if args.matching_cold_domain_metric_probe:
                        probe_environment['CADENCE_MATCHING_COLD_DOMAIN'] = cold_domain_name
                    if args.postgres:
                        pg_host, pg_port = postgres_addr.rsplit(':', 1)
                        probe_environment.update({
                            'CADENCE_MATCHING_POSTGRES': '1', 'CADENCE_POSTGRES_HOST': pg_host,
                            'CADENCE_POSTGRES_PORT': pg_port, 'CADENCE_POSTGRES_USER': postgres_user,
                            'CADENCE_POSTGRES_PASSWORD': postgres_password, 'CADENCE_POSTGRES_DATABASE': postgres_database,
                            'CADENCE_POSTGRES_SSLMODE': postgres_sslmode, 'CADENCE_POSTGRES_CA_FILE': postgres_ca,
                            'CADENCE_POSTGRES_CERT_FILE': postgres_cert, 'CADENCE_POSTGRES_KEY_FILE': postgres_key})
                    elif args.mysql:
                        probe_environment.update({
                            'CADENCE_MATCHING_MYSQL': '1',
                            'CADENCE_MYSQL_HOST': mysql_host,
                            'CADENCE_MYSQL_PORT': mysql_port,
                            'CADENCE_MYSQL_USER': mysql_user,
                            'CADENCE_MYSQL_PASSWORD': mysql_password,
                            'CADENCE_MYSQL_DATABASE': mysql_database,
                        })
                        if os.environ.get('CADENCE_MYSQL_DOCKER_CONTAINER'):
                            probe_environment['CADENCE_MYSQL_DOCKER_CONTAINER'] = os.environ['CADENCE_MYSQL_DOCKER_CONTAINER']
                    if tls_files:
                        probe_environment['CADENCE_MATCHING_GRPC_CA_FILE'] = str(tls_files[0])
                        probe_environment['CADENCE_MATCHING_SERVER_CERT_FILE'] = str(tls_files[1])
                    probe_environment['CADENCE_MATCHING_TRANSPORT'] = args.matching_transport
                    if args.matching_backlog_forward:
                        probe_environment['CADENCE_MATCHING_BACKLOG_FORWARD'] = '1'
                    for flag, name in ((args.probe_pg_gc_domain, 'CADENCE_PROBE_PG_GC_DOMAIN'), (args.probe_query_standby, 'CADENCE_PROBE_QUERY_STANDBY'),
                                       (args.probe_list_partitions, 'CADENCE_PROBE_LIST_PARTITIONS'), (args.probe_durable_restart, 'CADENCE_PROBE_DURABLE_RESTART'), (args.probe_auto_config_hint, 'CADENCE_PROBE_AUTO_CONFIG_HINT'),
                                       (args.probe_active_offer, 'CADENCE_PROBE_ACTIVE_OFFER'),
                                       (args.probe_adaptive_scaler, 'CADENCE_PROBE_ADAPTIVE_SCALER')):
                        if flag:
                            probe_environment[name] = '1'
                    if args.probe_adaptive_retry_only:
                        probe_environment['CADENCE_ADAPTIVE_RETRY_ONLY'] = '1'
                    if args.matching_configstore:
                        seed_values = {
                            'matching.longPollExpirationInterval': '2s',
                            'matching.enableStandbyTaskCompletion': True,
                            'matching.enableClientAutoConfig': True,
                            'system.enableTasklistIsolation': True,
                            'system.allIsolationGroups': ['zone-a', 'zone-b'],
                            'system.enableGRPCOutbound': args.history_transport == 'grpc',
                        }
                        results['configstoreSeed'] = seed_mysql_config(seed_values)
                        probe_environment['CADENCE_MATCHING_CONFIGSTORE_POLL_MS'] = '2000'
                    if args.cassandra:
                        probe_environment.update({
                            'CADENCE_MATCHING_CASSANDRA_GATE': '1',
                            'CADENCE_CASSANDRA_CONTACT_POINTS': args.cassandra_hosts,
                            'CADENCE_CASSANDRA_PORT': str(args.cassandra_port),
                            'CADENCE_CASSANDRA_KEYSPACE': args.cassandra_keyspace})
                        probe_environment.pop('CADENCE_MATCHING_SQLITE_DB', None)
                    if args.shard_distributor:
                        probe_environment.update({
                            'CADENCE_MATCHING_SHARD_DISTRIBUTOR_CONTROL': f'http://127.0.0.1:{ports["SD_FIXTURE_CONTROL_PORT"]}',
                            'CADENCE_MATCHING_SHARD_DISTRIBUTOR_NAMESPACE': 'matching',
                            'CADENCE_MATCHING_SHARD_DISTRIBUTOR_RESTART_DIR': str(sd_dir)})
                        if args.real_shard_distributor:
                            probe_environment['CADENCE_MATCHING_SHARD_DISTRIBUTOR_REAL'] = '1'
                    if args.matching_failure_recovery:
                        probe_environment.update({
                            'CADENCE_RUST_MATCHING_SECONDARY_TCHANNEL': ports['RUST_MATCHING_SECONDARY_PORT'],
                            'CADENCE_RUST_MATCHING_SECONDARY_GRPC_PORT': ports['RUST_MATCHING_SECONDARY_PORT_GRPC'],
                            'CADENCE_MATCHING_FAILURE_RECOVERY': '1',
                        })
                result = subprocess.run(probe, cwd=root, stdout=output, stderr=subprocess.STDOUT,
                    env=probe_environment, timeout=1200 if args.matching_dynamodb or (args.matching_restart and production_matching) else (900 if args.matching_restart or args.matching_backlog_forward or args.matching_failure_recovery or args.probe_query_standby or args.probe_list_partitions or args.probe_durable_restart or args.probe_adaptive_scaler or args.adaptive_go_control or args.probe_pg_gc_domain else (600 if args.matching_delivery or args.rust_matching else 120)))
                if udp_capture:
                    udp_stop.set()
                    udp_thread.join(timeout=2)
                    udp_capture.close()
                    (work / f'{args.matching_exporter}-packets.json').write_text(
                        ''.join(json.dumps({'base64': base64.b64encode(packet).decode('ascii'),
                                            'capturedAtUnixNs': captured_at}) + '\n'
                                for packet, captured_at in udp_packets))
                elif args.matching_exporter == 'prometheus':
                    udp_stop.set()
                    prometheus_thread.join(timeout=2)
                    prometheus_capture.close()
                    if prometheus_scrape_count[0]:
                        (work / 'prometheus-scrape.txt').write_text(prometheus_last_scrape[0])
                    else:
                        (work / 'prometheus-scrape-error.txt').write_text(
                            'no successful scrape with metric samples during the SDK probe\n')
            results['probeExitCode'] = result.returncode
            results['goServicesPid'] = server.pid
            results['goServicesAliveAfterProbe'] = server.poll() is None
            results['matchingExporter'] = args.matching_exporter
            results['matchingExporterAddress'] = exporter_address if production_matching else None
            results['matchingExporterEndpoints'] = ([exporter_address] + ([secondary_exporter_address]
                if secondary_exporter_address else [])) if production_matching else None
            observations_path = work / 'rust-matching' / 'db-observations.json'
            if not observations_path.is_file():
                observations_path = work / 'db-observations.json'
            if observations_path.is_file():
                observations = json.loads(observations_path.read_text())
                results['taskGarbageCollection'] = observations.get('taskGarbageCollection')
                results['domainMetadata'] = observations.get('domainMetadata')
                results['decoderFixtureCases'] = observations.get('decoderFixtureCases')
            if args.mysql:
                try:
                    results['goSchemaOnly'] = check_go_schema_only()
                except Exception as error:  # the schema observation must not mask the probe failure
                    results['goSchemaOnly'] = {'error': f'{type(error).__name__}: {error}'}
            (work / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
            if result.returncode:
                raise RuntimeError(f'Go baseline probe failed; see {work / "probe.log"}')
            if args.matching_exporter:
                probe_result = None
                for line in reversed((work / 'probe.log').read_text().splitlines()):
                    try:
                        candidate = json.loads(line)
                    except json.JSONDecodeError:
                        continue
                    if isinstance(candidate, dict) and isinstance(candidate.get('domain'), str):
                        probe_result = candidate
                        break
                if probe_result is None:
                    raise RuntimeError('SDK probe did not report its registered domain for exporter label validation')
                semantics = validate_matching_exporter(
                    args.matching_exporter, work, root, probe_result['domain'], cold_domain_name,
                    ([exporter_address, secondary_exporter_address]
                     if secondary_exporter_address else None))
                results['matchingExporterSemantics'] = semantics
                (work / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
        finally:
            server.terminate()
            try:
                server.wait(timeout=20)
            except subprocess.TimeoutExpired:
                server.kill()
                server.wait(timeout=10)
except BaseException as error:
    exit_code = 1
    failure = f'{type(error).__name__}: {error}'
    raise
finally:
    sd_restart_stop.set()
    if sd_thread is not None:
        sd_thread.join(timeout=5)
    stop_sd_fixture()
    stop_etcd()
    results['runExitCode'] = exit_code
    results['failure'] = failure
    (work / 'run.exit').write_text(f'{exit_code}\n')
    (work / 'results.json').write_text(json.dumps(results, indent=2) + '\n')
    print('GATE SUMMARY failed:', [failure or 'run exit code %s' % exit_code] if exit_code else [], flush=True)
    if args.evidence_dir:
        copied = copy_evidence(args.evidence_dir, results)
        print(f'Selected evidence copied to {args.evidence_dir}: {copied}', flush=True)
if args.cassandra:
    print(f'Cassandra mixed-service Matching gate finished (service parity audit still required): {work / "results.json"}', flush=True)
elif production_matching:
    print(f'Preliminary production process probe completed; it is not Matching acceptance evidence: {work / "results.json"}', flush=True)
else:
    print(f'Service baseline passed: {work / "results.json"}', flush=True)
