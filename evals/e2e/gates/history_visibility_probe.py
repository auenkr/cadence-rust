"""Replay category 4 rows serialized by the pinned Go History task serializer."""
import base64
import json
import os
import subprocess
import sys
import time
from collections import defaultdict
from uuid import UUID, uuid4

# Cassandra keys from Go's nosqlplugin/cassandra constants and task queries.
VISIBILITY_TS = 946684800000
ROW_KEYS = 'shard_id=%s AND type=%s AND domain_id=%s AND workflow_id=%s AND run_id=%s AND visibility_ts=%s'
TABLES = ('open_executions', 'closed_executions', 'closed_executions_v2')
WORKFLOW_TYPE = 'HistoryVisibilityProbe'


def task_partition(shard, row_type, sentinel):
    return (shard, row_type, UUID(f'10000000-{sentinel}-f000-f000-000000000000'),
            f'20000000-{sentinel}-f000-f000-000000000000',
            UUID(f'30000000-{sentinel}-f000-f000-000000000000'), VISIBILITY_TS)


def wait_for(label, check, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = check()
        if result:
            return result
        time.sleep(2)
    raise AssertionError(f'timed out waiting for {label}')


def run_probe(address, idl, work, serializer, stop_history, restart_history, record):
    import grpc
    from cassandra.cluster import Cluster
    from google.protobuf.duration_pb2 import Duration

    generated = work / 'visibility-probe-gen'
    generated.mkdir(exist_ok=True)
    subprocess.run([
        sys.executable, '-m', 'grpc_tools.protoc', f'-I{idl}',
        f'--python_out={generated}', f'--grpc_python_out={generated}',
        *map(str, sorted((idl / 'uber/cadence/api/v1').glob('*.proto'))),
    ], check=True, timeout=30)
    sys.path.insert(0, str(generated))
    from uber.cadence.api.v1 import common_pb2, tasklist_pb2
    from uber.cadence.api.v1 import service_domain_pb2, service_domain_pb2_grpc
    from uber.cadence.api.v1 import service_workflow_pb2, service_workflow_pb2_grpc

    identity = 'history-visibility-probe'
    domain = f'{identity}-{uuid4().hex[:12]}'
    metadata = (('rpc-service', 'cadence-frontend'), ('rpc-encoding', 'proto'),
                ('rpc-caller', identity))

    def call(method, request):
        return method(request, metadata=metadata, timeout=20)

    with grpc.insecure_channel(address) as channel:
        domains = service_domain_pb2_grpc.DomainAPIStub(channel)
        workflows = service_workflow_pb2_grpc.WorkflowAPIStub(channel)
        call(domains.RegisterDomain, service_domain_pb2.RegisterDomainRequest(
            name=domain, workflow_execution_retention_period=Duration(seconds=86400),
        ))
        domain_id = UUID(call(domains.DescribeDomain, service_domain_pb2.DescribeDomainRequest(
            name=domain,
        )).domain.id)
        fixtures = {}
        for kind in ('start', 'upsert', 'close'):
            workflow_id = f'{domain}-{kind}'
            request = service_workflow_pb2.StartWorkflowExecutionRequest(
                domain=domain, workflow_id=workflow_id, request_id=str(uuid4()),
                workflow_type=common_pb2.WorkflowType(name=WORKFLOW_TYPE),
                task_list=tasklist_pb2.TaskList(name=workflow_id),
                execution_start_to_close_timeout=Duration(seconds=900),
                task_start_to_close_timeout=Duration(seconds=60),
            )
            if kind == 'upsert':
                # Go treats this attribute as a successful no-op in basic visibility.
                request.search_attributes.indexed_fields['CadenceChangeVersion'].data = b'"probe-1"'

            def start():
                try:
                    return call(workflows.StartWorkflowExecution, request)
                except grpc.RpcError as err:
                    if 'domain exists but cannot be loaded' not in (err.details() or ''):
                        raise
                    return None

            run_id = UUID(wait_for(f'{kind} workflow start', start, timeout=60).run_id)
            fixtures[kind] = {'Kind': kind, 'Domain': str(domain_id),
                              'Workflow': workflow_id, 'Run': str(run_id)}
        close = fixtures['close']
        call(workflows.TerminateWorkflowExecution, service_workflow_pb2.TerminateWorkflowExecutionRequest(
            domain=domain, identity=identity, reason='persist state for category 4 close replay',
            workflow_execution=common_pb2.WorkflowExecution(workflow_id=close['Workflow'], run_id=close['Run']),
        ))

    def go_fixture(**request):
        result = subprocess.run(
            [serializer], input=json.dumps(request), capture_output=True, text=True, timeout=15,
        )
        if result.returncode:
            raise AssertionError(result.stderr)
        return json.loads(result.stdout)

    cluster = Cluster(os.environ['CADENCE_CASSANDRA_CONTACT_POINTS'].split(','),
                      port=int(os.environ['CADENCE_CASSANDRA_PORT']))
    try:
        db = cluster.connect(os.environ['CADENCE_CASSANDRA_KEYSPACE'])
        vis = cluster.connect(os.environ['CADENCE_CASSANDRA_VISIBILITY_KEYSPACE'])

        def visibility(table):
            rows = vis.execute(f'SELECT * FROM {table} WHERE domain_id=%s AND domain_partition=0', (domain_id,))
            return {str(row.run_id): row._asdict() for row in rows}

        def task_rows(partition):
            return list(db.execute(f'SELECT task_id, data, data_encoding FROM executions WHERE {ROW_KEYS}', partition))

        def shard_row(shard):
            return db.execute(f'SELECT range_id, data, data_encoding FROM executions WHERE {ROW_KEYS} AND task_id=-11',
                              task_partition(shard, 0, '1000')).one()

        def exclusive_ack(row):
            if row.data:
                return go_fixture(Kind='ack', Encoding=row.data_encoding,
                                  Data=base64.b64encode(row.data).decode('ascii'))
            return None

        shards = defaultdict(list)
        for task in fixtures.values():
            for shard in range(4):
                row = db.execute(
                    f'SELECT workflow_last_write_version FROM executions WHERE {ROW_KEYS} AND task_id=-10',
                    (shard, 1, domain_id, task['Workflow'], UUID(task['Run']), VISIBILITY_TS),
                ).one()
                if row is not None:
                    task['Version'] = row.workflow_last_write_version
                    shards[shard].append(task)
                    break
            else:
                raise AssertionError(f'workflow was not persisted: {task}')

        expected = {
            TABLES[0]: {fixtures['start']['Run'], fixtures['upsert']['Run']},
            TABLES[1]: {close['Run']},
            TABLES[2]: {close['Run']},
        }

        def baseline_rows():
            result = {table: visibility(table) for table in TABLES}
            return result if all(set(result[table]) == expected[table] for table in TABLES) else None

        baseline = wait_for('ordinary workflow visibility', baseline_rows)
        wait_for('ordinary transfer rows to drain', lambda: all(
            not task_rows(task_partition(shard, 2, '3000')) for shard in shards
        ))
        record('visibility-baseline', True, json.dumps(baseline, default=str))

        stop_history()
        # Visibility writes use the workflow event timestamp on retries. Truncate the
        # disposable visibility tables so a newer tombstone cannot mask a replay.
        for table in TABLES:
            vis.execute(f'TRUNCATE {table}')
            assert not visibility(table), f'{table} still contains the baseline'

        seeded = {}
        for shard, tasks in shards.items():
            partition = task_partition(shard, 12, 'd000')
            assert not task_rows(partition), 'ordinary workflow activity wrote category 4 rows'
            shard_info = shard_row(shard)
            ack = exclusive_ack(shard_info)
            # Reserve unused IDs near the end of the retired 20-bit task ID range.
            # The restarted owner advances range_id, making these rows readable.
            first_id = ((shard_info.range_id + 1) << 20) - len(tasks) - 1
            assert ack is None or first_id >= ack, (first_id, ack)
            for offset, task in enumerate(tasks):
                task['TaskID'] = first_id + offset
                encoded = go_fixture(**task)
                db.execute(
                    'INSERT INTO executions (shard_id,type,domain_id,workflow_id,run_id,visibility_ts,task_id,'
                    'data,data_encoding,created_time) VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,toTimestamp(now()))',
                    (*partition, task['TaskID'], base64.b64decode(encoded['Data']), encoded['Encoding']),
                )
            assert {row.task_id for row in task_rows(partition)} == {task['TaskID'] for task in tasks}
            seeded[shard] = {'priorRangeID': shard_info.range_id, 'priorExclusiveAck': ack,
                             'fixtures': tasks}
        (work / 'visibility-fixtures.json').write_text(json.dumps(seeded, indent=2))
        record('visibility-fixtures-persisted', True, json.dumps(seeded))

        restart_history()

        def replayed():
            evidence = {}
            for shard, state in seeded.items():
                row = shard_row(shard)
                ack = exclusive_ack(row)
                if (row.range_id <= state['priorRangeID'] or ack is None
                        or ack <= max(task['TaskID'] for task in state['fixtures'])
                        or task_rows(task_partition(shard, 12, 'd000'))):
                    return None
                evidence[shard] = {'rangeID': row.range_id, 'exclusiveAck': ack, 'taskRows': 0}
            return evidence

        acked = wait_for('persisted category 4 acknowledgments and deleted rows', replayed)
        record('visibility-fixtures-acknowledged-and-deleted', True, json.dumps(acked))

        # Compare replayed records to the normal workflow-derived baseline. The
        # update time is assigned when the processor runs and can differ on replay.
        started_run = fixtures['start']['Run']
        expected[TABLES[0]].remove(fixtures['upsert']['Run'])
        observed = {table: visibility(table) for table in TABLES}
        for table, run_ids in expected.items():
            assert set(observed[table]) == run_ids, (table, observed[table], run_ids)
            for run_id in run_ids:
                previous = baseline[table][run_id]
                for field in ('workflow_id', 'workflow_type_name', 'task_list', 'start_time', 'execution_time'):
                    assert observed[table][run_id][field] == previous[field], (table, field, observed[table][run_id])
                if table != 'open_executions':
                    for field in ('status', 'close_time', 'history_length'):
                        assert observed[table][run_id][field] == previous[field], (table, field, observed[table][run_id])
        evidence = {'start': observed[TABLES[0]][started_run], 'upsert': 'no basic visibility row',
                    'close': {table: observed[table][close['Run']] for table in TABLES[1:]},
                    'acknowledgments': acked}
        (work / 'visibility-replay.json').write_text(json.dumps(evidence, indent=2, default=str))
        record('visibility-effects', True, json.dumps(evidence, default=str))
    finally:
        cluster.shutdown()
