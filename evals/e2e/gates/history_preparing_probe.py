"""Compare pinned Go and standalone Rust History on the same Cassandra import."""
import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from uuid import UUID, uuid4

from history_visibility_probe import ROW_KEYS, VISIBILITY_TS, wait_for

# The pinned Cassandra store uses the permanent-run key for the current pointer.
CURRENT_RUN = UUID('30000000-0000-f000-f000-000000000001')
PREPARING = 6


def run_probe(frontend, history, go_root, work, stop_seed, start_go, stop_go, start_rust, record):
    import grpc
    from cassandra.cluster import Cluster
    from google.protobuf.duration_pb2 import Duration

    generated = work / 'preparing-probe-gen'
    generated.mkdir(exist_ok=True)
    idl = go_root / 'idls/proto'
    internal = go_root / 'proto/internal'
    subprocess.run([
        sys.executable, '-m', 'grpc_tools.protoc', f'-I{idl}', f'-I{internal}',
        f'--python_out={generated}', f'--grpc_python_out={generated}',
        *map(str, sorted(idl.rglob('*.proto'))),
        *map(str, sorted(internal.rglob('*.proto'))),
    ], check=True, timeout=30)
    sys.path.insert(0, str(generated))
    from uber.cadence.api.v1 import common_pb2, tasklist_pb2
    from uber.cadence.api.v1 import service_domain_pb2, service_domain_pb2_grpc
    from uber.cadence.api.v1 import service_workflow_pb2, service_workflow_pb2_grpc
    from uber.cadence.history.v1 import service_pb2, service_pb2_grpc
    from uber.cadence.shared.v1 import workflow_pb2

    identity = 'history-preparing-probe'
    domain = f'{identity}-{uuid4().hex[:12]}'
    workflow = f'{domain}-workflow'

    def call(method, request, service='frontend'):
        return method(request, metadata=(
            ('rpc-service', f'cadence-{service}'), ('rpc-encoding', 'proto'),
            ('rpc-caller', identity),
        ), timeout=15)

    def is_startup_error(err):
        if err.code() in (grpc.StatusCode.UNAVAILABLE, grpc.StatusCode.DEADLINE_EXCEEDED):
            return True
        details = err.details() or ''
        return ('domain exists but cannot be loaded' in details
                or details == 'cadence internal error, msg: Not enough hosts to serve the request')

    def retry_ready(operation):
        try:
            return operation()
        except grpc.RpcError as err:
            if is_startup_error(err):
                return None
            raise

    with grpc.insecure_channel(frontend) as channel:
        domains = service_domain_pb2_grpc.DomainAPIStub(channel)
        workflows = service_workflow_pb2_grpc.WorkflowAPIStub(channel)
        call(domains.RegisterDomain, service_domain_pb2.RegisterDomainRequest(
            name=domain, workflow_execution_retention_period=Duration(seconds=86400),
        ))
        domain_id = UUID(call(domains.DescribeDomain, service_domain_pb2.DescribeDomainRequest(
            name=domain,
        )).domain.id)
        request = service_workflow_pb2.StartWorkflowExecutionRequest(
            domain=domain, workflow_id=workflow, request_id=str(uuid4()),
            workflow_type=common_pb2.WorkflowType(name='PreparingImportFixture'),
            task_list=tasklist_pb2.TaskList(name=workflow),
            execution_start_to_close_timeout=Duration(seconds=3600),
            task_start_to_close_timeout=Duration(seconds=60),
        )
        run_id = UUID(wait_for('Go workflow start', lambda: retry_ready(
            lambda: call(workflows.StartWorkflowExecution, request)), timeout=90).run_id)

    stop_seed()
    cluster = Cluster(os.environ['CADENCE_CASSANDRA_CONTACT_POINTS'].split(','),
                      port=int(os.environ['CADENCE_CASSANDRA_PORT']))
    try:
        db = cluster.connect(os.environ['CADENCE_CASSANDRA_KEYSPACE'])
        select = (f'SELECT execution, next_event_id, workflow_state, current_run_id, '
                  f'last_updated_time, signal_requested FROM executions WHERE {ROW_KEYS} AND task_id=-10')

        def read(key):
            return db.execute(select, key).one()

        for shard in range(4):
            key = (shard, 1, domain_id, workflow, run_id, VISIBILITY_TS)
            state = read(key)
            if state is not None:
                break
        else:
            raise AssertionError('Go workflow execution row is missing')
        pointer_key = (*key[:4], CURRENT_RUN, VISIBILITY_TS)
        pointer = read(pointer_key)
        assert pointer is not None and pointer.current_run_id == run_id, pointer

        source_run = uuid4()
        source_workflow = f'{workflow}-source'
        import_time = datetime(2026, 1, 2, 3, 4, 5, 678000, tzinfo=timezone.utc)
        update = db.prepare(
            f'UPDATE executions SET execution=?, workflow_state=? WHERE {ROW_KEYS.replace("%s", "?")} AND task_id=-10'
        )
        # Preserve Go's persisted state, branch/version data and pointer. Only
        # change the frozen UDT fields set by Go's import and its indexed state.
        from cassandra.query import BatchStatement
        batch = BatchStatement()
        batch.add(update, (state.execution._replace(
            state=PREPARING, import_source_workflow_id=source_workflow,
            import_source_run_id=source_run, import_timestamp=import_time, import_in_progress=True,
        ), PREPARING, *key))
        batch.add(update, (pointer.execution._replace(state=PREPARING), PREPARING, *pointer_key))
        db.execute(batch)
        seeded = (read(key), read(pointer_key))
        expected = {
            'State': PREPARING, 'CloseStatus': 0,
            'ImportSourceExecution': {'workflowId': source_workflow, 'runId': str(source_run)},
            'ImportTimestamp': '2026-01-02T03:04:05.678Z', 'ImportInProgress': True,
            'NextEventID': state.next_event_id, 'SignalCount': state.execution.signal_count,
        }
        evidence = {
            'domainID': str(domain_id), 'workflowID': workflow, 'runID': str(run_id),
            'shardID': shard, 'expected': expected,
        }
        (work / 'preparing-fixture.json').write_text(json.dumps(evidence, indent=2))
        record('preparing-fixture-seeded', True, json.dumps(evidence))

        execution = common_pb2.WorkflowExecution(workflow_id=workflow, run_id=str(run_id))
        describe = service_pb2.DescribeMutableStateRequest(
            domain_id=str(domain_id), workflow_execution=execution,
        )
        signal = service_workflow_pb2.SignalWorkflowExecutionRequest(
            domain=domain, workflow_execution=execution, identity=identity,
            signal_name='must-reject-import', request_id=str(uuid4()),
        )
        preparing_ended = service_pb2.ReplicateWorkflowPreparingEndedRequest(
            domain_id=str(domain_id), workflow_execution=execution,
        )

        def observe(arm):
            with grpc.insecure_channel(history) as history_channel, grpc.insecure_channel(frontend) as frontend_channel:
                history_api = service_pb2_grpc.HistoryAPIStub(history_channel)
                workflows = service_workflow_pb2_grpc.WorkflowAPIStub(frontend_channel)

                def snapshot():
                    response = wait_for(f'{arm} History mutable state', lambda: retry_ready(
                        lambda: call(history_api.DescribeMutableState, describe, 'history')), timeout=90)
                    info = json.loads(response.mutable_state_in_database)['ExecutionInfo']
                    return {field: info[field] for field in expected}

                def rejected(method, request, service):
                    try:
                        call(method, request, service)
                    except grpc.RpcError as err:
                        if is_startup_error(err):
                            return None
                        return {'code': err.code().name, 'message': err.details()}
                    raise AssertionError(f'{arm} accepted {request.DESCRIPTOR.name} against Preparing state')

                before = snapshot()
                mutable_state_requests = (
                    (history_api.GetMutableState, service_pb2.GetMutableStateRequest(
                        domain_id=str(domain_id), workflow_execution=execution,
                    )),
                    (history_api.PollMutableState, service_pb2.PollMutableStateRequest(
                        domain_id=str(domain_id), workflow_execution=execution,
                    )),
                )
                wire_states = {}
                for method, request in mutable_state_requests:
                    rpc = request.DESCRIPTOR.name.removesuffix('Request')
                    response = wait_for(f'{arm} {rpc}', lambda: retry_ready(
                        lambda: call(method, request, 'history')), timeout=90)
                    wire_states[rpc] = response.workflow_state
                    assert response.workflow_state == workflow_pb2.WORKFLOW_STATE_PREPARING, wire_states
                    assert response.next_event_id == expected['NextEventID'], response
                record(f'preparing-{arm}-wire-state', True, json.dumps(wire_states))
                result = wait_for(f'{arm} SDK signal result', lambda: rejected(
                    workflows.SignalWorkflowExecution, signal, 'frontend'), timeout=90)
                ended = wait_for(f'{arm} Preparing completion result', lambda: rejected(
                    history_api.ReplicateWorkflowPreparingEnded, preparing_ended, 'history'), timeout=90)
                after = snapshot()
            unchanged = (read(key), read(pointer_key)) == seeded
            observed = {
                'before': before, 'wireStates': wire_states, 'signal': result,
                'preparingEnded': ended, 'after': after, 'rowsUnchanged': unchanged,
            }
            (work / f'preparing-{arm}.json').write_text(json.dumps(observed, indent=2))
            assert before == after == expected, observed
            assert unchanged, observed
            record(f'preparing-{arm}-fields-preserved', True, json.dumps(observed))
            return result, ended

        start_go()
        reference, reference_ended = observe('go')
        assert reference == {'code': 'INVALID_ARGUMENT', 'message': 'workflow import is in progress'}, reference
        assert reference_ended == {
            'code': 'INVALID_ARGUMENT', 'message': 'workflow preparing ended replication is not supported yet',
        }, reference_ended
        stop_go()
        start_rust()
        candidate, candidate_ended = observe('rust')
        assert candidate == reference, (reference, candidate)
        assert candidate_ended == reference_ended, (reference_ended, candidate_ended)
        record('preparing-sdk-signal-parity', True, json.dumps(candidate))
        record('preparing-ended-rpc-parity', True, json.dumps(candidate_ended))
    finally:
        cluster.shutdown()
