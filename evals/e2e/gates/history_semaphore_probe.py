#!/usr/bin/env python3
"""Drive semaphore decisions through the Go Frontend and verify persisted history."""
import json
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4


def main(address, idl, work):
    generated = work / 'semaphore-probe-gen'
    generated.mkdir(exist_ok=True)
    protos = sorted((idl / 'uber/cadence/api/v1').glob('*.proto'))
    subprocess.run([
        sys.executable, '-m', 'grpc_tools.protoc', f'-I{idl}',
        f'--python_out={generated}', f'--grpc_python_out={generated}',
        *map(str, protos),
    ], check=True, timeout=30)
    sys.path.insert(0, str(generated))

    import grpc
    from google.protobuf.duration_pb2 import Duration
    from google.protobuf.json_format import MessageToDict
    from uber.cadence.api.v1 import common_pb2, decision_pb2, tasklist_pb2, workflow_pb2
    from uber.cadence.api.v1 import service_domain_pb2, service_domain_pb2_grpc
    from uber.cadence.api.v1 import service_semaphore_pb2, service_semaphore_pb2_grpc
    from uber.cadence.api.v1 import service_worker_pb2, service_worker_pb2_grpc
    from uber.cadence.api.v1 import service_workflow_pb2, service_workflow_pb2_grpc

    domain = 'history-semaphore-' + uuid4().hex[:12]
    identity = 'history-semaphore-probe'
    metadata = (('rpc-service', 'cadence-frontend'), ('rpc-encoding', 'proto'),
                ('rpc-caller', identity))
    channel = grpc.insecure_channel(address)
    domains = service_domain_pb2_grpc.DomainAPIStub(channel)
    semaphores = service_semaphore_pb2_grpc.SemaphoreAPIStub(channel)
    worker = service_worker_pb2_grpc.WorkerAPIStub(channel)
    workflows = service_workflow_pb2_grpc.WorkflowAPIStub(channel)

    def call(method, request, timeout=20):
        return method(request, metadata=metadata, timeout=timeout)

    def poll(execution):
        task = call(worker.PollForDecisionTask, service_worker_pb2.PollForDecisionTaskRequest(
            domain=domain, task_list=tasklist_pb2.TaskList(name=execution.workflow_id),
            identity=identity,
        ), timeout=85)
        assert task.task_token and task.workflow_execution == execution, task
        return task.task_token

    def decide(token, *decisions):
        call(worker.RespondDecisionTaskCompleted, service_worker_pb2.RespondDecisionTaskCompletedRequest(
            task_token=token, identity=identity, decisions=decisions,
        ))

    def begin(role, semaphore_name, timeout):
        name = f'{domain}-{role}'
        start = call(workflows.StartWorkflowExecution, service_workflow_pb2.StartWorkflowExecutionRequest(
            domain=domain, workflow_id=name, request_id=str(uuid4()),
            workflow_type=common_pb2.WorkflowType(name='SemaphoreProbe'),
            task_list=tasklist_pb2.TaskList(name=name),
            execution_start_to_close_timeout=Duration(seconds=600),
            task_start_to_close_timeout=Duration(seconds=240),
        ))
        execution = common_pb2.WorkflowExecution(workflow_id=name, run_id=start.run_id)
        decide(poll(execution), decision_pb2.Decision(
            acquire_semaphore_decision_attributes=decision_pb2.AcquireSemaphoreDecisionAttributes(
                semaphore_name=semaphore_name, wait_timeout=Duration(seconds=timeout),
                control=role.encode(),
            ),
        ))
        return execution

    def history(execution):
        response = call(workflows.GetWorkflowExecutionHistory, service_workflow_pb2.GetWorkflowExecutionHistoryRequest(
            domain=domain, workflow_execution=execution,
        ))
        (work / f'{execution.workflow_id}-{execution.run_id}.json').write_text(
            json.dumps(MessageToDict(response), indent=2)
        )
        assert not response.next_page_token, 'probe histories should fit in a single page'
        return response.history.events

    def wait_event(execution, field, after=0):
        deadline = time.monotonic() + 90
        while time.monotonic() < deadline:
            events = [event for event in history(execution)
                      if event.event_id > after and event.HasField(field)]
            if events:
                assert len(events) == 1, events
                return events[0]
            time.sleep(1)
        raise AssertionError(f'{execution.workflow_id} did not record {field}')

    def initiation(execution, role, name):
        event = wait_event(execution, 'semaphore_acquire_initiated_event_attributes')
        attrs = event.semaphore_acquire_initiated_event_attributes
        assert attrs.semaphore_name == name and attrs.control == role.encode(), attrs
        return event.event_id

    def grant(execution, initiated, after=0):
        event = wait_event(execution, 'semaphore_acquired_event_attributes', after)
        attrs = event.semaphore_acquired_event_attributes
        assert attrs.initiated_event_id == initiated and attrs.token_id > 0, attrs
        return attrs.token_id

    def failure(execution, initiated, cause):
        event = wait_event(execution, 'semaphore_acquire_failed_event_attributes')
        attrs = event.semaphore_acquire_failed_event_attributes
        assert attrs.initiated_event_id == initiated and attrs.cause == cause, attrs
        assert not any(e.HasField('semaphore_acquired_event_attributes') for e in history(execution))

    def finish(token):
        decide(token, decision_pb2.Decision(
            complete_workflow_execution_decision_attributes=decision_pb2.CompleteWorkflowExecutionDecisionAttributes(),
        ))

    call(domains.RegisterDomain, service_domain_pb2.RegisterDomainRequest(
        name=domain, workflow_execution_retention_period=Duration(seconds=86400),
    ))
    create = service_semaphore_pb2.CreateSemaphoreRequest(
        domain=domain, semaphore_name='capacity-one', capacity=1, bucket_capacity=1,
    )
    deadline = time.monotonic() + 60
    while True:
        try:
            call(semaphores.CreateSemaphore, create)
            break
        except grpc.RpcError as err:
            if ('DefaultDomainCache encounter case where domain exists but cannot be loaded'
                    not in err.details() or time.monotonic() >= deadline):
                raise
            time.sleep(1)
    holder = begin('holder', 'capacity-one', 120)
    holder_id = initiation(holder, 'holder', 'capacity-one')
    token_id = grant(holder, holder_id)

    expired = begin('expired', 'capacity-one', 10)
    failed_id = initiation(expired, 'expired', 'capacity-one')
    failure(expired, failed_id, workflow_pb2.SEMAPHORE_ACQUIRE_FAILED_CAUSE_TIMED_OUT)
    finish(poll(expired))
    wait_event(expired, 'workflow_execution_completed_event_attributes')
    print(f'PASS timeout on {expired.run_id}', flush=True)

    waiter = begin('waiter', 'capacity-one', 120)
    waiter_id = initiation(waiter, 'waiter', 'capacity-one')
    assert not any(e.HasField('semaphore_acquired_event_attributes') for e in history(waiter))
    decide(poll(holder), decision_pb2.Decision(
        release_semaphore_decision_attributes=decision_pb2.ReleaseSemaphoreDecisionAttributes(
            initiated_event_id=holder_id,
        ),
    ))
    release = wait_event(holder, 'semaphore_released_event_attributes').semaphore_released_event_attributes
    assert release.initiated_event_id == holder_id and release.token_id == token_id, release
    assert grant(waiter, waiter_id) == token_id
    print(f'PASS release from {holder.run_id} and grant to {waiter.run_id}', flush=True)

    successor = begin('successor', 'capacity-one', 120)
    successor_id = initiation(successor, 'successor', 'capacity-one')
    assert not any(e.HasField('semaphore_acquired_event_attributes') for e in history(successor))
    finish(poll(waiter))
    wait_event(waiter, 'workflow_execution_completed_event_attributes')
    assert grant(successor, successor_id) == token_id
    finish(poll(successor))
    wait_event(successor, 'workflow_execution_completed_event_attributes')
    print(f'PASS release on completion of {waiter.run_id} and grant to {successor.run_id}', flush=True)

    missing = begin('missing', 'not-created', 120)
    missing_id = initiation(missing, 'missing', 'not-created')
    failure(missing, missing_id, workflow_pb2.SEMAPHORE_ACQUIRE_FAILED_CAUSE_NOT_FOUND)
    finish(poll(missing))
    wait_event(missing, 'workflow_execution_completed_event_attributes')
    print(f'PASS missing semaphore on {missing.run_id}', flush=True)

    call(semaphores.CreateSemaphore, service_semaphore_pb2.CreateSemaphoreRequest(
        domain=domain, semaphore_name='reset-capacity-one', capacity=1, bucket_capacity=1,
    ))
    original = begin('reset', 'reset-capacity-one', 120)
    original_id = initiation(original, 'reset', 'reset-capacity-one')
    original_token = grant(original, original_id)
    decide(poll(original))
    finish_id = max(event.event_id for event in history(original)
                    if event.HasField('decision_task_completed_event_attributes'))
    reset = call(workflows.ResetWorkflowExecution, service_workflow_pb2.ResetWorkflowExecutionRequest(
        domain=domain, workflow_execution=original, request_id=str(uuid4()),
        reason='validate semaphore replay', decision_finish_event_id=finish_id,
    ))
    assert reset.run_id and reset.run_id != original.run_id, reset
    run = common_pb2.WorkflowExecution(workflow_id=original.workflow_id, run_id=reset.run_id)
    lost = wait_event(run, 'semaphore_token_lost_event_attributes')
    attrs = lost.semaphore_token_lost_event_attributes
    assert attrs.initiated_event_id == original_id and attrs.token_id == original_token, attrs
    assert attrs.cause == workflow_pb2.SEMAPHORE_TOKEN_LOST_CAUSE_RESET, attrs
    assert grant(run, original_id, after=lost.event_id) == original_token
    print(f'PASS token loss and reacquisition after reset from {original.run_id} to {run.run_id}', flush=True)


if __name__ == '__main__':
    main(sys.argv[1], Path(sys.argv[2]), Path(sys.argv[3]))
