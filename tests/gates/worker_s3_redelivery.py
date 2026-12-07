"""Verify Rust Worker archival redelivery and source branch deletion."""
import base64
import hashlib
import http.client
import json
import re
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit
from uuid import UUID


def require(condition, detail):
    if not condition:
        raise RuntimeError(detail)


def wait_for(probe, seconds, description):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if result := probe():
            return result
        time.sleep(2)
    raise RuntimeError(f'timed out waiting for {description}')


def verify_redelivery(*, work, cli, endpoint, bucket, reader, hold_port, start_core, mysql,
                      start_worker, stop_worker, start_rust, procs, record, multipart=False):
    domain = 'worker-s3-redelivery'
    workflow = 'worker-s3-redelivery-source'
    archiver = 'cadence-archival-0'
    prefix = 'worker-redelivery'
    uri = f's3://{bucket}/{prefix}'
    backend = urlsplit(endpoint)
    held = threading.Event()
    close_hold = threading.Event()
    held_part = 1 if multipart else 0
    put_path = []
    requests = []

    class GoS3Endpoint(BaseHTTPRequestHandler):
        # Keep the original Host, path and headers for the S3 SigV4 verifier.
        def forward(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            path = unquote(urlsplit(self.path).path)
            key_prefix = f'/{bucket}/{prefix}/'
            if path.startswith(key_prefix) and f'/history/{workflow}/' in path:
                phase = 'rust' if close_hold.is_set() else 'go'
                requests.append((phase, self.command, path))
                if phase == 'go' and self.command == 'PUT' and path.endswith(f'/{held_part}'):
                    put_path.append(path)
                    held.set()
                    close_hold.wait()
                    return
            conn = http.client.HTTPConnection(backend.hostname, backend.port, timeout=15)
            try:
                conn.putrequest(self.command, self.path, skip_host=True, skip_accept_encoding=True)
                for name, value in self.headers.items():
                    if name.lower() not in ('connection', 'expect'):
                        conn.putheader(name, value)
                conn.endheaders(body)
                response = conn.getresponse()
                self.send_response(response.status)
                payload = response.read()
                for name, value in response.getheaders():
                    if name.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                        self.send_header(name, value)
                size = response.getheader('Content-Length', '0') if self.command == 'HEAD' else len(payload)
                self.send_header('Content-Length', str(size))
                self.end_headers()
                self.wfile.write(payload)
            finally:
                conn.close()

        do_HEAD = do_GET = do_PUT = forward

    def command(label, argv, required=True):
        result = subprocess.run(argv, capture_output=True, text=True, timeout=20)
        (work / f'{label}.log').write_text(result.stdout + result.stderr)
        if result.returncode:
            if required:
                raise RuntimeError(f'{label} failed: {result.stderr.strip()}')
            return None
        return result.stdout

    def cadence(label, target, *flags, required=True):
        return command(label, [*cli, '--domain', target, *flags], required)

    def history(label, target, wid, rid, required=True):
        output = work / f'{label}.json'
        result = cadence(label, target, 'workflow', 'show', '--wid', wid, '--rid', rid,
                         '--output_filename', output, required=required)
        return json.loads(output.read_text()) if result is not None else []

    def source_branch(run_id):
        admin = cadence('source-branch-before-close', domain, 'admin', 'workflow', 'describe',
                        '--wid', workflow, '--rid', run_id).lstrip()
        decoder = json.JSONDecoder()
        response, end = decoder.raw_decode(admin)
        branch, _ = decoder.raw_decode(admin[end:].lstrip())
        require(not branch.get('ancestors'), 'expected an unforked source branch')
        state = json.loads(response['mutableStateInDatabase'])
        versions = state.get('VersionHistories')
        token = (versions['Histories'][versions['CurrentVersionHistoryIndex']]['BranchToken']
                 if versions else state['ExecutionInfo']['BranchToken'])
        return int(response['shardId']), UUID(branch['treeID']), UUID(branch['branchID']), token

    def source_branch_counts(label, shard, tree, branch):
        key = f"shard_id = {shard} AND tree_id = X'{tree.hex}' AND branch_id = X'{branch.hex}'"
        query = (f'SELECT (SELECT COUNT(*) FROM cadence.history_tree WHERE {key}), '
                 f'(SELECT COUNT(*) FROM cadence.history_node WHERE {key})')
        metadata, nodes = map(int, command(label, [*mysql, query]).split())
        return metadata, nodes

    def running_hash(label, proc):
        command(label, ['sha256sum', f'/proc/{proc.pid}/exe'])

    signed_curl = ['curl', '--silent', '--show-error', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                   '--user', 'cadencegate:cadencegate-secret']

    def object_status(label, path):
        return command(label, [*signed_curl, '--head', '--output', '/dev/null',
                               '--write-out', '%{http_code}', endpoint + path])

    def archive_part(label, path):
        output = work / 'part-download.json'
        try:
            command(label, [*signed_curl, '--fail-with-body', '--output', output, endpoint + path])
            raw = output.read_bytes()
            blob = json.loads(raw)
        finally:
            output.unlink(missing_ok=True)
        events = [event for batch in blob['body'] for event in batch['events']]
        summary = {'sha256': hashlib.sha256(raw).hexdigest(), 'header': blob['header']}
        (work / f'{label}.json').write_text(json.dumps(summary, indent=2))
        return summary, events

    def persisted_heartbeat(archive_run, pending, first_part):
        def database_details():
            # The CLI prints the admin response first, followed by decoded branch metadata.
            admin = cadence('go-upload-db-state', 'cadence-system', 'admin', 'workflow', 'describe',
                            '--wid', archiver, '--rid', archive_run, required=False)
            if admin is None:
                return None
            response, _ = json.JSONDecoder().raw_decode(admin.lstrip())
            state = json.loads(response['mutableStateInDatabase'])
            activity = state['ActivityInfos'].get(str(pending['scheduleID']), {})
            if activity.get('Details'):
                return activity
            return None

        activity = wait_for(database_details, 15, 'upload heartbeat in the Go History database')
        require(activity['ActivityID'] == pending['activityID']
                and activity['Attempt'] == pending.get('attempt', 0),
                'database heartbeat belongs to a different activity or attempt')
        checkpoint = json.loads(base64.b64decode(activity['Details']))
        iterator = json.loads(base64.b64decode(checkpoint['IteratorState']))
        require(checkpoint['BatchIdx'] == 1 and iterator['FinishedIteration'] is False
                and iterator['NextEventID'] == first_part['header']['last_event_id'] + 1,
                f'database heartbeat does not point past Go part 0: {checkpoint}, {iterator}')
        evidence = {'archive_run': archive_run, 'schedule_id': pending['scheduleID'],
                    'heartbeat_time': activity['LastHeartBeatUpdatedTime'],
                    'checkpoint': checkpoint, 'iterator': iterator}
        (work / 'go-upload-checkpoint.json').write_text(json.dumps(evidence, indent=2))
        record('go-history-persisted-multipart-checkpoint', True, json.dumps(evidence))

    command('create-s3-bucket', [*signed_curl, '--fail-with-body', '--request', 'PUT',
                                 f'{endpoint}/{bucket}'])

    with ThreadingHTTPServer(('127.0.0.1', hold_port), GoS3Endpoint) as proxy:
        thread = threading.Thread(target=proxy.serve_forever)
        thread.start()
        try:
            core = start_core()
            running_hash('go-core-running-sha256', core)
            cadence('register-s3-domain', domain, 'domain', 'register', '--retention', '0',
                    '--history_archival_status', 'enabled', '--history_uri', uri,
                    '--visibility_archival_status', 'disabled')
            start_worker()
            go_worker = procs['go-worker']
            running_hash('go-worker-running-sha256', go_worker)
            # Allow registration to reach the Go History domain cache.
            time.sleep(12)
            started = cadence('start-source', domain, 'workflow', 'start', '--wid', workflow,
                              '--tl', 'no-application-poller', '--wt', 'WorkerS3Redelivery',
                              '--et', '600', '--dt', '10')
            run_match = re.search(r'run Id: ([0-9a-f-]{36})', started)
            require(run_match, f'no source run ID in {started!r}')
            run_id = run_match[1]
            if multipart:
                # Independent signal batches cross the Go iterator's 2 MiB JSON size threshold.
                payload = work / 'signal-input.json'
                try:
                    for i in range(8):
                        payload.write_text(json.dumps({'signal': i, 'data': 'x' * (240 * 1024)}))
                        cadence(f'signal-source-{i}', domain, 'workflow', 'signal', '--wid', workflow,
                                '--rid', run_id, '--name', 'fill-history', '--input_file', payload)
                finally:
                    payload.unlink(missing_ok=True)
            source = history('source-before-close', domain, workflow, run_id)
            require(source and source[0]['eventType'] == 'WorkflowExecutionStarted',
                    'missing source history before termination')
            if multipart:
                require(sum(e['eventType'] == 'WorkflowExecutionSignaled' for e in source) == 8,
                        'source history is missing fixture signals')
            shard, tree, branch, token = source_branch(run_id)
            branch_key = f'shard={shard} tree={tree} branch={branch}'
            cadence('terminate-source', domain, 'workflow', 'terminate', '--wid', workflow,
                    '--rid', run_id, '--reason', 'worker-s3-redelivery')
            require(held.wait(timeout=160), f'Go Worker never reached S3 history PUT for part {held_part}')
            path = put_path[0]
            require(f'/history/{workflow}/{run_id}/' in path, f'held PUT belongs to another run: {path}')
            (work / 'go-held-put.txt').write_text(path + '\n')
            require(object_status('head-before-swap', path) == '404', 'held object already exists in S3')

            described = json.loads(cadence('go-inflight-describe', 'cadence-system', 'workflow',
                                           'describe', '--wid', archiver, '--print_raw'))
            (work / 'go-inflight-describe.json').write_text(json.dumps(described, indent=2))
            archive_run = described['workflowExecutionInfo']['execution']['runId']
            pending, = [activity for activity in described['pendingActivities']
                        if activity['activityType']['name'] == 'uploadHistoryActivity']
            require(pending.get('lastStartedTimestamp', 0) > 0 and pending.get('startedWorkerIdentity'),
                    f'Go History did not report a started upload: {pending}')
            schedule_id = pending['scheduleID']
            original = history('go-inflight-history', 'cadence-system', archiver, archive_run)
            scheduled, = [event['activityTaskScheduledEventAttributes'] for event in original
                          if event['eventId'] == schedule_id and event['eventType'] == 'ActivityTaskScheduled']
            request = json.loads(base64.b64decode(scheduled['input']))
            require((request['WorkflowID'], request['RunID'], request['URI']) == (workflow, run_id, uri),
                    'live upload activity contains the wrong archival target')
            require((request['ShardID'], request['BranchToken']) == (shard, token),
                    'upload activity targets a different source branch')
            require(scheduled['activityId'] == pending['activityID'], 'pending activity ID mismatch')
            record('go-history-observed-live-upload', True, f'{archive_run}/{schedule_id} {pending}')

            if multipart:
                first_path = path.rsplit('/', 1)[0] + '/0'
                first_part, first_events = archive_part('go-part-zero', first_path)
                require(first_part['header']['is_last'] is False, 'Go part 0 was marked final')
                persisted_heartbeat(archive_run, pending, first_part)

            metadata, nodes = source_branch_counts('source-branch-during-upload', shard, tree, branch)
            require(metadata == 1 and nodes > 0,
                    f'source branch must persist during blocked upload: {branch_key} rows={metadata}/{nodes}')
            record('source-branch-present-during-upload', True, f'{branch_key} rows={metadata}/{nodes}')
            stop_worker()
            require(go_worker.returncode == -signal.SIGKILL, 'Go Worker was not killed')
            close_hold.set()  # Discard the held request without forwarding it to storage.
            require(core.poll() is None, 'Go core exited during the swap')
            start_rust()
            rust_worker = procs['rust-worker']
            running_hash('rust-worker-running-sha256', rust_worker)
            rust_identity = f'{rust_worker.pid}@cadence-worker'

            def completed():
                events = history('rust-retry-history', 'cadence-system', archiver, archive_run, required=False)
                starts = {event['eventId']: event['activityTaskStartedEventAttributes'] for event in events
                          if event['eventType'] == 'ActivityTaskStarted'}
                for event in events:
                    event_attrs = event.get('activityTaskCompletedEventAttributes', {})
                    if event_attrs.get('scheduledEventId') == schedule_id:
                        return starts[event_attrs['startedEventId']], event_attrs, event['eventId']
                return None

            started_attrs, completed_attrs, completed_id = wait_for(
                completed, 150, 'original upload activity to complete')
            require(started_attrs['scheduledEventId'] == schedule_id
                    and started_attrs.get('attempt', 0) == pending.get('attempt', 0) + 1
                    and started_attrs.get('lastFailureReason') == 'cadenceInternal:Timeout START_TO_CLOSE'
                    and started_attrs.get('identity') == rust_identity
                    and completed_attrs.get('identity') == rust_identity,
                    f'activity did not complete on a later Rust attempt: {started_attrs}, {completed_attrs}')
            record('same-upload-redelivered-to-rust', True, f'{archive_run}/{schedule_id} {started_attrs}')

            def deletion_marker():
                events = history('rust-delete-history', 'cadence-system', archiver, archive_run, required=False)
                for event in events:
                    marker = event.get('markerRecordedEventAttributes', {})
                    if event['eventId'] > completed_id and marker.get('markerName') == 'LocalActivity':
                        details = json.loads(base64.b64decode(marker['details']))
                        if details.get('activityType') == 'deleteHistoryActivity' and not details.get('errReason'):
                            return event['eventId'], details
                return None

            marker_id, details = wait_for(deletion_marker, 60, 'successful Worker deleteHistoryActivity marker')
            record('rust-worker-recorded-source-deletion', True, f'{archive_run}/{marker_id} {details}')
            counts = source_branch_counts('source-branch-after-deletion', shard, tree, branch)
            require(counts == (0, 0), f'source branch remains after Worker deletion: {branch_key} rows={counts}')
            record('source-branch-deleted-after-upload', True, f'{branch_key} rows=0/0')

            require(object_status('head-after-swap', path) == '200', 'Rust did not write the held archive key')
            if multipart:
                kept_part, _ = archive_part('rust-part-zero', first_path)
                last_part, last_events = archive_part('rust-part-one', path)
                require(kept_part == first_part, 'Go part 0 bytes changed during Rust retry')
                require(last_part['header']['first_event_id'] == first_part['header']['last_event_id'] + 1
                        and last_part['header']['is_last'] is True, 'Rust wrote an invalid final part boundary')

                def signal_inputs(events):
                    return [e['workflowExecutionSignaledEventAttributes']['input']
                            for e in events if e['eventType'] == 'WorkflowExecutionSignaled']

                require(signal_inputs(first_events + last_events) == signal_inputs(source),
                        'archived signal payloads differ from the source history')
            archived = command('go-s3-reader', [reader, 'history', endpoint, uri, request['DomainID'],
                                                workflow, run_id])
            # No application worker polls the source task list. Its only new event
            # after the captured prefix should be the explicit termination.
            expected = [f"EVENT {event['eventId']} {event['eventType']}" for event in source]
            expected.append(f"EVENT {source[-1]['eventId'] + 1} WorkflowExecutionTerminated")
            expected.append(f'TOTAL {len(source) + 1}')
            require(archived.splitlines() == expected, f'Go reader returned unexpected archive: {archived}')
            record('go-reader-read-rust-archive-after-deletion', True, archived.strip())
            if multipart:
                require(('rust', 'HEAD', path) in requests and ('rust', 'PUT', path) in requests,
                        'S3 proxy did not observe the Rust retry of part 1')
                require(not any(phase == 'rust' and key == first_path for phase, _, key in requests),
                        'Rust touched part 0, which indicates it replayed from the beginning')
                record('rust-resumed-without-replaying-go-part-zero', True,
                       f'{first_path} sha256={first_part["sha256"]}, final part={path}')
            running_hash('go-core-after-sha256', core)
            record('go-core-stayed-running', core.poll() is None and go_worker.poll() == -signal.SIGKILL,
                   f'core={core.pid} go_worker={go_worker.pid} rust_worker={rust_worker.pid}')
        finally:
            close_hold.set()
            proxy.shutdown()
            thread.join()
            (work / 's3-history-requests.json').write_text(json.dumps(requests, indent=2))
