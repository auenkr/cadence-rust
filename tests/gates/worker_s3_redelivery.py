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
from urllib.error import HTTPError
from urllib.parse import parse_qs, quote, unquote, urlencode, urlsplit
from urllib.request import Request, urlopen
from uuid import UUID
from xml.etree import ElementTree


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
                      start_worker, stop_worker, start_rust, procs, record, multipart=False,
                      gcs_seed=None, restart_worker=None):
    initial_impl = 'rust-initial' if restart_worker else 'go'
    backend_name = 'gcs' if gcs_seed else 's3'
    domain = f'worker-{backend_name}-redelivery'
    workflow = f'{domain}-source'
    archiver = 'cadence-archival-0'
    prefix = 'worker-redelivery'
    uri = f'{"gs" if gcs_seed else "s3"}://{bucket}/{prefix}'
    visibility_domain = f'{domain}-visibility'
    visibility_workflow = f'{visibility_domain}-source'
    visibility_type = 'WorkerRedeliveryVisibility'
    visibility_prefix = 'worker-redelivery-visibility'
    visibility_uri = uri.rsplit('/', 1)[0] + '/' + visibility_prefix
    visibility_held = threading.Event()
    visibility_paths = []
    backend = urlsplit(endpoint)
    held = threading.Event()
    close_hold = threading.Event()
    held_part = 1 if multipart else 0
    put_path = []
    requests = []

    class ArchivalEndpoint(BaseHTTPRequestHandler):
        def read_body(self):
            if not gcs_seed or self.headers.get('Transfer-Encoding', '').lower() != 'chunked':
                return self.rfile.read(int(self.headers.get('Content-Length', '0')))
            body = bytearray()
            while size := int(self.rfile.readline().split(b';', 1)[0], 16):
                body.extend(self.rfile.read(size))
                require(self.rfile.read(2) == b'\r\n', 'invalid chunk framing')
            while self.rfile.readline() not in (b'\r\n', b''):
                pass
            return body

        def history_object(self, url):
            path = unquote(url.path)
            if not gcs_seed:
                if path.startswith(f'/{bucket}/{prefix}/') and f'/history/{workflow}/' in path:
                    return path
                return None
            if url.path == f'/upload/storage/v1/b/{bucket}/o' and self.command == 'POST':
                return parse_qs(url.query).get('name', [''])[0] or None
            metadata_path = f'/storage/v1/b/{bucket}/o/'
            if path.startswith(metadata_path):
                return path.removeprefix(metadata_path)
            return None

        def forward(self):
            body = self.read_body()
            url = urlsplit(self.path)
            key = self.history_object(url)
            if restart_worker:
                visibility_object = (parse_qs(url.query).get('name', [''])[0] if gcs_seed else unquote(url.path))
                visibility_put = (self.command == 'POST' and visibility_object.startswith(f'{visibility_prefix}/')
                                  if gcs_seed else self.command == 'PUT'
                                  and visibility_object.startswith(f'/{bucket}/{visibility_prefix}/'))
                if visibility_put and not close_hold.is_set():
                    visibility_paths.append(visibility_object)
                    visibility_held.set()
                    close_hold.wait()
                    return
            if key:
                phase = 'rust' if close_hold.is_set() else initial_impl
                requests.append((phase, self.command, key))
                hold = (self.command == 'POST' and key.startswith(f'{prefix}/') and key.endswith('_1.history')
                        if gcs_seed else self.command == 'PUT' and key.endswith(f'/{held_part}'))
                if phase == initial_impl and hold:
                    put_path.append(key)
                    held.set()
                    close_hold.wait()
                    return
            conn = http.client.HTTPConnection(backend.hostname, backend.port, timeout=15)
            try:
                # S3 SigV4 requires the original Host and request path. GCS may
                # send chunked uploads, which read_body decodes for forwarding.
                backend_path = self.path
                if gcs_seed and self.command == 'GET' and url.path.startswith(f'/{bucket}/'):
                    # The Go GCS SDK defaults to XML media reads. The emulator's
                    # public route cannot serve escaped slashes with ':' in
                    # visibility keys, so disambiguate via its JSON media API.
                    object_name = unquote(url.path.removeprefix(f'/{bucket}/'))
                    backend_path = f'{gcs_objects}/{quote(object_name, safe="")}?alt=media'
                conn.putrequest(self.command, backend_path, skip_host=True, skip_accept_encoding=True)
                excluded = ('connection', 'expect')
                if gcs_seed:
                    excluded += ('content-length', 'transfer-encoding')
                for name, value in self.headers.items():
                    if name.lower() not in excluded:
                        conn.putheader(name, value)
                if gcs_seed and (body or self.command in ('POST', 'PUT')):
                    conn.putheader('Content-Length', str(len(body)))
                conn.endheaders(body)
                response = conn.getresponse()
                self.send_response(response.status)
                payload = response.read()
                for name, value in response.getheaders():
                    if name.lower() not in ('connection', 'transfer-encoding', 'content-length'):
                        if gcs_seed and name.lower() == 'location':
                            location = urlsplit(value)
                            if location.netloc == backend.netloc:
                                value = location._replace(netloc=f'127.0.0.1:{hold_port}').geturl()
                        self.send_header(name, value)
                size = response.getheader('Content-Length', '0') if self.command == 'HEAD' else len(payload)
                self.send_header('Content-Length', str(size))
                self.end_headers()
                self.wfile.write(payload)
            finally:
                conn.close()

        do_HEAD = do_GET = do_PUT = do_POST = forward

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

    gcs_objects = f'/storage/v1/b/{bucket}/o'

    def gcs_request(path, data=None):
        req = Request(endpoint + path, data=data, headers={'Content-Type': 'application/json'})
        try:
            with urlopen(req, timeout=15) as response:
                return response.status, response.read()
        except HTTPError as error:
            with error:
                return error.code, error.read()

    def object_status(label, path):
        if gcs_seed:
            status, _ = gcs_request(f'{gcs_objects}/{quote(path, safe="")}')
            (work / f'{label}.log').write_text(str(status))
            return str(status)
        return command(label, [*signed_curl, '--head', '--output', '/dev/null',
                               '--write-out', '%{http_code}', endpoint + path])

    def visibility_object_exists(label, path):
        if gcs_seed:
            status = object_status(label, path)
            require(status in ('200', '404'), f'unexpected GCS metadata HTTP status: {status}')
            return status == '200'
        # List exact keys rather than signing a HEAD URL with the timestamp
        # and suffix delimiters used by the S3 visibility index.
        key = path.removeprefix(f'/{bucket}/')
        xml = command(label, [*signed_curl, '--fail-with-body', '--get',
                              '--data-urlencode', 'list-type=2',
                              '--data-urlencode', f'prefix={key}', f'{endpoint}/{bucket}'])
        return any(node.text == key for node in ElementTree.fromstring(xml).findall('.//{*}Key'))

    def archive_part(label, path):
        if gcs_seed:
            status, raw = gcs_request(f'{gcs_objects}/{quote(path, safe="")}?alt=media')
            require(status == 200, f'could not read GCS part {path}: HTTP {status}')
            events = [event for batch in json.loads(raw) for event in batch['events']]
            require(events, f'empty GCS part {path}')
            summary = {'sha256': hashlib.sha256(raw).hexdigest(),
                       'header': {'first_event_id': events[0]['eventId'], 'last_event_id': events[-1]['eventId']}}
            (work / f'{label}.json').write_text(json.dumps(summary, indent=2))
            return summary, events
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
        part_field = 'CurrentPageNumber' if gcs_seed else 'BatchIdx'
        require(checkpoint[part_field] == 1 and iterator['FinishedIteration'] is False
                and iterator['NextEventID'] == first_part['header']['last_event_id'] + 1,
                f'database heartbeat does not point past part 0: {checkpoint}, {iterator}')
        evidence = {'archive_run': archive_run, 'schedule_id': pending['scheduleID'],
                    'heartbeat_time': activity['LastHeartBeatUpdatedTime'],
                    'checkpoint': checkpoint, 'iterator': iterator}
        (work / 'go-upload-checkpoint.json').write_text(json.dumps(evidence, indent=2))
        record('go-history-persisted-multipart-checkpoint', True, json.dumps(evidence))

    if gcs_seed:
        status, body = gcs_request('/storage/v1/b?project=cadence-gate', json.dumps({'name': bucket}).encode())
        require(200 <= status < 300, f'GCS bucket creation failed: HTTP {status} {body!r}')
    else:
        command('create-s3-bucket', [*signed_curl, '--fail-with-body', '--request', 'PUT',
                                     f'{endpoint}/{bucket}'])

    with ThreadingHTTPServer(('127.0.0.1', hold_port), ArchivalEndpoint) as proxy:
        thread = threading.Thread(target=proxy.serve_forever)
        thread.start()
        try:
            core = start_core()
            running_hash('go-core-running-sha256', core)
            cadence(f'register-{backend_name}-domain', domain, 'domain', 'register', '--retention', '0',
                    '--history_archival_status', 'enabled', '--history_uri', uri,
                    '--visibility_archival_status', 'disabled')
            if restart_worker:
                cadence('register-visibility-domain', visibility_domain, 'domain', 'register', '--retention', '1',
                        '--history_archival_status', 'disabled',
                        '--visibility_archival_status', 'enabled', '--visibility_uri', visibility_uri)
                initial_worker = restart_worker('rust-worker-initial')
            else:
                start_worker()
                initial_worker = procs['go-worker']
            running_hash(f'{initial_impl}-worker-running-sha256', initial_worker)
            # Allow registration to reach the Go History domain cache.
            time.sleep(12)
            if restart_worker:
                vis_start = cadence('start-visibility-source', visibility_domain, 'workflow', 'start',
                                    '--wid', visibility_workflow, '--tl', 'no-application-poller',
                                    '--wt', visibility_type, '--et', '600', '--dt', '10')
                vis_match = re.search(r'run Id: ([0-9a-f-]{36})', vis_start)
                require(vis_match, f'no visibility source run ID in {vis_start!r}')
                vis_run = vis_match[1]
            started = cadence('start-source', domain, 'workflow', 'start', '--wid', workflow,
                              '--tl', 'no-application-poller', '--wt',
                              'WorkerGcsRedelivery' if gcs_seed else 'WorkerS3Redelivery',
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
                    '--rid', run_id, '--reason', domain)
            require(held.wait(timeout=160), f'Initial Worker never reached {backend_name} history upload for part {held_part}')
            path = put_path[0]
            if not gcs_seed:
                require(f'/history/{workflow}/{run_id}/' in path, f'held PUT belongs to another run: {path}')
            (work / ('go-held-upload.txt' if gcs_seed else 'go-held-put.txt')).write_text(path + '\n')
            require(object_status('head-before-swap', path) == '404', f'held object already exists in {backend_name}')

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
                if gcs_seed:
                    def gcs_key(part):
                        filename = command(f'gcs-go-key-{part}', [gcs_seed, request['DomainID'], workflow,
                                           run_id, str(request['CloseFailoverVersion']), str(part)]).strip()
                        return f'{prefix}/{filename}'

                    first_path = gcs_key(0)
                    require(path == gcs_key(1), f'held GCS upload belongs to another run: {path}')
                    require((initial_impl, 'POST', first_path) in requests, 'Initial part 0 upload was not observed')
                else:
                    first_path = path.rsplit('/', 1)[0] + '/0'
                first_part, first_events = archive_part('go-part-zero', first_path)
                if not gcs_seed:
                    require(first_part['header']['is_last'] is False, 'Initial part 0 was marked final')
                persisted_heartbeat(archive_run, pending, first_part)

            if restart_worker:
                cadence('terminate-visibility-source', visibility_domain, 'workflow', 'terminate',
                        '--wid', visibility_workflow, '--rid', vis_run, '--reason', visibility_domain)
                require(visibility_held.wait(timeout=30), 'Rust Worker never reached the visibility upload')
                visibility_path = visibility_paths[0]
                require(not visibility_object_exists('visibility-object-before-restart', visibility_path),
                        'visibility object existed before the held write')
                before = json.loads(cadence('visibility-inflight-describe', 'cadence-system', 'workflow',
                                            'describe', '--wid', archiver, '--rid', archive_run, '--print_raw'))
                visibility_pending, = [activity for activity in before['pendingActivities']
                                       if activity['activityType']['name'] == 'archiveVisibilityActivity']
                require(visibility_pending.get('lastStartedTimestamp'), 'visibility activity was never started')
                record('visibility-upload-interrupted', True, f'{archive_run} {visibility_pending}')
            metadata, nodes = source_branch_counts('source-branch-during-upload', shard, tree, branch)
            require(metadata == 1 and nodes > 0,
                    f'source branch must persist during blocked upload: {branch_key} rows={metadata}/{nodes}')
            record('source-branch-present-during-upload', True, f'{branch_key} rows={metadata}/{nodes}')
            stop_worker()
            require(initial_worker.returncode == -signal.SIGKILL, 'Initial Worker was not killed')
            close_hold.set()  # Discard the held request without forwarding it to storage.
            require(core.poll() is None, 'Go core exited during the swap')
            if restart_worker:
                rust_worker = restart_worker('rust-worker')
                require(initial_worker.pid != rust_worker.pid, 'Worker PID did not change')
            else:
                start_rust()
                rust_worker = procs['rust-worker']
            running_hash('rust-worker-running-sha256', rust_worker)
            rust_identity = f'{rust_worker.pid}@cadence-worker'

            def completed(target_schedule=schedule_id):
                events = history('rust-retry-history', 'cadence-system', archiver, archive_run, required=False)
                starts = {event['eventId']: event['activityTaskStartedEventAttributes'] for event in events
                          if event['eventType'] == 'ActivityTaskStarted'}
                for event in events:
                    event_attrs = event.get('activityTaskCompletedEventAttributes', {})
                    if event_attrs.get('scheduledEventId') == target_schedule:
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
                require(kept_part == first_part, 'Part 0 bytes changed during Rust retry')
                require(last_part['header']['first_event_id'] == first_part['header']['last_event_id'] + 1
                        and (gcs_seed or last_part['header']['is_last'] is True),
                        'Rust wrote an invalid final part boundary')
                if gcs_seed:
                    status, listing = gcs_request(f'{gcs_objects}?{urlencode({"prefix": prefix + "/"})}')
                    require(status == 200, f'GCS archive listing failed: HTTP {status}')
                    keys = sorted(item['name'] for item in json.loads(listing).get('items', []))
                    (work / 'gcs-archive-keys.json').write_text(json.dumps(keys, indent=2))
                    require(keys == sorted([first_path, path]), f'unexpected GCS archive keys: {keys}')

                def signal_inputs(events):
                    return [e['workflowExecutionSignaledEventAttributes']['input']
                            for e in events if e['eventType'] == 'WorkflowExecutionSignaled']

                require(signal_inputs(first_events + last_events) == signal_inputs(source),
                        'archived signal payloads differ from the source history')
            reader_args = [uri, request['DomainID'], workflow, run_id]
            if not gcs_seed:
                reader_args[:0] = ['history', endpoint]
            archived = command(f'go-{backend_name}-reader', [reader, *reader_args])
            # No application worker polls the source task list. Its only new event
            # after the captured prefix should be the explicit termination.
            expected = [f"EVENT {event['eventId']} {event['eventType']}" for event in source]
            expected.append(f"EVENT {source[-1]['eventId'] + 1} WorkflowExecutionTerminated")
            expected.append(f'TOTAL {len(source) + 1}')
            require(archived.splitlines() == expected, f'Go reader returned unexpected archive: {archived}')
            record('go-reader-read-rust-archive-after-deletion', True, archived.strip())
            if multipart:
                lookup_method, upload_method = ('GET', 'POST') if gcs_seed else ('HEAD', 'PUT')
                lookup = path.rsplit('/', 1)[1] if gcs_seed else path
                require(('rust', lookup_method, lookup) in requests and ('rust', upload_method, path) in requests,
                        f'{backend_name} proxy did not observe the Rust retry of part 1')
                first_keys = {first_path, first_path.rsplit('/', 1)[1]} if gcs_seed else {first_path}
                require(not any(phase == 'rust' and key in first_keys for phase, _, key in requests),
                        'Rust touched part 0, which indicates it replayed from the beginning')
                record('rust-resumed-without-replaying-part-zero', True,
                       f'{first_path} sha256={first_part["sha256"]}, final part={path}')
            if restart_worker:
                vis_schedule = visibility_pending['scheduleID']
                vis_started, vis_completed, _ = wait_for(
                    lambda: completed(vis_schedule), 150, 'original visibility activity to complete')
                require(vis_started.get('attempt', 0) == visibility_pending.get('attempt', 0) + 1
                        and vis_started.get('identity') == rust_identity
                        and vis_completed.get('identity') == rust_identity,
                        f'visibility was not redelivered to Rust: {vis_started}, {vis_completed}')
                require(visibility_object_exists('visibility-object-after-restart', visibility_path),
                        'restarted Rust Worker did not write the held visibility key')
                if gcs_seed:
                    timestamp = re.search(r'_(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ)_', visibility_path)
                    require(timestamp, f'Go-compatible GCS visibility time missing in {visibility_path}')
                    query = (f"CloseTime = '{timestamp[1]}' AND SearchPrecision = 'Day' "
                             f"AND WorkflowID = '{visibility_workflow}'")
                else:
                    query = f"WorkflowID = '{visibility_workflow}'"
                listed = cadence('go-list-archived-visibility', visibility_domain, 'workflow', 'listarchived',
                                 '--query', query, '--all', '--print_json')
                matching = [row for row in json.loads(listed) if row['execution']['workflowId'] == visibility_workflow]
                require(len(matching) == 1 and matching[0]['execution']['runId'] == vis_run
                        and matching[0]['type']['name'] == visibility_type
                        and matching[0]['closeStatus'] in (3, 'TERMINATED', 'Terminated'),
                        f'Go Frontend returned incorrect archived visibility: {listed}')
                record('go-frontend-read-restarted-rust-visibility', True, listed.strip())
            running_hash('go-core-after-sha256', core)
            record('go-core-stayed-running', core.poll() is None and initial_worker.poll() == -signal.SIGKILL,
                   f'core={core.pid} initial_worker={initial_worker.pid} rust_worker={rust_worker.pid}')
        finally:
            close_hold.set()
            proxy.shutdown()
            thread.join()
            (work / f'{backend_name}-history-requests.json').write_text(json.dumps(requests, indent=2))
