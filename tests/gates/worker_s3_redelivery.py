"""Hold the Go Worker's first history PUT and verify delivery to the Rust replacement."""
import base64
import http.client
import json
import re
import signal
import subprocess
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import unquote, urlsplit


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


def verify_redelivery(*, work, cli, endpoint, bucket, reader, hold_port, start_core,
                      start_worker, stop_worker, start_rust, procs, record):
    domain = 'worker-s3-redelivery'
    workflow = 'worker-s3-redelivery-source'
    archiver = 'cadence-archival-0'
    prefix = 'worker-redelivery'
    uri = f's3://{bucket}/{prefix}'
    backend = urlsplit(endpoint)
    held = threading.Event()
    close_hold = threading.Event()
    put_path = []

    class GoS3Endpoint(BaseHTTPRequestHandler):
        # Keep the original Host, path and headers for the S3 SigV4 verifier.
        def forward(self):
            body = self.rfile.read(int(self.headers.get('Content-Length', '0')))
            path = unquote(urlsplit(self.path).path)
            key_prefix = f'/{bucket}/{prefix}/'
            if (self.command == 'PUT' and path.startswith(key_prefix)
                    and f'/history/{workflow}/' in path and path.endswith('/0')):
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

    def running_hash(label, proc):
        command(label, ['sha256sum', f'/proc/{proc.pid}/exe'])

    signed_curl = ['curl', '--silent', '--show-error', '--aws-sigv4', 'aws:amz:us-east-1:s3',
                   '--user', 'cadencegate:cadencegate-secret']

    def object_status(label, path):
        return command(label, [*signed_curl, '--head', '--output', '/dev/null',
                               '--write-out', '%{http_code}', endpoint + path])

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
            source = history('source-before-close', domain, workflow, run_id)
            require(source and source[0]['eventType'] == 'WorkflowExecutionStarted',
                    'missing source history before termination')
            cadence('terminate-source', domain, 'workflow', 'terminate', '--wid', workflow,
                    '--rid', run_id, '--reason', 'worker-s3-redelivery')
            require(held.wait(timeout=160), 'Go Worker never reached the first S3 history PUT')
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
            require(scheduled['activityId'] == pending['activityID'], 'pending activity ID mismatch')
            record('go-history-observed-live-upload', True, f'{archive_run}/{schedule_id} {pending}')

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
                        return starts[event_attrs['startedEventId']], event_attrs
                return None

            started_attrs, completed_attrs = wait_for(completed, 150, 'original upload activity to complete')
            require(started_attrs['scheduledEventId'] == schedule_id
                    and started_attrs.get('attempt', 0) == pending.get('attempt', 0) + 1
                    and started_attrs.get('lastFailureReason') == 'cadenceInternal:Timeout START_TO_CLOSE'
                    and started_attrs.get('identity') == rust_identity
                    and completed_attrs.get('identity') == rust_identity,
                    f'activity did not complete on a later Rust attempt: {started_attrs}, {completed_attrs}')
            record('same-upload-redelivered-to-rust', True, f'{archive_run}/{schedule_id} {started_attrs}')

            require(object_status('head-after-swap', path) == '200', 'Rust did not write the held archive key')
            archived = command('go-s3-reader', [reader, 'history', endpoint, uri, request['DomainID'],
                                                workflow, run_id])
            # No application worker polls the source task list. Its only new event
            # after the captured prefix should be the explicit termination.
            expected = [f"EVENT {event['eventId']} {event['eventType']}" for event in source]
            expected.append(f"EVENT {source[-1]['eventId'] + 1} WorkflowExecutionTerminated")
            expected.append(f'TOTAL {len(source) + 1}')
            require(archived.splitlines() == expected, f'Go reader returned unexpected archive: {archived}')
            record('go-reader-read-rust-archive', True, archived.strip())
            running_hash('go-core-after-sha256', core)
            record('go-core-stayed-running', core.poll() is None and go_worker.poll() == -signal.SIGKILL,
                   f'core={core.pid} go_worker={go_worker.pid} rust_worker={rust_worker.pid}')
        finally:
            close_hold.set()
            proxy.shutdown()
            thread.join()
