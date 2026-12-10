"""Compare Go filestore output with a Rust Worker interrupted before file creation."""
import json
import os
import re
import signal
import subprocess
import time

from worker_s3_redelivery import require, wait_for


def verify_filestore(*, work, cli, start, stop, procs, record, go_worker, rust_worker, hold_library):
    def cadence(label, domain, *flags, required=True):
        result = subprocess.run([*cli, '--domain', domain, *flags], timeout=30, capture_output=True, text=True)
        (work / f'{label}.log').write_text(result.stdout + result.stderr)
        if required:
            require(result.returncode == 0, f'{label}: {result.stderr}')
        return result

    def digest(name):
        sha = subprocess.check_output(['sha256sum', f'/proc/{procs[name].pid}/exe'], text=True)
        (work / f'{name}-running.sha256').write_text(sha)
        return sha.split()[0]

    def seed(arm):
        root = work / f'{arm}-archive'
        specs = {
            'history': ('enabled', f'file://{root}/history', 'disabled'),
            'visibility': ('disabled', f'file://{root}/visibility', 'enabled'),
        }
        for kind, (history_status, uri, visibility_status) in specs.items():
            uri_flag = '--history_uri' if kind == 'history' else '--visibility_uri'
            cadence(f'{arm}-register-{kind}', f'filestore-{arm}-{kind}', 'domain', 'register',
                    '--retention', '0' if kind == 'history' else '1',
                    '--history_archival_status', history_status, '--visibility_archival_status',
                    visibility_status, uri_flag, uri)
        time.sleep(12)  # Allow the Go History domain cache to see the registered domains.
        runs = {}
        for kind in specs:
            domain = f'filestore-{arm}-{kind}'
            result = cadence(f'{arm}-start-{kind}', domain, 'workflow', 'start',
                             '--wid', f'filestore-{kind}', '--wt', 'FilestoreRestart',
                             '--tl', 'no-application-poller', '--et', '600', '--dt', '10')
            match = re.search(r'run Id: ([0-9a-f-]{36})', result.stdout)
            require(match, f'no source run ID in {result.stdout!r}')
            runs[kind] = (domain, match[1])
        domain, run_id = runs['history']
        cadence(f'{arm}-signal-history', domain, 'workflow', 'signal', '--wid', 'filestore-history',
                '--rid', run_id, '--name', 'fixture', '--input', '{"source":"filestore"}')
        for kind, (domain, run_id) in runs.items():
            cadence(f'{arm}-terminate-{kind}', domain, 'workflow', 'terminate',
                    '--wid', f'filestore-{kind}', '--rid', run_id, '--reason', 'filestore-archive')
        return root, runs

    def read_normalized(arm, root, runs):
        domain, run_id = runs['history']
        wait_for(lambda: cadence(f'{arm}-source-deleted', domain, 'workflow', 'describe',
                                 '--wid', 'filestore-history', '--rid', run_id,
                                 required=False).returncode != 0, 130, 'archived history source deletion')
        output = work / f'{arm}-history.json'
        def query_history():
            # Go History removes mutable state after enqueueing archival.
            # Frontend can return an empty history until the Worker writes it.
            cadence(f'{arm}-read-history', domain, 'workflow', 'show', '--wid', 'filestore-history',
                    '--rid', run_id, '--output_filename', output, required=False)
            return json.loads(output.read_text()) if output.exists() else None

        events = wait_for(query_history, 130, 'Go Frontend to return the archived history')
        history = [{'id': e['eventId'], 'type': e['eventType']} for e in events]
        signals = [e['workflowExecutionSignaledEventAttributes'] for e in events
                   if e['eventType'] == 'WorkflowExecutionSignaled']
        require(history[0]['type'] == 'WorkflowExecutionStarted'
                and history[-1]['type'] == 'WorkflowExecutionTerminated'
                and len(signals) == 1, 'archived history lost the close event or fixture signal')
        domain, run_id = runs['visibility']
        def query_archive():
            response = cadence(f'{arm}-read-visibility', domain, 'workflow', 'listarchived',
                               '--query', "WorkflowID = 'filestore-visibility'", '--all', '--print_json')
            rows = json.loads(response.stdout)
            return rows if rows else None

        row, = wait_for(query_archive, 130, 'Go Frontend to return archived visibility')
        require(row['execution'] == {'workflowId': 'filestore-visibility', 'runId': run_id}
                and row['type']['name'] == 'FilestoreRestart', f'wrong visibility row: {row}')
        files = sorted(str(path.relative_to(root)).split('/')[0] for path in root.rglob('*') if path.is_file())
        require(files == ['history', 'visibility'], f'expected one file per archive, found {files}')
        return {
            'history': history,
            'signal': {key: signals[0][key] for key in ('signalName', 'input')},
            'visibility': {'workflowId': row['execution']['workflowId'],
                           'type': row['type']['name'], 'closeStatus': row['closeStatus']},
        }

    start('go-worker', go_worker)
    digest('go-worker')
    go_root, go_runs = seed('go')
    expected = read_normalized('go', go_root, go_runs)
    (work / 'go-output.json').write_text(json.dumps(expected, indent=2))
    stop('go-worker', signal.SIGTERM)
    # The Go baseline leaves its long-lived archiver waiting for signals.
    # Finish that run so the Rust restart arm starts its own archival history.
    cadence('close-go-archiver-baseline', 'cadence-system', 'workflow', 'terminate',
            '--wid', 'cadence-archival-0', '--reason', 'start independent Rust restart arm')

    root = work / 'rust-archive'
    history_blocked = work / 'history-write-blocked'
    visibility_blocked = work / 'visibility-write-blocked'
    start('rust-worker-initial', rust_worker, env={
        **os.environ, 'LD_PRELOAD': str(hold_library),
        'CADENCE_TEST_ARCHIVE_ROOT': str(root),
        'CADENCE_TEST_HISTORY_BLOCKED': str(history_blocked),
        'CADENCE_TEST_VISIBILITY_BLOCKED': str(visibility_blocked),
    })
    initial_sha = digest('rust-worker-initial')
    rust_root, rust_runs = seed('rust')
    try:
        wait_for(lambda: history_blocked.is_dir() and visibility_blocked.is_dir(), 100,
                 'initial Rust Worker to hold both archive file writes')
    except RuntimeError:
        cadence('filestore-barrier-debug', 'cadence-system', 'workflow', 'show',
                '--wid', 'cadence-archival-0', '--output_filename', work / 'filestore-barrier-debug.json',
                required=False)
        raise
    for kind in ('history', 'visibility'):
        require(not any(p.is_file() for p in (rust_root / kind).rglob('*')), f'{kind} was written before SIGKILL')
    inflight = cadence('rust-archiver-inflight', 'cadence-system', 'workflow', 'describe',
                       '--wid', 'cadence-archival-0', '--print_raw')
    info = json.loads(inflight.stdout)
    archive_run = info['workflowExecutionInfo']['execution']['runId']
    pending = {a['activityType']['name']: a for a in info['pendingActivities']}
    targets = {'uploadHistoryActivity', 'archiveVisibilityActivity'}
    initial_pid = procs['rust-worker-initial'].pid
    require(all(pending[kind].get('startedWorkerIdentity') == f'{initial_pid}@cadence-worker' for kind in targets),
            f'Go History did not observe both activities on the initial Rust Worker: {pending}')
    stop('rust-worker-initial')
    require(procs['rust-worker-initial'].returncode == -signal.SIGKILL, 'initial Rust Worker did not receive SIGKILL')
    record('filestore-killed-during-both-writes', True, str(pending))
    start('rust-worker', rust_worker)
    require(digest('rust-worker') == initial_sha, 'Rust Worker binary changed across restart')
    actual = read_normalized('rust', rust_root, rust_runs)
    (work / 'rust-output.json').write_text(json.dumps(actual, indent=2))
    require(actual == expected, f'Go vs restarted Rust archive mismatch: Go={expected!r} Rust={actual!r}')

    export = work / 'rust-archiver-after-restart.json'
    cadence('rust-archiver-after-restart', 'cadence-system', 'workflow', 'show', '--wid', 'cadence-archival-0',
            '--rid', archive_run, '--output_filename', export)
    events = json.loads(export.read_text())
    started = {e['eventId']: e['activityTaskStartedEventAttributes'] for e in events
               if e['eventType'] == 'ActivityTaskStarted'}
    complete = {a['scheduledEventId']: a for e in events
                if (a := e.get('activityTaskCompletedEventAttributes'))}
    identity = f"{procs['rust-worker'].pid}@cadence-worker"
    for kind in targets:
        activity = pending[kind]
        reply = complete[activity['scheduleID']]
        attempt = started[reply['startedEventId']]
        require(attempt.get('attempt', 0) == activity.get('attempt', 0) + 1 and reply['identity'] == identity,
                f'{kind}: the original scheduled activity was not redelivered to the restarted Worker')
        record('filestore-redelivered-' + kind, True, str(attempt))
    record('filestore-go-output-and-restarted-rust-output-match', True, json.dumps(actual))
