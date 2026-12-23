#!/usr/bin/env python3
"""Fresh-database alternating single-service comparison. Heavy work: Actions only."""
import argparse
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import shlex
import subprocess
import time

ROOT = Path(__file__).resolve().parent
OUT = Path(os.environ.get('BENCHMARK_OUTPUT_DIR', ROOT / 'evidence' / 'run'))
EVENTS = []
PROJECT = 'cadence-sdk-benchmark'


def cpu_order(cpus, siblings, alternate=False):
    """Keep the generator fixed and flip whether Cadence shares an SMT core."""
    if not alternate:
        return cpus
    if sorted(Counter(siblings[c] for c in cpus).values()) != [2, 2]:
        raise RuntimeError('CPU comparison requires two pairs of SMT siblings')
    gen, worker, first, second = cpus
    if siblings[worker] == siblings[first]:
        return [gen, second, first, worker]
    return [gen, first, worker, second]


def run(command, name, env=None, timeout=600, check=True):
    command = list(map(str, command))
    path = OUT / (name + '.log')
    start = time.time()
    with path.open('w') as log:
        try:
            status = subprocess.run(command, cwd=ROOT, env=env, stdout=log,
                                    stderr=subprocess.STDOUT, timeout=timeout).returncode
        except subprocess.TimeoutExpired:
            status = 124
    EVENTS.append(dict(command=shlex.join(command), exit_code=status,
                       elapsed_seconds=time.time()-start, log=path.name))
    (OUT / 'commands.json').write_text(json.dumps(EVENTS, indent=2))
    (OUT / (name + '.exit')).write_text(str(status) + '\n')
    if status and check:
        raise RuntimeError(f'{name} failed ({status}); see {path}')
    return status


def capture(command, env=None):
    return subprocess.check_output(command, cwd=ROOT, env=env, text=True).strip()


def check_generator(status, key, end, collector):
    if not status:
        return
    error = f'{key}-generate failed ({status}); see {key}-generate.log'
    # A measured workflow error exits 1 after the end marker is written.
    # Give the collector time to flush the final sample before teardown.
    # A failed warmup never starts collection and has no end marker.
    if end.exists():
        try:
            result = collector.wait(timeout=30)
            if result:
                error += f'; resource collector exited {result}'
        except subprocess.TimeoutExpired:
            error += '; resource collector did not finish within 30s'
    raise RuntimeError(error)


def mysql_template(template, default_idle, visibility_idle):
    # Patch only the requested MySQL store in the exact benchmark image.
    marker = '                pluginName: "mysql"'
    parts = template.split(marker)
    if len(parts) != 3 or 'default:' not in parts[0] or 'visibility:' not in parts[1]:
        raise ValueError('unexpected MySQL datastore layout')
    for index, value in enumerate((default_idle, visibility_idle), start=1):
        if not value:
            continue
        if not value.isdecimal() or not 1 <= int(value) <= 100:
            raise ValueError('expected a positive idle connection count up to 100')
        block = parts[index].split('        {{- else if', 1)[0]
        if 'maxIdleConns:' in block:
            raise ValueError('existing MySQL idle setting')
        parts[index] = f'\n                maxIdleConns: {int(value)}' + parts[index]
    return marker.join(parts)


def verify_mysql_config(rendered, limits):
    mysql = rendered.split('pluginName: "mysql"')
    if len(mysql) != 3:
        raise RuntimeError('expected two rendered MySQL stores')
    for section, idle in zip(mysql[1:], limits):
        if idle and not section.lstrip().startswith(f'maxIdleConns: {int(idle)}\n'):
            raise RuntimeError('MySQL idle override was not applied')
    return hashlib.sha256(rendered.encode()).hexdigest()


def deployments(arm, service='matching'):
    images = dict.fromkeys(('frontend', 'matching', 'history', 'worker'), 'cadence-go:ci')
    if arm == 'rust':
        if service == 'all':
            images.update(frontend='cadence-rust:ci', matching='cadence-rust:ci',
                          history='cadence-rust-history:ci', worker='cadence-rust-worker:ci')
        else:
            images[service] = 'cadence-rust:ci'
    return images


def worker_ready(log, image):
    if image == 'cadence-rust-worker:ci':
        return any(line.rstrip().endswith(' worker started') for line in log.splitlines())
    return all(marker in log for marker in ('Started Activity Worker', '"Domain":"cadence-batcher"', 'Refreshed consumers'))


PROFILE_FAILURES=[]

def main():
    p = argparse.ArgumentParser()
    p.add_argument('--service', choices=('matching', 'frontend', 'history', 'all'), default='matching')
    p.add_argument('--rate', type=float, default=5)
    p.add_argument('--duration', type=int, default=30)
    p.add_argument('--warmup', type=int, default=10)
    p.add_argument('--repetitions', type=int, default=1)
    p.add_argument('--repetition-offset', type=int, default=0)
    p.add_argument('--payload-bytes', type=int, default=1024)
    p.add_argument('--activity-ms', type=int, default=10)
    p.add_argument('--worker-capacity', type=int, default=128)
    p.add_argument('--worker-pollers', type=int, default=int(os.environ.get('WORKER_POLLERS', '0')))
    p.add_argument('--recovery', action='store_true', help='drop database TCP traffic for 3s, 10s into measurement')
    a = p.parse_args()
    if not 0 < a.rate <= 100000 or a.duration < 1 or a.warmup < 0 or a.repetitions < 1:
        p.error('invalid load parameters')
    OUT.mkdir(parents=True, exist_ok=True)
    cpus = sorted(os.sched_getaffinity(0))[:4]
    if len(cpus) < 4:
        raise RuntimeError('need >=4 CPUs: generator, SDK worker, and two service CPUs')
    siblings = {cpu: Path(f'/sys/devices/system/cpu/cpu{cpu}/topology/thread_siblings_list').read_text().strip()
                for cpu in cpus}
    alternate = os.environ.get('ALTERNATE_SMT') == 'true'
    cpus = cpu_order(cpus, siblings, alternate)
    override = OUT / 'limits.yml'
    svc={s:{'cpuset':f'{cpus[2]},{cpus[3]}','cpus':1.0,'mem_limit':'1400m','memswap_limit':'1400m','pids_limit':2048}
         for s in ('frontend','matching','history','worker')}
    if os.environ.get('SINGLE_THREAD') == 'true':
        for service in svc.values():
            service['environment'] = {'GOMAXPROCS': '1', 'TOKIO_WORKER_THREADS': '1'}
    svc['mysql']={'cpuset':f'{cpus[2]},{cpus[3]}'}
    # Variant knobs; always identical for the Go and Rust arms.
    if os.environ.get('MYSQL_ARGS') not in (None,'','none'):svc['mysql']['command']=os.environ['MYSQL_ARGS'].split()
    if os.environ.get('MYSQL_TMPFS')=='true':svc['mysql']['tmpfs']=['/var/lib/mysql:size=1200m']
    if os.environ.get('DYNAMIC_CONFIG_EXTRA'):
        base=subprocess.check_output(['docker','run','--rm','--entrypoint','cat','cadence-go:ci','/etc/cadence/dynamicconfig/development.yaml'],text=True)
        dyn=OUT/'development.yaml'
        extra=os.environ['DYNAMIC_CONFIG_EXTRA'].replace('\\n','\n')
        # Extra top-level keys replace the same keys in the base file (YAML duplicate keys are ambiguous).
        keys={l.split(':',1)[0] for l in extra.splitlines() if l and not l[0].isspace() and not l.startswith('-')}
        kept,skip=[],False
        for l in base.splitlines():
            if l and not l[0].isspace() and not l.startswith('-'):skip=l.split(':',1)[0] in keys
            if not skip:kept.append(l)
        dyn.write_text('\n'.join(kept).rstrip('\n')+'\n'+extra+'\n')
        for s in ('frontend','matching','history','worker'):svc[s]['volumes']=[f'{dyn}:/etc/cadence/dynamicconfig/development.yaml:ro']
    limits = {
        'history': (os.environ.get('HISTORY_MYSQL_IDLE'), os.environ.get('HISTORY_VISIBILITY_IDLE')),
        'matching': (os.environ.get('MATCHING_MYSQL_IDLE'), None),
    }
    if any(any(pair) for pair in limits.values()):
        path = '/etc/cadence/config_template.yaml'
        template = capture(['docker','run','--rm','--entrypoint','cat','cadence-go:ci',path])
        for service, pair in limits.items():
            if any(pair):
                tuned = OUT/f'{service}-template.yaml'
                tuned.write_text(mysql_template(template, *pair) + '\n')
                svc[service].setdefault('volumes', []).append(f'{tuned}:{path}:ro')
    override.write_text(json.dumps({'services':svc},indent=1))
    env = dict(os.environ, COMPOSE_FILE=os.pathsep.join((str(ROOT/'compose.yml'), str(override))))
    compose = ['docker', 'compose', '-p', PROJECT]
    source = Path(os.environ.get('BENCHMARK_SOURCE_DIR', ROOT.parents[2]))
    manifest = dict(vars(a), source_head=capture(['git','-C',str(source),'rev-parse','HEAD']),
                    rust_tree=capture(['git','-C',str(source),'rev-parse','HEAD:rust']), head=capture(['git','rev-parse','HEAD']),
                    go_tree=capture(['git','-C',str(source),'rev-parse','HEAD:go']),
                    sdk_lock_sha256=hashlib.sha256((ROOT/'go.sum').read_bytes()).hexdigest(),
                    driver_sha256=hashlib.sha256((ROOT/'bin/driver').read_bytes()).hexdigest(),
                    cpu_affinity={'generator':cpus[0], 'sdk_worker':cpus[1], 'services_and_db':cpus[2:4]},
                    thread_siblings=siblings, alternate_smt=alternate,
                    hardware=capture(['lscpu']), protocol='open-loop-one-activity-v1',
                    variant={k:os.environ.get(k) for k in ('MYSQL_ARGS','MYSQL_TMPFS','HISTORY_MYSQL_IDLE','HISTORY_VISIBILITY_IDLE','MATCHING_MYSQL_IDLE','NUM_HISTORY_SHARDS','DYNAMIC_CONFIG_EXTRA','SINGLE_THREAD')},
                    metrics_unavailable=['database query latency percentiles', 'server retry counters',
                                         'server queue backlog age'],
                    scope='Rust Frontend, Matching, History and system Worker' if a.service == 'all' else f'{a.service.title()} only; other core services and system Worker stay Go in both arms')
    for arm, image in [('go','cadence-go:ci'),('rust','cadence-rust:ci')]:
        manifest[arm+'_image_id'] = capture(['docker','image','inspect',image,'--format','{{.Id}}'])
        manifest[arm+'_binary_sha256'] = capture(['docker','run','--rm','--entrypoint','sha256sum',image,'/usr/local/bin/cadence-server'])
    if a.service == 'all':
        for role in ('history', 'worker'):
            image = deployments('rust', 'all')[role]
            manifest[f'rust_{role}_image_id'] = capture(['docker','image','inspect',image,'--format','{{.Id}}'])
            manifest[f'rust_{role}_binary_sha256'] = capture(['docker','run','--rm','--entrypoint','sha256sum',image,'/usr/local/bin/cadence-server'])
    manifest['rust_toolchain'] = capture(['docker','run','--rm','--entrypoint','cat','cadence-rust:ci','/etc/cadence/cadence-toolchain.txt'])
    manifest['rust_allocator'] = 'jemalloc-default enabled for cadence-server and cadence-history; musl target from rust:1-alpine'
    (OUT/'manifest.json').write_text(json.dumps(manifest, indent=2))
    try:
        for rep in range(a.repetition_offset, a.repetition_offset+a.repetitions):
            for arm in (['go','rust'] if rep%2==0 else ['rust','go']):
                key=f'{rep:02}-{arm}'
                expected=deployments(arm,a.service)
                arm_env=dict(env, **{'CADENCE_IMAGE_'+s.upper():im for s,im in expected.items()})
                run(compose+['down','-v','--remove-orphans'], key+'-reset', env=arm_env)
                (OUT/(key+'-compose.yml')).write_text(capture(compose+['config'],arm_env))
                sdk_worker = None
                try:
                    # Register the benchmark domain before the system Worker creates its domains.
                    # Concurrent Go domain registrations can race on metadata versions.
                    run(compose+['up','-d','mysql','history','matching','frontend'],key+'-up',env=arm_env)
                    cli=[str(ROOT/'bin/cli'),'--address','127.0.0.1:7833','--transport','grpc','--domain','benchmark','domain']
                    for attempt in range(60):
                        if run(cli+['register','--rd','1'],key+f'-domain-{attempt}',timeout=15,check=False)==0:
                            break
                        if run(cli+['describe'],key+f'-describe-{attempt}',timeout=15,check=False)==0:
                            break
                        time.sleep(3)
                    else:
                        raise RuntimeError('domain not ready')
                    run(compose+['up','-d','worker'],key+'-worker-up',env=arm_env)
                    # The Go system Worker starts its system-domain workers (scheduler, batcher, async
                    # consumers) ~60 s after process start. Without this wait that burst lands inside
                    # the warmup/measure window and stalls decision tasks for ~10 s in either arm
                    # (perf-fe-lane-spikes). Wait for the last of them before the SDK worker/warmup.
                    deadline=time.time()+240
                    while time.time()<deadline:
                        wlog=capture(compose+['logs','--no-color','worker'],arm_env)
                        if worker_ready(wlog, expected['worker']):
                            break
                        time.sleep(3)
                    else:
                        raise RuntimeError('system worker did not finish starting')
                    time.sleep(5)
                    containers=[]; identities={}
                    for service,image in expected.items():
                        cid=capture(compose+['ps','-a','-q',service],arm_env)
                        if not cid: raise RuntimeError(f'{service} container missing; see {key}-services.log')
                        identity=json.loads(capture(['docker','inspect',cid]))[0]
                        if not identity['State']['Running']:
                            raise RuntimeError(f'{service} exited ({identity["State"]["ExitCode"]}); see {key}-services.log')
                        if identity['Config']['Image']!=image: raise RuntimeError('unexpected service image')
                        for name, value in svc[service].get('environment', {}).items():
                            if f'{name}={value}' not in identity['Config']['Env']:
                                raise RuntimeError(f'{service} missing {name} override')
                        run(['docker','exec',cid,'cat','/etc/cadence/config/docker.yaml'],key+'-config-'+service)
                        if any(limits.get(service, ())):
                            rendered = (OUT/f'{key}-config-{service}.log').read_text()
                            digest = verify_mysql_config(rendered, limits[service])
                            manifest.setdefault(f'{service}_config_sha256', {})[key] = digest
                        run(['docker','exec',cid,'cat','/etc/cadence/dynamicconfig/development.yaml'],key+'-dynamic-'+service)
                        if os.environ.get('DYNAMIC_CONFIG_EXTRA'):
                            if (OUT/f'{key}-dynamic-{service}.log').read_bytes() != dyn.read_bytes():
                                raise RuntimeError(f'{service} dynamic configuration differs from requested file')
                            manifest['dynamic_config_sha256'] = hashlib.sha256(dyn.read_bytes()).hexdigest()
                        if a.service == 'all':
                            prefix = 'rust_'+service if arm == 'rust' and service in ('history','worker') else arm
                            if identity['Image'] != manifest[prefix+'_image_id']:
                                raise RuntimeError(f'{service} image ID changed')
                            digest = capture(['docker','exec',cid,'sh','-ec',
                                'for exe in /proc/[0-9]*/exe; do if [ "$(readlink "$exe")" = /usr/local/bin/cadence-server ]; then sha256sum "$exe"; fi; done'])
                            hashes = [line.split()[0] for line in digest.splitlines()]
                            if hashes != [manifest[prefix+'_binary_sha256'].split()[0]]:
                                raise RuntimeError(f'{service} running executable mismatch: {digest}')
                            manifest.setdefault('running_sha256', {}).setdefault(key, {})[service] = hashes[0]
                        identities[service]=identity
                        containers.append(identity['Name'].lstrip('/'))
                        run(['docker','top',cid,'-eo','pid,comm,args'],key+'-process-'+service)
                    (OUT/'manifest.json').write_text(json.dumps(manifest, indent=2))
                    cid=capture(compose+['ps','-q','mysql'],arm_env)
                    identities['mysql']=json.loads(capture(['docker','inspect',cid]))[0]
                    containers.append(identities['mysql']['Name'].lstrip('/'))
                    (OUT/(key+'-identities.json')).write_text(json.dumps(identities,indent=2))
                    common=[str(ROOT/'bin/driver'),'-domain','benchmark','-task-list',key,
                            '-worker-capacity',str(a.worker_capacity),'-worker-pollers',str(a.worker_pollers)]
                    worker_cmd=['taskset','-c',str(cpus[1]),*common,'-mode','worker']
                    with (OUT/(key+'-sdk-worker.log')).open('w') as log:
                        sdk_worker=subprocess.Popen(worker_cmd,stdout=log,stderr=subprocess.STDOUT)
                    time.sleep(3)
                    if sdk_worker.poll() is not None: raise RuntimeError('SDK worker died')
                    start,end,ready=[OUT/(key+'.'+suffix) for suffix in ('start','end','ready')]
                    for path in (start,end,ready):path.unlink(missing_ok=True)
                    collector_cmd=['taskset','-c',str(cpus[0]),'python3',str(ROOT/'collect_resources.py'),'--start-event',str(start),
                        '--end-event',str(end),'--ready-event',str(ready),'--event-timeout',str(a.warmup+a.duration+300),
                        '--mysql-container',identities['mysql']['Name'].lstrip('/'),'--interval','0.25','--output',str(OUT/(key+'-resources.json')),'--containers',*containers]
                    with (OUT/(key+'-collector.log')).open('w') as log:
                        collector=subprocess.Popen(collector_cmd,stdout=log,stderr=subprocess.STDOUT)
                    fault = None
                    if a.recovery:
                        fault_cmd=['python3',str(ROOT/'fault.py'),'--ready',str(ready),'--output',str(OUT/(key+'-fault.json')),'--mysql-pid',str(identities['mysql']['State']['Pid'])]
                        fault_log=(OUT/(key+'-fault.log')).open('w')
                        fault=subprocess.Popen(fault_cmd,stdout=fault_log,stderr=subprocess.STDOUT)
                    def proc_cpu(pid):
                        f=open(f'/proc/{pid}/stat').read().rsplit(')',1)[1].split()
                        return (int(f[11])+int(f[12]))/os.sysconf('SC_CLK_TCK')
                    w0,t0=proc_cpu(sdk_worker.pid),time.monotonic()
                    profiler = None
                    if os.environ.get('PROFILE') == '1' and arm == 'rust':
                        pids=[str(identities[s]['State']['Pid']) for s,im in expected.items() if im!='cadence-go:ci']
                        profiler=subprocess.Popen(['python3',str(ROOT/'profile.py'),'--start',str(start),'--end',str(end),
                            '--output-prefix',str(OUT/(key+'-profile')),'--flamegraph-dir',os.environ['FLAMEGRAPH_DIR'],
                            '--max-seconds',str(a.warmup+a.duration+400),'--pids',*pids],
                            stdout=(OUT/(key+'-profile.log')).open('w'),stderr=subprocess.STDOUT)
                    try:
                        status = run(['taskset','-c',str(cpus[0]),*common,'-mode','generate','-rate',str(a.rate),
                            '-warmup',f'{a.warmup}s','-duration',f'{a.duration}s',
                            '-payload-bytes',str(a.payload_bytes),'-activity-ms',str(a.activity_ms),
                            '-prefix',key,'-measurement-start-file',start,'-measurement-end-file',end,
                            '-collector-ready-file',ready,'-output',OUT/(key+'-samples.jsonl')],
                            key+'-generate',timeout=a.warmup+a.duration+360,check=False)
                        check_generator(status, key, end, collector)
                        w1,t1=proc_cpu(sdk_worker.pid),time.monotonic()
                        (OUT/(key+'-sdkworker.json')).write_text(json.dumps({'cpu_seconds':w1-w0,'elapsed_seconds':t1-t0,'average_cpu_cores':(w1-w0)/(t1-t0),'pollers':a.worker_pollers}))
                        if fault is not None and fault.wait(timeout=30): raise RuntimeError('fault injection failed')
                        if profiler is not None:
                            pstatus=profiler.wait(timeout=1200)
                            EVENTS.append(dict(command='profile.py '+key,exit_code=pstatus))
                            if pstatus: PROFILE_FAILURES.append(key); raise RuntimeError(f'profiler failed (exit {pstatus}): '+(OUT/(key+'-profile.log')).read_text(errors='replace')[-1500:])
                        status=collector.wait(timeout=30)
                        if status: raise RuntimeError('resource collector failed: '+(OUT/(key+'-collector.log')).read_text(errors='replace')[-1500:])
                    finally:
                        if fault is not None:
                            if fault.poll() is None: fault.terminate();fault.wait(timeout=15)
                            fault_log.close()
                        if collector.poll() is None:collector.terminate();collector.wait(timeout=10)
                        if profiler is not None and profiler.poll() is None:
                            profiler.terminate()
                            try: profiler.wait(timeout=15)
                            except subprocess.TimeoutExpired: profiler.kill(); profiler.wait(timeout=15)
                            subprocess.run(['sudo','pkill','-INT','-f',key+'-profile.perf.data'],check=False)
                            EVENTS.append(dict(command='profile.py '+key,exit_code=profiler.returncode,termination='harness teardown'))
                        EVENTS.append(dict(command=shlex.join(collector_cmd),exit_code=collector.returncode))
                except Exception as error:
                    (OUT/(key+'-failure.json')).write_text(json.dumps({'error':str(error)},indent=2)+'\n')
                finally:
                    if sdk_worker is not None:
                        sdk_worker.terminate();sdk_worker.wait(timeout=15)
                        EVENTS.append(dict(command=shlex.join(worker_cmd),exit_code=sdk_worker.returncode,termination='harness teardown'))
                    run(compose+['logs','--no-color'],key+'-services',env=arm_env,check=False)
                    run(compose+['down','-v','--remove-orphans'],key+'-cleanup',env=arm_env)
        run(['python3',str(ROOT/'report.py'),str(OUT)],'report')
        if PROFILE_FAILURES:
            (OUT/'profile-failures.json').write_text(json.dumps(PROFILE_FAILURES)+'\n')
            raise SystemExit('PROFILE=1 requested but profiler failed for: '+', '.join(PROFILE_FAILURES))
    finally:
        run(compose+['down','-v','--remove-orphans'],'final-cleanup',env=env)

if __name__=='__main__':main()
