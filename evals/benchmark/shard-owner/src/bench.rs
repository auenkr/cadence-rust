use std::fs;
use std::hint::black_box;
use std::path::Path;
use std::process::Command as Process;
use std::sync::{Arc, Barrier, OnceLock};
use std::time::{Duration, Instant};

use crate::codec::{Reader, Step, task_ids};
use crate::owner::{Command, Notice, Owner};

const SHARDS: usize = 32;
const SECONDS: usize = 12;
pub(crate) const LEASE: i64 = 1;
const EXTENT: u64 = 128 * 1024 * 1024;

#[derive(Default)]
pub(crate) struct ShardStats {
    pub(crate) workflows: usize,
    pub(crate) fallback: usize,
    pub(crate) records: usize,
    pub(crate) tasks: usize,
    pub(crate) task_sum: u64,
    pub(crate) end: u64,
    completions: [usize; SECONDS],
}

fn workload(
    mut owner: Owner,
    shard: usize,
    start: Instant,
    echoes: [&[Step<'_>]; 2],
) -> ShardStats {
    let mut stats = ShardStats::default();
    let deadline = start + Duration::from_secs(SECONDS as u64);
    while Instant::now() < deadline {
        let instance = stats.workflows * SHARDS + shard;
        replay(&mut owner, instance, echoes, &mut stats, false, || {});
        let second = start.elapsed().as_secs().min(SECONDS as u64 - 1) as usize;
        stats.completions[second] += 1;
    }
    stats.end = owner.end();
    black_box(stats)
}

// Match the observed SDK activity routes over every 1,000 instances.
fn route(instance: usize) -> usize {
    usize::from((instance * 397) % 1000 >= 922)
}

pub(crate) fn replay(
    owner: &mut Owner,
    instance: usize,
    echoes: [&[Step<'_>]; 2],
    stats: &mut ShardStats,
    joined: bool,
    mut acknowledged: impl FnMut(),
) {
    let fallback = route(instance);
    if joined {
        for &step in echoes[fallback] {
            let commit = owner
                .execute_joined(
                    instance as i64,
                    LEASE,
                    step,
                    crate::journal::IoFault::Normal,
                    || {},
                )
                .unwrap();
            assert!(!commit.duplicate);
            stats.records += 1;
            acknowledged();
            track_tasks(stats, commit);
        }
    } else {
        let mut last_append = None;
        owner.run(
            echoes[fallback]
                .iter()
                .map(|&step| Command::new(instance as i64, LEASE, step)),
            |notice| match notice {
                Notice::Appended(receipt) => {
                    assert!(last_append.replace(receipt).is_none());
                    stats.records += 1;
                    acknowledged();
                }
                Notice::Finished(reply) => {
                    let append = reply.append.unwrap();
                    assert_eq!(Some(append), last_append.take());
                    let commit = reply.mutation.unwrap().unwrap();
                    assert!(!commit.duplicate && append.0 < commit.receipt.0);
                    stats.records += 1;
                    acknowledged();
                    track_tasks(stats, commit);
                }
            },
        );
    }
    stats.workflows += 1;
    stats.fallback += fallback;
}

fn track_tasks(stats: &mut ShardStats, commit: crate::owner::Commit<'_>) {
    black_box(commit.task_rows);
    stats.tasks += commit.task_ids.len();
    for id in commit.task_ids {
        stats.task_sum = stats.task_sum.wrapping_add(id as u64);
    }
}

pub(crate) fn process_cpu() -> (f64, f64) {
    // SAFETY: getrusage populates the provided live rusage struct on success.
    unsafe {
        let mut usage = std::mem::zeroed::<libc::rusage>();
        assert_eq!(libc::getrusage(libc::RUSAGE_SELF, &mut usage), 0);
        let seconds = |tv: libc::timeval| tv.tv_sec as f64 + tv.tv_usec as f64 / 1e6;
        (seconds(usage.ru_utime), seconds(usage.ru_stime))
    }
}

#[derive(Clone, Copy, Default)]
pub(crate) struct Ticks {
    busy: u64,
    kernel: u64,
}

pub(crate) fn host_cpu(cpus: &[String]) -> (Ticks, Ticks) {
    let stat = fs::read_to_string("/proc/stat").unwrap();
    let mut guest = Ticks::default();
    let mut selected = Ticks::default();
    for line in stat.lines() {
        let mut fields = line.split_ascii_whitespace();
        let name = fields.next().unwrap();
        if name == "cpu" || cpus.iter().any(|id| name.strip_prefix("cpu") == Some(id)) {
            let ticks: Vec<u64> = fields.take(8).map(|v| v.parse().unwrap()).collect();
            let kernel = ticks[2] + ticks[5] + ticks[6];
            let busy = ticks[0] + ticks[1] + kernel;
            if name == "cpu" {
                guest = Ticks { busy, kernel };
            } else {
                selected.busy += busy;
                selected.kernel += kernel;
            }
        }
    }
    (selected, guest)
}

pub(crate) fn delta(before: Ticks, after: Ticks) -> (f64, f64) {
    // SAFETY: sysconf takes no pointers. Linux reports /proc/stat in these units.
    let hz = unsafe { libc::sysconf(libc::_SC_CLK_TCK) } as f64;
    assert!(hz > 0.0);
    (
        (after.busy - before.busy) as f64 / hz,
        (after.kernel - before.kernel) as f64 / hz,
    )
}

pub fn run(root: &Path, echoes: [&[Step<'_>]; 2], cpus: &str) {
    let cpus: Vec<_> = cpus.split(',').map(str::to_owned).collect();
    assert_eq!(cpus.len(), 2);
    let ids = fixture_ids(echoes);
    for (cell, initialized) in [false, true, true, false].into_iter().enumerate() {
        let directory = root.join(format!("cell-{cell}"));
        fs::create_dir(&directory).unwrap();
        let paths: Vec<_> = (0..SHARDS)
            .map(|i| directory.join(format!("shard-{i}")))
            .collect();
        let capacity = if initialized { EXTENT } else { 0 };
        let owners: Vec<_> = paths
            .iter()
            .map(|path| Owner::create(path, LEASE, capacity).unwrap())
            .collect();
        let frag = Process::new("filefrag")
            .arg("-v")
            .arg(&paths[0])
            .output()
            .unwrap();
        assert!(frag.status.success());
        let extents = String::from_utf8(frag.stdout).unwrap();
        assert!(
            !extents.contains("unwritten") && !extents.contains("delalloc"),
            "{extents}"
        );
        println!("extent cell={cell} initialized={initialized}\n{extents}");
        let barrier = Arc::new(Barrier::new(SHARDS + 1));
        let start = OnceLock::new();
        let (stats, wall, process, host) = std::thread::scope(|scope| {
            let workers: Vec<_> = owners
                .into_iter()
                .enumerate()
                .map(|(shard, owner)| {
                    let barrier = Arc::clone(&barrier);
                    let start = &start;
                    scope.spawn(move || {
                        barrier.wait();
                        workload(owner, shard, *start.get().unwrap(), echoes)
                    })
                })
                .collect();
            let host_start = host_cpu(&cpus);
            let cpu_start = process_cpu();
            let begin = Instant::now();
            start.set(begin).unwrap();
            barrier.wait();
            let stats: Vec<_> = workers
                .into_iter()
                .map(|worker| worker.join().unwrap())
                .collect();
            let wall = begin.elapsed().as_secs_f64();
            let cpu_end = process_cpu();
            let host_end = host_cpu(&cpus);
            (
                stats,
                wall,
                (cpu_end.0 - cpu_start.0, cpu_end.1 - cpu_start.1),
                (
                    delta(host_start.0, host_end.0),
                    delta(host_start.1, host_end.1),
                ),
            )
        });

        let mut snapshot = ShardStats::default();
        let reopened_start = Instant::now();
        for (shard, (path, stats)) in paths.iter().zip(stats).enumerate() {
            verify(path, &stats, shard, SHARDS, echoes, &ids, false);
            snapshot.workflows += stats.workflows;
            snapshot.fallback += stats.fallback;
            snapshot.records += stats.records;
            snapshot.tasks += stats.tasks;
            snapshot.end += stats.end;
            for (total, shard) in snapshot.completions.iter_mut().zip(stats.completions) {
                *total += shard;
            }
        }
        let recovery = reopened_start.elapsed().as_secs_f64();
        let middle = snapshot.completions[3..9].iter().sum::<usize>() as f64 / 6.0;
        println!(
            "{{\"cell\":{cell},\"initialized\":{initialized},\"shards\":{SHARDS},\"wall_s\":{wall:.6},\"recovery_s\":{recovery:.6},\"workflows\":{},\"fallback\":{},\"records\":{},\"tasks\":{},\"bytes\":{},\"middle_workflows_per_s\":{middle:.3},\"user_s\":{:.6},\"system_s\":{:.6},\"pair_busy_s\":{:.6},\"pair_kernel_s\":{:.6},\"guest_busy_s\":{:.6},\"guest_kernel_s\":{:.6},\"completion_buckets\":{:?}}}",
            snapshot.workflows,
            snapshot.fallback,
            snapshot.records,
            snapshot.tasks,
            snapshot.end,
            process.0,
            process.1,
            host.0.0,
            host.0.1,
            host.1.0,
            host.1.1,
            snapshot.completions
        );
        fs::remove_dir_all(directory).unwrap();
    }
}

pub(crate) fn fixture_ids(echoes: [&[Step<'_>]; 2]) -> [Vec<i64>; 2] {
    echoes.map(|route| {
        route
            .iter()
            .flat_map(|step| task_ids(Reader(step.tasks)).unwrap())
            .collect::<Vec<_>>()
    })
}

pub(crate) fn verify(
    path: &Path,
    stats: &ShardStats,
    shard: usize,
    shards: usize,
    echoes: [&[Step<'_>]; 2],
    ids: &[Vec<i64>; 2],
    joined: bool,
) {
    let owner = Owner::reopen(path).unwrap();
    let transitions =
        (stats.workflows - stats.fallback) * echoes[0].len() + stats.fallback * echoes[1].len();
    assert_eq!(stats.records, transitions * if joined { 1 } else { 2 });
    assert_eq!(owner.counts(), (transitions, transitions, stats.tasks));
    assert_eq!(owner.end(), stats.end);
    let ready_sum = owner
        .ready()
        .map(|(_, id)| id as u64)
        .fold(0_u64, u64::wrapping_add);
    assert_eq!(ready_sum, stats.task_sum);
    let mut ready = owner.ready();
    for sequence in 0..stats.workflows {
        let instance = sequence * shards + shard;
        let fallback = route(instance);
        let last = echoes[fallback].last().unwrap();
        for &id in &ids[fallback] {
            assert_eq!(ready.next(), Some((instance as i64, id)));
        }
        assert_eq!(
            owner.execution(instance as i64).unwrap(),
            Some((last.next, last.row.to_vec()))
        );
    }
    assert_eq!(ready.next(), None);
}
