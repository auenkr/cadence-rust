use std::fs;
use std::path::Path;
use std::process::Command;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Barrier, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use crate::bench::{self, LEASE, ShardStats, Ticks};
use crate::codec::Step;
use crate::journal::Layout;
use crate::owner::Owner;

const WARMUP: u64 = 5;
const SECONDS: usize = 10;
const CAPACITY_MIB: u64 = 6144;

#[derive(Default)]
struct ClientStats {
    journal: ShardStats,
    acknowledgments: [usize; SECONDS],
    completions: [usize; SECONDS],
    workflows: Vec<Duration>,
    occupied: Duration,
    drain: Duration,
}

fn client(
    mut owner: Owner,
    shard: usize,
    shards: usize,
    start: Instant,
    echoes: [&[Step<'_>]; 2],
    joined: bool,
) -> ClientStats {
    let mut stats = ClientStats::default();
    let measured = start + Duration::from_secs(WARMUP);
    let end = measured + Duration::from_secs(SECONDS as u64);
    loop {
        let admitted = Instant::now();
        if admitted >= end {
            stats.drain = admitted - end;
            break;
        }
        let instance = stats.journal.workflows * shards + shard;
        bench::replay(
            &mut owner,
            instance,
            echoes,
            &mut stats.journal,
            joined,
            || {
                let now = Instant::now();
                if (measured..end).contains(&now) {
                    stats.acknowledgments[(now - measured).as_secs() as usize] += 1;
                }
            },
        );
        let finished = Instant::now();
        if (measured..end).contains(&finished) {
            stats.completions[(finished - measured).as_secs() as usize] += 1;
        }
        // Include the draining workflows admitted in the window in the latency cohort.
        if admitted >= measured {
            stats.workflows.push(finished - admitted);
        }
        stats.occupied += finished
            .min(end)
            .saturating_duration_since(admitted.max(measured));
    }
    stats.journal.end = owner.end();
    stats
}

fn sleep_until(time: Instant) {
    thread::sleep(time.saturating_duration_since(Instant::now()));
}

struct Counters {
    time: Instant,
    process: (f64, f64),
    host: (Ticks, Ticks),
    block: Vec<Vec<u64>>,
    write_io: (u64, u64),
}

impl Counters {
    fn read(cpus: &[String], devices: &[String]) -> Self {
        let time = Instant::now();
        let process_io = fs::read_to_string("/proc/self/io").unwrap();
        let count = |name| {
            process_io
                .lines()
                .find_map(|line| line.strip_prefix(name))
                .unwrap()
                .trim()
                .parse()
                .unwrap()
        };
        Self {
            time,
            write_io: (count("wchar:"), count("syscw:")),
            process: bench::process_cpu(),
            host: bench::host_cpu(cpus),
            block: devices
                .iter()
                .map(|device| {
                    fs::read_to_string(format!("/sys/class/block/{device}/stat"))
                        .unwrap()
                        .split_ascii_whitespace()
                        .map(|value| value.parse().unwrap())
                        .collect()
                })
                .collect(),
        }
    }
}

fn stack_kib(addresses: &[usize]) -> (u64, u64) {
    let maps = fs::read_to_string("/proc/self/smaps").unwrap();
    let mut stacks = 0;
    let mut mapped = 0;
    let mut rss = 0;
    let mut stack = false;
    for line in maps.lines() {
        let first = line.split_ascii_whitespace().next().unwrap();
        if let Some((start, end)) = first.split_once('-') {
            let start = usize::from_str_radix(start, 16).unwrap();
            let end = usize::from_str_radix(end, 16).unwrap();
            let count = addresses
                .iter()
                .filter(|&&address| (start..end).contains(&address))
                .count();
            stacks += count;
            stack = count != 0;
        }
        if stack && let Some((kind, value)) = line.split_once(':') {
            match kind {
                "Size" => {
                    mapped += value
                        .split_ascii_whitespace()
                        .next()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                }
                "Rss" => {
                    rss += value
                        .split_ascii_whitespace()
                        .next()
                        .unwrap()
                        .parse::<u64>()
                        .unwrap()
                }
                _ => (),
            }
        }
    }
    assert_eq!(stacks, addresses.len());
    (mapped, rss)
}

pub fn run(
    root: &Path,
    echoes: [&[Step<'_>]; 2],
    cpus: &str,
    shards: usize,
    devices: &[String],
    layout: Layout,
    joined: bool,
) {
    assert!([32, 64, 96, 128].contains(&shards));
    let cpus: Vec<_> = cpus.split(',').map(str::to_owned).collect();
    assert_eq!(cpus.len(), 2);
    assert!(!devices.is_empty());
    let capacity = CAPACITY_MIB / shards as u64 * 1024 * 1024;
    let paths: Vec<_> = (0..shards)
        .map(|shard| root.join(format!("shard-{shard}")))
        .collect();
    let owners: Vec<_> = paths
        .iter()
        .map(|path| Owner::create_with_layout(path, LEASE, capacity, layout).unwrap())
        .collect();

    let extents = Command::new("filefrag")
        .arg("-v")
        .args(&paths)
        .output()
        .unwrap();
    assert!(extents.status.success(), "{extents:?}");
    let extents = String::from_utf8(extents.stdout).unwrap();
    println!("{extents}");
    assert!(!extents.contains("unwritten") && !extents.contains("delalloc"));
    assert_eq!(
        extents.matches("extent found").count() + extents.matches("extents found").count(),
        shards
    );

    let ready = Barrier::new(shards + 1);
    let start = OnceLock::new();
    let stack_addresses: Vec<_> = (0..shards).map(|_| AtomicUsize::new(0)).collect();
    let (clients, before, after, peak_stack) = thread::scope(|scope| {
        let workers: Vec<_> = owners
            .into_iter()
            .zip(&stack_addresses)
            .enumerate()
            .map(|(shard, (owner, address))| {
                let ready = &ready;
                let start = &start;
                scope.spawn(move || {
                    let stack = &raw const shard;
                    address.store(stack as usize, Ordering::Relaxed);
                    ready.wait();
                    let start = *start.get().unwrap();
                    sleep_until(start);
                    client(owner, shard, shards, start, echoes, joined)
                })
            })
            .collect();
        let begin = Instant::now() + Duration::from_millis(250);
        start.set(begin).unwrap();
        ready.wait();
        let addresses: Vec<_> = stack_addresses
            .iter()
            .map(|address| address.load(Ordering::Relaxed))
            .collect();
        let measured = begin + Duration::from_secs(WARMUP);
        sleep_until(measured);
        let before = Counters::read(&cpus, devices);
        let mut peak_stack = (0, 0);
        for second in 0..SECONDS {
            sleep_until(measured + Duration::from_secs(second as u64));
            let (mapped, rss) = stack_kib(&addresses);
            peak_stack.0 = peak_stack.0.max(mapped);
            peak_stack.1 = peak_stack.1.max(rss);
        }
        sleep_until(measured + Duration::from_secs(SECONDS as u64));
        let after = Counters::read(&cpus, devices);
        let clients = workers
            .into_iter()
            .map(|worker| worker.join().unwrap())
            .collect::<Vec<_>>();
        (clients, before, after, peak_stack)
    });

    let ids = bench::fixture_ids(echoes);
    let recovery = Instant::now();
    for (shard, (path, stats)) in paths.iter().zip(&clients).enumerate() {
        bench::verify(path, &stats.journal, shard, shards, echoes, &ids, joined);
    }
    let recovery_s = recovery.elapsed().as_secs_f64();
    let occupied: Duration = clients.iter().map(|client| client.occupied).sum();
    let drain = clients.iter().map(|client| client.drain).max().unwrap();
    let mut active = [0; SECONDS];
    let mut records = [0; SECONDS];
    let mut workflows = [0; SECONDS];
    let mut latencies = Vec::new();
    let mut recovered_tasks = 0;
    let mut recovered_records = 0;
    let mut recovered_workflows = 0;
    let mut recovered_fallback = 0;
    let mut max_end = 0;
    for client in clients {
        for second in 0..SECONDS {
            active[second] += usize::from(client.acknowledgments[second] > 0);
            records[second] += client.acknowledgments[second];
            workflows[second] += client.completions[second];
        }
        latencies.extend(client.workflows);
        recovered_tasks += client.journal.tasks;
        recovered_records += client.journal.records;
        recovered_workflows += client.journal.workflows;
        recovered_fallback += client.journal.fallback;
        max_end = max_end.max(client.journal.end);
    }
    latencies.sort_unstable();
    let p99_ms = latencies[(99 * latencies.len()).div_ceil(100) - 1].as_secs_f64() * 1000.0;
    let (pair_busy, pair_kernel) = bench::delta(before.host.0, after.host.0);
    let (guest_busy, guest_kernel) = bench::delta(before.host.1, after.host.1);
    println!(
        concat!(
            "{{\"shards\":{},\"clients\":{},\"capacity_per_file\":{},\"max_file_end\":{},",
            "\"warmup_s\":{},\"seconds\":{},\"counter_s\":{:.6},\"drain_s\":{:.6},\"recovery_s\":{:.6},",
            "\"active_owners\":{:?},\"record_buckets\":{:?},\"workflow_buckets\":{:?},",
            "\"avg_inflight_workflows\":{:.3},\"workflow_p99_ms\":{:.3},\"latency_samples\":{},",
            "\"recovered_workflows\":{},\"recovered_records\":{},\"recovered_tasks\":{},",
            "\"recovered_fallback\":{},\"verified_task_ids\":{:?},",
            "\"peak_worker_stack_mapped_kib\":{},\"peak_worker_stack_rss_kib\":{},",
            "\"user_s\":{:.6},\"system_s\":{:.6},\"pair_busy_s\":{:.6},\"pair_kernel_s\":{:.6},",
            "\"guest_busy_s\":{:.6},\"guest_kernel_s\":{:.6},\"block_names\":{:?},",
            "\"userspace_write_bytes\":{},\"userspace_write_calls\":{},",
            "\"block_start\":{:?},\"block_end\":{:?}}}"
        ),
        shards,
        shards,
        capacity,
        max_end,
        WARMUP,
        SECONDS,
        (after.time - before.time).as_secs_f64(),
        drain.as_secs_f64(),
        recovery_s,
        active,
        records,
        workflows,
        occupied.as_secs_f64() / SECONDS as f64,
        p99_ms,
        latencies.len(),
        recovered_workflows,
        recovered_records,
        recovered_tasks,
        recovered_fallback,
        ids,
        peak_stack.0,
        peak_stack.1,
        after.process.0 - before.process.0,
        after.process.1 - before.process.1,
        pair_busy,
        pair_kernel,
        guest_busy,
        guest_kernel,
        devices,
        after.write_io.0 - before.write_io.0,
        after.write_io.1 - before.write_io.1,
        before.block,
        after.block,
    );
}
