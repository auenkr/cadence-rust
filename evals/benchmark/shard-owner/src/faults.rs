use std::fs::OpenOptions;
use std::io::{self, BufRead, BufReader, Write};
use std::os::unix::fs::FileExt;
use std::os::unix::process::ExitStatusExt;
use std::path::Path;
use std::process::{Command as Process, Stdio};
use std::sync::mpsc;
use std::time::Duration;

use crate::codec::{Reader, Step, steps, task_ids};
use crate::journal::{IoFault, Journal, Layout, Receipt, WriteError};
use crate::owner::{Checkpoint, Command, Commit, Notice, Owner, Rejection, Reply};

const INSTANCE: i64 = 1;
const LEASE: i64 = 1;
const SMALL_EXTENT: u64 = 1024 * 1024;

fn create(path: &Path, mode: &str) -> Owner {
    let (capacity, layout) = match mode {
        "expanding" => (0, Layout::Padded),
        "initialized" => (SMALL_EXTENT, Layout::Padded),
        "short" => (SMALL_EXTENT, Layout::Short),
        "direct" | "joined" => (SMALL_EXTENT, Layout::Direct),
        _ => panic!("unknown fault layout {mode}"),
    };
    Owner::create_with_layout(path, LEASE, capacity, layout).unwrap()
}

fn execute<'a>(owner: &mut Owner, command: Command<'a>) -> Reply<'a> {
    let mut append = None;
    let reply = owner.execute(command, |receipt| append = Some(receipt), |_| {});
    assert_eq!(reply.append.as_ref().ok().copied(), append);
    reply
}

fn commit<'a>(owner: &mut Owner, step: Step<'a>) -> Commit<'a> {
    let reply = execute(owner, Command::new(INSTANCE, LEASE, step));
    let append = reply.append.unwrap();
    let commit = reply.mutation.unwrap().unwrap();
    assert!(append.0 < commit.receipt.0);
    commit
}

fn verify(owner: &Owner, played: &[Step<'_>]) {
    let mut expected_ids = Vec::new();
    for &step in played {
        assert_eq!(
            owner.append(INSTANCE, step).unwrap().as_deref(),
            Some(step.batch)
        );
        assert_eq!(
            owner.task_rows(INSTANCE, step.node).unwrap().as_deref(),
            Some(step.tasks)
        );
        expected_ids.extend(task_ids(Reader(step.tasks)).unwrap());
    }
    assert_eq!(
        owner.execution(INSTANCE).unwrap(),
        played.last().map(|step| (step.next, step.row.to_vec()))
    );
    assert_eq!(
        owner.ready().collect::<Vec<_>>(),
        expected_ids
            .iter()
            .map(|&id| (INSTANCE, id))
            .collect::<Vec<_>>()
    );
}

fn differential(directory: &Path, echo: &[Step<'_>], mode: &str, route: &str) {
    let path = directory.join(format!("{route}-{mode}-differential"));
    let mut owner = create(&path, mode);
    // Another writer must be excluded until this owner drops the descriptor.
    assert!(Owner::reopen(&path).is_err());
    for (index, &step) in echo.iter().enumerate() {
        let committed = commit(&mut owner, step);
        assert!(!committed.duplicate);
        assert_eq!(committed.task_rows, step.tasks);
        assert_eq!(committed.task_ids, task_ids(Reader(step.tasks)).unwrap());
        verify(&owner, &echo[..=index]);
    }
    let counts = owner.counts();
    let end = owner.end();
    let duplicate = commit(&mut owner, echo[0]);
    assert!(duplicate.duplicate && duplicate.task_ids.is_empty() && duplicate.task_rows.is_empty());
    assert_eq!(counts, owner.counts());
    assert_eq!(end, owner.end());
    drop(owner);
    let mut reopened = Owner::reopen(&path).unwrap();
    verify(&reopened, echo);
    assert!(commit(&mut reopened, echo[echo.len() - 1]).duplicate);
    let mut conflict = echo[0];
    conflict.row = echo[1].row;
    assert_eq!(
        execute(&mut reopened, Command::new(INSTANCE, LEASE, conflict)).mutation,
        Some(Err(Rejection::ConflictingRetry))
    );
    println!(
        "differential mode={mode} route={route} appends={} mutations={} tasks={} bytes={end} duplicate=true",
        counts.0, counts.1, counts.2
    );
}

fn fence_cases(directory: &Path, echoes: [&[Step<'_>]; 2], mode: &str) {
    // Matching fallback's activity scheduling mutation has observable task rows.
    let echo = echoes[1];
    let step = echo[2];
    assert!(!task_ids(Reader(step.tasks)).unwrap().is_empty());
    for (case, invalid, lease, rejection) in [
        (
            "next-event",
            Step {
                expected: step.expected + 1,
                ..step
            },
            LEASE,
            Rejection::Condition,
        ),
        ("stale-owner", step, LEASE - 1, Rejection::StaleOwner),
        ("current-run", echoes[0][2], LEASE, Rejection::CurrentRun),
    ] {
        let path = directory.join(format!("{mode}-{case}"));
        let mut owner = create(&path, mode);
        for &prior in &echo[..2] {
            commit(&mut owner, prior);
        }
        let reply = execute(&mut owner, Command::new(INSTANCE, lease, invalid));
        let appended = reply.append.unwrap();
        assert_eq!(reply.mutation, Some(Err(rejection)));
        verify(&owner, &echo[..2]);
        assert_eq!(
            owner.append(INSTANCE, invalid).unwrap().as_deref(),
            Some(invalid.batch)
        );
        assert!(owner.task_rows(INSTANCE, step.node).unwrap().is_none());
        assert_eq!(owner.counts().0, 3);
        drop(owner);
        let mut owner = Owner::reopen(&path).unwrap();
        verify(&owner, &echo[..2]);
        assert_eq!(
            owner.append(INSTANCE, invalid).unwrap().as_deref(),
            Some(invalid.batch)
        );
        let reply = execute(&mut owner, Command::new(INSTANCE, LEASE, step));
        if case != "current-run" {
            assert_eq!(reply.append.unwrap(), appended);
        }
        assert_eq!(
            reply.mutation.unwrap().unwrap().task_ids,
            task_ids(Reader(step.tasks)).unwrap()
        );
        verify(&owner, &echo[..3]);
        println!(
            "fault mode={mode} case={case} rejected=true append_reopened=true mutation_before_retry=false"
        );
    }
}

fn write_faults(directory: &Path, step: Step<'_>, mode: &str) {
    for mutation in [false, true] {
        let phase = if mutation { "mutation" } else { "append" };
        for (label, fault, error) in [
            (
                "known-unwritten",
                IoFault::KnownUnwritten,
                Some(WriteError::Unwritten),
            ),
            ("short-then-resume", IoFault::ShortThenResume, None),
            (
                "short-known-unwritten",
                IoFault::ShortKnownUnwritten,
                Some(WriteError::Unwritten),
            ),
            (
                "short-unknown",
                IoFault::ShortUnknown,
                Some(WriteError::Unknown),
            ),
            (
                "full-unknown",
                IoFault::FullUnknown,
                Some(WriteError::Unknown),
            ),
        ] {
            let path = directory.join(format!("{mode}-{phase}-{label}"));
            let mut owner = create(&path, mode);
            let mut command = Command::new(INSTANCE, LEASE, step);
            if mutation {
                command.mutation_io = fault;
            } else {
                command.append_io = fault;
            }
            let reply = execute(&mut owner, command);
            match error {
                Some(error) if mutation => {
                    assert!(reply.append.is_ok());
                    assert_eq!(reply.mutation, Some(Err(Rejection::Storage(error))));
                }
                Some(error) => {
                    assert_eq!(reply.append, Err(Rejection::Storage(error)));
                    assert!(reply.mutation.is_none());
                }
                None => assert_eq!(
                    reply.mutation.unwrap().unwrap().task_ids,
                    task_ids(Reader(step.tasks)).unwrap()
                ),
            }
            if matches!(fault, IoFault::ShortUnknown | IoFault::FullUnknown) {
                let blocked = execute(&mut owner, Command::new(INSTANCE + 1, LEASE, step));
                assert_eq!(blocked.append, Err(Rejection::Storage(WriteError::Unknown)));
                assert!(blocked.mutation.is_none());
            }
            drop(owner);
            let mut owner = Owner::reopen(&path).unwrap();
            let has_append =
                mutation || matches!(fault, IoFault::ShortThenResume | IoFault::FullUnknown);
            let has_mutation =
                fault == IoFault::ShortThenResume || (mutation && fault == IoFault::FullUnknown);
            verify(
                &owner,
                if has_mutation {
                    std::slice::from_ref(&step)
                } else {
                    &[]
                },
            );
            assert_eq!(
                owner.append(INSTANCE, step).unwrap().as_deref(),
                has_append.then_some(step.batch)
            );
            assert_eq!(commit(&mut owner, step).duplicate, has_mutation);
            verify(&owner, &[step]);
            println!(
                "fault mode={mode} phase={phase} case={label} recovered_append={has_append} recovered_mutation={has_mutation}"
            );
        }
    }
}

fn independent(directory: &Path, step: Step<'_>, mode: &str) {
    let mut a = create(&directory.join("independent-a"), mode);
    let mut b = create(&directory.join("independent-b"), mode);
    let (held, fault_held) = mpsc::sync_channel(0);
    let (release, released) = mpsc::channel();
    let (done, a_done) = mpsc::sync_channel(0);
    std::thread::scope(|scope| {
        let faulting = scope.spawn(move || {
            let mut command = Command::new(INSTANCE, LEASE, step);
            command.mutation_io = IoFault::ShortUnknown;
            b.execute(
                command,
                |_| {},
                |point| {
                    if point == Checkpoint::MutationUnknown {
                        held.send(()).unwrap();
                        released.recv_timeout(Duration::from_secs(10)).unwrap();
                    }
                },
            )
        });
        fault_held.recv_timeout(Duration::from_secs(10)).unwrap();
        scope.spawn(move || {
            let mut appended = None;
            a.run(
                [Command::new(INSTANCE, LEASE, step)],
                |notice| match notice {
                    Notice::Appended(receipt) => appended = Some(receipt),
                    Notice::Finished(reply) => {
                        assert_eq!(reply.append.unwrap(), appended.unwrap());
                        done.send(reply.mutation.unwrap().unwrap()).unwrap();
                    }
                },
            );
        });
        let acknowledged = a_done.recv_timeout(Duration::from_secs(5));
        release.send(()).unwrap();
        let acknowledged = acknowledged.unwrap();
        assert_eq!(acknowledged.task_rows, step.tasks);
        assert_eq!(acknowledged.task_ids, task_ids(Reader(step.tasks)).unwrap());
        let reply = faulting.join().unwrap();
        assert!(reply.append.is_ok());
        assert_eq!(
            reply.mutation,
            Some(Err(Rejection::Storage(WriteError::Unknown)))
        );
    });
    verify(
        &Owner::reopen(&directory.join("independent-a")).unwrap(),
        &[step],
    );
    let b = Owner::reopen(&directory.join("independent-b")).unwrap();
    verify(&b, &[]);
    assert_eq!(
        b.append(INSTANCE, step).unwrap().as_deref(),
        Some(step.batch)
    );
    println!("fault case=independent A=acknowledged_before_B_released B=append_only");
}

fn parse_checkpoint(name: &str) -> Checkpoint {
    match name {
        "after-append" => Checkpoint::AfterAppend,
        "after-mutation" => Checkpoint::AfterMutation,
        "before-handoff" => Checkpoint::BeforeHandoff,
        _ => panic!("unknown checkpoint {name}"),
    }
}

pub fn child(directory: &Path, fixture: &[u8], mode: &str, name: &str) {
    let echo = steps(fixture).unwrap();
    let step = echo[0];
    let mut owner = create(directory, mode);
    let target = parse_checkpoint(name);
    let park = || {
        println!("{name}");
        io::stdout().flush().unwrap();
        loop {
            std::thread::park();
        }
    };
    if mode == "joined" {
        assert!(target == Checkpoint::AfterMutation);
        owner
            .execute_joined(INSTANCE, LEASE, step, IoFault::Normal, park)
            .unwrap();
    } else {
        owner.execute(
            Command::new(INSTANCE, LEASE, step),
            |_| {},
            |point| {
                if point == target {
                    park();
                }
            },
        );
    }
    panic!("checkpoint not reached");
}

fn kill_cases(directory: &Path, fixtures: &Path, step: Step<'_>, mode: &str) {
    let points: &[_] = if mode == "joined" {
        &["after-mutation"]
    } else {
        &["after-append", "after-mutation", "before-handoff"]
    };
    for &point in points {
        let path = directory.join(format!("{mode}-kill-{point}"));
        let mut child = Process::new(std::env::current_exe().unwrap())
            .arg("crash")
            .arg(fixtures)
            .arg(&path)
            .arg(mode)
            .arg(point)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut name = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut name)
            .unwrap();
        assert_eq!(name.trim(), point);
        child.kill().unwrap();
        assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
        let mut owner = Owner::reopen(&path).unwrap();
        let committed = point != "after-append";
        verify(
            &owner,
            if committed {
                std::slice::from_ref(&step)
            } else {
                &[]
            },
        );
        assert_eq!(
            owner.append(INSTANCE, step).unwrap().as_deref(),
            Some(step.batch)
        );
        let recovered: Vec<_> = owner.ready().map(|(_, id)| id).collect();
        let retry = if mode == "joined" {
            owner
                .execute_joined(INSTANCE, LEASE, step, IoFault::Normal, || {})
                .unwrap()
        } else {
            commit(&mut owner, step)
        };
        assert_eq!(retry.duplicate, committed);
        verify(&owner, &[step]);
        println!(
            "fault mode={mode} signal=SIGKILL checkpoint={point} recovered_append=true recovered_mutation={committed} recovered_task_ids={recovered:?}"
        );
    }
}

fn corrupt_frame(directory: &Path, step: Step<'_>, mode: &str) {
    let path = directory.join("checksum");
    let mut owner = create(&path, mode);
    let receipt = commit(&mut owner, step).receipt;
    drop(owner);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .open(&path)
        .unwrap();
    let mut value = [0];
    file.read_exact_at(&mut value, receipt.0 + 200).unwrap();
    file.write_all_at(&[value[0] ^ 1], receipt.0 + 200).unwrap();
    file.sync_data().unwrap();
    assert!(Owner::reopen(&path).is_err());
    println!("fault case=sealed-checksum-corruption reopen=rejected");
}

pub fn run(directory: &Path, fixtures: &Path, echoes: [&[Step<'_>]; 2]) {
    for mode in ["initialized", "expanding"] {
        differential(directory, echoes[0], mode, "local");
        differential(directory, echoes[1], mode, "matching");
        fence_cases(directory, echoes, mode);
        write_faults(directory, echoes[1][0], mode);
        kill_cases(directory, fixtures, echoes[1][0], mode);
    }
    independent(directory, echoes[1][0], "initialized");
    corrupt_frame(directory, echoes[1][0], "initialized");
}

fn slot_boundaries(directory: &Path) {
    const BLOCK: usize = 4096;
    let data = vec![0x5b; BLOCK + 13];
    let write_len = 16 + data.len() + 12;
    for prefix in [1, 15, 137, write_len - 7] {
        let path = directory.join(format!("short-prefix-{prefix}"));
        let mut journal = Journal::create(&path, LEASE, SMALL_EXTENT, Layout::Short).unwrap();
        let first = journal.write(b"first", IoFault::Normal).unwrap();
        let second = journal.write(&data, IoFault::Normal).unwrap();
        assert_eq!(first, Receipt(BLOCK as u64));
        assert_eq!(second, Receipt(2 * BLOCK as u64));
        assert_eq!(journal.end(), 4 * BLOCK as u64);
        drop(journal);

        // Preserve only the submitted prefix of the second record.
        let file = OpenOptions::new().write(true).open(&path).unwrap();
        file.write_all_at(&vec![0; write_len - prefix], second.0 + prefix as u64)
            .unwrap();
        file.sync_data().unwrap();
        drop(file);
        let (mut journal, _) = Journal::reopen(&path, |epoch, offset, bytes| {
            assert_eq!((epoch, offset, bytes), (LEASE, first, &b"first"[..]));
            Ok(())
        })
        .unwrap();
        assert_eq!(journal.read(first).unwrap(), b"first");
        assert_eq!(journal.end(), second.0);
        assert_eq!(journal.write(b"retry", IoFault::Normal).unwrap(), second);
        assert_eq!(journal.read(second).unwrap(), b"retry");
        assert_eq!(journal.end(), 3 * BLOCK as u64);
        drop(journal);
        let mut count = 0;
        let (journal, _) = Journal::reopen(&path, |_, _, _| {
            count += 1;
            Ok(())
        })
        .unwrap();
        assert_eq!(count, 2);
        assert_eq!(journal.read(second).unwrap(), b"retry");
    }
    println!(
        "fault mode=short case=multiblock-prefix-and-partial-seal adjacent_record_preserved=true"
    );
}

pub fn short(directory: &Path, fixtures: &Path, echoes: [&[Step<'_>]; 2]) {
    differential(directory, echoes[0], "short", "local");
    differential(directory, echoes[1], "short", "matching");
    fence_cases(directory, echoes, "short");
    write_faults(directory, echoes[1][0], "short");
    kill_cases(directory, fixtures, echoes[1][0], "short");
    independent(directory, echoes[1][0], "short");
    corrupt_frame(directory, echoes[1][0], "short");
    slot_boundaries(directory);
}

pub fn direct(directory: &Path, fixtures: &Path, echoes: [&[Step<'_>]; 2]) {
    differential(directory, echoes[0], "direct", "local");
    differential(directory, echoes[1], "direct", "matching");
    fence_cases(directory, echoes, "direct");
    write_faults(directory, echoes[1][0], "direct");
    kill_cases(directory, fixtures, echoes[1][0], "direct");
    independent(directory, echoes[1][0], "direct");
    corrupt_frame(directory, echoes[1][0], "direct");
    direct_multiblock(directory);
}

fn direct_multiblock(directory: &Path) {
    use crate::journal::BLOCK;

    let path = directory.join("direct-multiblock");
    let data = vec![0x5b; BLOCK + 13];
    let mut journal = Journal::create(&path, LEASE, SMALL_EXTENT, Layout::Direct).unwrap();
    let first = journal.write(b"first", IoFault::Normal).unwrap();
    let second = journal.write(&data, IoFault::ShortThenResume).unwrap();
    let tail = journal.end();
    assert_eq!(first.0 + BLOCK as u64, second.0);
    assert_eq!(second.0 + 2 * BLOCK as u64, tail);
    assert_eq!(
        journal.write(&data, IoFault::ShortUnknown),
        Err(WriteError::Unknown)
    );
    assert_eq!(
        journal.write(b"blocked", IoFault::Normal),
        Err(WriteError::Unknown)
    );
    drop(journal);

    let mut recovered = Vec::new();
    let (mut journal, _) = Journal::reopen(&path, |epoch, offset, bytes| {
        assert_eq!(epoch, LEASE);
        recovered.push((offset, bytes.to_vec()));
        Ok(())
    })
    .unwrap();
    assert_eq!(recovered, [(first, b"first".to_vec()), (second, data)]);
    assert_eq!(journal.end(), tail);
    let retry = journal.write(b"retry", IoFault::Normal).unwrap();
    assert_eq!(retry, Receipt(tail));
    drop(journal);

    let (journal, _) = Journal::reopen(&path, |_, _, _| Ok(())).unwrap();
    assert_eq!(journal.end(), tail + BLOCK as u64);
    assert_eq!(journal.read(retry).unwrap(), b"retry");
    println!(
        "fault mode=direct case=aligned-multiblock retry_same_offset=true torn_tail_reused=true"
    );
}

pub fn joined(directory: &Path, fixtures: &Path, echoes: [&[Step<'_>]; 2]) {
    for (echo, route) in echoes.into_iter().zip(["local", "matching"]) {
        let path = directory.join(format!("{route}-joined"));
        let mut owner = create(&path, "joined");
        let mut slots = Vec::new();
        for (index, &step) in echo.iter().enumerate() {
            let before = owner.end();
            let committed = owner
                .execute_joined(INSTANCE, LEASE, step, IoFault::Normal, || {})
                .unwrap();
            assert_eq!(committed.receipt, Receipt(before));
            assert_eq!(committed.task_rows, step.tasks);
            assert_eq!(committed.task_ids, task_ids(Reader(step.tasks)).unwrap());
            assert!(!committed.duplicate);
            verify(&owner, &echo[..=index]);
            slots.push((owner.end() - before) / crate::journal::BLOCK as u64);
        }
        drop(owner);
        let mut reopened = Owner::reopen(&path).unwrap();
        verify(&reopened, echo);
        let step = *echo.last().unwrap();
        let retry = reopened
            .execute_joined(INSTANCE, LEASE, step, IoFault::Normal, || {})
            .unwrap();
        assert!(retry.duplicate && retry.task_ids.is_empty());
        let mut conflict = step;
        conflict.batch = echo[0].batch;
        assert_eq!(
            reopened.execute_joined(INSTANCE, LEASE, conflict, IoFault::Normal, || {}),
            Err(Rejection::ConflictingRetry)
        );
        println!(
            "differential mode=joined route={route} transitions={} slots_per_transition={slots:?}",
            echo.len()
        );
    }
    kill_cases(directory, fixtures, echoes[1][0], "joined");

    let step = echoes[1][0];
    for fault in [
        IoFault::KnownUnwritten,
        IoFault::ShortUnknown,
        IoFault::FullUnknown,
    ] {
        let (label, expected, joined_present) = match fault {
            IoFault::KnownUnwritten => ("known-unwritten", WriteError::Unwritten, false),
            IoFault::ShortUnknown => ("partial-unknown", WriteError::Unknown, false),
            IoFault::FullUnknown => ("full-unknown", WriteError::Unknown, true),
            _ => unreachable!(),
        };
        let split_path = directory.join(format!("split-{label}"));
        let mut split = create(&split_path, "direct");
        let mut command = Command::new(INSTANCE, LEASE, step);
        command.mutation_io = fault;
        let reply = execute(&mut split, command);
        assert!(reply.append.is_ok());
        let joined_path = directory.join(format!("joined-{label}"));
        let mut joined = create(&joined_path, "joined");
        assert_eq!(
            joined.execute_joined(INSTANCE, LEASE, step, fault, || {}),
            Err(Rejection::Storage(expected))
        );
        drop((split, joined));
        let split = Owner::reopen(&split_path).unwrap();
        let joined = Owner::reopen(&joined_path).unwrap();
        assert_eq!(
            split.append(INSTANCE, step).unwrap().as_deref(),
            Some(step.batch)
        );
        assert_eq!(
            joined.append(INSTANCE, step).unwrap().as_deref(),
            joined_present.then_some(step.batch)
        );
        let committed = if joined_present {
            std::slice::from_ref(&step)
        } else {
            &[]
        };
        verify(&joined, committed);
        assert_eq!(
            split.execution(INSTANCE).unwrap(),
            joined.execution(INSTANCE).unwrap()
        );
        assert_eq!(
            split.ready().collect::<Vec<_>>(),
            joined.ready().collect::<Vec<_>>()
        );
        println!(
            "fault case={label} split_append=true joined_append={joined_present} both_mutations={joined_present}"
        );
    }

    let mut stale = create(&directory.join("joined-stale"), "joined");
    assert_eq!(
        stale.execute_joined(INSTANCE, LEASE + 1, step, IoFault::Normal, || {}),
        Err(Rejection::StaleOwner)
    );
    verify(&stale, &[]);
    assert_eq!(stale.append(INSTANCE, step).unwrap(), None);
    println!("fault case=stale-joined fence_rejected=true append_absent=true");
}
