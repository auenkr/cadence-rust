use std::collections::HashMap;
use std::io;
use std::path::Path;

use crate::codec::{Reader, Step, bytes, invalid, number, task_ids};
use crate::journal::{Layout, IoFault, Journal, Receipt, WriteError};

#[derive(Clone, Copy, PartialEq, Eq)]
struct Identity<'a> {
    domain: [u8; 16],
    run: [u8; 16],
    workflow: &'a [u8],
}

impl<'a> From<Step<'a>> for Identity<'a> {
    fn from(value: Step<'a>) -> Self {
        Self {
            domain: value.domain,
            run: value.run,
            workflow: value.workflow,
        }
    }
}

struct Current {
    domain: [u8; 16],
    run: [u8; 16],
    workflow: Vec<u8>,
    next: i64,
    latest: Receipt,
}

struct Record<'a> {
    instance: i64,
    node: i64,
    identity: Identity<'a>,
}

impl<'a> Record<'a> {
    fn parse(r: &mut Reader<'a>) -> io::Result<Self> {
        Ok(Self {
            instance: r.number()?,
            node: r.number()?,
            identity: Identity {
                domain: r.array()?,
                run: r.array()?,
                workflow: r.bytes()?,
            },
        })
    }

    fn encode(&self, out: &mut Vec<u8>) {
        number(out, self.instance);
        number(out, self.node);
        out.extend_from_slice(&self.identity.domain);
        out.extend_from_slice(&self.identity.run);
        bytes(out, self.identity.workflow);
    }

    fn append_key(&self) -> (i64, [u8; 16], i64) {
        (self.instance, self.identity.run, self.node)
    }

    fn key(&self) -> (i64, i64) {
        (self.instance, self.node)
    }
}

struct Mutation<'a> {
    append: Receipt,
    epoch: i64,
    expected: i64,
    next: i64,
    row: &'a [u8],
    tasks: &'a [u8],
}

impl<'a> Mutation<'a> {
    fn parse(r: &mut Reader<'a>) -> io::Result<Self> {
        Ok(Self {
            append: Receipt(r.number()? as u64),
            epoch: r.number()?,
            expected: r.number()?,
            next: r.number()?,
            row: r.bytes()?,
            tasks: r.bytes()?,
        })
    }

    fn encode(&self, out: &mut Vec<u8>) {
        number(out, self.append.0 as i64);
        number(out, self.epoch);
        number(out, self.expected);
        number(out, self.next);
        bytes(out, self.row);
        bytes(out, self.tasks);
    }
}

#[derive(Default)]
struct View {
    appends: HashMap<(i64, [u8; 16], i64), Receipt>,
    mutations: HashMap<(i64, i64), Receipt>,
    current: HashMap<i64, Current>,
    ready: Vec<(i64, i64, Receipt)>,
}

#[derive(Debug, PartialEq, Eq)]
pub enum Rejection {
    StaleOwner,
    CurrentRun,
    Condition,
    ConflictingRetry,
    Storage(WriteError),
}

impl View {
    fn fence(&self, epoch: i64, record: &Record<'_>, m: &Mutation<'_>) -> Result<(), Rejection> {
        if m.epoch != epoch {
            return Err(Rejection::StaleOwner);
        }
        let id = record.identity;
        let expected = match self.current.get(&record.instance) {
            Some(current) => {
                if m.expected == 0
                    || (current.domain, current.workflow.as_slice(), current.run)
                        != (id.domain, id.workflow, id.run)
                {
                    return Err(Rejection::CurrentRun);
                }
                current.next
            }
            None if m.expected == 0 => 0,
            None => return Err(Rejection::CurrentRun),
        };
        if m.expected != expected || record.node != expected.max(1) || m.next <= record.node {
            return Err(Rejection::Condition);
        }
        Ok(())
    }

    fn apply(&mut self, record: &Record<'_>, next: i64, receipt: Receipt, ids: &[i64]) {
        let current = self
            .current
            .entry(record.instance)
            .or_insert_with(|| Current {
                domain: record.identity.domain,
                run: record.identity.run,
                workflow: record.identity.workflow.to_vec(),
                next,
                latest: receipt,
            });
        current.next = next;
        current.latest = receipt;
        self.mutations.insert(record.key(), receipt);
        self.ready
            .extend(ids.iter().map(|&id| (record.instance, id, receipt)));
    }

    fn replay(&mut self, epoch: i64, receipt: Receipt, data: &[u8]) -> io::Result<()> {
        let mut reader = Reader(data);
        let kind = reader.number()?;
        let record = Record::parse(&mut reader)?;
        match kind {
            1 => {
                reader.bytes()?;
                if self.appends.insert(record.append_key(), receipt).is_some() {
                    return Err(invalid("duplicate append key"));
                }
            }
            2 => {
                let mutation = Mutation::parse(&mut reader)?;
                if self.appends.get(&record.append_key()) != Some(&mutation.append)
                    || self.mutations.contains_key(&record.key())
                    || self.fence(epoch, &record, &mutation).is_err()
                {
                    return Err(invalid("mutation without matching append or fence"));
                }
                let ids = task_ids(Reader(mutation.tasks))?;
                self.apply(&record, mutation.next, receipt, &ids);
            }
            _ => return Err(invalid("record kind")),
        }
        reader.finish()
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum Checkpoint {
    AfterAppend,
    AfterMutation,
    BeforeHandoff,
    MutationUnknown,
}

pub struct Command<'a> {
    pub instance: i64,
    pub lease: i64,
    pub step: Step<'a>,
    pub append_io: IoFault,
    pub mutation_io: IoFault,
}

impl<'a> Command<'a> {
    pub fn new(instance: i64, lease: i64, step: Step<'a>) -> Self {
        Self {
            instance,
            lease,
            step,
            append_io: IoFault::Normal,
            mutation_io: IoFault::Normal,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct Commit<'a> {
    pub receipt: Receipt,
    pub task_ids: Vec<i64>,
    pub task_rows: &'a [u8],
    pub duplicate: bool,
}

#[derive(Debug)]
pub struct Reply<'a> {
    pub append: Result<Receipt, Rejection>,
    pub mutation: Option<Result<Commit<'a>, Rejection>>,
}

pub enum Notice<'a> {
    Appended(Receipt),
    Finished(Reply<'a>),
}

pub struct Owner {
    journal: Journal,
    epoch: i64,
    view: View,
    encoded: Vec<u8>,
}

impl Owner {
    pub fn create(path: &Path, epoch: i64, capacity: u64) -> io::Result<Self> {
        Self::create_with_layout(path, epoch, capacity, Layout::Padded)
    }

    pub fn create_with_layout(
        path: &Path,
        epoch: i64,
        capacity: u64,
        layout: Layout,
    ) -> io::Result<Self> {
        Ok(Self {
            journal: Journal::create(path, epoch, capacity, layout)?,
            epoch,
            view: View::default(),
            encoded: Vec::new(),
        })
    }

    pub fn reopen(path: &Path) -> io::Result<Self> {
        let mut view = View::default();
        let (journal, epoch) = Journal::reopen(path, |e, r, data| view.replay(e, r, data))?;
        Ok(Self {
            journal,
            epoch,
            view,
            encoded: Vec::new(),
        })
    }

    pub fn run<'a>(
        &mut self,
        commands: impl IntoIterator<Item = Command<'a>>,
        mut send: impl FnMut(Notice<'a>),
    ) {
        for command in commands {
            let reply = self.execute(command, |receipt| send(Notice::Appended(receipt)), |_| {});
            send(Notice::Finished(reply));
        }
    }

    pub fn execute<'a>(
        &mut self,
        command: Command<'a>,
        appended: impl FnOnce(Receipt),
        mut checkpoint: impl FnMut(Checkpoint),
    ) -> Reply<'a> {
        if self.journal.stopped() {
            return Reply {
                append: Err(Rejection::Storage(WriteError::Unknown)),
                mutation: None,
            };
        }
        let step = command.step;
        let record = Record {
            instance: command.instance,
            node: step.node,
            identity: step.into(),
        };
        self.encoded.clear();
        number(&mut self.encoded, 1);
        record.encode(&mut self.encoded);
        bytes(&mut self.encoded, step.batch);
        let append = match self.view.appends.get(&record.append_key()) {
            Some(&receipt) => self.same_bytes(receipt).map(|()| receipt),
            None => self
                .journal
                .write(&self.encoded, command.append_io)
                .inspect(|&receipt| {
                    self.view.appends.insert(record.append_key(), receipt);
                })
                .map_err(Rejection::Storage),
        };
        let Ok(append) = append else {
            return Reply {
                append,
                mutation: None,
            };
        };
        appended(append);
        checkpoint(Checkpoint::AfterAppend);
        let mutation = Mutation {
            append,
            epoch: command.lease,
            expected: step.expected,
            next: step.next,
            row: step.row,
            tasks: step.tasks,
        };
        let result = self.commit(&record, &mutation, command.mutation_io, &mut checkpoint);
        if matches!(result, Err(Rejection::Storage(WriteError::Unknown))) {
            checkpoint(Checkpoint::MutationUnknown);
        }
        Reply {
            append: Ok(append),
            mutation: Some(result),
        }
    }

    fn same_bytes(&self, receipt: Receipt) -> Result<(), Rejection> {
        match self.journal.read(receipt) {
            Ok(bytes) if bytes == self.encoded => Ok(()),
            Ok(_) => Err(Rejection::ConflictingRetry),
            Err(_) => Err(Rejection::Storage(WriteError::Unknown)),
        }
    }

    fn commit<'a>(
        &mut self,
        record: &Record<'_>,
        mutation: &Mutation<'a>,
        fault: IoFault,
        checkpoint: &mut impl FnMut(Checkpoint),
    ) -> Result<Commit<'a>, Rejection> {
        if mutation.epoch != self.epoch {
            return Err(Rejection::StaleOwner);
        }
        self.encoded.clear();
        number(&mut self.encoded, 2);
        record.encode(&mut self.encoded);
        mutation.encode(&mut self.encoded);
        if let Some(&receipt) = self.view.mutations.get(&record.key()) {
            let current = &self.view.current[&record.instance];
            if record.identity.run != current.run {
                return Err(Rejection::CurrentRun);
            }
            self.same_bytes(receipt)?;
            return Ok(Commit {
                receipt,
                task_ids: Vec::new(),
                task_rows: &[],
                duplicate: true,
            });
        }

        self.view.fence(self.epoch, record, mutation)?;
        let ids = task_ids(Reader(mutation.tasks)).map_err(|_| Rejection::Condition)?;
        let receipt = self
            .journal
            .write(&self.encoded, fault)
            .map_err(Rejection::Storage)?;
        checkpoint(Checkpoint::AfterMutation);
        self.view.apply(record, mutation.next, receipt, &ids);
        checkpoint(Checkpoint::BeforeHandoff);
        Ok(Commit {
            receipt,
            task_ids: ids,
            task_rows: mutation.tasks,
            duplicate: false,
        })
    }

    pub fn append(&self, instance: i64, step: Step<'_>) -> io::Result<Option<Vec<u8>>> {
        self.view
            .appends
            .get(&(instance, step.run, step.node))
            .map(|&receipt| {
                let data = self.journal.read(receipt)?;
                let mut reader = Reader(&data);
                assert_eq!(reader.number()?, 1);
                Record::parse(&mut reader)?;
                Ok(reader.bytes()?.to_vec())
            })
            .transpose()
    }

    pub fn execution(&self, instance: i64) -> io::Result<Option<(i64, Vec<u8>)>> {
        self.view
            .current
            .get(&instance)
            .map(|current| {
                let data = self.journal.read(current.latest)?;
                let mut reader = Reader(&data);
                assert_eq!(reader.number()?, 2);
                Record::parse(&mut reader)?;
                let mutation = Mutation::parse(&mut reader)?;
                Ok((current.next, mutation.row.to_vec()))
            })
            .transpose()
    }

    pub fn task_rows(&self, instance: i64, node: i64) -> io::Result<Option<Vec<u8>>> {
        self.view
            .mutations
            .get(&(instance, node))
            .map(|&receipt| {
                let data = self.journal.read(receipt)?;
                let mut reader = Reader(&data);
                assert_eq!(reader.number()?, 2);
                Record::parse(&mut reader)?;
                Ok(Mutation::parse(&mut reader)?.tasks.to_vec())
            })
            .transpose()
    }

    pub fn ready(&self) -> impl Iterator<Item = (i64, i64)> + '_ {
        self.view
            .ready
            .iter()
            .map(|&(instance, id, _)| (instance, id))
    }

    pub fn counts(&self) -> (usize, usize, usize) {
        (
            self.view.appends.len(),
            self.view.mutations.len(),
            self.view.ready.len(),
        )
    }

    pub fn end(&self) -> u64 {
        self.journal.end()
    }
}
