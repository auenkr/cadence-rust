//! Go `workflow.Selector` (`selectorImpl.Select`).
//!
//! Cases are checked in the order they were added and the first ready case
//! wins, like Go's first pass over `s.cases`. While every case is blocked the
//! selector yields; when cases become ready, the one whose history event was
//! applied first wins (Go: the first case callback to fire sets
//! `readyBranch`), using the resolution stamps recorded by `Core::stamp`.
//!
//! The selector only reports which case is ready. The caller then consumes
//! the value (awaiting the ready future or `receive_async` on the channel),
//! which is what the Go case callback does.

use std::task::Poll;

use super::core::{ActivityFuture, SignalChannel, TimerFuture};

/// A value a selector case can wait on.
pub trait Selectable {
    /// Go `IsReady` for futures, "has a buffered value" for channels.
    fn is_ready(&self) -> bool;
    /// Order in which the case became ready (Go callback-fire order).
    fn ready_stamp(&self) -> u64;
}

impl Selectable for TimerFuture {
    fn ready_stamp(&self) -> u64 {
        self.resolved_stamp()
    }
    fn is_ready(&self) -> bool {
        self.ready()
    }
}

impl Selectable for ActivityFuture {
    fn ready_stamp(&self) -> u64 {
        self.resolved_stamp()
    }
    fn is_ready(&self) -> bool {
        self.ready()
    }
}

impl Selectable for SignalChannel {
    fn ready_stamp(&self) -> u64 {
        self.resolved_stamp()
    }
    fn is_ready(&self) -> bool {
        self.has_pending()
    }
}

/// Go `workflow.NewSelector`.
#[derive(Default)]
pub struct Selector<'a> {
    cases: Vec<&'a dyn Selectable>,
    has_default: bool,
}

impl<'a> Selector<'a> {
    pub fn new() -> Self {
        Self::default()
    }

    /// Go `AddFuture` / `AddReceive`. Returns the case index.
    pub fn add(&mut self, case: &'a dyn Selectable) -> usize {
        self.cases.push(case);
        self.cases.len() - 1
    }

    /// Go `AddDefault`: `select` returns `None` when no case is ready.
    pub fn add_default(&mut self) {
        self.has_default = true;
    }

    fn first_ready(&self) -> Option<usize> {
        self.cases.iter().position(|c| c.is_ready())
    }

    /// After blocking: the ready case whose callback fired first (smallest
    /// stamp; ties keep add order).
    fn first_fired(&self) -> Option<usize> {
        self.cases
            .iter()
            .enumerate()
            .filter(|(_, c)| c.is_ready())
            .min_by_key(|(i, c)| (c.ready_stamp(), *i))
            .map(|(i, _)| i)
    }

    /// Go `Select`: the index of the first ready case, or `None` for the
    /// default branch.
    pub async fn select(&self) -> Option<usize> {
        if let Some(i) = self.first_ready() {
            return Some(i);
        }
        if self.has_default {
            return None;
        }
        std::future::poll_fn(|_| match self.first_fired() {
            Some(i) => super::coroutine::ready(Some(i)),
            None => Poll::Pending,
        })
        .await
    }
}
