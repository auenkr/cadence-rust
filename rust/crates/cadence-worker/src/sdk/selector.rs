//! Go `workflow.Selector` (`selectorImpl.Select`).
//!
//! Cases are checked in the order they were added and the first ready case
//! wins, like Go's first pass over `s.cases`. While every case is blocked the
//! selector yields; on the next poll the cases are checked again in order.
//! Go instead picks the case whose callback fires first while events are
//! applied; with several cases resolved by one history batch the two can
//! differ (recorded in memory/worker-archiver-20261204.md).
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
}

impl Selectable for TimerFuture {
    fn is_ready(&self) -> bool {
        self.ready()
    }
}

impl Selectable for ActivityFuture {
    fn is_ready(&self) -> bool {
        self.ready()
    }
}

impl Selectable for SignalChannel {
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

    /// Go `Select`: the index of the first ready case, or `None` for the
    /// default branch.
    pub async fn select(&self) -> Option<usize> {
        if let Some(i) = self.first_ready() {
            return Some(i);
        }
        if self.has_default {
            return None;
        }
        std::future::poll_fn(|_| match self.first_ready() {
            Some(i) => super::coroutine::ready(Some(i)),
            None => Poll::Pending,
        })
        .await
    }
}
