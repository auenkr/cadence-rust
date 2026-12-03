//! Go SDK `workflow.Go` coroutines and `workflow.Channel` (port of the parts
//! of `internal/internal_workflow.go` the archiver uses).
//!
//! Coroutines are futures stored on the run's `Core`; the executor polls the
//! root workflow first and then every coroutine in creation order, repeating
//! until a full pass makes no progress (Go `dispatcherImpl.ExecuteUntilAllBlocked`).
//! Channels are in-memory and deterministic; every send/receive/close counts
//! as progress so blocked coroutines are re-polled.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use super::core::{CoreRef, WorkflowContext};

pub(crate) type Coroutine = Pin<Box<dyn Future<Output = ()>>>;

/// Coroutine bookkeeping kept on `Core`.
#[derive(Default)]
pub struct Coroutines {
    pub(crate) spawned: Vec<Coroutine>,
    /// Bumped by every channel operation and spawn.
    pub(crate) progress: u64,
}

impl WorkflowContext {
    /// Go `workflow.Go`: start a coroutine that runs with the workflow.
    pub fn go<F>(&self, f: F)
    where
        F: Future<Output = ()> + 'static,
    {
        let mut core = self.core.borrow_mut();
        core.coroutines.spawned.push(Box::pin(f));
        core.coroutines.progress += 1;
    }

    /// Go `workflow.NewChannel` (unbuffered).
    pub fn new_channel<T>(&self) -> WorkflowChannel<T> {
        self.new_buffered_channel(0)
    }

    /// Go `workflow.NewBufferedChannel`.
    pub fn new_buffered_channel<T>(&self, size: usize) -> WorkflowChannel<T> {
        WorkflowChannel {
            core: self.core.clone(),
            state: Rc::new(RefCell::new(ChanState {
                buf: VecDeque::new(),
                cap: size,
                closed: false,
                next_seq: 0,
                received: 0,
            })),
        }
    }
}

struct ChanState<T> {
    buf: VecDeque<T>,
    cap: usize,
    closed: bool,
    next_seq: u64,
    received: u64,
}

pub struct WorkflowChannel<T> {
    core: CoreRef,
    state: Rc<RefCell<ChanState<T>>>,
}

impl<T> Clone for WorkflowChannel<T> {
    fn clone(&self) -> Self {
        Self {
            core: self.core.clone(),
            state: self.state.clone(),
        }
    }
}

impl<T> WorkflowChannel<T> {
    fn bump(&self) {
        self.core.borrow_mut().coroutines.progress += 1;
    }

    /// Go `Channel.Send`: blocks while a buffered channel is full, and for an
    /// unbuffered channel until a receiver took the value.
    pub fn send(&self, value: T) -> SendFuture<T> {
        SendFuture {
            chan: self.clone(),
            value: Some(value),
            seq: None,
        }
    }

    /// Go `Channel.Receive`; `None` once the channel is closed and drained.
    pub fn receive(&self) -> ReceiveFuture<T> {
        ReceiveFuture { chan: self.clone() }
    }

    /// Go `Channel.ReceiveAsync` (`None` if nothing is buffered).
    pub fn receive_async(&self) -> Option<T> {
        let v = {
            let mut s = self.state.borrow_mut();
            let v = s.buf.pop_front()?;
            s.received += 1;
            v
        };
        self.bump();
        Some(v)
    }

    /// Go `Channel.Close`.
    pub fn close(&self) {
        self.state.borrow_mut().closed = true;
        self.bump();
    }
}

pub struct SendFuture<T> {
    chan: WorkflowChannel<T>,
    value: Option<T>,
    seq: Option<u64>,
}

impl<T> Unpin for SendFuture<T> {}

impl<T> Future for SendFuture<T> {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if let Some(seq) = this.seq {
            return if this.chan.state.borrow().received > seq {
                Poll::Ready(())
            } else {
                Poll::Pending
            };
        }
        let pushed = {
            let mut s = this.chan.state.borrow_mut();
            if s.closed {
                drop(s);
                panic!("Closed channel");
            }
            let room = if s.cap == 0 { s.buf.is_empty() } else { s.buf.len() < s.cap };
            if room {
                let seq = s.next_seq;
                s.next_seq += 1;
                s.buf.push_back(this.value.take().expect("value sent once"));
                Some((seq, s.cap))
            } else {
                None
            }
        };
        match pushed {
            None => Poll::Pending,
            Some((seq, cap)) => {
                this.chan.bump();
                if cap > 0 {
                    Poll::Ready(())
                } else {
                    this.seq = Some(seq);
                    Poll::Pending
                }
            }
        }
    }
}

pub struct ReceiveFuture<T> {
    chan: WorkflowChannel<T>,
}

impl<T> Future for ReceiveFuture<T> {
    type Output = Option<T>;
    fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
        if let Some(v) = self.chan.receive_async() {
            return Poll::Ready(Some(v));
        }
        if self.chan.state.borrow().closed {
            Poll::Ready(None)
        } else {
            Poll::Pending
        }
    }
}
