//! Go SDK `workflow.Go` coroutines and `workflow.Channel` (port of the parts
//! of `internal/internal_workflow.go` the archiver uses).
//!
//! Coroutines are futures stored on the run's `Core`. The executor mirrors Go
//! `dispatcherImpl.ExecuteUntilAllBlocked` exactly: one list (root first, then
//! coroutines in creation order, new ones appended and called in the same
//! pass), repeated until every call kept blocked and nothing was spawned.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use super::core::WorkflowContext;

pub(crate) type Coroutine = Pin<Box<dyn Future<Output = ()>>>;

/// Coroutine bookkeeping kept on `Core`.
#[derive(Default)]
pub struct Coroutines {
    pub(crate) spawned: Vec<Coroutine>,
    /// Go `dispatcherImpl.sequence`: bumped by every spawn.
    pub(crate) sequence: u64,
}

thread_local! {
    /// Count of Go `coroutineState.unblocked()` calls: bumped whenever a
    /// blocking SDK primitive (future Get, channel Receive/Send, selector)
    /// completes. A poll that does not bump it is Go's `keptBlocked`.
    static UNBLOCKED: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Go `coroutineState.unblocked()` followed by returning the value.
pub fn ready<T>(v: T) -> Poll<T> {
    UNBLOCKED.with(|c| c.set(c.get() + 1));
    Poll::Ready(v)
}

/// Count a Go `unblocked()` without returning a value.
pub(crate) fn mark_unblocked() {
    UNBLOCKED.with(|c| c.set(c.get() + 1));
}

pub(crate) fn unblocked_count() -> u64 {
    UNBLOCKED.with(|c| c.get())
}

impl WorkflowContext {
    /// Go `workflow.Go`: start a coroutine that runs with the workflow.
    pub fn go<F>(&self, f: F)
    where
        F: Future<Output = ()> + 'static,
    {
        let mut core = self.core.borrow_mut();
        core.coroutines.spawned.push(Box::pin(f));
        core.coroutines.sequence += 1;
    }

    /// Go `workflow.NewChannel` (unbuffered).
    pub fn new_channel<T>(&self) -> WorkflowChannel<T> {
        self.new_buffered_channel(0)
    }

    /// Go `workflow.NewBufferedChannel`.
    pub fn new_buffered_channel<T>(&self, size: usize) -> WorkflowChannel<T> {
        WorkflowChannel {
            state: Rc::new(RefCell::new(ChanState {
                buffer: VecDeque::new(),
                size,
                closed: false,
                blocked_sends: VecDeque::new(),
                blocked_receives: VecDeque::new(),
            })),
        }
    }
}

/// Go `receiveCallback` of a blocked `Receive`: (value, more) once called.
type RecvSlot<T> = Rc<RefCell<Option<(Option<T>, bool)>>>;

/// Go `sendCallback` of a blocked `Send`: the value plus `valueConsumed`.
struct SendSlotState<T> {
    value: Option<T>,
    consumed: bool,
}
type SendSlot<T> = Rc<RefCell<SendSlotState<T>>>;

/// Go `channelImpl`.
struct ChanState<T> {
    buffer: VecDeque<T>,
    size: usize,
    closed: bool,
    blocked_sends: VecDeque<SendSlot<T>>,
    blocked_receives: VecDeque<RecvSlot<T>>,
}

impl<T> ChanState<T> {
    /// Go `receiveAsyncImpl`: (value, more); `value` is `None` when nothing
    /// was received. With `callback`, a receiver is registered when blocked.
    fn receive_async_impl(&mut self, callback: Option<&RecvSlot<T>>) -> (Option<T>, bool) {
        if let Some(r) = self.buffer.pop_front() {
            // Move blocked sends into buffer (Go `b.fn()` always accepts).
            if let Some(b) = self.blocked_sends.pop_front() {
                let mut b = b.borrow_mut();
                b.consumed = true;
                if let Some(v) = b.value.take() {
                    self.buffer.push_back(v);
                }
            }
            return (Some(r), true);
        }
        if self.closed {
            return (None, false);
        }
        if let Some(b) = self.blocked_sends.pop_front() {
            let mut b = b.borrow_mut();
            b.consumed = true;
            return (b.value.take(), true);
        }
        if let Some(cb) = callback {
            self.blocked_receives.push_back(cb.clone());
        }
        (None, true)
    }

    /// Go `sendAsyncImpl`: `Err(value)` when it could not be delivered.
    fn send_async_impl(&mut self, v: T, pair: Option<&SendSlot<T>>) -> Result<(), ()> {
        if self.closed {
            panic!("Closed channel");
        }
        if let Some(cb) = self.blocked_receives.pop_front() {
            *cb.borrow_mut() = Some((Some(v), true));
            return Ok(());
        }
        if self.buffer.len() < self.size {
            self.buffer.push_back(v);
            return Ok(());
        }
        if let Some(pair) = pair {
            pair.borrow_mut().value = Some(v);
            self.blocked_sends.push_back(pair.clone());
        }
        Err(())
    }
}

pub struct WorkflowChannel<T> {
    state: Rc<RefCell<ChanState<T>>>,
}

impl<T> Clone for WorkflowChannel<T> {
    fn clone(&self) -> Self {
        Self {
            state: self.state.clone(),
        }
    }
}

impl<T> WorkflowChannel<T> {
    /// Go `Channel.Send`.
    pub fn send(&self, value: T) -> SendFuture<T> {
        SendFuture {
            chan: self.clone(),
            value: Some(value),
            slot: None,
        }
    }

    /// Go `Channel.Receive`; `None` once the channel is closed and drained.
    pub fn receive(&self) -> ReceiveFuture<T> {
        ReceiveFuture {
            chan: self.clone(),
            slot: None,
        }
    }

    /// Go `Channel.ReceiveAsync` (`None` if nothing is available).
    pub fn receive_async(&self) -> Option<T> {
        self.state.borrow_mut().receive_async_impl(None).0
    }

    /// Go `Channel.Close`: blocked receivers get (nil, more=false).
    pub fn close(&self) {
        let mut s = self.state.borrow_mut();
        s.closed = true;
        for cb in &s.blocked_receives {
            *cb.borrow_mut() = Some((None, false));
        }
    }
}

pub struct SendFuture<T> {
    chan: WorkflowChannel<T>,
    value: Option<T>,
    slot: Option<SendSlot<T>>,
}

impl<T> Unpin for SendFuture<T> {}

impl<T> Future for SendFuture<T> {
    type Output = ();
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<()> {
        let this = &mut *self;
        if let Some(slot) = &this.slot {
            if slot.borrow().consumed {
                this.slot = None;
                return ready(());
            }
            // Close can be called while the send is blocked.
            if this.chan.state.borrow().closed {
                panic!("Closed channel");
            }
            return Poll::Pending;
        }
        let slot: SendSlot<T> = Rc::new(RefCell::new(SendSlotState {
            value: None,
            consumed: false,
        }));
        let v = this.value.take().expect("value sent once");
        let sent = this.chan.state.borrow_mut().send_async_impl(v, Some(&slot));
        match sent {
            Ok(()) => ready(()),
            Err(()) => {
                this.slot = Some(slot);
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for SendFuture<T> {
    /// Go `removeSendCallback` (a selector dropping its send case).
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            if let Ok(mut s) = self.chan.state.try_borrow_mut() {
                s.blocked_sends.retain(|b| !Rc::ptr_eq(b, &slot));
            }
        }
    }
}

pub struct ReceiveFuture<T> {
    chan: WorkflowChannel<T>,
    slot: Option<RecvSlot<T>>,
}

impl<T> Unpin for ReceiveFuture<T> {}

impl<T> Future for ReceiveFuture<T> {
    type Output = Option<T>;
    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<T>> {
        let this = &mut *self;
        if let Some(slot) = &this.slot {
            let got = slot.borrow_mut().take();
            return match got {
                Some((v, _more)) => {
                    this.slot = None;
                    ready(v)
                }
                None => Poll::Pending,
            };
        }
        let slot: RecvSlot<T> = Rc::new(RefCell::new(None));
        let (v, more) = this.chan.state.borrow_mut().receive_async_impl(Some(&slot));
        match (v, more) {
            // Channel closed and empty: Go returns without unblocked().
            (None, false) => Poll::Ready(None),
            (Some(v), _) => ready(Some(v)),
            (None, true) => {
                this.slot = Some(slot);
                Poll::Pending
            }
        }
    }
}

impl<T> Drop for ReceiveFuture<T> {
    /// Go `removeReceiveCallback`.
    fn drop(&mut self) {
        if let Some(slot) = self.slot.take() {
            if let Ok(mut s) = self.chan.state.try_borrow_mut() {
                s.blocked_receives.retain(|b| !Rc::ptr_eq(b, &slot));
            }
        }
    }
}
