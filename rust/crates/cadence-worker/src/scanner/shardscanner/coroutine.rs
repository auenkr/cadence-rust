//! Minimal in-module `workflow.Go` + signal-channel `Send`/`Receive` for the
//! shardscanner workflows. The SDK futures are polled without wakers, so the
//! runner mirrors Go's dispatcher `ExecuteUntilAllBlocked`: poll the main
//! coroutine, then every spawned coroutine in creation order, and repeat while
//! any of them made progress.
use std::cell::{Cell, RefCell};
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::Poll;

use serde::de::DeserializeOwned;
use serde::Serialize;

use crate::sdk::core::{ActivityError, WorkflowContext, REASON_GENERIC};
use crate::sdk::converter;

type LocalFut = Pin<Box<dyn Future<Output = ()>>>;

#[derive(Clone, Default)]
pub struct Dispatcher {
    coroutines: Rc<RefCell<Vec<Option<LocalFut>>>>,
    progress: Rc<Cell<u64>>,
}

impl Dispatcher {
    /// Go `workflow.Go`.
    pub fn go(&self, f: impl Future<Output = ()> + 'static) {
        self.coroutines.borrow_mut().push(Some(Box::pin(f)));
    }

    /// Go `Channel.Send` on a workflow signal channel (buffered locally).
    pub fn send<T: Serialize>(&self, ctx: &WorkflowContext, name: &str, v: &T) {
        let data = converter::encode(v).expect("encode channel value");
        ctx.core.borrow_mut().signals.entry(name.to_owned()).or_default().push_back(data);
        self.progress.set(self.progress.get() + 1);
    }

    /// Go `Channel.Receive`.
    pub async fn receive<T: DeserializeOwned>(&self, ctx: &WorkflowContext, name: &str) -> T {
        let core = ctx.core.clone();
        let progress = self.progress.clone();
        std::future::poll_fn(move |_| {
            let data = core.borrow_mut().signals.get_mut(name).and_then(|q| q.pop_front());
            match data {
                Some(d) => {
                    progress.set(progress.get() + 1);
                    Poll::Ready(converter::decode(&d).expect("decode channel value"))
                }
                None => Poll::Pending,
            }
        })
        .await
    }

    /// Run `main` with the coroutines it spawns; returns when `main` returns.
    pub async fn run<T>(&self, ctx: &WorkflowContext, main: impl Future<Output = T>) -> T {
        let mut main = std::pin::pin!(main);
        let core = ctx.core.clone();
        std::future::poll_fn(|cx| loop {
            let fingerprint = |d: &Dispatcher| {
                let c = core.borrow();
                let signals: usize = c.signals.values().map(|q| q.len()).sum();
                (c.decisions.len(), signals, d.progress.get(), d.coroutines.borrow().len())
            };
            let before = fingerprint(self);
            if let Poll::Ready(v) = main.as_mut().poll(cx) {
                return Poll::Ready(v);
            }
            let mut i = 0;
            loop {
                let slot = self.coroutines.borrow_mut().get_mut(i).map(Option::take);
                match slot {
                    None => break,
                    Some(None) => {}
                    Some(Some(mut f)) => {
                        if f.as_mut().poll(cx).is_pending() {
                            self.coroutines.borrow_mut()[i] = Some(f);
                        } else {
                            self.progress.set(self.progress.get() + 1);
                        }
                    }
                }
                i += 1;
            }
            if fingerprint(self) == before {
                return Poll::Pending;
            }
        })
        .await
    }
}

/// Go `err.Error()` of an activity error returned by `Future.Get`.
pub fn go_error_string(e: &ActivityError) -> String {
    match e {
        ActivityError::Failed { reason, details } if reason == REASON_GENERIC => {
            // Go sends raw message bytes; accept a JSON-encoded string too.
            converter::decode::<String>(details).unwrap_or_else(|_| String::from_utf8_lossy(details).into_owned())
        }
        ActivityError::Failed { reason, .. } => reason.clone(),
        ActivityError::Canceled => "CanceledError".to_owned(),
        ActivityError::TimedOut(t) => {
            let name = match t {
                1 => "START_TO_CLOSE",
                2 => "SCHEDULE_TO_START",
                3 => "SCHEDULE_TO_CLOSE",
                4 => "HEARTBEAT",
                _ => "INVALID",
            };
            format!("TimeoutType: {name}")
        }
        ActivityError::Invalid(m) => m.clone(),
    }
}
