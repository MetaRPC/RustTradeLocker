//! Live streams.

use std::fmt;
use std::panic::{catch_unwind, AssertUnwindSafe};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;

use super::error::{ApiException, Result};
use crate::proto::StreamEvent;
use tokio::sync::watch;

pub(crate) const FIRST_WAIT: Duration = Duration::from_millis(500);
pub(crate) const LONGEST_WAIT: Duration = Duration::from_secs(10);

type Hook = Box<dyn FnMut(&Reconnect) + Send>;
type Events = Pin<Box<dyn Stream<Item = Result<StreamEvent>> + Send>>;

/// Why a stream is about to subscribe again.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Reconnect {
    /// `OnQuotes`, `OnTrade` or `OnAccount`.
    pub stream: &'static str,
    /// The reason. Its code is `STREAM_ENDED` when the service ended the stream normally, and `STREAM_SILENT` when no event came for
    /// too long.
    pub reason: ApiException,
}

/// What the stream tells its owner.
#[derive(Clone, Default)]
pub(crate) struct Watcher {
    hook: Arc<Mutex<Option<Hook>>>,
    reconnects: Arc<AtomicU64>,
}

impl Watcher {
    pub(crate) fn lost(&self, stream: &'static str, reason: ApiException) {
        self.reconnects.fetch_add(1, Ordering::Relaxed);
        if let Some(hook) = self.hook.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
            // A callback that panics must not end the stream.
            let _ = catch_unwind(AssertUnwindSafe(|| hook(&Reconnect { stream, reason })));
        }
    }
}

/// A live stream of events. It is a [`Stream`], and it has its own [`next`](EventStream::next).
///
/// The stream subscribes again by itself, after 0.5 to 10 seconds, when the service is briefly unavailable, slows it down or ends it
/// (it does so on every update), and when no event came for 45 seconds. The event sequence then starts again,
/// [`reconnects`](EventStream::reconnects) grows and the [`on_reconnect`](EventStream::on_reconnect) callback runs. Any other error is
/// returned once and ends the stream. It stays on the connection it was made on, also after another `connect`.
///
/// When your loop is slower than the stream, older events are left out: you get the newest list from `on_trade` and `on_account`, and the
/// newest price of each symbol from `on_quotes`. `timestamp_ms` says how old an event is.
///
/// Dropping it ends the subscription. Closing the account or a [`stopper`](EventStream::stopper) ends it too. All are quiet: there is
/// no error.
pub struct EventStream {
    events: Events,
    watcher: Watcher,
    stop: watch::Sender<bool>,
}

/// Ends a stream from another task, thread or signal handler.
#[derive(Debug, Clone)]
pub struct StreamStopper(watch::Sender<bool>);

impl StreamStopper {
    /// Ends the stream quietly: its `next` returns `None`. It can be called from anywhere and more than once.
    pub fn stop(&self) {
        self.0.send_replace(true);
    }
}

impl EventStream {
    pub(crate) fn new(events: Events, watcher: Watcher, stop: watch::Sender<bool>) -> Self {
        EventStream {
            events,
            watcher,
            stop,
        }
    }

    /// A handle that ends this stream from another task, thread or signal handler.
    pub fn stopper(&self) -> StreamStopper {
        StreamStopper(self.stop.clone())
    }

    /// Calls `callback` each time the stream is about to subscribe again.
    ///
    /// It runs inside the task that reads the stream, so it must not block. When it panics, the panic is caught and the stream goes on.
    pub fn on_reconnect(self, callback: impl FnMut(&Reconnect) + Send + 'static) -> Self {
        *self.watcher.hook.lock().unwrap_or_else(|e| e.into_inner()) = Some(Box::new(callback));
        self
    }

    /// How often the stream had to subscribe again.
    pub fn reconnects(&self) -> u64 {
        self.watcher.reconnects.load(Ordering::Relaxed)
    }

    /// Waits for the next event. `None` means the stream is over: the account was closed or an error was returned before.
    /// Safe to use in `tokio::select!`: no event is lost.
    pub async fn next(&mut self) -> Option<Result<StreamEvent>> {
        std::future::poll_fn(|cx| self.events.as_mut().poll_next(cx)).await
    }
}

impl Stream for EventStream {
    type Item = Result<StreamEvent>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.events.as_mut().poll_next(cx)
    }
}

impl fmt::Debug for EventStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EventStream")
            .field("reconnects", &self.reconnects())
            .finish_non_exhaustive()
    }
}
