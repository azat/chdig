//! Stateful CPU work shared by views. A mailbox has exactly one consumer: the
//! model itself moves between the mailbox (idle) and a pool job (running).
//! Producers never take a lock held during computation. Only the view owns a
//! handle; worker requests carry weak senders, never references to widgets.
//!
//! A view creates a model via `UiSink::model`, passes `handle.sender()` to its
//! data source and sends settings directly via `handle.send`. In `Component::sync`
//! it takes the latest complete snapshot, preserving its own focus and scroll.
//! The UI may keep drawing the previous snapshot throughout a model turn.
//! Large immutable buffers belong behind `Arc`s inside the snapshot; sharing
//! the entire model would make a key press contend with a scan or sort.

use anyhow::Result;
use std::collections::VecDeque;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex, Weak};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

type Job = Box<dyn FnOnce() + Send>;

// At most one runnable job per model, regardless of mailbox length. Don't
// occupy the async ClickHouse executor with parsing/sorting or spawn per pane.
static POOL: LazyLock<crossbeam_channel::Sender<Job>> = LazyLock::new(|| {
    let (tx, rx) = crossbeam_channel::unbounded::<Job>();
    let cores = std::thread::available_parallelism().map_or(2, usize::from);
    for i in 0..cores.clamp(2, 8) {
        let rx = rx.clone();
        std::thread::Builder::new()
            .name(format!("model-{i}"))
            .spawn(move || {
                for job in rx {
                    job();
                }
            })
            .expect("start model worker");
    }
    tx
});

pub(crate) fn background(job: impl FnOnce() + Send + 'static) {
    POOL.send(Box::new(job)).expect("model pool stopped");
}

/// A one-off CPU step of a cancellable async request. Keep the request alive
/// until it completes so superseding it also discards its pending result.
pub(crate) async fn compute<T: Send + 'static>(
    job: impl FnOnce() -> T + Send + 'static,
) -> Result<T> {
    let (tx, rx) = oneshot::channel();
    background(move || {
        if !tx.is_closed() {
            let _ = tx.send(job());
        }
    });
    Ok(rx.await?)
}

/// A key identifies a replaceable *pending* setting. None is a FIFO barrier:
/// e.g. two log appends must both run, with intervening settings in order.
pub trait ModelMessage: Send + 'static {
    type Key: Eq;
    fn key(&self) -> Option<Self::Key>;
}

/// `update` commits a mutation. `snapshot` derives the presentation and may
/// be skipped between mutations. Never depend on a view reading every result.
/// Decode fallible input into temporary storage before replacing model state:
/// a failed update is reported to the user and the model continues running.
pub trait Model: Send + 'static {
    type Message: ModelMessage;
    type Snapshot: Send + 'static;
    fn update(&mut self, message: Self::Message, ctx: &ModelContext<'_>) -> Result<()>;
    fn snapshot(&mut self, ctx: &ModelContext<'_>) -> Result<Self::Snapshot>;
}

pub struct ModelContext<'a> {
    closed: &'a AtomicBool,
    revision: &'a AtomicU64,
    expected: Option<u64>,
}

impl ModelContext<'_> {
    /// Drive model operations directly in tests, without a runtime or view.
    #[cfg(test)]
    pub(crate) fn for_test() -> ModelContext<'static> {
        static OPEN: AtomicBool = AtomicBool::new(false);
        static REVISION: AtomicU64 = AtomicU64::new(0);
        ModelContext {
            closed: &OPEN,
            revision: &REVISION,
            expected: None,
        }
    }

    /// Mutations are cancelled only on close. A derived calculation may also
    /// yield to newer input; periodic forced publication prevents starvation.
    pub fn cancelled(&self) -> bool {
        self.closed.load(Ordering::Acquire)
            || self
                .expected
                .is_some_and(|r| self.revision.load(Ordering::Acquire) != r)
    }

    pub fn check(&self) -> Result<()> {
        anyhow::ensure!(!self.cancelled(), "model cancelled");
        Ok(())
    }
}

struct Envelope<M: Model> {
    message: M::Message,
    ack: Option<oneshot::Sender<bool>>,
}

struct Mailbox<M: Model> {
    idle: Option<M>,
    queue: VecDeque<Envelope<M>>,
    latest: Option<M::Snapshot>,
}

struct Shared<M: Model> {
    mailbox: Mutex<Mailbox<M>>,
    closed: AtomicBool,
    revision: AtomicU64,
    notify: Box<dyn Fn(Result<()>) + Send + Sync>,
}

/// Single consumer of complete, immutable results. Taking ownership instead
/// of borrowing lets the UI swap a snapshot without copying its row indices.
pub struct ModelHandle<M: Model>(Arc<Shared<M>>);
pub struct ModelSender<M: Model>(Weak<Shared<M>>);

impl<M: Model> Clone for ModelSender<M> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

impl<M: Model> std::fmt::Debug for ModelSender<M> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(std::any::type_name::<M>())
    }
}

impl<M: Model> ModelHandle<M> {
    pub fn new(model: M, notify: impl Fn(Result<()>) + Send + Sync + 'static) -> Self {
        Self(Arc::new(Shared {
            mailbox: Mutex::new(Mailbox {
                idle: Some(model),
                queue: VecDeque::new(),
                latest: None,
            }),
            notify: Box::new(notify),
            closed: AtomicBool::new(false),
            revision: AtomicU64::new(0),
        }))
    }

    pub fn sender(&self) -> ModelSender<M> {
        ModelSender(Arc::downgrade(&self.0))
    }
    pub fn send(&self, message: M::Message) {
        self.sender().send(message);
    }
    /// The mailbox contains at most one unpublished snapshot. Ownership is
    /// transferred here, so installing even a large index requires no clone.
    pub fn take_changed(&self) -> Option<M::Snapshot> {
        self.0.mailbox.lock().unwrap().latest.take()
    }
    pub fn is_busy(&self) -> bool {
        self.0.mailbox.lock().unwrap().idle.is_none()
    }
}

impl<M: Model> Drop for ModelHandle<M> {
    fn drop(&mut self) {
        self.0.closed.store(true, Ordering::Release);
        // Release queued acknowledgements and large idle datasets off the UI.
        let mut mailbox = self.0.mailbox.lock().unwrap();
        let retired = (
            mailbox.idle.take(),
            mailbox.latest.take(),
            std::mem::take(&mut mailbox.queue),
        );
        background(move || drop(retired));
    }
}

impl<M: Model> ModelSender<M> {
    pub fn send(&self, message: M::Message) -> bool {
        self.enqueue(Envelope { message, ack: None })
    }

    /// Stream producers await each mutation before reading another block.
    /// This bounds in-flight data without blocking a thread or waiting for draw.
    pub async fn send_async(&self, message: M::Message) -> bool {
        let (tx, rx) = oneshot::channel();
        self.enqueue(Envelope {
            message,
            ack: Some(tx),
        }) && rx.await.unwrap_or(false)
    }

    fn enqueue(&self, envelope: Envelope<M>) -> bool {
        let Some(shared) = self.0.upgrade() else {
            return false;
        };
        let mut mailbox = shared.mailbox.lock().unwrap();
        if shared.closed.load(Ordering::Acquire) {
            return false;
        }
        let mut replaced = None;
        if envelope.ack.is_none()
            && let Some(key) = envelope.message.key()
        {
            for i in (0..mailbox.queue.len()).rev() {
                let prev = &mailbox.queue[i];
                if prev.ack.is_some() {
                    break;
                }
                let Some(k) = prev.message.key() else {
                    break;
                };
                if k == key {
                    replaced = mailbox.queue.remove(i);
                    break;
                }
            }
        }
        mailbox.queue.push_back(envelope);
        shared.revision.fetch_add(1, Ordering::Release);
        let idle = mailbox.idle.take();
        drop(mailbox);
        drop(replaced);
        if let Some(model) = idle {
            background(move || shared.run(model, Instant::now(), false));
        }
        true
    }
}

impl<M: Model> Shared<M> {
    fn run(self: Arc<Self>, mut model: M, mut last: Instant, mut changed: bool) {
        let start = Instant::now();
        let mut ctx = ModelContext {
            closed: &self.closed,
            revision: &self.revision,
            expected: None,
        };
        loop {
            if ctx.cancelled() {
                return;
            }
            let next = self.mailbox.lock().unwrap().queue.pop_front();
            let Some(Envelope { message, ack }) = next else {
                break;
            };
            let result = model.update(message, &ctx);
            if let Some(ack) = ack {
                let _ = ack.send(result.is_ok());
            }
            match result {
                Ok(()) => changed = true,
                Err(e) if !ctx.cancelled() => (self.notify)(Err(e)),
                Err(_) => return,
            }
            if start.elapsed() >= Duration::from_millis(8) {
                break;
            }
        }
        if changed && !ctx.cancelled() {
            let force = last.elapsed() >= Duration::from_millis(100);
            if !force {
                ctx.expected = Some(self.revision.load(Ordering::Acquire));
            }
            if force || self.mailbox.lock().unwrap().queue.is_empty() {
                let result = model.snapshot(&ctx);
                // Check the revision under the enqueue lock: a setting may
                // have changed after the model's final cancellation check.
                let mut mailbox = self.mailbox.lock().unwrap();
                if !ctx.cancelled() {
                    match result {
                        Ok(snapshot) => {
                            let retired = mailbox.latest.replace(snapshot);
                            drop(mailbox);
                            drop(retired);
                            (self.notify)(Ok(()));
                        }
                        Err(e) => {
                            drop(mailbox);
                            (self.notify)(Err(e));
                        }
                    }
                    last = Instant::now();
                    changed = false;
                }
            }
        }
        log::trace!(
            "{} model turn: {:?}",
            std::any::type_name::<M>(),
            start.elapsed()
        );
        let mut mailbox = self.mailbox.lock().unwrap();
        if self.closed.load(Ordering::Acquire) {
            return;
        }
        if mailbox.queue.is_empty() {
            mailbox.idle = Some(model);
        } else {
            drop(mailbox);
            background(move || self.run(model, last, changed));
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crossbeam_channel::{Receiver, Sender, bounded, unbounded};

    enum Input {
        Set(i32),
        Append,
        Pause(Sender<()>, Receiver<()>),
    }
    impl ModelMessage for Input {
        type Key = ();
        fn key(&self) -> Option<()> {
            matches!(self, Self::Set(_)).then_some(())
        }
    }
    struct Recorder(Vec<i32>);
    impl Model for Recorder {
        type Message = Input;
        type Snapshot = Vec<i32>;
        fn update(&mut self, msg: Input, _: &ModelContext<'_>) -> Result<()> {
            match msg {
                Input::Set(n) => self.0.push(n),
                Input::Append => self.0.push(0),
                Input::Pause(tx, rx) => {
                    tx.send(())?;
                    rx.recv()?;
                }
            }
            Ok(())
        }
        fn snapshot(&mut self, _: &ModelContext<'_>) -> Result<Vec<i32>> {
            Ok(self.0.clone())
        }
    }

    #[tokio::test]
    async fn coalescing_respects_barriers_and_stream_acknowledgements() {
        let (notify, ready) = unbounded();
        let model = ModelHandle::new(Recorder(vec![]), move |result| {
            result.unwrap();
            let _ = notify.send(());
        });
        let (tx, entered) = bounded(1);
        let (resume, rx) = bounded(1);
        model.send(Input::Pause(tx, rx));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let sender = model.sender();
        model.send(Input::Set(1));
        model.send(Input::Set(2));
        let mut ack = Box::pin(sender.send_async(Input::Append));
        use futures::FutureExt;
        assert!(ack.as_mut().now_or_never().is_none());
        model.send(Input::Set(3));
        model.send(Input::Set(4));
        resume.send(()).unwrap();
        assert!(ack.await);
        loop {
            ready.recv_timeout(Duration::from_secs(5)).unwrap();
            if let Some(snapshot) = model.take_changed()
                && snapshot.last() == Some(&4)
            {
                assert_eq!(snapshot, [2, 0, 4]);
                break;
            }
        }
    }

    #[test]
    fn superseded_snapshot_does_not_discard_committed_mutations() {
        struct Scan {
            state: Vec<i32>,
            started: Sender<()>,
            resume: Receiver<()>,
        }
        impl Model for Scan {
            type Message = Input;
            type Snapshot = Vec<i32>;
            fn update(&mut self, msg: Input, _: &ModelContext<'_>) -> Result<()> {
                if let Input::Set(n) = msg {
                    self.state.push(n);
                }
                Ok(())
            }
            fn snapshot(&mut self, ctx: &ModelContext<'_>) -> Result<Vec<i32>> {
                if self.state.len() == 1 {
                    self.started.send(())?;
                    self.resume.recv()?;
                    ctx.check()?;
                }
                Ok(self.state.clone())
            }
        }
        let (started, entered) = bounded(1);
        let (resume, wait) = bounded(1);
        let (notify, ready) = unbounded();
        let model = ModelHandle::new(
            Scan {
                state: vec![],
                started,
                resume: wait,
            },
            move |r| {
                let _ = notify.send(r);
            },
        );
        model.send(Input::Set(1));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(model.take_changed().is_none());
        model.send(Input::Set(2));
        resume.send(()).unwrap();
        ready.recv_timeout(Duration::from_secs(5)).unwrap().unwrap();
        assert_eq!(model.take_changed(), Some(vec![1, 2]));
    }

    #[test]
    fn closing_does_not_join_running_work_or_allow_late_results() {
        let model = ModelHandle::new(Recorder(vec![]), |_| panic!("closed model published"));
        let (tx, entered) = bounded(1);
        let (resume, rx) = bounded(1);
        model.send(Input::Pause(tx, rx));
        entered.recv_timeout(Duration::from_secs(5)).unwrap();
        let sender = model.sender();
        drop(model);
        assert!(!sender.send(Input::Append));
        resume.send(()).unwrap();
    }
}
