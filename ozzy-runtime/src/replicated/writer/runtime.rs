//! SDK owner executor and separately owned OMQ I/O threads.

use std::num::NonZeroUsize;
use std::sync::Arc;
use std::thread::JoinHandle;

use omq_tokio::{Context, ContextConfig};
use tokio::runtime::Handle;

use crate::signal::CloseSignal;

thread_local! {
    // Bootstrap factories run through Tokio's Send handle on this same thread.
    // LocalSet::spawn_local also works outside a currently polled local task.
    static EXECUTOR: std::cell::RefCell<std::rc::Weak<tokio::task::LocalSet>> = const { std::cell::RefCell::new(std::rc::Weak::new()) };
}

/// Spawn on this thread's SDK executor; `None` when it has stopped or this
/// is not the SDK thread.
pub(in crate::replicated) fn spawn_local<F: Future + 'static>(
    future: F,
) -> Option<tokio::task::JoinHandle<F::Output>> {
    EXECUTOR.with(|executor| Some(executor.borrow().upgrade()?.spawn_local(future)))
}

/// Background execution shared by native writer clients. Callers may use any
/// executor, or poll writer futures with a plain-thread executor.
///
/// Each SDK owner thread owns the batching, compression, request state and
/// confirmations of the partition writers placed on it. Broker links open one
/// writer lane per owner and place partition writers on them in turn, so one
/// client's producers spread over several cores. Control and readers stay on
/// the first owner. OMQ owns only its configured I/O threads. No caller
/// runtime is borrowed.
///
/// One per process is enough: clients share it by cloning. Broker links,
/// writers, and readers keep clones. Dropping the last one ends the SDK
/// threads and blocks until they ended.
#[derive(Debug, Clone)]
pub struct WriterRuntime {
    inner: Arc<Inner>,
    /// Index of the owner thread that this handle's SDK work runs on.
    owner: usize,
    pub(super) zstd_level: Option<i32>,
}

#[derive(Debug)]
struct Inner {
    context: Context,
    owners: Vec<Owner>,
    stop: CloseSignal,
}

#[derive(Debug)]
struct Owner {
    sdk: Handle,
    thread: Option<JoinHandle<()>>,
}

impl WriterRuntime {
    /// Start one SDK thread and at least one separately owned OMQ I/O thread.
    pub fn new() -> std::io::Result<Self> {
        Self::with_owners(NonZeroUsize::MIN)
    }

    /// Start `owners` SDK threads and at least one separately owned OMQ I/O
    /// thread. Each owner thread takes a share of the partition writers.
    pub fn with_owners(owners: NonZeroUsize) -> std::io::Result<Self> {
        let mut config = ContextConfig::from_env();
        config.io_threads = config.io_threads.max(1);
        let context = Context::with_config_and_name(config, "ozzy/omq");
        Self::with_context_and_owners(context, owners)
    }

    /// Own a separate SDK thread using an existing OMQ context. Inproc brokers
    /// and independent SDK owners can share transport without sharing role state.
    pub fn with_context(context: Context) -> std::io::Result<Self> {
        Self::with_context_and_owners(context, NonZeroUsize::MIN)
    }

    /// Own `owners` separate SDK threads using an existing OMQ context.
    pub fn with_context_and_owners(
        context: Context,
        owners: NonZeroUsize,
    ) -> std::io::Result<Self> {
        // Dropping a partly started runtime stops and joins its owners.
        let mut inner = Inner {
            context,
            owners: Vec::with_capacity(owners.get()),
            stop: CloseSignal::default(),
        };
        for index in 0..owners.get() {
            let name = match index {
                0 => "ozzy/sdk".to_owned(),
                index => format!("ozzy/sdk/{index}"),
            };
            let (sdk, thread) = start(&name, inner.stop.clone())?;
            inner.owners.push(Owner {
                sdk,
                thread: Some(thread),
            });
        }
        Ok(Self {
            inner: Arc::new(inner),
            owner: 0,
            zstd_level: None,
        })
    }

    /// SDK owner threads of this runtime.
    pub fn owners(&self) -> usize {
        self.inner.owners.len()
    }

    /// This runtime with its SDK work on owner `index`, wrapped to the owner
    /// count. Clones share the threads, OMQ context, and codec choice.
    pub(in crate::replicated) fn pinned(&self, index: usize) -> Self {
        Self {
            owner: index % self.owners(),
            ..self.clone()
        }
    }

    /// Use Zstd at [`ZSTD_LEVEL`](super::ZSTD_LEVEL) for writers opened
    /// through this runtime handle when whole-APPEND compression is enabled.
    /// Other handles keep their codec. Broker links pass on the handle they
    /// were connected with, so choose the codec before connecting.
    ///
    /// Experimental: less tested and measured than the default LZ4. On JSON
    /// records at high rates it sent about 12% fewer bytes than LZ4, for more
    /// producer and consumer CPU.
    #[must_use]
    pub fn with_zstd(mut self) -> Self {
        self.zstd_level = Some(super::ZSTD_LEVEL);
        self
    }

    /// Use a fixed Zstd level for writers opened through this runtime handle
    /// when whole-APPEND compression is enabled. Other handles keep their codec.
    /// Experimental, as [`Self::with_zstd`].
    pub fn with_zstd_level(mut self, level: i32) -> Result<Self, super::WriterError> {
        if !(zrip::MIN_LEVEL..=zrip::MAX_LEVEL).contains(&level) {
            return Err(super::WriterError::Configuration);
        }
        self.zstd_level = Some(level);
        Ok(self)
    }

    /// Shared OMQ context. Embedded inproc brokers must use this context too.
    /// Its transport tasks run only on owned OMQ threads.
    pub fn context(&self) -> &Context {
        &self.inner.context
    }

    pub(in crate::replicated) fn driver(&self) -> &Handle {
        &self.inner.owners[self.owner].sdk
    }

    /// Create local owner state only after entering the SDK executor. `None`
    /// when that executor stopped first.
    pub(in crate::replicated) async fn on_owner<F, Fut, T>(&self, start: F) -> Option<T>
    where
        F: FnOnce() -> Fut + Send + 'static,
        Fut: Future<Output = T> + 'static,
        T: Send + 'static,
    {
        let owner = self.driver().spawn(async move {
            match spawn_local(start()) {
                Some(local) => local.await.ok(),
                None => None,
            }
        });
        owner.await.ok().flatten()
    }

    /// Stop every SDK owner immediately, without draining producers. Fault
    /// tests retain the OMQ context and restart a distinct SDK owner.
    #[cfg(feature = "simulation")]
    #[doc(hidden)]
    pub fn abort_owner(&self) {
        self.inner.stop.close();
    }
}

fn start(name: &str, stop: CloseSignal) -> std::io::Result<(Handle, JoinHandle<()>)> {
    // Bootstrap only. Record and completion traffic use OMQ and shared signals.
    let (thread, readiness) = ozzy_io::spawn_ready(name.into(), move |ready| {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build();
        match runtime {
            Ok(runtime) => {
                let executor = std::rc::Rc::new(tokio::task::LocalSet::new());
                EXECUTOR.with(|current| *current.borrow_mut() = std::rc::Rc::downgrade(&executor));
                runtime.block_on(executor.run_until(async move {
                    if ready.report(Ok(Handle::current())) {
                        stop.closed().await;
                    }
                }));
            }
            Err(error) => {
                let _ = ready.report(Err(error));
            }
        }
    })?;
    match readiness.started() {
        Ok(handle) => Ok((handle, thread)),
        Err(error) => {
            let _ = thread.join();
            Err(error)
        }
    }
}

impl Drop for Inner {
    fn drop(&mut self) {
        self.stop.close();
        for owner in &mut self.owners {
            if let Some(thread) = owner.thread.take() {
                // Last owner may be a finishing SDK task on this very thread.
                if thread.thread().id() != std::thread::current().id() {
                    let _ = thread.join();
                }
            }
        }
    }
}

impl std::ops::Deref for WriterRuntime {
    type Target = Context;
    fn deref(&self) -> &Context {
        self.context()
    }
}
