//! Scheduling only: SDK futures own all admission, routing, and retry state.
use crate::{
    state::{Handle, Request},
    values,
};
use futures::FutureExt;
use jni::{JNIEnv, JavaVM, objects::GlobalRef};
use ozzy_bindings::Error;
use std::{
    future::Future,
    panic::AssertUnwindSafe,
    sync::{Arc, OnceLock},
    task::{Context, Poll, Waker},
};
use tokio::runtime::Runtime;

static EXECUTOR: OnceLock<Result<Runtime, Error>> = OnceLock::new();

/// A moved owner is restored before Java can observe completion or cancellation.
/// Construct this guard eagerly, including before the task's first poll.
pub(crate) struct Lease {
    pub(crate) handle: Option<Box<Handle>>,
    future: GlobalRef,
    vm: Arc<JavaVM>,
    released: bool,
}
impl Lease {
    pub(crate) fn new(
        env: &JNIEnv<'_>,
        future: GlobalRef,
        handle: Option<Box<Handle>>,
    ) -> Result<Self, Error> {
        let vm = match env.get_java_vm() {
            Ok(vm) => vm,
            Err(error) => {
                if let Some(handle) = handle {
                    let _ = Box::into_raw(handle);
                }
                return Err(Error::sdk(error));
            }
        };
        Ok(Self {
            handle,
            future,
            vm: Arc::new(vm),
            released: false,
        })
    }
    fn restore(&mut self) {
        if let Some(handle) = self.handle.take() {
            let _ = Box::into_raw(handle);
        }
    }
    /// Restore without notifying Java, which reports this start failure itself.
    fn abandon(&mut self) {
        self.released = true;
        self.restore();
    }
    fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        self.restore();
        if let Ok(mut env) = self.vm.attach_current_thread_as_daemon() {
            let _ = env.call_method(self.future.as_obj(), "released", "()V", &[]);
        }
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.release();
    }
}

fn executor() -> Result<&'static Runtime, Error> {
    EXECUTOR
        .get_or_init(|| {
            tokio::runtime::Builder::new_multi_thread()
                .worker_threads(1)
                .thread_name("ozzy/java")
                .enable_all()
                .build()
                .map_err(Error::sdk)
        })
        .as_ref()
        .map_err(Clone::clone)
}

/// Enter the binding executor's context, so SDK timers polled on another
/// thread register with its driver.
pub(crate) fn enter() -> Result<tokio::runtime::EnterGuard<'static>, Error> {
    Ok(executor()?.enter())
}

/// Run work that may join threads off the shared binding executor's worker.
pub(crate) fn blocking<F>(work: F) -> Result<tokio::task::JoinHandle<()>, Error>
where
    F: FnOnce() + Send + 'static,
{
    Ok(executor()?.spawn_blocking(work))
}

/// Run `request` and deliver its result to the lease's Java future. Returns 0 if
/// it ended within this call, else an `AbortHandle` for `Native.cancel` to free.
///
/// The handle is always back in Java's hands before Java hears of the end: on
/// success and failure `restore` runs before `deliver`, and aborting the task
/// drops the lease, which restores it first as well.
pub(crate) fn start(mut lease: Lease, request: Request) -> Result<i64, Error> {
    let executor = match executor() {
        Ok(executor) => executor,
        Err(error) => {
            lease.abandon();
            return Err(error);
        }
    };
    let mut work = Box::pin(async move {
        let result = AssertUnwindSafe(crate::state::run(&mut lease.handle, request))
            .catch_unwind()
            .await
            .unwrap_or_else(|_| Err(Error::sdk("native SDK task panicked")));
        lease.restore();
        if let Ok(mut env) = lease.vm.attach_current_thread_as_daemon()
            && let Err(error) = env.with_local_frame(64, |env| {
                values::deliver(env, lease.future.as_obj(), result)
            })
        {
            let _ = env.exception_clear();
            if let Ok(message) = env.new_string(error.to_string()) {
                let _ = env.call_method(
                    lease.future.as_obj(),
                    "failed",
                    "(Ljava/lang/String;)V",
                    &[jni::objects::JValue::Object(message.as_ref())],
                );
            }
        }
        lease.release();
    });
    // Most operations are ready at once and need no task. The executor polls a
    // pending one again with its own waker, so this poll's may do nothing.
    match work.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(()) => Ok(0),
        Poll::Pending => {
            let task = executor.spawn(work);
            Ok(Box::into_raw(Box::new(task.abort_handle())) as i64)
        }
    }
}
