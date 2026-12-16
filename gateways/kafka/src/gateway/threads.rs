//! The gateway's own threads, each with a current-thread runtime of its
//! own.

use futures::future::select_all;
use std::{convert::Infallible, io, thread::JoinHandle};
use tokio::sync::oneshot;

/// Running threads. Dropping them stops each and waits until it ends.
#[derive(Debug, Default)]
pub(super) struct Threads {
    /// Dropping one stops its thread.
    stops: Vec<oneshot::Sender<()>>,
    /// Why each thread ended by itself, or nothing if it panicked.
    ends: Vec<oneshot::Receiver<String>>,
    handles: Vec<JoinHandle<()>>,
}

impl Threads {
    /// Run the future `work` makes on a thread named `name`, until it
    /// fails or the threads stop.
    ///
    /// # Errors
    ///
    /// Fails when the thread does not start.
    pub(super) fn spawn<F, W>(&mut self, name: &str, work: W) -> io::Result<()>
    where
        W: FnOnce() -> F + Send + 'static,
        F: Future<Output = Result<Infallible, String>>,
    {
        let (stop, stopped) = oneshot::channel::<()>();
        let (end, ended) = oneshot::channel();
        let named = name.to_owned();
        let handle = std::thread::Builder::new()
            .name(named.clone())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build();
                let failure = match runtime {
                    Ok(runtime) => runtime.block_on(async move {
                        tokio::select! {
                            worked = work() => worked.err(),
                            _ = stopped => None,
                        }
                    }),
                    Err(failure) => Some(failure.to_string()),
                };
                if let Some(failure) = failure {
                    let _ = end.send(format!("{named}: {failure}"));
                }
            })?;
        self.stops.push(stop);
        self.ends.push(ended);
        self.handles.push(handle);
        Ok(())
    }

    /// Why the first thread to end by itself ended. Pending while none
    /// runs.
    pub(super) async fn ended(&mut self) -> String {
        if self.ends.is_empty() {
            return std::future::pending().await;
        }
        let (ended, index, _) = select_all(self.ends.iter_mut()).await;
        let name = self.handles[index].thread().name().unwrap_or_default();
        ended.unwrap_or_else(|_| format!("{name}: panicked"))
    }
}

impl Drop for Threads {
    fn drop(&mut self) {
        self.stops.clear();
        for handle in self.handles.drain(..) {
            // A thread that panicked has said so already.
            let _ = handle.join();
        }
    }
}
