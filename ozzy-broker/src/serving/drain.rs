//! Device ownership survives canceled startup and shutdown observations.

use crate::{DevicePools, StartupError, shards::lifecycle::State, signal::CloseSignal};
use std::{
    panic::AssertUnwindSafe,
    sync::{
        Arc, OnceLock,
        atomic::{AtomicBool, Ordering},
    },
};

/// Device lifetime owned by a broker. Called once on the drain thread after
/// application and frontend owners stop. Wait for physical jobs and workers.
pub trait StorageOwner: std::fmt::Debug + Send + Sync + 'static {
    /// Wait for accepted physical work and stop backend workers after owners exit.
    fn drain(&self);
}

impl StorageOwner for DevicePools {
    fn drain(&self) {
        futures::executor::block_on(self.shutdown());
        self.join();
    }
}

/// The broker's hold on its drain. Dropping it requests the drain.
#[derive(Debug)]
pub(super) struct DeviceDrain(pub(super) Arc<Drain>);

/// Stops a broker in order: the shards and dispatchers, then the devices they
/// used. Its own thread does that, so it ends even if nobody waits for it.
#[derive(Debug)]
pub(super) struct Drain {
    pub(super) application: Arc<State>,
    pub(super) frontend: Arc<State>,
    pools: Box<dyn StorageOwner>,
    /// The admin owner thread, when the broker serves an admin endpoint,
    /// and the catalog owner thread, when it has runtime topics. They stop
    /// with the application owners.
    owners: ozzy_io::OwnedThreads,
    /// Only the first request starts the drain thread.
    started: AtomicBool,
    finished: CloseSignal,
    /// Why the drain itself failed. The owners' errors are in their states.
    error: OnceLock<String>,
}

impl DeviceDrain {
    pub(super) fn new(
        pools: impl StorageOwner,
        application: Arc<State>,
        frontend: Arc<State>,
    ) -> Self {
        Self(Arc::new(Drain {
            application,
            frontend,
            pools: Box::new(pools),
            owners: ozzy_io::OwnedThreads::new(2),
            started: AtomicBool::new(false),
            finished: CloseSignal::default(),
            error: OnceLock::new(),
        }))
    }

    /// Run the admin owner and the catalog owner the broker has until the
    /// application owners stop, and join them before draining devices. A
    /// failed start drains them now.
    pub(super) async fn start_owners(
        &self,
        admin: Option<crate::admin::Admin>,
        catalog: Option<crate::catalog::Owner>,
    ) -> Result<(), StartupError> {
        let stop = &self.0.application.stop;
        if let Some(admin) = admin {
            self.own("admin", admin.spawn(stop.clone())).await?;
        }
        if let Some(catalog) = catalog {
            self.own("catalog", catalog.spawn(stop.clone())).await?;
        }
        Ok(())
    }

    /// Keep the thread of owner `name` to join it, or drain the devices
    /// when it did not start.
    async fn own(
        &self,
        name: &str,
        spawned: std::io::Result<std::thread::JoinHandle<()>>,
    ) -> Result<(), StartupError> {
        let drain = &self.0;
        if let Err(error) = spawned.and_then(|thread| drain.owners.own(thread)) {
            drain.request();
            let _ = drain.closed().await;
            return Err(StartupError::Runtime(format!("{name} owner: {error}")));
        }
        Ok(())
    }
}

impl Drain {
    /// Ask all owners to stop and start to drain. Returns at once.
    pub(super) fn request(self: &Arc<Self>) {
        self.frontend.stop.close();
        self.application.stop.close();
        if self.started.swap(true, Ordering::AcqRel) {
            return;
        }
        let drain = self.clone();
        let spawned = std::thread::Builder::new()
            .name("ozzy/drain".into())
            .spawn(move || {
                let result = std::panic::catch_unwind(AssertUnwindSafe(|| drain.drain_owners()));
                if result.is_err() {
                    let _ = drain.error.set("broker drain worker panicked".into());
                }
                drain.finished.close();
            });
        if let Err(error) = spawned {
            let _ = self.error.set(format!("broker drain worker: {error}"));
            self.finished.close();
        }
    }

    /// Wait until both owners finish, then join their threads and drain the
    /// devices.
    fn drain_owners(&self) {
        futures::executor::block_on(futures::future::join(
            self.application.finished.closed(),
            self.frontend.finished.closed(),
        ));
        // Each owner reported completion as its last action.
        // Completion here means its threads have exited.
        self.application.join();
        self.frontend.join();
        self.owners.join();
        self.pools.drain();
    }

    /// Wait for the end of a requested drain. Reports its own failure before
    /// that of an owner.
    pub(super) async fn closed(&self) -> Result<(), StartupError> {
        self.finished.closed().await;
        if let Some(error) = self.error.get() {
            return Err(StartupError::Runtime(error.clone()));
        }
        self.application.result().and(self.frontend.result())
    }
}

impl Drop for DeviceDrain {
    fn drop(&mut self) {
        self.0.request();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shards::lifecycle::Registration;
    use ozzy_config::{Deployment, HostResources, IoBackend};
    use std::{sync::atomic::AtomicUsize, time::Duration};

    /// Reports completion like a shard or dispatcher thread, then needs a
    /// moment to exit.
    fn owner(ended: &Arc<AtomicUsize>) -> Arc<State> {
        let state = Arc::new(State::new(1));
        let registration = Registration::new(state.clone());
        let stop = state.stop.clone();
        let ended = ended.clone();
        state
            .own(std::thread::spawn(move || {
                futures::executor::block_on(stop.closed());
                drop(registration);
                std::thread::sleep(Duration::from_millis(50));
                ended.fetch_add(1, Ordering::AcqRel);
            }))
            .unwrap();
        state
    }

    #[tokio::test]
    async fn drain_completes_after_the_owned_threads_have_exited() {
        let mut config = Deployment::parse(include_str!(
            "../../../ozzy-config/tests/fixtures/single.toml"
        ))
        .unwrap();
        let broker = config.brokers.get_mut("laptop").unwrap();
        broker.devices.get_mut("ssd").unwrap().workers.backend = IoBackend::Pool;
        let plan = config
            .validate()
            .unwrap()
            .broker_plan(
                "laptop",
                &HostResources {
                    cpus: [(0, Some(0))].into(),
                    memory_nodes: [0].into(),
                    memory_bytes: 16 << 30,
                    open_files: 1 << 20,
                    linux_aio: true,
                },
            )
            .unwrap();
        let (pools, lanes) = DevicePools::start(&plan).unwrap();
        drop(lanes);
        let ended = Arc::new(AtomicUsize::new(0));
        let drain = DeviceDrain::new(pools, owner(&ended), owner(&ended));
        drain.0.request();
        drain.0.closed().await.unwrap();
        assert_eq!(ended.load(Ordering::Acquire), 2);
    }
}
