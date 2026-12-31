//! Reusable real-broker harness over OMQ and memory-only physical storage.

use ozzy_broker::{Broker, CheckedConfig, JournalPlan, ServingContext, ShardIo, StorageOwner};
use ozzy_config::BrokerIdentity;
use ozzy_io::simulation::{Client, Config, Controller, Effect, Image, ImageLimits, Stage};
use ozzy_io::{Class, Limits, Local, Operation, Quota};
use ozzy_replication::JournalGeneration;
use ozzy_runtime::replicated::WriterRuntime;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

mod config;
pub use config::{Shape, deployment_with_resources, expansion, host};
mod expand;
pub use expand::expand_image;
mod cluster;
pub use cluster::Cluster;
mod lost;
pub use lost::lose;
mod sample;
pub use sample::Sample;
pub mod network;

/// Backend owner joining admitted memory-file work during broker shutdown.
#[derive(Debug)]
pub struct Storage {
    control: Arc<Control>,
    done: Arc<tokio::sync::Semaphore>,
}

impl Storage {
    fn stop(&self) {
        self.control.stop.store(true, Ordering::Release);
        self.control.wake.mark();
    }
}

/// External fault controls; protocol and journal authority remain broker-owned.
#[derive(Debug, Default)]
pub struct Control {
    stop: AtomicBool,
    wake: ozzy_io::signal::DataSignal,
    crash: std::sync::atomic::AtomicU8,
    hold_writes: AtomicBool,
    hold_removals: AtomicBool,
    fail_removals: AtomicBool,
    hold_completions: AtomicBool,
    fail_write: AtomicBool,
    short_write: std::sync::atomic::AtomicUsize,
    held: std::sync::atomic::AtomicUsize,
    failed: std::sync::atomic::AtomicUsize,
    pending_completions: std::sync::atomic::AtomicUsize,
    physical_events: std::sync::atomic::AtomicU64,
    space_changed: AtomicBool,
    /// Free device bytes to leave; `usize::MAX` lifts the limit.
    free_space: std::sync::atomic::AtomicUsize,
    /// Whether space that the broker frees stays free.
    alone: AtomicBool,
    recent_trace: std::sync::Mutex<std::collections::VecDeque<ozzy_io::simulation::Event>>,
    snapshot: std::sync::Mutex<Snapshot>,
    damage: std::sync::Mutex<Vec<(std::path::PathBuf, usize)>>,
}

#[derive(Debug, Default)]
struct Snapshot {
    pending: Option<tokio::sync::oneshot::Sender<Image>>,
    finished: Option<Image>,
}

impl Control {
    /// Cut the memory device without draining old physical work. Process death
    /// retains dirty bytes; power loss restores only explicit durable effects.
    pub fn crash(&self, power_loss: bool) {
        self.crash
            .store(if power_loss { 2 } else { 1 }, Ordering::Release);
        self.wake.mark();
    }

    fn record(&self, events: Vec<ozzy_io::simulation::Event>) {
        self.physical_events
            .fetch_add(events.len() as u64, Ordering::Release);
        let mut recent = self.recent_trace.lock().unwrap();
        for event in events {
            if recent.len() == 4096 {
                recent.pop_front();
            }
            recent.push_back(event);
        }
    }

    /// Cut the device and hand its image to a waiting snapshot and the drain.
    fn finish(&self, device: Controller, power_loss: bool, done: &tokio::sync::Semaphore) -> Image {
        let (image, events) = device.crash(power_loss).unwrap();
        self.record(events);
        let mut snapshot = self.snapshot.lock().unwrap();
        snapshot.finished = Some(image.clone());
        if let Some(reply) = snapshot.pending.take() {
            let _ = reply.send(image.clone());
        }
        done.add_permits(1);
        image
    }

    /// Capture the current memory image between physical events.
    pub async fn image(&self) -> Image {
        let (send, receive) = tokio::sync::oneshot::channel();
        {
            let mut snapshot = self.snapshot.lock().unwrap();
            if let Some(image) = &snapshot.finished {
                return image.clone();
            }
            assert!(snapshot.pending.replace(send).is_none());
        }
        self.wake.mark();
        receive.await.unwrap()
    }

    /// Hold segment data execution until released; metadata can progress.
    pub fn hold_record_writes(&self, hold: bool) {
        self.hold_writes.store(hold, Ordering::Release);
        self.wake.mark();
    }
    /// Hold the removal of directories until released: what a broker discards
    /// stays, and all else goes on.
    pub fn hold_removals(&self, hold: bool) {
        self.hold_removals.store(hold, Ordering::Release);
        self.wake.mark();
    }
    /// Fail each removal of a directory until told otherwise.
    pub fn fail_removals(&self, fail: bool) {
        self.fail_removals.store(fail, Ordering::Release);
        self.wake.mark();
    }
    /// Number of segment writes and removals currently held by the pump.
    pub fn held_writes(&self) -> usize {
        self.held.load(Ordering::Acquire)
    }
    /// Hold result delivery independently of physical execution.
    pub fn hold_completions(&self, hold: bool) {
        self.hold_completions.store(hold, Ordering::Release);
        self.wake.mark();
    }
    /// Physically finished jobs whose result has not reached its observer.
    pub fn pending_completions(&self) -> usize {
        self.pending_completions.load(Ordering::Acquire)
    }
    /// Total physical execution and delivery events across bounded trace windows.
    pub fn physical_events(&self) -> u64 {
        self.physical_events.load(Ordering::Acquire)
    }
    /// Most recent physical schedule, bounded to 4096 events per device.
    pub fn recent_trace(&self) -> Vec<ozzy_io::simulation::Event> {
        self.recent_trace.lock().unwrap().iter().cloned().collect()
    }
    /// Fail the next admitted segment write before changing its bytes.
    pub fn fail_next_record_write(&self) {
        self.fail_write.store(true, Ordering::Release);
        self.wake.mark();
    }
    /// Number of injected write failures observed by the pump.
    pub fn failures(&self) -> usize {
        self.failed.load(Ordering::Acquire)
    }

    /// Change the byte at `offset` of the file at `path`, as a failing device
    /// would, before the next operation runs.
    pub fn damage(&self, path: std::path::PathBuf, offset: usize) {
        self.damage.lock().unwrap().push((path, offset));
        self.wake.mark();
    }

    /// Leave the device this many free bytes from the next pump pass on, as
    /// a file system that other tenants fill: they also take what the broker
    /// frees. `None` lifts the limit.
    pub fn limit_free_space(&self, bytes: Option<usize>) {
        self.free_space
            .store(bytes.unwrap_or(usize::MAX), Ordering::Release);
        self.space_changed.store(true, Ordering::Release);
        self.wake.mark();
    }

    /// Whether the broker has its device to itself under a limit of
    /// [`Self::limit_free_space`]: what it frees stays free.
    pub fn keep_freed_space(&self, on: bool) {
        self.alone.store(on, Ordering::Release);
        self.wake.mark();
    }

    /// Apply only this many bytes of the next segment entry write.
    pub fn short_next_record_write(&self, bytes: usize) {
        assert!(bytes > 0);
        self.short_write.store(bytes, Ordering::Release);
        self.wake.mark();
    }

    /// One pass over the device jobs: execute queued jobs and deliver
    /// executed results unless held. Returns whether any job advanced.
    fn schedule(&self, device: &mut Controller, reverse: bool, draining: bool) -> bool {
        let mut jobs = device.jobs();
        if reverse {
            jobs.reverse();
        }
        let mut held = 0;
        let mut completions = 0;
        let mut progressed = false;
        for (job, stage) in jobs {
            match stage {
                Stage::Queued => match self.effect(device.operation(job), draining) {
                    Some(effect) => {
                        device.execute(job, effect).unwrap();
                        progressed = true;
                    }
                    None => held += 1,
                },
                Stage::Executed => {
                    if !draining && self.hold_completions.load(Ordering::Acquire) {
                        completions += 1;
                    } else {
                        device.deliver(job).unwrap();
                        progressed = true;
                    }
                }
            }
        }
        self.held.store(held, Ordering::Release);
        self.pending_completions
            .store(completions, Ordering::Release);
        if !device.trace().is_empty() {
            self.record(device.take_trace());
        }
        progressed
    }

    /// The injected effect for one queued job, or none while its kind is held.
    /// A drain never holds jobs.
    fn effect(&self, operation: Option<&Operation>, draining: bool) -> Option<Effect> {
        let record = operation.is_some_and(is_record_write);
        let removal = operation.is_some_and(is_removal);
        let held = record && self.hold_writes.load(Ordering::Acquire)
            || removal && self.hold_removals.load(Ordering::Acquire);
        if held && !draining {
            return None;
        }
        Some(if record && self.fail_write.swap(false, Ordering::AcqRel) {
            self.failed.fetch_add(1, Ordering::Release);
            Effect::FailBefore(std::io::ErrorKind::Other)
        } else if removal && self.fail_removals.load(Ordering::Acquire) {
            Effect::FailBefore(std::io::ErrorKind::Other)
        } else if operation.is_some_and(is_entry_write) {
            match self.short_write.swap(0, Ordering::AcqRel) {
                0 => Effect::Normal,
                bytes => Effect::Short(bytes),
            }
        } else {
            Effect::Normal
        })
    }

    /// Deliver the results left after physical drain, then stop the device.
    fn finish_drained(&self, mut device: Controller, done: &tokio::sync::Semaphore) -> Image {
        // Results remain deliverable even after physical drain.
        for (job, stage) in device.jobs() {
            assert_eq!(stage, Stage::Executed);
            device.deliver(job).unwrap();
        }
        self.finish(device, false, done)
    }
}

/// Segment record writes start past the segment header.
fn is_record_write(operation: &Operation) -> bool {
    matches!(operation.unprotected(), Operation::Write { offset, .. } if *offset >= 4096)
}

/// The removal of a directory.
fn is_removal(operation: &Operation) -> bool {
    matches!(operation.unprotected(), Operation::RemoveDirectory { .. })
}

/// A record write that starts a journal entry.
fn is_entry_write(operation: &Operation) -> bool {
    is_record_write(operation)
        && matches!(operation.unprotected(), Operation::Write { data, .. }
            if data.parts().first().is_some_and(|bytes| bytes.starts_with(b"OZJE")))
}

impl StorageOwner for Storage {
    fn drain(&self) {
        self.stop();
        futures::executor::block_on(self.done.acquire())
            .unwrap()
            .forget();
    }
}

impl Drop for Storage {
    fn drop(&mut self) {
        self.stop();
    }
}

/// Run the future of `work` on the new thread `name`. Its work is then a
/// runnable thread, which simulated time waits for, and no other work of the
/// caller's thread can starve it. The handle resolves on the caller's runtime.
fn on_own_thread<F: std::future::Future<Output = Image>>(
    name: &str,
    work: impl FnOnce() -> F + Send + 'static,
) -> tokio::task::JoinHandle<Image> {
    let (send, receive) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name(name.into())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            let _ = send.send(runtime.block_on(work()));
        })
        .unwrap();
    tokio::spawn(async move { receive.await.unwrap() })
}

/// Execution and delivery alternate. Reversed schedules deliver newer jobs
/// first; awaiting one partition cannot prevent another from submitting work.
/// An idle pump waits for a submission or an external control change.
pub fn pump(
    mut device: Controller,
    reverse: bool,
) -> (Storage, Arc<Control>, tokio::task::JoinHandle<Image>) {
    let control = Arc::new(Control::default());
    let storage = Storage {
        control: control.clone(),
        done: Arc::new(tokio::sync::Semaphore::new(0)),
    };
    let done = storage.done.clone();
    let scheduling = control.clone();
    // As a device has its own hardware.
    let task = on_own_thread("ozzy-sim-pump", move || async move {
        let mut drain = None;
        let (mut free, mut limit) = (None, None);
        loop {
            // Clear before inspecting controls; a later change marks again.
            scheduling.wake.drain(|| ());
            let crash = scheduling.crash.swap(0, Ordering::AcqRel);
            if crash != 0 {
                return scheduling.finish(device, crash == 2, &done);
            }
            if scheduling.space_changed.swap(false, Ordering::AcqRel) {
                let bytes = scheduling.free_space.load(Ordering::Acquire);
                free = (bytes != usize::MAX).then_some(bytes);
                limit = None;
                device.limit_space(None);
            }
            if let Some(free) = free {
                let left = device.image().used_space() + free;
                let alone = scheduling.alone.load(Ordering::Acquire);
                if limit.is_none_or(|limit| left < limit && !alone) {
                    limit = Some(left);
                    device.limit_space(limit);
                }
            }
            for (path, offset) in scheduling.damage.lock().unwrap().drain(..) {
                device.damage(&path, offset).unwrap();
            }
            if scheduling.stop.load(Ordering::Acquire) && drain.is_none() {
                drain = Some(Box::pin(device.begin_shutdown().unwrap().wait()));
            }
            if let Some(reply) = scheduling.snapshot.lock().unwrap().pending.take() {
                let _ = reply.send(device.image().clone());
            }
            let progressed = scheduling.schedule(&mut device, reverse, drain.is_some());
            let drained = if let Some(drain) = drain.as_mut() {
                futures::poll!(drain.as_mut()).is_ready()
            } else {
                false
            };
            if drained {
                return scheduling.finish_drained(device, &done);
            }
            if progressed {
                tokio::task::yield_now().await;
            } else {
                // Physical drain only advances through this pump's execution.
                tokio::select! {
                    () = device.submitted() => {}
                    () = scheduling.wake.ready() => {}
                }
            }
        }
    });
    (storage, control, task)
}

/// Default media bounds for short integration and simulator schedules.
pub const IMAGE_LIMITS: ImageLimits = ImageLimits {
    nodes: 4096,
    directory_entries: 16384,
    file_bytes: 16 * 1024 * 1024,
    total_bytes: 384 * 1024 * 1024,
};

/// One bounded production file controller with an explicitly supplied image.
pub fn device(
    checked: &CheckedConfig,
    shards: usize,
    image: Image,
    limits: ImageLimits,
) -> (Controller, Vec<Client>) {
    assert_eq!(checked.plan.controllers.len(), 1);
    let workers = &checked.plan.controllers[0].workers;
    Controller::new(
        Config {
            limits: Limits {
                shards,
                data: Quota {
                    operations: workers.queued_jobs,
                    bytes: workers.queued_bytes as usize,
                },
                progress: Quota {
                    operations: workers.progress_jobs,
                    bytes: workers.progress_bytes as usize,
                },
            },
            handles: workers.open_handles,
            image: limits,
            trace_events: 2_000_000,
        },
        image,
    )
    .unwrap()
}

/// Format broker partitions in the memory image through production journal jobs.
pub async fn provision(checked: &CheckedConfig, local: &BrokerIdentity, reverse: bool) -> Image {
    Box::pin(provision_sized(checked, local, reverse, IMAGE_LIMITS)).await
}

/// Format partitions in a memory image with explicit media bounds. That takes
/// many device jobs, one after another. A test on manual broker time holds its
/// own thread back while any other one works, so formatting has another thread.
pub async fn provision_sized(
    checked: &CheckedConfig,
    local: &BrokerIdentity,
    reverse: bool,
    limits: ImageLimits,
) -> Image {
    let (checked, local) = (checked.clone(), local.clone());
    let format =
        move || async move { Box::pin(format_sized(&checked, &local, reverse, limits)).await };
    on_own_thread("ozzy-sim-format", format).await.unwrap()
}

async fn format_sized(
    checked: &CheckedConfig,
    local: &BrokerIdentity,
    reverse: bool,
    limits: ImageLimits,
) -> Image {
    let plan = JournalPlan::from_trusted_deployment(checked, local).unwrap();
    let (controller, mut clients) = device(checked, 1, Image::default(), limits);
    let (storage, _, task) = pump(controller, reverse);
    let io = Local::new(clients.pop().unwrap());
    for partition in plan.partitions {
        let parent = partition.placement.directory.parent().unwrap();
        let mut path = std::path::PathBuf::from("/");
        for component in parent.components().skip(1) {
            path.push(component);
            match io
                .execute(
                    Class::Progress,
                    Operation::CreateDirectory { path: path.clone() },
                )
                .await
            {
                Ok(_) => {}
                Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                Err(error) => panic!("virtual directory {}: {error}", path.display()),
            }
            sync_directory(&io, path.parent().unwrap()).await;
        }
        let opened = Box::pin(partition.format(io.clone(), JournalGeneration(1)))
            .await
            .unwrap();
        opened.journal.shutdown().await.unwrap();
    }
    drop(io);
    storage.stop();
    task.await.unwrap()
}

async fn sync_directory(io: &Local, path: &std::path::Path) {
    let opened = io
        .execute(
            Class::Progress,
            Operation::OpenDirectory {
                path: path.to_owned(),
            },
        )
        .await
        .unwrap();
    let ozzy_io::Outcome::Opened(handle) = &*opened else {
        panic!("directory open returned no handle");
    };
    let handle = handle.clone();
    drop(opened);
    io.execute(
        Class::Progress,
        Operation::Sync {
            handle: handle.clone(),
            mode: ozzy_io::SyncMode::All,
        },
    )
    .await
    .unwrap();
    io.execute(Class::Progress, Operation::Close { handle })
        .await
        .unwrap();
}

/// Start the real brokers on the runtime context with controlled memory storage.
pub async fn start_brokers(
    runtime: &WriterRuntime,
    deployment: Vec<(CheckedConfig, BrokerIdentity)>,
    reverse: bool,
) -> Vec<Broker> {
    Box::pin(start_controlled(runtime, deployment, reverse))
        .await
        .0
}

/// Start brokers and retain their external storage fault controls.
pub async fn start_controlled(
    runtime: &WriterRuntime,
    deployment: Vec<(CheckedConfig, BrokerIdentity)>,
    reverse: bool,
) -> (Vec<Broker>, Vec<Arc<Control>>) {
    let (brokers, controls, _) = start_images(runtime.context().clone(), deployment, reverse).await;
    (brokers, controls)
}

/// Start brokers, fault controls, and tasks yielding their shutdown images.
pub async fn start_images(
    context: impl Into<ServingContext>,
    deployment: Vec<(CheckedConfig, BrokerIdentity)>,
    reverse: bool,
) -> (
    Vec<Broker>,
    Vec<Arc<Control>>,
    Vec<tokio::task::JoinHandle<Image>>,
) {
    start_images_sized(context, deployment, reverse, IMAGE_LIMITS).await
}

/// Start the same broker/storage pipeline with explicit bounded media capacity.
pub async fn start_images_sized(
    context: impl Into<ServingContext>,
    deployment: Vec<(CheckedConfig, BrokerIdentity)>,
    reverse: bool,
    limits: ImageLimits,
) -> (
    Vec<Broker>,
    Vec<Arc<Control>>,
    Vec<tokio::task::JoinHandle<Image>>,
) {
    let context = context.into();
    let contexts = deployment.iter().map(|_| context.clone()).collect();
    start_each(contexts, deployment, (reverse, limits), None).await
}

/// Start each broker on its own context, so each can have its own wall clock.
/// The device of broker `full.0` has `full.1` bytes left.
pub(crate) async fn start_each(
    contexts: Vec<ServingContext>,
    deployment: Vec<(CheckedConfig, BrokerIdentity)>,
    (reverse, limits): (bool, ImageLimits),
    full: Option<(usize, usize)>,
) -> (
    Vec<Broker>,
    Vec<Arc<Control>>,
    Vec<tokio::task::JoinHandle<Image>>,
) {
    let mut brokers = Vec::new();
    let mut controls = Vec::new();
    let mut images = Vec::new();
    for (index, (context, (checked, local))) in contexts.into_iter().zip(deployment).enumerate() {
        let name = checked.plan.name.clone();
        let image = tokio::time::timeout(
            Duration::from_secs(5),
            Box::pin(provision_sized(&checked, &local, reverse, limits)),
        )
        .await
        .unwrap_or_else(|_| panic!("virtual provision stalled: {name}"));
        let (broker, control, task) = start_image(
            context,
            checked,
            local,
            Memory {
                image,
                limits,
                reverse,
                free_space: full
                    .filter(|(full, _)| *full == index)
                    .map(|(_, free)| free),
                alone: false,
                hold_removals: false,
            },
        )
        .await;
        brokers.push(broker);
        controls.push(control);
        images.push(task);
    }
    (brokers, controls, images)
}

/// The memory device one broker starts on.
#[derive(Debug)]
pub struct Memory {
    /// Image the device boots from.
    pub image: Image,
    /// Bounds on dirty and durable media.
    pub limits: ImageLimits,
    /// Whether the pump delivers newer jobs first.
    pub reverse: bool,
    /// Bytes left on the device when the broker starts, if not all of them.
    /// [`Control::limit_free_space`] changes that later.
    pub free_space: Option<usize>,
    /// Whether the broker starts with [`Control::keep_freed_space`] on.
    pub alone: bool,
    /// Whether the broker starts with [`Control::hold_removals`] on.
    pub hold_removals: bool,
}

impl Memory {
    /// An image under the default test media bounds.
    pub fn new(image: Image, reverse: bool) -> Self {
        Self {
            image,
            limits: IMAGE_LIMITS,
            reverse,
            free_space: None,
            alone: false,
            hold_removals: false,
        }
    }
}

/// Restart one broker from an image under ordinary startup selection.
pub async fn start_image(
    context: impl Into<ServingContext>,
    checked: CheckedConfig,
    local: BrokerIdentity,
    memory: Memory,
) -> (Broker, Arc<Control>, tokio::task::JoinHandle<Image>) {
    start_image_selected(context, checked, local, &[], memory).await
}

/// Restart one broker with explicit production recovery selections.
pub async fn start_image_selected(
    context: impl Into<ServingContext>,
    checked: CheckedConfig,
    local: BrokerIdentity,
    selections: &[ozzy_broker::RecoverySelection],
    memory: Memory,
) -> (Broker, Arc<Control>, tokio::task::JoinHandle<Image>) {
    let name = checked.plan.name.clone();
    tokio::time::timeout(
        Duration::from_secs(5),
        Box::pin(start_image_sized(
            context, checked, local, selections, memory,
        )),
    )
    .await
    .unwrap_or_else(|_| panic!("virtual startup stalled: {name}"))
    .unwrap()
}

/// Start one broker over a memory image with explicit media bounds.
pub async fn start_image_sized(
    context: impl Into<ServingContext>,
    checked: CheckedConfig,
    local: BrokerIdentity,
    selections: &[ozzy_broker::RecoverySelection],
    memory: Memory,
) -> Result<(Broker, Arc<Control>, tokio::task::JoinHandle<Image>), ozzy_broker::StartupError> {
    let started = try_start_image(context, checked, local, selections, memory);
    let (broker, control, task) = Box::pin(started).await;
    Ok((broker?, control, task))
}

/// As [`start_image_sized`]. The task yields the image also of a broker that
/// refused to start.
pub(crate) async fn try_start_image(
    context: impl Into<ServingContext>,
    checked: CheckedConfig,
    local: BrokerIdentity,
    selections: &[ozzy_broker::RecoverySelection],
    memory: Memory,
) -> (
    Result<Broker, ozzy_broker::StartupError>,
    Arc<Control>,
    tokio::task::JoinHandle<Image>,
) {
    let (controller, clients) = device(
        &checked,
        checked.plan.shards.len(),
        memory.image,
        memory.limits,
    );
    let lanes = checked
        .plan
        .shards
        .iter()
        .zip(clients)
        .map(|(shard, client)| ShardIo {
            shard: shard.id,
            controller: checked.plan.controllers[0].name.clone(),
            client,
        })
        .collect();
    let (owner, control, task) = pump(controller, memory.reverse);
    control.keep_freed_space(memory.alone);
    control.limit_free_space(memory.free_space);
    control.hold_removals(memory.hold_removals);
    let storage = ozzy_broker::ShardStorage { lanes, owner };
    let broker =
        Broker::start_trusted_with_storage(checked, local, selections, context, storage).await;
    (broker, control, task)
}
