//! Production cluster lifecycle and storage faults shared with the simulator.
use super::{
    Control, IMAGE_LIMITS, Memory, Sample, Shape, deployment_with_resources, provision_sized,
    start_each, start_image_selected,
};
use crate::client::Client;
use ozzy_broker::{Broker, CheckedConfig, RecoveryIntent, RecoverySelection, ServingContext};
use ozzy_config::{BrokerIdentity, DeploymentMode};
use ozzy_io::simulation::{Image, ImageLimits};
use ozzy_runtime::{
    SecretKey,
    replicated::{SdkClock, TopicReader, WriterRuntime},
};
use std::{path::PathBuf, sync::Arc, time::Duration};
use uuid::Uuid;
mod expansion;
mod quorum;

/// What `Cluster::start` sets up beyond the deployment.
#[derive(Debug, Default)]
struct Setup {
    /// Held-record bounds `(window, active)` replacing the defaults.
    held: Option<(usize, usize)>,
    /// A broker cut off from both peers from the start.
    isolated: Option<usize>,
    /// The brokers' secret keys, in the order of their names. Without them
    /// the brokers believe every node ID.
    keys: Vec<SecretKey>,
    /// A broker and the bytes left on its device from the start.
    full: Option<(usize, usize)>,
}

/// A broker's persistent identity.
fn node(config: &CheckedConfig) -> ozzy_proto::NodeId {
    ozzy_proto::NodeId::from_bytes(*config.identity.brokers[&config.plan.name].as_bytes())
}

/// A new broker context on `runtime`: on manual broker time with `clock`,
/// and with held-record bounds `held` in place of the defaults.
fn fresh_context(
    runtime: &WriterRuntime,
    clock: Option<&SdkClock>,
    held: Option<(usize, usize)>,
) -> ServingContext {
    let omq = runtime.context().clone();
    let context = clock.map_or_else(
        || ServingContext::from(omq.clone()),
        |clock| ServingContext::simulated(omq.clone(), clock.clone(), 1_000_000),
    );
    // Inproc carries no proof of a key.
    let context = context.believing_node_ids();
    match held {
        Some((window, active)) => context.with_held_bounds(window, active),
        None => context,
    }
}

/// Sustained real-broker cluster shared by integration tests and overnight runs.
#[derive(Debug)]
pub struct Cluster {
    /// OMQ context used by brokers and SDKs.
    pub runtime: WriterRuntime,
    /// Validated placement and persistent broker identities.
    pub configs: Vec<(CheckedConfig, BrokerIdentity)>,
    /// Live production broker instances.
    pub brokers: Vec<Broker>,
    /// Bounded memory-storage fault controls.
    pub controls: Vec<Arc<Control>>,
    /// Tasks yielding memory images after physical drain.
    pub images: Vec<tokio::task::JoinHandle<Image>>,
    mode: DeploymentMode,
    /// Each broker's context, so one wall clock can go wrong alone.
    contexts: Vec<ServingContext>,
    /// Manual broker time, when the brokers run on it.
    clock: Option<SdkClock>,
    /// Held-record bounds `(window, active)` replacing the defaults.
    held: Option<(usize, usize)>,
    retired_physical_events: u64,
    memory_limits: ImageLimits,
    stopped: std::collections::BTreeMap<usize, Arc<Control>>,
    /// Number of injected torn-write faults.
    pub faults: usize,
}

/// Four partitions of `orders` with rolling retention, and what `configure`
/// changes.
fn deployment(
    mode: DeploymentMode,
    configure: impl FnOnce(&mut ozzy_config::Deployment),
) -> Vec<(CheckedConfig, BrokerIdentity)> {
    let root = PathBuf::from(format!("/ozzy-churn-{}", Uuid::now_v7()));
    let shape = Shape {
        mode,
        partitions: 4,
    };
    deployment_with_resources(&root, shape, &crate::broker::host(), |config| {
        config.topics.get_mut("orders").unwrap().retention = ozzy_config::TopicRetention {
            max_age_secs: Some(120),
            max_bytes: Some(2 * 1024 * 1024),
        };
        configure(config);
    })
}

/// The recovery `intent` chooses for the partitions of `checked`'s broker, by
/// their directories.
fn selections(
    checked: &CheckedConfig,
    intent: impl Fn(&std::path::Path) -> Option<RecoveryIntent>,
) -> Vec<RecoverySelection> {
    (checked.plan.partitions.iter())
        .filter_map(|partition| {
            Some(RecoverySelection {
                topic: partition.topic.clone(),
                partition: partition.partition,
                intent: intent(&partition.directory)?,
            })
        })
        .collect()
}

/// Whether a stop interrupted the recovery of the partition in `directory`.
fn interrupted(image: &Image, directory: &std::path::Path) -> bool {
    let configuration = image.bytes(&directory.join("CONFIGURATION"), false);
    configuration.is_ok_and(|bytes| bytes.starts_with(b"OZYRECOV"))
}

impl Cluster {
    /// Start a bounded four-partition cluster with rolling retention.
    pub async fn new(mode: DeploymentMode) -> Self {
        Self::configured(mode, None, |_| {}).await
    }

    /// Configure the shared deployment and optionally step broker time manually.
    pub async fn configured(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        Self::configured_sized(mode, clock, IMAGE_LIMITS, configure).await
    }

    /// Configure media bounds without changing broker execution or fault controls.
    pub async fn configured_sized(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        memory_limits: ImageLimits,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        Self::start(mode, clock, memory_limits, Setup::default(), configure).await
    }

    /// Start with broker `index` cut off from both peers, as one that boots
    /// after the others or behind a partition would. `isolate(index, false)`
    /// heals it.
    pub async fn configured_isolated(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        index: usize,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let setup = Setup {
            isolated: Some(index),
            ..Setup::default()
        };
        Self::start(mode, clock, IMAGE_LIMITS, setup, configure).await
    }

    /// Start with only `free` bytes left on the device of broker `index`,
    /// after its configured partitions were formatted.
    pub async fn configured_full(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        (index, free): (usize, usize),
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let setup = Setup {
            full: Some((index, free)),
            ..Setup::default()
        };
        Self::start(mode, clock, IMAGE_LIMITS, setup, configure).await
    }

    /// Start brokers that hold `keys`, in the order of their names, and have
    /// every peer prove its own. `configure` names their public keys and
    /// picks endpoints that encrypt.
    pub(super) async fn configured_keyed(
        mode: DeploymentMode,
        memory_limits: ImageLimits,
        keys: Vec<SecretKey>,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let setup = Setup {
            keys,
            ..Setup::default()
        };
        Self::start(mode, None, memory_limits, setup, configure).await
    }

    /// Keep `window` sealed held rows loaded and roll a segment early at
    /// `active` held rows in every broker, across restarts.
    pub async fn configured_held(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        (window, active): (usize, usize),
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let setup = Setup {
            held: Some((window, active)),
            ..Setup::default()
        };
        Self::start(mode, clock, IMAGE_LIMITS, setup, configure).await
    }

    /// Start the brokers of `sample` on what it holds, as `serve` does.
    pub async fn from_sample(
        sample: &Sample,
        clock: Option<SdkClock>,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let mode = sample.mode();
        let deployment = deployment(mode, configure);
        let (configs, images) = sample.open(deployment, IMAGE_LIMITS);
        let setup = Setup::default();
        let mut cluster = Self::unstarted(mode, clock, IMAGE_LIMITS, setup, configs);
        for (index, image) in images.into_iter().enumerate() {
            cluster.restore_clean(index, image).await;
        }
        cluster
    }

    /// Stop every broker and take what they leave on their devices.
    pub async fn into_sample(mut self) -> Sample {
        let mut images = Vec::new();
        for index in (0..self.brokers.len()).rev() {
            images.insert(0, self.stop(index).await);
        }
        Sample::take(&self.configs, &images)
    }

    async fn start(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        memory_limits: ImageLimits,
        setup: Setup,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Self {
        let full = setup.full;
        let configs = deployment(mode, configure);
        let mut cluster = Self::unstarted(mode, clock, memory_limits, setup, configs);
        (cluster.brokers, cluster.controls, cluster.images) = start_each(
            cluster.contexts.clone(),
            cluster.configs.clone(),
            (true, memory_limits),
            full,
        )
        .await;
        cluster
    }

    /// The cluster before any broker runs.
    fn unstarted(
        mode: DeploymentMode,
        clock: Option<SdkClock>,
        memory_limits: ImageLimits,
        setup: Setup,
        configs: Vec<(CheckedConfig, BrokerIdentity)>,
    ) -> Self {
        let held = setup.held;
        let runtime = WriterRuntime::new().unwrap();
        let context = || fresh_context(&runtime, clock.as_ref(), held);
        let mut contexts: Vec<_> = configs.iter().map(|_| context()).collect();
        for (context, key) in contexts.iter_mut().zip(setup.keys) {
            *context = context.clone().with_key(key);
        }
        if let Some(index) = setup.isolated {
            for other in (0..configs.len()).filter(|&other| other != index) {
                contexts[index].cut_peer(node(&configs[other].0), true);
                contexts[other].cut_peer(node(&configs[index].0), true);
            }
        }
        Self {
            runtime,
            configs,
            brokers: Vec::new(),
            controls: Vec::new(),
            images: Vec::new(),
            mode,
            contexts,
            clock,
            held,
            retired_physical_events: 0,
            memory_limits,
            stopped: std::collections::BTreeMap::new(),
            faults: 0,
        }
    }

    /// Step one broker's manual wall clock, stopped or running, as a broken or
    /// repaired host clock would. It reads `epoch_millis` at manual time zero.
    pub fn set_wall_clock(&self, index: usize, epoch_millis: u64) {
        self.contexts[index].set_epoch_millis(epoch_millis);
    }

    /// Stop brokers `a` and `b` hearing each other, as a network partition
    /// between them would, or with `cut` false heal it. Client links stay up,
    /// and a cut outlasts restarts.
    pub fn cut(&self, a: usize, b: usize, cut: bool) {
        self.cut_one_way(a, b, cut);
        self.cut_one_way(b, a, cut);
    }

    /// Drop broker traffic from `from` to `to` only, or with `cut` false
    /// deliver it again. `from` still hears `to`.
    pub fn cut_one_way(&self, from: usize, to: usize, cut: bool) {
        self.contexts[to].cut_peer(self.node(from), cut);
    }

    /// Cut broker `index` from every other broker, or heal it.
    pub fn isolate(&self, index: usize, isolated: bool) {
        for other in (0..self.configs.len()).filter(|&other| other != index) {
            self.cut(index, other, isolated);
        }
    }

    /// Broker `index`'s persistent identity.
    pub fn node(&self, index: usize) -> ozzy_proto::NodeId {
        node(&self.configs[index].0)
    }

    /// Restore one stopped broker from its explicitly supplied memory image.
    pub async fn restore(&mut self, index: usize, image: Image) {
        let selections = self.recovering(index, &image);
        self.install(index, image, &selections).await;
    }

    /// As [`Self::restore`], with `free` bytes left on the device. Broker
    /// `index` stays stopped if it refuses to start.
    pub async fn restore_on_full_device(
        &mut self,
        index: usize,
        image: Image,
        free: usize,
    ) -> Result<(), ozzy_broker::StartupError> {
        let selections = self.recovering(index, &image);
        self.start_on_full_device(index, image, (free, false), &selections)
            .await
    }

    /// As [`Self::restore_on_full_device`], but only the recoveries that the
    /// stop interrupted go on. Every other partition votes.
    pub async fn resume_on_full_device(
        &mut self,
        index: usize,
        image: Image,
        free: usize,
    ) -> Result<(), ozzy_broker::StartupError> {
        let mut selections = self.recovering(index, &image);
        selections.retain(|selection| selection.intent == RecoveryIntent::ResumeFull);
        self.start_on_full_device(index, image, (free, false), &selections)
            .await
    }

    /// Cut the power of broker `index`, and start it on what it has on a device
    /// that is full and its own. It stays stopped if it refuses to start.
    pub async fn crash_on_full_device(
        &mut self,
        index: usize,
    ) -> Result<(), ozzy_broker::StartupError> {
        let image = self.kill(index, Some(true)).await;
        self.start_on_full_device(index, image, (0, true), &[])
            .await
    }

    /// Start with so many bytes free, on a device that may be the broker's
    /// `alone`.
    async fn start_on_full_device(
        &mut self,
        index: usize,
        image: Image,
        (free, alone): (usize, bool),
        selections: &[RecoverySelection],
    ) -> Result<(), ozzy_broker::StartupError> {
        let memory = Memory {
            free_space: Some(free),
            alone,
            ..self.memory(image)
        };
        let context = self.contexts[index].clone();
        let (checked, local) = self.configs[index].clone();
        let started = super::start_image_sized(context, checked, local, selections, memory).await?;
        self.installed(index, started);
        Ok(())
    }

    /// What recovers every configured partition of broker `index` that
    /// `image` holds.
    fn recovering(&self, index: usize, image: &Image) -> Vec<RecoverySelection> {
        if self.mode == DeploymentMode::Single {
            return vec![];
        }
        selections(&self.configs[index].0, |directory| {
            Some(if interrupted(image, directory) {
                RecoveryIntent::ResumeFull
            } else {
                RecoveryIntent::Quarantine
            })
        })
    }

    /// Restore an orderly stopped image through ordinary production startup.
    /// Exact journal/configuration eligibility checks still apply.
    pub async fn restore_clean(&mut self, index: usize, image: Image) {
        self.install(index, image, &[]).await;
    }

    /// As [`Self::restore_clean`]. A broker that refuses to start stays
    /// stopped, and leaves its error and image.
    pub async fn try_restore(
        &mut self,
        index: usize,
        image: Image,
    ) -> Result<(), Box<(ozzy_broker::StartupError, Image)>> {
        let context = self.contexts[index].clone();
        let (checked, local) = self.configs[index].clone();
        let memory = self.memory(image);
        let started = super::try_start_image(context, checked, local, &[], memory).await;
        let (broker, control, task) = started;
        match broker {
            Ok(broker) => {
                self.installed(index, (broker, control, task));
                Ok(())
            }
            Err(error) => Err(Box::new((error, task.await.unwrap()))),
        }
    }

    /// As [`Self::restore_clean`], on a device that holds removals from the
    /// start.
    pub async fn restore_holding_removals(&mut self, index: usize, image: Image) {
        let context = self.contexts[index].clone();
        let memory = Memory {
            hold_removals: true,
            ..self.memory(image)
        };
        self.install_on(index, memory, &[], context).await;
    }

    /// The device of a broker that starts again on `image`.
    fn memory(&self, image: Image) -> Memory {
        Memory {
            limits: self.memory_limits,
            ..Memory::new(image, true)
        }
    }

    async fn install(&mut self, index: usize, image: Image, selections: &[RecoverySelection]) {
        let context = self.contexts[index].clone();
        self.install_on(index, self.memory(image), selections, context)
            .await;
    }

    async fn install_on(
        &mut self,
        index: usize,
        memory: Memory,
        selections: &[RecoverySelection],
        context: ServingContext,
    ) {
        let (checked, local) = self.configs[index].clone();
        let started = start_image_selected(context, checked, local, selections, memory).await;
        self.installed(index, started);
    }

    fn installed(
        &mut self,
        index: usize,
        (broker, control, task): (Broker, Arc<Control>, tokio::task::JoinHandle<Image>),
    ) {
        self.brokers.insert(index, broker);
        self.controls.insert(index, control);
        self.images.insert(index, task);
        self.stopped.remove(&index);
    }

    /// Stop and restore one broker without discarding its dirty image.
    pub async fn restart(&mut self, index: usize) {
        let image = self.stop(index).await;
        self.restore(index, image).await;
    }

    /// Cut one live memory device, discard unobserved physical work, and restore
    /// its explicit crash image through the production recovery selection.
    pub async fn crash(&mut self, index: usize, power_loss: bool) {
        let image = self.kill(index, Some(power_loss)).await;
        self.restore(index, image).await;
    }

    /// Stop broker `index` whatever it says, after cutting its device with
    /// `Some`: with `true` as a power loss does.
    async fn kill(&mut self, index: usize, power_loss: Option<bool>) -> Image {
        if let Some(power_loss) = power_loss {
            self.controls[index].crash(power_loss);
        }
        // Device loss can first be observed during journal shutdown. It must
        // not prevent socket and worker cleanup or reactivate an old source.
        let _ = self.brokers.remove(index).shutdown().await;
        self.retire(index).await
    }

    /// Take the device control and image of a broker that shut down, and
    /// keep the control with the stopped ones.
    async fn retire(&mut self, index: usize) -> Image {
        let control = self.controls.remove(index);
        let image = self.images.remove(index).await.unwrap();
        self.retired_physical_events += control.physical_events();
        self.stopped.insert(index, control);
        image
    }

    /// Stop one broker and provision newly formatted stores for it.
    async fn stop_fresh(&mut self, index: usize) -> Image {
        self.stop(index).await;
        let (checked, local) = &self.configs[index];
        Box::pin(provision_sized(checked, local, true, self.memory_limits)).await
    }

    /// Stop one owner and retain its image. Remove higher indexes first when
    /// stopping several brokers, and restore them in increasing index order.
    pub async fn stop(&mut self, index: usize) -> Image {
        self.brokers.remove(index).shutdown().await.unwrap();
        self.retire(index).await
    }

    /// Stop one broker that does not get ready. Returns why, and what it has
    /// on its device.
    pub async fn stop_failed(&mut self, index: usize) -> (ozzy_broker::StartupError, Image) {
        let broker = self.brokers.remove(index);
        broker.ready().await.expect_err("the broker is ready");
        let error = broker.shutdown().await.expect_err("the broker stops well");
        (error, self.retire(index).await)
    }

    /// Replace one store with a newly formatted, nonvoting recovery target.
    pub async fn restart_fresh(&mut self, index: usize) {
        let image = self.stop_fresh(index).await;
        self.restore(index, image).await;
    }

    /// Where broker `index` keeps its copy of runtime log `id`.
    pub fn log_store(&self, index: usize, id: ozzy_proto::GroupId) -> PathBuf {
        let broker = self.configs[index].0.local_broker().unwrap();
        let device = broker.devices.values().next().unwrap();
        let label = Uuid::from_bytes(*id.as_bytes()).simple().to_string();
        device.root.join("logs").join(label)
    }

    /// Stop broker `index` cleanly and start it again as usual, but
    /// without the file or tree at `path`.
    pub async fn restart_without(&mut self, index: usize, path: &std::path::Path) {
        let image = self.stop(index).await;
        let checked = &self.configs[index].0;
        let image = super::lose(checked, image, self.memory_limits, path).await;
        self.restore_clean(index, image).await;
    }

    /// Stop broker `index` and start one in its place that lost every
    /// store and says so: on newly formatted stores, its configured
    /// partitions nonvoting, and every runtime log it is told to create a
    /// nonvoting copy.
    pub async fn replace(&mut self, index: usize) {
        let image = self.stop_fresh(index).await;
        let quarantined = |_: &std::path::Path| Some(RecoveryIntent::Quarantine);
        let selections = selections(&self.configs[index].0, quarantined);
        let context = self.contexts[index].clone().replacing();
        self.install_on(index, self.memory(image), &selections, context)
            .await;
    }

    /// Wait until every recovering partition has published its configuration.
    pub async fn wait_recovered(&self, index: usize) {
        if self.mode == DeploymentMode::Single {
            return;
        }
        live_many(
            &self.brokers,
            "publish recovered partition configurations",
            async {
                loop {
                    let image = self.controls[index].image().await;
                    if self.configs[index]
                        .0
                        .plan
                        .partitions
                        .iter()
                        .all(|partition| {
                            image
                                .bytes(&partition.directory.join("CONFIGURATION"), false)
                                .is_ok_and(|bytes| {
                                    ozzy_replication::ConfigurationRecord::decode(bytes).is_ok()
                                })
                        })
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            },
        )
        .await;
    }

    async fn torn_wave(&mut self, client: &mut Client, wave: usize) -> usize {
        let index = (wave / 6) % self.brokers.len();
        let failed = self.brokers.remove(index);
        self.controls[index].short_next_record_write(1 + wave % 127);
        let pending = live_many(
            &self.brokers,
            "admit during torn write",
            client.queue_varied(wave),
        )
        .await;
        let count = pending.len();
        assert!(
            live_many(&self.brokers, "observe torn-write fencing", failed.closed())
                .await
                .is_err()
        );
        assert!(failed.shutdown().await.is_err());
        let image = self.retire(index).await;
        live_many(
            &self.brokers,
            "confirm with torn writer fenced",
            client.confirm(pending),
        )
        .await;
        self.restore(index, image).await;
        // Do not remove another copy while this store still needs both original
        // donors. The next fault's confirmation will require a recovered voter.
        self.wait_recovered(index).await;
        self.faults += 1;
        count
    }

    /// Run varied records, fault one copy, and verify every live consumer record.
    pub async fn verify_wave(
        &mut self,
        client: &mut Client,
        reader: &mut TopicReader,
        wave: usize,
    ) -> usize {
        let positions = client.positions();
        let count = if wave % 6 == 2 && self.mode == DeploymentMode::Three {
            self.torn_wave(client, wave).await
        } else {
            if wave % 6 == 2 {
                let control = self.controls[0].clone();
                control.hold_record_writes(true);
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(50)).await;
                    control.hold_record_writes(false);
                });
            }
            let pending = live_many(
                &self.brokers,
                "admit memory churn",
                client.queue_varied(wave),
            )
            .await;
            let count = pending.len();
            live_many(
                &self.brokers,
                "confirm memory churn",
                client.confirm(pending),
            )
            .await;
            count
        };
        if wave % 6 == 2 {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        live_many(
            &self.brokers,
            "verify live memory churn",
            client.read(reader, positions),
        )
        .await;
        count
    }

    /// Join brokers and their bounded physical storage workers.
    pub async fn shutdown(self) {
        for broker in self.brokers {
            broker.shutdown().await.unwrap();
        }
        for image in self.images {
            image.await.unwrap();
        }
    }

    /// Physical events across current and previously stopped device owners.
    pub fn physical_events(&self) -> u64 {
        self.retired_physical_events
            + self
                .controls
                .iter()
                .map(|control| control.physical_events())
                .sum::<u64>()
    }

    /// Current and stopped physical owners paired with their stable config index.
    /// Stopped owners retain their final image if an interrupted fault loses progress.
    pub fn storage_controls(&self) -> Vec<(usize, &Arc<Control>)> {
        let mut live = self.controls.iter();
        (0..self.configs.len())
            .filter_map(|index| {
                self.stopped
                    .get(&index)
                    .or_else(|| live.next())
                    .map(|control| (index, control))
            })
            .collect()
    }
}

async fn live_many<T>(
    brokers: &[Broker],
    stage: &str,
    operation: impl std::future::Future<Output = T>,
) -> T {
    // The enclosing verified-progress watchdog bounds the complete boundary.
    // A separate stage deadline would reject bounded storage pauses and normal
    // election backoff before that watchdog expires.
    tokio::select! {
        result = operation => result,
        (result, broker, _) = futures::future::select_all(brokers.iter().map(|broker| Box::pin(broker.closed()))) => {
            panic!("broker {broker} exited during {stage}: {result:?}")
        },
    }
}
