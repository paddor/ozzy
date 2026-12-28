//! Growing a single broker into the first of three.

use super::super::{Memory, expand_image, expansion, provision_sized, start_image_selected};
use super::{Cluster, fresh_context};
use ozzy_broker::{CheckedConfig, RecoveryIntent, RecoverySelection};
use ozzy_config::{BrokerIdentity, DeploymentMode};
use ozzy_io::simulation::Image;

impl Cluster {
    /// The configurations that expand this single broker into the source of
    /// three, with the expanded identity.
    pub fn expansion(&self) -> Vec<(CheckedConfig, BrokerIdentity)> {
        self.expansion_with(|_| {})
    }

    /// As `expansion`, of a deployment `configure` changes further.
    pub fn expansion_with(
        &self,
        configure: impl FnOnce(&mut ozzy_config::Deployment),
    ) -> Vec<(CheckedConfig, BrokerIdentity)> {
        let (single, local) = &self.configs[0];
        let resources = ozzy_config::HostResources {
            cpus: std::collections::BTreeMap::from([(0, Some(0))]),
            memory_nodes: [0].into(),
            memory_bytes: 16 << 30,
            linux_aio: true,
        };
        expansion(single, local, &resources, configure)
    }

    /// Stop the single broker, convert its stores as `ozzy expand` does, and
    /// start it as the source of three beside two newcomers.
    pub async fn expand(&mut self) {
        let configs = self.expansion();
        let image = self.stop(0).await;
        let image = self.expand_stores(&configs, image, None).await;
        self.start_expanded(configs, image).await;
    }

    /// Cut broker `index`'s device as `crash` does, then start it as `serve`
    /// does, selecting no recovery: the source restarts so.
    pub async fn crash_serve(&mut self, index: usize, power_loss: bool) {
        self.controls[index].crash(power_loss);
        let _ = self.brokers.remove(index).shutdown().await;
        let image = self.retire(index).await;
        self.restore_clean(index, image).await;
    }

    /// Stop newcomer `index`, cutting its device first with `power_loss`, and
    /// start it again as `serve` would: a partition whose recovery a stop
    /// interrupted resumes it, one that finished opens as usual.
    pub async fn restart_newcomer(&mut self, index: usize, power_loss: bool) {
        if power_loss {
            self.controls[index].crash(true);
        }
        let _ = self.brokers.remove(index).shutdown().await;
        let image = self.retire(index).await;
        let selections = unfinished(&self.configs[index].0, &image);
        self.install(index, image, &selections).await;
    }

    /// Stop both newcomers at once, cutting their devices first with
    /// `power_loss`, and start them again as `restart_newcomer` does.
    pub async fn restart_newcomers(&mut self, power_loss: bool) {
        let mut images = Vec::new();
        for index in [2, 1] {
            if power_loss {
                self.controls[index].crash(true);
            }
            let _ = self.brokers.remove(index).shutdown().await;
            images.push((index, self.retire(index).await));
        }
        for (index, image) in images.into_iter().rev() {
            let selections = unfinished(&self.configs[index].0, &image);
            self.install(index, image, &selections).await;
        }
    }

    /// Convert the first `stores` stores of the stopped single broker's
    /// `image`, or all of them with `None`.
    pub async fn expand_stores(
        &self,
        configs: &[(CheckedConfig, BrokerIdentity)],
        image: Image,
        stores: Option<usize>,
    ) -> Image {
        let single = &self.configs[0].0;
        let (three, local) = &configs[0];
        expand_image((single, three), local, image, self.memory_limits, stores).await
    }

    /// Start `configs` from the expanded source `image`: the source first,
    /// then two newcomers on new stores, each partition nonvoting until it
    /// holds the source's history. Their restarts stay newcomers.
    pub async fn start_expanded(
        &mut self,
        configs: Vec<(CheckedConfig, BrokerIdentity)>,
        image: Image,
    ) {
        self.start_expanded_cut(configs, image, false).await;
    }

    /// Start as `start_expanded` does, with the source cut off from both
    /// newcomers when `cut`. `isolate(0, false)` heals it.
    pub async fn start_expanded_cut(
        &mut self,
        configs: Vec<(CheckedConfig, BrokerIdentity)>,
        image: Image,
        cut: bool,
    ) {
        assert!(self.brokers.is_empty(), "stop the single broker first");
        self.mode = DeploymentMode::Three;
        self.contexts = (0..configs.len())
            .map(|index| {
                let context = fresh_context(&self.runtime, self.clock.as_ref(), self.held);
                if index == 0 {
                    context
                } else {
                    context.joining()
                }
            })
            .collect();
        self.configs = configs;
        if cut {
            self.isolate(0, true);
        }
        self.stopped.clear();
        let memory = |image| Memory {
            image,
            limits: self.memory_limits,
            reverse: true,
            free_space: None,
            alone: false,
            hold_removals: false,
        };
        let (checked, local) = self.configs[0].clone();
        let source =
            start_image_selected(self.contexts[0].clone(), checked, local, &[], memory(image));
        let (broker, control, task) = source.await;
        self.brokers.push(broker);
        self.controls.push(control);
        self.images.push(task);
        for index in 1..self.configs.len() {
            let (checked, local) = self.configs[index].clone();
            let image = Box::pin(provision_sized(&checked, &local, true, self.memory_limits)).await;
            let selections = quarantined(&checked);
            let context = self.contexts[index].clone();
            let (broker, control, task) =
                start_image_selected(context, checked, local, &selections, memory(image)).await;
            self.brokers.push(broker);
            self.controls.push(control);
            self.images.push(task);
        }
    }
}

/// The partitions of `checked`'s broker whose recovery a stop interrupted.
fn unfinished(checked: &CheckedConfig, image: &Image) -> Vec<RecoverySelection> {
    (checked.plan.partitions.iter())
        .filter(|partition| {
            image
                .bytes(&partition.directory.join("CONFIGURATION"), false)
                .is_ok_and(|bytes| bytes.starts_with(b"OZYRECOV"))
        })
        .map(|partition| RecoverySelection {
            topic: partition.topic.clone(),
            partition: partition.partition,
            intent: RecoveryIntent::Resume,
        })
        .collect()
}

/// Every partition of `checked`'s broker, its fresh store quarantined.
fn quarantined(checked: &CheckedConfig) -> Vec<RecoverySelection> {
    (checked.plan.partitions.iter())
        .map(|partition| RecoverySelection {
            topic: partition.topic.clone(),
            partition: partition.partition,
            intent: RecoveryIntent::Quarantine,
        })
        .collect()
}
