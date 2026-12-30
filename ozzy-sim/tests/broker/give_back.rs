//! A broker that was away gets back the partitions it leads by default.

use super::clock::progress;
use super::handover::{admins, group, leader, move_leader, status};
use super::*;
use ozzy::admin::Admin;
use ozzy_proto::GroupId;
use ozzy_runtime::replicated::SdkClock;

/// Three brokers on `clock`, and how to ask them.
struct Fixture {
    clock: SdkClock,
    cluster: broker::Cluster,
    admins: Vec<Admin>,
    /// The partitions, each with the broker that leads it by default.
    partitions: Vec<(GroupId, usize)>,
}

impl Fixture {
    async fn new() -> Self {
        let clock = SdkClock::manual();
        let starting =
            broker::Cluster::configured(DeploymentMode::Three, Some(clock.clone()), |config| {
                for (name, broker) in &mut config.brokers {
                    broker.endpoints.admin = Some(format!("inproc://admin-{name}"));
                }
            });
        let cluster = progress(&clock, starting).await;
        let (admins, partitions) = progress(&clock, async {
            let admins = admins(&cluster).await;
            let mut partitions = Vec::new();
            let members = &cluster.configs[0].0.identity.topics["orders"].partitions;
            for (number, partition) in members.iter().enumerate() {
                // The first start ends the view that formatting left.
                let first = partition.members[1];
                let first = (0..3).find(|&at| cluster.node(at).as_bytes() == first.as_bytes());
                let group = group(&admins[0], number as u32).await;
                partitions.push((group, first.unwrap()));
            }
            (admins, partitions)
        })
        .await;
        Self {
            clock,
            cluster,
            admins,
            partitions,
        }
    }

    /// Who leads each partition.
    async fn leaders(&self) -> Vec<usize> {
        progress(&self.clock, async {
            let mut leaders = Vec::new();
            for &(group, _) in &self.partitions {
                leaders.push(leader(&self.cluster, &self.admins, group).await);
            }
            leaders
        })
        .await
    }

    fn by_default(&self) -> Vec<usize> {
        self.partitions.iter().map(|&(_, first)| first).collect()
    }

    /// Let `time` of the brokers pass.
    async fn pass(&self, time: Duration) {
        let until = self.clock.now() + time;
        progress(&self.clock, async {
            while self.clock.now() < until {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await;
    }

    async fn close(self) {
        let Self {
            clock,
            cluster,
            admins,
            ..
        } = self;
        progress(&clock, async {
            for admin in admins {
                admin.close().await;
            }
            cluster.shutdown().await;
        })
        .await;
    }
}

/// Not at once, since it may stop again, and then all of them.
#[tokio::test(flavor = "current_thread")]
async fn a_broker_leads_again_what_it_led_once_it_is_back_for_a_minute() {
    tokio::time::timeout(Duration::from_secs(60), async {
        let mut it = Fixture::new().await;
        assert_eq!(it.leaders().await, it.by_default());
        let clock = it.clock.clone();
        let image = progress(&clock, it.cluster.stop(1)).await;
        let away = it.admins.remove(1);
        progress(&clock, async {
            away.close().await;
            for &(group, first) in it.partitions.iter().filter(|&&(_, first)| first == 1) {
                let others = [&it.admins[0], &it.admins[1]];
                wait_for_another(&it.cluster, others, group, first).await;
            }
            // Its copies recover from the others, which ends every view.
            it.cluster.restore(1, image).await;
        })
        .await;
        let back = progress(&clock, admins(&it.cluster)).await;
        it.admins = back;

        it.pass(Duration::from_secs(50)).await;
        assert_ne!(it.leaders().await, it.by_default());
        let mut client = progress(
            &clock,
            Client::open_with_runtime(&it.cluster.configs[0].0, &it.cluster.runtime),
        )
        .await;
        let mut pending = progress(&clock, client.queue(0)).await;
        it.pass(Duration::from_secs(12)).await;
        pending.extend(progress(&clock, client.queue(1)).await);
        progress(&clock, client.confirm(pending)).await;
        assert_eq!(it.leaders().await, it.by_default());
        progress(&clock, client.replay()).await;
        progress(&clock, client.close()).await;
        it.close().await;
    })
    .await
    .expect("a broker that is back made no bounded progress");
}

/// Wait until a broker other than `gone` serves `group`.
async fn wait_for_another(
    cluster: &broker::Cluster,
    others: [&Admin; 2],
    group: GroupId,
    gone: usize,
) {
    loop {
        for admin in others {
            let status = status(admin, group).await;
            if status.ready && status.leader.is_some_and(|it| it != cluster.node(gone)) {
                return;
            }
        }
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

mod stress {
    use super::*;

    /// An operator has a reason to move a leader. It stays while no broker is lost.
    #[tokio::test(flavor = "current_thread")]
    async fn a_leader_that_an_operator_moved_stays_there() {
        tokio::time::timeout(Duration::from_secs(60), async {
            let it = Fixture::new().await;
            it.pass(Duration::from_secs(62)).await;
            let (group, first) = it.partitions[0];
            let to = (first + 1) % 3;
            let moving = move_leader(&it.cluster, &it.admins, group, to);
            progress(&it.clock, moving).await;
            it.pass(Duration::from_secs(62)).await;
            let mut leaders = it.by_default();
            leaders[0] = to;
            assert_eq!(it.leaders().await, leaders);
            it.close().await;
        })
        .await
        .expect("a moved leader made no bounded progress");
    }
}
