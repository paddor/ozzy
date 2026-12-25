//! Broker restarts: what survives one, and what the copies then do.

use super::Sim;
use crate::{
    broker::{Start, session},
    network::BROKERS,
};
use ozzy_io::simulation::Image;

/// What survives a broker restart.
#[derive(Debug)]
pub(super) enum Loss {
    /// Only the process dies; the disk cache survives.
    Process,
    /// Power fails; what reached media survives.
    Power,
    /// What an earlier `Disk::snapshot` held survives.
    Rewind(Image),
    /// Everything: the broker stops in order.
    Nothing,
    /// The process dies, and an operator distrusts the stores it left.
    Trust,
    /// Only the host survives.
    Stores,
}

/// How often copies recovered, and leaders could resume.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Recoveries {
    /// Copies whose store was lost or distrusted.
    pub lost: u64,
    /// Copies that recovered and vote again, also after they fell behind
    /// the retained history.
    pub rebuilt: u64,
    /// Leaders that stopped in order and may resume their view.
    pub resumable: u64,
}

impl Sim {
    /// `broker` stops and restarts over what `loss` left of its disk, cut off
    /// from both peers, which drop their links to it.
    pub(super) fn crash(&mut self, broker: usize, tick: u64, loss: Loss) -> Result<(), String> {
        self.network.crash(broker);
        self.restart(broker, &[], tick, loss)
    }

    /// `broker` stops and restarts over what `loss` left of its disk. Its
    /// peers drop their links to it, except those in `stopped`, which wait
    /// for their own restart; the new process has none.
    pub(super) fn restart(
        &mut self,
        broker: usize,
        stopped: &[usize],
        tick: u64,
        loss: Loss,
    ) -> Result<(), String> {
        let now = self.clock.now();
        for peer in (0..BROKERS).filter(|peer| *peer != broker) {
            if !stopped.contains(&peer) {
                let session = session(peer, broker, self.epoch(peer, broker));
                self.brokers[peer].disconnect(broker, session, now)?;
            }
            self.connected[peer][broker] = false;
            self.connected[broker][peer] = false;
        }
        let start = match loss {
            Loss::Process | Loss::Power | Loss::Rewind(_) => Start::Open,
            Loss::Nothing => Start::Clean,
            Loss::Trust => Start::Quarantine,
            Loss::Stores => Start::Replace,
        };
        let old = self.brokers.remove(broker);
        let (restarted, lanes) = old.restart(
            start,
            |disk| match loss {
                Loss::Process | Loss::Nothing | Loss::Trust => disk.process_crash(),
                Loss::Power => disk.power_loss(),
                Loss::Rewind(snapshot) => disk.rewind(snapshot),
                Loss::Stores => disk.lost(),
            },
            self.options.clients,
            self.options.shape(broker),
        )?;
        self.recoveries.resumable += restarted.resumable as u64;
        if matches!(start, Start::Replace | Start::Quarantine) {
            self.recoveries.lost += self.options.partitions as u64;
        }
        self.brokers.insert(broker, restarted);
        self.workload.restarted(broker, lanes, tick);
        for (group, checker) in self.checkers.iter_mut().enumerate() {
            checker.restarted(broker);
            if self.brokers[broker].recovers(group) {
                checker.recovering(broker);
            }
        }
        Ok(())
    }

    /// Every broker loses power at the same instant and restarts. Their
    /// links come back at once.
    pub(super) fn crash_all(&mut self, tick: u64) -> Result<(), String> {
        self.power_loss = Some((tick, None));
        let mut snapshots = self.snapshots.take().map(Vec::into_iter);
        for broker in 0..BROKERS {
            let loss = snapshots
                .as_mut()
                .and_then(Iterator::next)
                .map_or(Loss::Power, Loss::Rewind);
            self.crash(broker, tick, loss)?;
        }
        self.network.drop_all();
        self.network.rejoin();
        for left in 0..BROKERS {
            for right in left + 1..BROKERS {
                self.connect(left, right)?;
            }
        }
        Ok(())
    }

    /// Whether any copy recovers.
    pub(super) fn recovering(&self) -> bool {
        (0..self.options.partitions)
            .any(|group| self.brokers.iter().any(|broker| broker.recovers(group)))
    }

    /// Whether two copies of a partition recover, so nothing brings it
    /// back. Only retention gets there: it passes a copy that was away and has
    /// to lead, while another one had lost its store.
    pub(super) fn stranded(&self) -> bool {
        let copies = |group| {
            let recovers = self.brokers.iter().filter(|broker| broker.recovers(group));
            recovers.count()
        };
        self.options.retention && (0..self.options.partitions).any(|group| copies(group) >= 2)
    }
}
