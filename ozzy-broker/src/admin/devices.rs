//! How much room the broker's devices have. The file system is asked on a
//! thread of its own: one that hangs costs an old answer, not the admin
//! endpoint.

use crate::{CheckedConfig, StartupError};
use ozzy_proto::admin::{DeviceRow, Space};
use std::{
    path::{Path, PathBuf},
    time::{Duration, Instant},
};
use tokio::task::JoinHandle;

/// How long an answer counts.
const FRESH: Duration = Duration::from_secs(5);
/// How long a request waits for the file systems.
const WAIT: Duration = Duration::from_millis(500);

/// The local broker's devices, and the room they had when last asked.
#[derive(Debug)]
pub(super) struct Devices {
    rows: Vec<DeviceRow>,
    measured: Option<Instant>,
    measuring: Option<JoinHandle<Vec<Option<Space>>>>,
}

impl Devices {
    pub(super) fn new(checked: &CheckedConfig) -> Result<Self, StartupError> {
        let shards = &checked.plan.shards;
        let row = |(name, device): (&String, &ozzy_config::Device)| DeviceRow {
            name: name.clone(),
            root: device.root.display().to_string(),
            shards: (shards.iter().filter(|shard| shard.device == *name))
                .map(|shard| shard.id)
                .collect(),
            space: None,
        };
        let devices = &checked.local_broker()?.devices;
        Ok(Self {
            rows: devices.iter().map(row).collect(),
            measured: None,
            measuring: None,
        })
    }

    /// Every device with its room. The room is as of the last answer while
    /// a file system does not give a new one.
    pub(super) async fn rows(&mut self) -> Vec<DeviceRow> {
        let fresh = self.measured.is_some_and(|at| at.elapsed() < FRESH);
        if !fresh {
            self.measure().await;
        }
        self.rows.clone()
    }

    async fn measure(&mut self) {
        // One that an earlier request did not wait for gets no more time.
        let wait = if self.measuring.is_some() {
            Duration::ZERO
        } else {
            WAIT
        };
        let measuring = self.measuring.get_or_insert_with(|| {
            let roots = self.rows.iter().map(|row| PathBuf::from(&row.root));
            let roots: Vec<_> = roots.collect();
            tokio::task::spawn_blocking(move || roots.iter().map(|root| space(root)).collect())
        });
        let Ok(measured) = tokio::time::timeout(wait, measuring).await else {
            return;
        };
        self.measuring = None;
        self.measured = Some(Instant::now());
        for (row, space) in self.rows.iter_mut().zip(measured.unwrap_or_default()) {
            row.space = space;
        }
    }
}

/// The room of the file system that holds `root`, if it can tell.
fn space(root: &Path) -> Option<Space> {
    let stat = rustix::fs::statvfs(root).ok()?;
    Some(Space {
        total: stat.f_blocks.saturating_mul(stat.f_frsize),
        available: stat.f_bavail.saturating_mul(stat.f_frsize),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn devices(root: &Path) -> Devices {
        Devices {
            rows: vec![DeviceRow {
                name: "ssd".into(),
                root: root.display().to_string(),
                shards: vec![0],
                space: None,
            }],
            measured: None,
            measuring: None,
        }
    }

    #[tokio::test]
    async fn a_device_has_the_room_of_its_file_system() {
        let root = tempfile::tempdir().unwrap();
        let rows = devices(root.path()).rows().await;
        let space = rows[0].space.unwrap();
        assert!(
            space.available <= space.total && space.total > 0,
            "{space:?}"
        );
        let missing = devices(&root.path().join("missing")).rows().await;
        assert_eq!(missing[0].space, None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_file_system_that_hangs_costs_an_old_answer() {
        let root = tempfile::tempdir().unwrap();
        let mut devices = devices(root.path());
        let before = devices.rows().await;
        assert!(before[0].space.is_some());
        let (release, held) = std::sync::mpsc::channel::<()>();
        devices.measured = None;
        devices.measuring = Some(tokio::task::spawn_blocking(move || {
            let _ = held.recv();
            vec![None]
        }));
        assert_eq!(devices.rows().await, before);
        drop(release);
        while devices.rows().await == before {
            tokio::task::yield_now().await;
        }
    }
}
