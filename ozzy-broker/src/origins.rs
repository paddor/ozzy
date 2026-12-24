//! The durable record of the stores behind each broker peer.
//!
//! It lives beside the volume marker of the broker's first device. The
//! dispatcher adds a peer to it before the first link to that peer, and
//! refuses any later link under another origin, unless the peer announces
//! that it replaces lost stores.

use std::{
    collections::BTreeMap,
    io,
    path::PathBuf,
    sync::{Arc, Mutex},
};

use ozzy_config::{BrokerIdentity, PeerRecord};
use ozzy_proto::{NodeId, handshake::StoreReplacement};
use ozzy_runtime::frontend::Service;
use uuid::Uuid;

use crate::{CheckedConfig, StartupError, files, io_error, provisioning};

const RECORD: &str = "OZZY_PEERS";
const MAX_RECORD_BYTES: u64 = 64 * 1024;

/// Whether this broker's first device holds a record of its peers: it
/// linked them, so it served.
pub(crate) fn recorded(checked: &CheckedConfig) -> Result<bool, StartupError> {
    match checked.first_device_root()? {
        Some(root) => files::exists(&root.join(RECORD)),
        None => Ok(false),
    }
}

/// This broker's store origin and what it recorded of its peers.
#[derive(Clone, Debug)]
pub(crate) struct PeerOrigins {
    local: u128,
    /// Which stores were lost, while this broker replaces them.
    lost: Option<StoreReplacement>,
    /// The brokers of the deployment by name.
    names: Vec<(NodeId, String)>,
    path: PathBuf,
    record: Arc<Mutex<PeerRecord>>,
}

impl PeerOrigins {
    /// Read the record of a broker with peers; an absent one is empty. A
    /// damaged record fails: it may have named a peer that must be refused.
    pub(crate) fn load(
        checked: &CheckedConfig,
        local: &BrokerIdentity,
    ) -> Result<Option<Self>, StartupError> {
        if checked.identity.brokers.len() < 2 {
            return Ok(None);
        }
        let Some(root) = checked.first_device_root()? else {
            return Ok(None);
        };
        let path = root.join(RECORD);
        let empty = PeerRecord {
            cluster: local.cluster,
            broker: local.broker,
            origins: BTreeMap::new(),
        };
        let record = if files::exists(&path)? {
            let text = provisioning::read_bounded(&path, MAX_RECORD_BYTES)?;
            let record = PeerRecord::decode(&text)?;
            if (record.cluster, record.broker) != (empty.cluster, empty.broker) {
                return Err(io_error(
                    path,
                    io::Error::new(io::ErrorKind::InvalidData, "peer record of another broker"),
                ));
            }
            record
        } else {
            empty
        };
        Ok(Some(Self {
            local: local.origin().as_u128(),
            lost: None,
            names: (checked.identity.brokers.iter())
                .map(|(name, id)| (NodeId::from_bytes(*id.as_bytes()), name.clone()))
                .collect(),
            path,
            record: Arc::new(Mutex::new(record)),
        }))
    }

    /// Say beside the local origin what this broker `lost`.
    pub(crate) const fn replacing(mut self, lost: Option<StoreReplacement>) -> Self {
        self.lost = lost;
        self
    }

    /// Name the local origin on `service` and check every broker peer's.
    pub(crate) fn install(&self, service: &mut Service) {
        let known: Vec<_> = ozzy_io::lock_unpoisoned(&self.record)
            .origins
            .iter()
            .map(|(peer, origin)| (NodeId::from_bytes(*peer.as_bytes()), origin.as_u128()))
            .collect();
        let origins = self.clone();
        let names = self.names.iter().cloned();
        service.install_origins(self.local, names, known, move |peer, origin| {
            origins.keep(peer, origin).is_ok()
        });
        if let Some(lost) = self.lost {
            service.announce_replacement(lost);
        }
    }

    /// Set the origin of `peer` in the record on disk. Blocks the caller, once
    /// per peer in the life of the local stores, and per replacement of it.
    fn keep(&self, peer: NodeId, origin: u128) -> Result<(), StartupError> {
        let mut record = ozzy_io::lock_unpoisoned(&self.record);
        let mut next = record.clone();
        next.origins
            .insert(Uuid::from_bytes(*peer.as_bytes()), Uuid::from_u128(origin));
        files::publish(&self.path, &next.encode()?, true)?;
        *record = next;
        Ok(())
    }
}
