//! A broker whose stores were lost, on some devices or on all.
//!
//! Such a broker may have voted in any replicated log of its deployment,
//! and nothing on its new stores says in which. So it holds none as a
//! voter: every replicated partition without a store, and every runtime
//! log it is told to create, starts as a nonvoting copy and votes only
//! once it holds the log of the other two. A marker on the first device
//! keeps this up across restarts until the embedder ends it.
//!
//! The stores on the devices it did not lose go on voting. So the marker
//! names the origins the broker had with them since it began, and its peers
//! link it only if they know it under one of these. It says instead that
//! every store was lost once the local identity names new volumes for every
//! device: from then on none of the old disks is taken back.

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};

use ozzy_config::BrokerIdentity;
use ozzy_proto::handshake::{FormerOrigins, StoreReplacement};
use uuid::Uuid;

use crate::{
    CheckedConfig, JournalPlan, StartupError, failure, files, io_error, load_broker_identity,
    provision, provisioning, volumes,
};

const MARKER: &str = "OZZY_REPLACING";

/// What the marker of a broker that lost every store holds. Any other one
/// lists origins, one on each line.
const EVERY_STORE: &str = "replacing\n";

/// Most bytes of a marker: a hyphenated UUID and a newline for each origin.
const MARKER_BYTES: u64 = FormerOrigins::MAX as u64 * 37;

/// Whether this broker replaces a lost one, and the marker that says so.
/// Clones share one flag: the broker handle ends what its shards read.
#[derive(Clone, Debug, Default)]
pub(crate) struct Replacement {
    on: Arc<AtomicBool>,
    /// Which stores were lost, if it was on at the start.
    lost: Option<StoreReplacement>,
    marker: Option<PathBuf>,
}

fn marker(checked: &CheckedConfig) -> Result<Option<PathBuf>, StartupError> {
    Ok(checked.first_device_root()?.map(|root| root.join(MARKER)))
}

fn read(marker: &Path) -> Result<StoreReplacement, StartupError> {
    let text = provisioning::read_bounded(marker, MARKER_BYTES)?;
    if text == EVERY_STORE {
        return Ok(StoreReplacement::Whole);
    }
    let origins = text.lines().map(Uuid::try_parse).collect::<Result<_, _>>();
    let former = |origins: Vec<Uuid>| FormerOrigins::new(origins.iter().map(Uuid::as_u128));
    let former = origins.ok().and_then(former).ok_or_else(|| {
        let error = std::io::Error::new(std::io::ErrorKind::InvalidData, "damaged marker");
        io_error(marker, error)
    })?;
    Ok(StoreReplacement::Partial(former))
}

impl Replacement {
    /// A replacement without a marker, as a harness on its own storage
    /// declares one.
    pub(crate) fn declared() -> Self {
        Self {
            on: Arc::new(AtomicBool::new(true)),
            lost: Some(StoreReplacement::Whole),
            marker: None,
        }
    }

    /// Read the marker of this broker's first device.
    pub(crate) fn load(checked: &CheckedConfig) -> Result<Self, StartupError> {
        let marker = marker(checked)?;
        let lost = match &marker {
            Some(marker) if files::exists(marker)? => Some(read(marker)?),
            _ => None,
        };
        Ok(Self {
            on: Arc::new(AtomicBool::new(lost.is_some())),
            lost,
            marker,
        })
    }

    /// Say on the first device, durably, what the broker lost. Its root
    /// exists.
    pub(crate) fn begin(
        checked: &CheckedConfig,
        lost: StoreReplacement,
    ) -> Result<(), StartupError> {
        let Some(marker) = marker(checked)? else {
            return Err(failure("a replacement needs a device"));
        };
        let text = match lost {
            StoreReplacement::Whole => EVERY_STORE.into(),
            StoreReplacement::Partial(former) => former
                .iter()
                .flat_map(|origin| [Uuid::from_u128(origin).to_string(), "\n".into()])
                .collect::<String>(),
        };
        files::publish(&marker, &text, true)
    }

    /// Which stores were lost, by the marker at the start.
    pub(crate) const fn lost(&self) -> Option<StoreReplacement> {
        self.lost
    }

    /// What is lost once the broker with the stores of `origin` lost some
    /// more of them.
    fn extended(&self, origin: Uuid) -> Result<StoreReplacement, StartupError> {
        let origin = origin.as_u128();
        let former = match self.lost {
            Some(StoreReplacement::Whole) => return Ok(StoreReplacement::Whole),
            Some(lost) if lost.replaces(origin) => return Ok(lost),
            Some(StoreReplacement::Partial(former)) => Some(former),
            None => None,
        };
        let origins = former.iter().flat_map(FormerOrigins::iter).chain([origin]);
        let former = FormerOrigins::new(origins).ok_or_else(|| {
            failure(format!(
                "this broker lost devices {} times since it last held everything: empty every \
                 device, and name all of them with `--device` in one command",
                FormerOrigins::MAX
            ))
        })?;
        Ok(StoreReplacement::Partial(former))
    }

    pub(crate) fn on(&self) -> bool {
        // Relaxed: the flag orders nothing else. A creation that misses
        // the end only makes one more nonvoting copy.
        self.on.load(Ordering::Relaxed)
    }

    /// Remove the marker, durably, then stop making nonvoting copies.
    pub(crate) fn end(&self) -> Result<(), StartupError> {
        if let Some(marker) = &self.marker {
            files::remove_if_present(marker)?;
            files::sync_directory(crate::parent_directory(marker)?)?;
        }
        // Relaxed, as the load: only the marker must be gone first, and
        // this thread removed it.
        self.on.store(false, Ordering::Relaxed);
        Ok(())
    }
}

/// Make the broker of `checked` ready to serve although its stores on the
/// devices `lost`, some or all, are gone. It holds what they had as
/// nonvoting copies first, until a program that serves it ends the
/// replacement, once [`crate::Broker::replaced`] resolves.
///
/// The root of each lost device is an empty directory by now. Without a
/// local identity at `local_identity` every device has to be lost, and the
/// broker gets another identity, as [`crate::provision_replacement`] gives it
/// one. With it, the stores on the other devices stay as they are, and the
/// lost devices get new volumes: a lost disk that comes back is refused. A
/// call that was interrupted is finished by the next one. Returns the devices
/// that got a volume now. One among `lost` that already had one kept it.
///
/// # Errors
///
/// Fails when no other broker holds copies, when a device root is missing,
/// holds something else, or belongs to another identity, when a device not
/// among `lost` is empty or one among them has its stores, and on any
/// filesystem or formatting failure. Until all that is checked, it writes
/// nothing.
pub async fn replace_broker(
    checked: CheckedConfig,
    local_identity: &Path,
    lost: &[String],
) -> Result<Vec<String>, StartupError> {
    if checked.identity.brokers.len() < 2 {
        return Err(failure(
            "a single broker has no other to take its records from",
        ));
    }
    let unbound = volumes::unbound(&checked)?;
    check_lost(&checked, &unbound, lost)?;
    if !files::exists(local_identity)? {
        let mut devices = checked.local_broker()?.devices.keys();
        if !provision::interrupted(local_identity)?
            && let Some(bound) = devices.find(|name| !unbound.contains(name))
        {
            return Err(failure(format!(
                "device {bound} has stores, and {} is missing: restore it, or empty the device",
                local_identity.display()
            )));
        }
        provision::prepare(checked, local_identity, true).await?;
        return Ok(unbound);
    }
    let mut local = load_broker_identity(&checked, local_identity)?;
    volumes::check_bound(&checked, &local, &unbound, Some(local_identity))?;
    let replacement = Replacement::load(&checked)?;
    if !replacement.on() {
        if unbound.is_empty() && lost.is_empty() {
            return Err(failure(
                "every device of this broker has its stores: serve it, or empty the devices to replace",
            ));
        }
        if let Some(name) = lost.iter().find(|name| !unbound.contains(name)) {
            return Err(failure(format!(
                "device {name} has its stores: empty it if it is to be replaced"
            )));
        }
    }
    provision::discard_staged(local_identity)?;
    if !unbound.is_empty() {
        local = renew(&checked, &replacement, local, (&unbound, local_identity))?;
    }
    let journals = JournalPlan::from_trusted_deployment(&checked, &local)?;
    crate::format::make_replicated_parents(&journals)?;
    crate::check_volumes(&checked, &local)?;
    Ok(unbound)
}

/// Give the empty devices `unbound` new volumes in `local`, published at
/// `path`, and bind them. A stop after any step leaves a broker that the next
/// call finishes, or that serves an old disk mounted again as before.
fn renew(
    checked: &CheckedConfig,
    replacement: &Replacement,
    local: BrokerIdentity,
    (unbound, path): (&[String], &Path),
) -> Result<BrokerIdentity, StartupError> {
    let every = unbound.len() == local.volumes.len();
    let lost = if every {
        // Nothing is left of an earlier replacement.
        Replacement::default().extended(local.origin())?
    } else {
        replacement.extended(local.origin())?
    };
    // First, so that no start takes the empty devices for new ones, whose
    // copies vote.
    Replacement::begin(checked, lost)?;
    volumes::discard_former(path)?;
    let local = volumes::renew(checked, local, unbound, path)?;
    if every {
        // Not before the old disks are foreign: their copies would vote.
        Replacement::begin(checked, StoreReplacement::Whole)?;
    }
    volumes::bind(checked, &local, unbound)?;
    Ok(local)
}

/// Whether the devices `unbound`, which have no volume, are empty and among
/// those somebody says are `lost`. Another one may just not be mounted.
fn check_lost(
    checked: &CheckedConfig,
    unbound: &[String],
    lost: &[String],
) -> Result<(), StartupError> {
    let devices = &checked.local_broker()?.devices;
    if let Some(name) = lost.iter().find(|name| !devices.contains_key(*name)) {
        return Err(failure(format!("this broker has no device {name}")));
    }
    for name in unbound {
        let root = &devices[name].root;
        let root_name = root.display();
        if !vacant(root)? {
            return Err(failure(format!(
                "device {name} is not empty, and {root_name} has no volume marker"
            )));
        }
        if !lost.contains(name) {
            return Err(failure(format!(
                "device {name} is empty: mount its disk at {root_name}, or if that is lost, \
                 say so with `--device {name}`"
            )));
        }
    }
    Ok(())
}

/// Whether the device root `root` holds nothing but what its file system or
/// an interrupted call put there.
fn vacant(root: &Path) -> Result<bool, StartupError> {
    let failed = |error| io_error(root, error);
    for entry in fs::read_dir(root).map_err(failed)? {
        let name = entry.map_err(failed)?.file_name();
        let staged = name
            .as_encoded_bytes()
            .starts_with(files::STAGED.as_bytes());
        if name != "lost+found" && name != MARKER && !staged {
            return Ok(false);
        }
    }
    Ok(true)
}
