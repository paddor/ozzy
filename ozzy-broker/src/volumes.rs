//! Offline volume checks. Run before starting application or device workers.

use ozzy_config::{BrokerIdentity, VolumeIdentity};
use std::{
    collections::BTreeSet,
    fs, io,
    path::{Path, PathBuf},
};

use crate::{CheckedConfig, StartupError, failure, files, io_error, provisioning, remedy};

const MARKER: &str = "OZZY_VOLUME";

/// Explicitly bind existing device roots to the volumes of an identity that was
/// just made. After a loss, [`initialize_new_volumes`] or
/// [`crate::replace_broker`] is right: the other brokers would take empty
/// stores under the old volumes for those they know.
/// Roots must already exist. Existing markers, including damaged ones, are never
/// replaced. A partial failure leaves published markers for operator inspection.
pub fn initialize_volumes(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
) -> Result<(), StartupError> {
    // Check the whole set before writing. Publication still uses noclobber to
    // reject a concurrent initializer after this preflight.
    for (root, expected) in unmarked_roots(checked, identity)? {
        files::publish(&root.join(MARKER), &expected.encode()?, false)?;
    }
    Ok(())
}

/// Bind the device roots to new volumes, which the local identity at
/// `local_identity` names from then on.
///
/// Whoever provisions a broker again that lost its disks but not this file
/// gets no voting copies that its peers trust: they know its former volumes.
///
/// # Errors
///
/// Fails, before it writes anything, when a root is missing or already has a
/// marker, and on any filesystem failure. The next call finishes one that
/// was interrupted before it marked a root.
pub fn initialize_new_volumes(
    checked: &CheckedConfig,
    local_identity: &Path,
) -> Result<(), StartupError> {
    let identity = provisioning::load_broker_identity(checked, local_identity)?;
    unmarked_roots(checked, &identity)?;
    let devices: Vec<_> = identity.volumes.keys().cloned().collect();
    let identity = renew(checked, identity, &devices, local_identity)?;
    initialize_volumes(checked, &identity)
}

/// Give `devices` new volumes in `identity`, and publish it at `path`.
pub(crate) fn renew(
    checked: &CheckedConfig,
    mut identity: BrokerIdentity,
    devices: &[String],
    path: &Path,
) -> Result<BrokerIdentity, StartupError> {
    identity.renew_volumes(devices, uuid::Uuid::now_v7);
    let (shared, name) = (&checked.identity, &checked.plan.name);
    let deployment = &checked.deployment;
    deployment.check_broker_identity(shared, name, &identity)?;
    files::publish(path, &identity.encode()?, true)?;
    Ok(identity)
}

/// The device roots, none of which has a marker.
fn unmarked_roots(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
) -> Result<Vec<(PathBuf, VolumeIdentity)>, StartupError> {
    let roots = roots(checked, identity)?;
    for (root, _) in &roots {
        let marker = root.join(MARKER);
        if files::exists(&marker)? {
            return Err(io_error(marker, io::ErrorKind::AlreadyExists.into()));
        }
    }
    Ok(roots)
}

/// Bind the device roots of a broker that has never served, creating the
/// missing ones. A root this identity already marked keeps its marker and
/// loses the partition stores an interrupted formatting left on it. A root
/// with another marker is refused.
pub(crate) fn prepare_volumes(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
) -> Result<(), StartupError> {
    for device in checked.local_broker()?.devices.values() {
        create_durable(&device.root)?;
    }
    let broker = checked.local_broker()?;
    for (root, expected) in roots(checked, identity)? {
        let marker = root.join(MARKER);
        if !files::exists(&marker)? {
            files::publish(&marker, &expected.encode()?, false)?;
            continue;
        }
        let actual = VolumeIdentity::decode(&provisioning::read_bounded(&marker, 4096)?)?;
        if actual != expected {
            return Err(io_error(
                marker,
                io::Error::new(io::ErrorKind::InvalidData, "volume identity mismatch"),
            ));
        }
        for placement in &checked.plan.partitions {
            if broker
                .devices
                .get(&placement.device)
                .map(|device| &device.root)
                != Some(&root)
            {
                continue;
            }
            match fs::remove_dir_all(&placement.directory) {
                Err(error) if error.kind() != io::ErrorKind::NotFound => {
                    return Err(io_error(&placement.directory, error));
                }
                _ => {}
            }
        }
    }
    Ok(())
}

/// The devices of this broker whose roots nobody marked. Fails when a root is
/// missing: its device may not be mounted.
pub(crate) fn unbound(checked: &CheckedConfig) -> Result<Vec<String>, StartupError> {
    let mut unbound = Vec::new();
    for (name, device) in &checked.local_broker()?.devices {
        if !device.root.is_dir() {
            let root = device.root.display();
            return Err(failure(format!(
                "device {name} has no directory {root}: mount or create it"
            )));
        }
        if !files::exists(&device.root.join(MARKER))? {
            unbound.push(name.clone());
        }
    }
    Ok(unbound)
}

/// Bind the roots of `devices`, which nobody marked, to `identity`.
pub(crate) fn bind(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
    devices: &[String],
) -> Result<(), StartupError> {
    let names = checked.local_broker()?.devices.keys();
    for (name, (root, volume)) in names.zip(roots(checked, identity)?) {
        if devices.contains(name) {
            files::publish(&root.join(MARKER), &volume.encode()?, false)?;
        }
    }
    Ok(())
}

/// Create `directory` and its missing ancestors, each synced into its
/// parent, so a power cut cannot take back a directory that holds stores.
pub(crate) fn create_durable(directory: &std::path::Path) -> Result<(), StartupError> {
    let mut missing = Vec::new();
    let mut current = directory;
    while !current.as_os_str().is_empty()
        && !current.try_exists().map_err(|e| io_error(current, e))?
    {
        missing.push(current);
        match current.parent() {
            Some(parent) => current = parent,
            None => break,
        }
    }
    for path in missing.into_iter().rev() {
        match fs::create_dir(path) {
            Err(error) if error.kind() != io::ErrorKind::AlreadyExists => {
                return Err(io_error(path, error));
            }
            _ => {}
        }
        files::sync_directory(files::parent_or_dot(path))?;
    }
    Ok(())
}

/// Verify every configured volume before opening any partition journals.
/// This performs no writes and never treats absence as initialization.
pub fn check_volumes(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
) -> Result<(), StartupError> {
    check_bound(checked, identity, &[])
}

/// As [`check_volumes`], but for the devices `except`.
pub(crate) fn check_bound(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
    except: &[String],
) -> Result<(), StartupError> {
    let names = checked.local_broker()?.devices.keys();
    for (name, (root, expected)) in names.zip(roots(checked, identity)?) {
        if except.contains(name) {
            continue;
        }
        let path = root.join(MARKER);
        let marker = provisioning::read_bounded(&path, 4096).map_err(remedy::unmarked)?;
        let actual = VolumeIdentity::decode(&marker)?;
        if actual != expected {
            let mismatch = io::Error::new(io::ErrorKind::InvalidData, "volume identity mismatch");
            return Err(remedy::foreign(io_error(path, mismatch)));
        }
    }
    Ok(())
}

fn roots(
    checked: &CheckedConfig,
    identity: &BrokerIdentity,
) -> Result<Vec<(PathBuf, VolumeIdentity)>, StartupError> {
    checked
        .deployment
        .check_broker_identity(&checked.identity, &checked.plan.name, identity)?;
    let broker = checked.local_broker()?;
    let mut selected = BTreeSet::new();
    #[cfg(unix)]
    let mut objects = BTreeSet::new();
    let mut roots = Vec::with_capacity(broker.devices.len());
    for (name, device) in &broker.devices {
        let metadata =
            fs::symlink_metadata(&device.root).map_err(|error| io_error(&device.root, error))?;
        if !metadata.is_dir() || metadata.is_symlink() {
            return Err(io_error(
                &device.root,
                io::Error::new(io::ErrorKind::InvalidInput, "expected device directory"),
            ));
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if !objects.insert((metadata.dev(), metadata.ino())) {
                return Err(io_error(
                    &device.root,
                    io::Error::new(io::ErrorKind::InvalidInput, "aliased device roots"),
                ));
            }
        }
        let canonical =
            fs::canonicalize(&device.root).map_err(|error| io_error(&device.root, error))?;
        if selected
            .iter()
            .any(|other: &PathBuf| other.starts_with(&canonical) || canonical.starts_with(other))
        {
            return Err(io_error(
                &device.root,
                io::Error::new(io::ErrorKind::InvalidInput, "overlapping device roots"),
            ));
        }
        selected.insert(canonical);
        roots.push((
            device.root.clone(),
            identity
                .volume(name)
                .ok_or_else(|| io_error(&device.root, io::ErrorKind::NotFound.into()))?,
        ));
    }
    Ok(roots)
}
