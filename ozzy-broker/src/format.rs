//! Explicit segment initialization using the configured shared execution pools.

use ozzy_config::BrokerIdentity;
use std::{collections::BTreeSet, fs, io, sync::Arc};

use crate::{
    ApplicationShards, CheckedConfig, DevicePools, JournalPlan, StartupError, check_volumes,
    io_error, replacement::Replacement,
};

/// Zeros written where each partition's first appends land. More would only
/// lengthen format: later segments start on unwritten extents anyway, until
/// retention recycles them.
const FIRST_APPEND_ZEROS: u64 = 128 << 20;

/// Format every broker-local partition once. Run offline, before starting a
/// frontend. Volume bindings must already exist. Established or partial stores
/// are refused. File execution and destruction run on shared device workers;
/// each configured application shard initializes its own assigned partitions.
pub async fn format_partition_journals(
    checked: &CheckedConfig,
    local: &BrokerIdentity,
) -> Result<(), StartupError> {
    format_journals(checked, local, false).await
}

/// Format this broker's partitions, or with `unreplicated` only those no
/// other broker holds: a broker that replaces a lost one makes the others
/// as nonvoting copies when it starts, below the directories made here.
pub(crate) async fn format_journals(
    checked: &CheckedConfig,
    local: &BrokerIdentity,
    unreplicated: bool,
) -> Result<(), StartupError> {
    check_volumes(checked, local)?;
    if !unreplicated && Replacement::load(checked)?.on() {
        return Err(crate::failure(
            "this broker replaces a lost one: serve it, and it makes its stores",
        ));
    }
    let mut journals = JournalPlan::from_trusted_deployment(checked, local)?;
    // Every partition, also those not formatted here: a store that is
    // there was not lost.
    preflight(&journals)?;
    // A replacement formats no replicated store: its copies may have voted.
    let newcomer = !unreplicated && joins(checked, &journals, local)?;
    if unreplicated {
        make_replicated_parents(&journals)?;
        journals.partitions.retain(|held| !replicated(held));
    }
    let journals = Arc::new(journals.partitions);
    let roots: Arc<std::collections::BTreeMap<_, _>> = Arc::new(
        checked
            .local_broker()?
            .devices
            .iter()
            .map(|(name, device)| (name.clone(), device.root.clone()))
            .collect(),
    );
    let (devices, lanes) = DevicePools::start(&checked.plan)?;
    let application = ApplicationShards::start(&checked.plan, lanes, move |mut context| {
        let journals = journals.clone();
        let root = roots.get(&context.plan.device).cloned();
        async move {
            let root = root.ok_or_else(|| {
                StartupError::Runtime(format!("unknown device {}", context.plan.device))
            })?;
            let mut directories = BTreeSet::new();
            for partition in journals
                .iter()
                .filter(|partition| partition.placement.shard == context.plan.id)
            {
                if context.shutdown.is_closed() {
                    return Ok(());
                }
                let path = &partition.placement.directory;
                make_parents(&context.io, &root, path, &mut directories).await?;
                tokio::select! {
                    () = context.shutdown.closed() => return Ok(()),
                    result = Box::pin(format_store(partition, &context.io, newcomer)) => result?,
                }
            }
            context.ready()?;
            context.shutdown.closed().await;
            Ok(())
        }
    })
    .await;
    let result = match application {
        Ok(application) => application.shutdown().await,
        Err(error) => Err(error),
    };
    devices.shutdown().await;
    result
}

/// Create the directories between `root` and the store at `path`, each
/// once across the stores of a shard.
async fn make_parents(
    io: &ozzy_io::Local,
    root: &std::path::Path,
    path: &std::path::Path,
    made: &mut BTreeSet<std::path::PathBuf>,
) -> Result<(), StartupError> {
    let parent = crate::parent_directory(path)?;
    let relative = parent
        .strip_prefix(root)
        .map_err(|_| io_error(parent, io::ErrorKind::InvalidInput.into()))?;
    let mut directory = root.to_path_buf();
    for component in relative.components() {
        directory.push(component);
        if made.insert(directory.clone()) {
            initialize_directory(io, &directory).await?;
        }
    }
    Ok(())
}

/// Format one partition store: a voting copy, or for a newcomer of an
/// expansion a nonvoting one that takes the source's history once it serves.
async fn format_store(
    partition: &crate::PartitionJournal,
    io: &ozzy_io::Local,
    newcomer: bool,
) -> Result<(), StartupError> {
    if newcomer && replicated(partition) {
        let generations = crate::journals::recovery_generations();
        let intent = crate::RecoveryIntent::Replace;
        let opened = Box::pin(partition.clone().recover(io.clone(), generations, intent));
        return opened.await?.close().await;
    }
    let path = partition.placement.directory.clone();
    let journal_error = |source| StartupError::Journal { path, source };
    let format = partition
        .clone()
        .format(io.clone(), crate::journals::generation());
    let mut opened = Box::pin(format).await?;
    // A new partition's first appends skip the slow writes into unwritten
    // extents.
    let zeroed = opened.journal.zero_first_segment(FIRST_APPEND_ZEROS).await;
    let closed = match zeroed {
        Ok(()) => opened.journal.shutdown().await,
        Err(error) => Err(error),
    };
    closed.map_err(journal_error)
}

/// Whether this broker formats as a newcomer of an expansion, after marking
/// it so. A newcomer formats nonvoting copies: a voting copy without the
/// source's history could help elect a leader without it. The source keeps
/// its stores, which `expand` converts. A broker that served may have voted:
/// once its stores are lost, it is provisioned as a replacement.
fn joins(
    checked: &CheckedConfig,
    journals: &JournalPlan,
    local: &BrokerIdentity,
) -> Result<bool, StartupError> {
    let Some(source) = checked.identity.expanded_from else {
        return Ok(false);
    };
    if source == local.broker {
        return Err(crate::failure(
            "the source of an expansion keeps its stores; run expand",
        ));
    }
    if crate::origins::recorded(checked)? {
        return Err(crate::failure(
            "a broker that served joins no expansion; provision a replacement",
        ));
    }
    crate::joining::begin(checked, journals)?;
    Ok(true)
}

const fn replicated(partition: &crate::PartitionJournal) -> bool {
    matches!(partition.config, crate::JournalConfig::Replicated(_))
}

/// Make the directories the replicated stores of `journals` go below. A copy
/// that recovers makes its store there.
pub(crate) fn make_replicated_parents(journals: &JournalPlan) -> Result<(), StartupError> {
    let replicated = journals.partitions.iter().filter(|held| replicated(held));
    let parents: BTreeSet<_> = replicated
        .filter_map(|partition| partition.placement.directory.parent())
        .collect();
    for parent in parents {
        crate::volumes::create_durable(parent)?;
    }
    Ok(())
}

// Offline preflight rejects a mixed established/unformatted set before any
// worker starts. Backend exclusive creation still protects the race afterward.
fn preflight(journals: &JournalPlan) -> Result<(), StartupError> {
    for partition in &journals.partitions {
        let path = &partition.placement.directory;
        if crate::files::exists(path)? {
            return Err(io_error(path, io::ErrorKind::AlreadyExists.into()));
        }
        let parent = crate::parent_directory(path)?;
        match fs::symlink_metadata(parent) {
            Ok(metadata) if metadata.is_dir() && !metadata.is_symlink() => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(io_error(parent, error)),
            Ok(_) => return Err(io_error(parent, io::ErrorKind::InvalidInput.into())),
        }
    }
    Ok(())
}

pub(crate) async fn initialize_directory(
    io: &ozzy_io::Local,
    path: &std::path::Path,
) -> Result<(), StartupError> {
    use ozzy_io::{Class, Operation, Outcome, SyncMode};
    match io
        .execute(
            Class::Progress,
            Operation::CreateDirectory { path: path.into() },
        )
        .await
    {
        Ok(completed) if matches!(*completed, Outcome::Done) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(error) => return Err(io_error(path, error)),
        Ok(_) => return Err(io_error(path, io::ErrorKind::InvalidData.into())),
    }
    // Open verifies directory type without following the final path component.
    // Sync both this directory and its parent before publishing partition files.
    for directory in [path, crate::parent_directory(path)?] {
        let opened = io
            .execute(
                Class::Progress,
                Operation::OpenDirectory {
                    path: directory.into(),
                },
            )
            .await
            .map_err(|error| io_error(directory, error))?;
        let handle = match &*opened {
            Outcome::Opened(handle) => handle.clone(),
            _ => return Err(io_error(directory, io::ErrorKind::InvalidData.into())),
        };
        drop(opened);
        io.execute(
            Class::Progress,
            Operation::Sync {
                handle: handle.clone(),
                mode: SyncMode::All,
            },
        )
        .await
        .map_err(|error| io_error(directory, error))?;
        io.execute(Class::Progress, Operation::Close { handle })
            .await
            .map_err(|error| io_error(directory, error))?;
    }
    Ok(())
}
