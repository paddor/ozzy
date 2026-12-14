//! Turning a locally durable store into the first copy of a replicated group.

use super::{ExpectedStore, Journal, Limits, metadata};
use crate::directory::CONFIGURATION_FILE;
use crate::{CommitMode, DirectoryError, GroupIdentity};
use ozzy_io::Local;
use ozzy_journal::progress::JournalGeneration;
use std::path::PathBuf;

/// Where an expansion left one store.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StoreExpansion {
    /// The store held its locally durable history and is converted now.
    Converted,
    /// An interrupted expansion had published the metadata; the
    /// configuration is replaced now.
    Finished,
    /// An earlier expansion converted the store completely.
    Done,
}

/// One store an expansion converts.
#[derive(Debug, Clone, Copy)]
pub struct ExpandedStore<'a> {
    /// Exact group, node, volume, store, and store-generation binding.
    pub identity: GroupIdentity,
    /// The locally durable configuration the store holds.
    pub single: &'a [u8],
    /// The replicated configuration it holds after the expansion.
    pub replicated: &'a [u8],
    /// The view the store is normal in after the expansion.
    pub view: u64,
}

/// Convert the locally durable store at `root`, configured by
/// `store.single`, into a replicated one configured by `store.replicated`
/// that is normal in `store.view` with its whole durable history committed.
///
/// The manifest goes first, then the configuration, each atomic. A store
/// left between the two fails closed in either mode, and the next call
/// finishes it. A store already converted with exactly these bytes is left
/// unchanged.
///
/// # Errors
///
/// Fails on a store in any other state, without changing it, and on any
/// storage failure.
pub async fn expand_store(
    root: PathBuf,
    io: Local,
    store: ExpandedStore<'_>,
    generation: JournalGeneration,
    limits: Limits,
) -> Result<StoreExpansion, DirectoryError> {
    let ExpandedStore {
        identity,
        single,
        replicated,
        view,
    } = store;
    let expected = ExpectedStore {
        identity,
        configuration: None,
    };
    let mut journal = Journal::open(root, io, expected, generation, limits).await?;
    let manifest = journal.manifest.clone();
    let stored = journal.configuration.as_deref();
    let converted = manifest.commit_mode == CommitMode::External
        && manifest.promised_view == view
        && manifest.last_normal_view == view
        && manifest.accepted == manifest.committed
        && journal.accepted_position()? == manifest.accepted;
    let outcome = if converted && stored == Some(replicated) {
        StoreExpansion::Done
    } else if converted && stored == Some(single) {
        replace_configuration(&mut journal, replicated).await?;
        StoreExpansion::Finished
    } else if manifest.commit_mode == CommitMode::LocalDurable
        && manifest.promised_view == 0
        && manifest.last_normal_view == 0
        && stored == Some(single)
    {
        if journal.writer.written_position() != journal.writer.durable_position() {
            return Err(DirectoryError::ConfigurationMismatch);
        }
        let position = journal.accepted_position()?;
        let mut next = metadata::successor(&manifest)?;
        next.commit_mode = CommitMode::External;
        next.promised_view = view;
        next.last_normal_view = view;
        next.accepted = position;
        next.committed = position;
        let (manifest, current) = metadata::publish_selected(
            &mut journal.directory,
            &journal.manifest,
            next,
            journal.limits.metadata,
        )
        .await?;
        journal.evidence = Some(journal.directory.restore_evidence(&manifest).await?);
        journal.manifest = manifest;
        journal.current = current;
        replace_configuration(&mut journal, replicated).await?;
        StoreExpansion::Converted
    } else {
        return Err(DirectoryError::ConfigurationMismatch);
    };
    journal.close().await?;
    Ok(outcome)
}

async fn replace_configuration(
    journal: &mut Journal,
    configuration: &[u8],
) -> Result<(), DirectoryError> {
    journal
        .directory
        .replace(
            CONFIGURATION_FILE,
            ".CONFIGURATION.expansion.tmp",
            &configuration.to_vec().into(),
        )
        .await?;
    journal.configuration = Some(configuration.to_vec());
    Ok(())
}
