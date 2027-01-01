//! What an installation stages beside the log that stays selected.

use super::{
    ImageLimits, Lacked, OwnedJournal, ReceivingCheckpoint, Standing, Stopped, TransferMemory,
};
use crate::replica_journal::{JournalError, authority::position};
use ozzy_journal_segment::{
    CheckpointRecovery, GroupJournal, IndexBuildLimits, NoRoom, SuffixInstaller, SuffixRequest,
    index_sealed,
};
use ozzy_proto::CheckpointId;
use ozzy_replication::{InstallTicket, recovery::CheckpointAnchor};

/// What an installation holds until it finishes. The old log stays selected.
#[derive(Debug)]
pub(super) enum Staging {
    /// The selection follows staged segments.
    Segments(Box<SuffixInstaller>),
    /// The selection ends at the copy's own end: its segments stay.
    Kept(Box<(GroupJournal, SuffixRequest)>),
    /// A checkpoint and the staged segments after it replace the whole log.
    Whole(Box<(SuffixInstaller, ReceivingCheckpoint)>),
}

/// What a copy brings to an installation.
#[derive(Debug)]
pub(super) struct Means {
    /// For a checkpoint.
    pub(super) whole: Option<(ImageLimits, TransferMemory)>,
    pub(super) index: IndexBuildLimits,
    /// Whether it still has what it served its log with.
    pub(super) served: bool,
}

impl Means {
    pub(super) fn of(owner: &OwnedJournal, memory: Option<TransferMemory>) -> Self {
        Self {
            whole: memory.map(|memory| (ImageLimits::of(owner), memory)),
            index: owner.recovery.index,
            served: matches!(owner.standing, Standing::Stopped(Stopped::Served(_))),
        }
    }
}

/// A step's result, or the journal as it was before an installation that
/// found no room for it.
pub(super) type Staged<T> = Result<T, NoRoom<Box<GroupJournal>>>;

impl Staging {
    pub(super) async fn begin(
        mut journal: GroupJournal,
        request: &SuffixRequest,
        ticket: &InstallTicket,
        means: Means,
    ) -> Result<Staged<Self>, JournalError> {
        if let Some((anchor, (limits, memory))) = ticket.anchor().zip(means.whole) {
            let id = CheckpointId::from_bytes(ticket.generation().0.to_be_bytes());
            let begun = Self::begin_whole(journal, request, (id, anchor), &limits, memory);
            return Box::pin(begun).await;
        }
        let kept = journal.keeps_suffix(request)?;
        // The copy may have sealed a segment just before the view changed. One
        // that goes on as before needs its index no sooner than otherwise.
        if !(kept && means.served)
            && let Err(full) = index_sealed(&mut journal, means.index).await?
        {
            let left = Box::new(journal);
            let error = full.error;
            return Ok(Err(NoRoom { error, left }));
        }
        if kept {
            return Ok(Ok(Self::Kept(Box::new((journal, *request)))));
        }
        // Attempts that a crash ended can leave more segments than the next
        // one steps past.
        if let Err(full) = journal.remove_unselected().await? {
            let left = Box::new(journal);
            let error = full.error;
            return Ok(Err(NoRoom { error, left }));
        }
        let begun = Box::pin(journal.begin_suffix_replacement(*request)).await?;
        Ok(begun.map(|segments| Self::Segments(Box::new(segments))))
    }

    /// Stage a whole new log in `journal` that starts with the checkpoint
    /// `anchor`, to be received as `id`.
    async fn begin_whole(
        mut journal: GroupJournal,
        request: &SuffixRequest,
        (id, anchor): (CheckpointId, CheckpointAnchor),
        limits: &ImageLimits,
        memory: TransferMemory,
    ) -> Result<Staged<Self>, JournalError> {
        let removed = journal.remove_unselected().await?;
        let opened = match removed {
            Ok(()) => ReceivingCheckpoint::open(&journal, id, anchor, limits, memory).await?,
            Err(full) => Err(full),
        };
        let checkpoint = match opened {
            Ok(checkpoint) => checkpoint,
            Err(full) => {
                let left = Box::new(journal);
                let error = full.error;
                return Ok(Err(NoRoom { error, left }));
            }
        };
        let configuration = journal
            .configuration()
            .ok_or(JournalError::Configuration)?
            .to_vec();
        let anchor = CheckpointRecovery {
            predecessor: position(anchor.predecessor),
            position: position(anchor.position),
        };
        let begun = journal
            .begin_checkpoint_replacement(&configuration, *request, anchor)
            .await?;
        Ok(match begun {
            Ok(segments) => Ok(Self::Whole(Box::new((segments, checkpoint)))),
            Err(full) => {
                checkpoint.discard().await?;
                Err(full)
            }
        })
    }

    /// Where operations go. A kept log already holds them: the selection
    /// ends at its own end, digest included.
    pub(super) fn segments_mut(&mut self) -> Option<&mut SuffixInstaller> {
        match self {
            Self::Segments(segments) => Some(segments),
            Self::Kept(_) => None,
            Self::Whole(whole) => Some(&mut whole.0),
        }
    }

    /// The journal whose log the selection keeps.
    pub(super) fn kept(&self) -> Option<&GroupJournal> {
        match self {
            Self::Kept(kept) => Some(&kept.0),
            Self::Segments(_) | Self::Whole(_) => None,
        }
    }

    /// What the checkpoint and log of `ticket` need at least, if the device has
    /// no room to publish them: the image is there twice then.
    pub(super) fn lacks_if_unpublished(&self, ticket: &InstallTicket) -> Option<Lacked> {
        let (Self::Whole(whole), Some(anchor)) = (self, ticket.anchor()) else {
            return None;
        };
        let staged = whole.0.staged_bytes();
        Some(Lacked::new(Some(anchor), staged, anchor.state_bytes))
    }

    /// Remove what is staged and give the journal back as it was. This needs
    /// no room.
    pub(super) async fn give_up(self) -> Result<GroupJournal, JournalError> {
        Ok(match self {
            Self::Segments(segments) => segments.abort().await?,
            Self::Kept(kept) => kept.0,
            Self::Whole(whole) => {
                let (segments, checkpoint) = *whole;
                let journal = segments.abort().await?;
                checkpoint.discard().await?;
                journal
            }
        })
    }

    /// Select what is staged. Whatever can take much space comes before that.
    pub(super) async fn publish(
        self,
        index: IndexBuildLimits,
    ) -> Result<Staged<GroupJournal>, JournalError> {
        Ok(match self {
            Self::Segments(mut segments) => {
                let full = match segments.build_indexes(index).await? {
                    Ok(()) => match Box::pin(segments.finish()).await? {
                        Ok(journal) => return Ok(Ok(journal)),
                        Err(full) => full,
                    },
                    Err(full) => NoRoom {
                        error: full.error,
                        left: segments,
                    },
                };
                Err(NoRoom {
                    error: full.error,
                    left: Box::new(full.left.abort().await?),
                })
            }
            Self::Kept(kept) => {
                let (journal, request) = *kept;
                Box::pin(journal.keep_suffix(request)).await?
            }
            Self::Whole(whole) => {
                let (mut segments, checkpoint) = *whole;
                if let Err(full) = segments.build_indexes(index).await? {
                    let journal = Box::new(segments.abort().await?);
                    checkpoint.discard().await?;
                    return Ok(Err(NoRoom {
                        error: full.error,
                        left: journal,
                    }));
                }
                Box::pin(checkpoint.publish(segments)).await?
            }
        })
    }
}
