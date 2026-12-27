//! Another attempt over the empty log that an earlier one selected.

use super::{Journal, RecoveryDirectory};
use crate::directory::segment_name;
use crate::segment_image::{FileImage, scan_groups, scanner};
use crate::{
    ChainPosition, Digest, DirectoryError, LogPosition, SegmentHeader, SegmentStart, SegmentWriter,
    TailState, writer::asynchronous::Opened,
};
use ozzy_io::{Handle, OpenMode, Operation};
use ozzy_journal::progress::JournalGeneration;
use std::io;

impl RecoveryDirectory {
    /// A writer for the selected segment, if this store shows that it never
    /// held a group. The selection alone does not: quarantine can stop before
    /// it replaces the log of a voter, whose manifest may lag behind.
    pub(super) async fn unused_segment(
        &mut self,
        generation: JournalGeneration,
    ) -> Result<Option<SegmentWriter>, DirectoryError> {
        let &[reference] = self.manifest.segments.as_slice() else {
            return Ok(None);
        };
        let evidence = self.directory.load_evidence(&self.manifest).await?;
        if self.manifest.checkpoint.is_some()
            || reference.first_chain != ChainPosition::GENESIS
            || reference.sealed.is_some()
            || reference.file_generation != 0
            || evidence.protected(&self.manifest)? != LogPosition::GENESIS
        {
            return Ok(None);
        }
        let header = SegmentHeader::new(
            self.manifest.identity.group_id,
            reference.segment_id,
            None,
            Digest::ZERO,
            reference.capacity,
        )?;
        let path = self.root().join(segment_name(reference.segment_id));
        let opened = self
            .access
            .open(path.clone(), OpenMode::ReadWrite, false, false)
            .await;
        let buffered = match opened {
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            opened => opened?,
        };
        if !self.holds_only(&header, &buffered).await? {
            let close = Operation::Close { handle: buffered };
            self.access.done(close).await?;
            return Ok(None);
        }
        let opened = Opened {
            path,
            access: self.access.clone(),
            buffered,
        };
        let start = SegmentStart {
            generation,
            first_group_number: 1,
            initial_chain: ChainPosition::GENESIS,
        };
        let writer =
            SegmentWriter::initialize_prepared(opened, header, start, self.limits.io).await?;
        Ok(Some(writer))
    }

    /// Whether `file` is as its creation left it: `header`, then at most zeros.
    async fn holds_only(
        &self,
        header: &SegmentHeader,
        file: &Handle,
    ) -> Result<bool, DirectoryError> {
        let length = self.access.length(file).await?;
        let mut image = FileImage::new(&self.access, file, length, self.limits.io.chunk_bytes);
        let used = || DirectoryError::SegmentMismatch(header.segment_id());
        let scanned = async {
            let start = (1, ChainPosition::GENESIS);
            let mut scanner =
                scanner::<DirectoryError>(&mut image, start, self.limits.decode, true).await?;
            let tail = scan_groups(&mut image, &mut scanner, async |_| Err(used())).await?;
            Ok(scanner.finish(Vec::new(), tail))
        }
        .await;
        match scanned {
            Ok(scan) => Ok(scan.header == *header
                && matches!(scan.tail, TailState::Clean | TailState::ZeroFilled { .. })),
            Err(DirectoryError::Codec(_) | DirectoryError::SegmentMismatch(_)) => Ok(false),
            Err(error) => Err(error),
        }
    }

    /// Go on with the selected log through `writer`. What interrupted attempts
    /// staged after it goes, or it would add up. Older files stay.
    pub(super) async fn reuse(self, writer: SegmentWriter) -> Result<Journal, DirectoryError> {
        let mut journal = self.into_journal(writer).await?;
        crate::directory::asynchronous::opening::cleanup_staging(
            &journal.access,
            journal.directory.root(),
            journal.limits,
        )
        .await?;
        let mut reclaim = journal.reclaim().newer();
        reclaim.all_segments().await?;
        reclaim.all_metadata(None).await?;
        Ok(journal)
    }
}
