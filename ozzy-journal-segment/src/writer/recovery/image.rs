//! Segment bytes for recovery, held in a bounded window of the file. A full
//! length segment, such as a reused or zeroed one, never sits in memory whole.

use crate::SegmentOptions as Options;
use crate::WriterError;
use crate::async_files::{Access, Span};
use crate::codec::Window;
use ozzy_io::Handle;
use std::ops::Range;

/// Bytes of one segment file, held a window at a time.
pub(in crate::writer) trait Image {
    /// Bytes in the file.
    fn length(&self) -> u64;

    /// The bytes held now.
    fn window(&self) -> Window<'_>;

    /// Hold `range`, which lies within the file. Bytes before it may go.
    async fn load(&mut self, range: Range<u64>) -> Result<(), WriterError>;
}

/// A whole segment already in memory.
#[cfg(test)]
impl Image for &[u8] {
    fn length(&self) -> u64 {
        self.len() as u64
    }

    fn window(&self) -> Window<'_> {
        Window::whole(self)
    }

    fn load(&mut self, _: Range<u64>) -> impl Future<Output = Result<(), WriterError>> {
        std::future::ready(Ok(()))
    }
}

/// The open segment file at `handle`, read one transfer chunk at a time.
pub(in crate::writer) struct FileImage<'a> {
    access: &'a Access,
    handle: &'a Handle,
    length: u64,
    chunk: usize,
    base: u64,
    bytes: Vec<u8>,
}

impl<'a> FileImage<'a> {
    pub(in crate::writer) async fn open(
        access: &'a Access,
        handle: &'a Handle,
        options: Options,
    ) -> Result<Self, WriterError> {
        let length = access.length(handle).await?;
        if length > options.max_segment_bytes {
            return Err(WriterError::RecoveryLimit {
                actual: length,
                limit: options.max_segment_bytes,
            });
        }
        Ok(Self {
            access,
            handle,
            length,
            chunk: options.chunk_bytes,
            base: 0,
            bytes: Vec::new(),
        })
    }
}

impl Image for FileImage<'_> {
    fn length(&self) -> u64 {
        self.length
    }

    fn window(&self) -> Window<'_> {
        Window {
            bytes: &self.bytes,
            base: self.base,
        }
    }

    async fn load(&mut self, range: Range<u64>) -> Result<(), WriterError> {
        let end = range.end.min(self.length);
        let held = self.window().end();
        if end <= held && range.start >= self.base {
            return Ok(());
        }
        if range.start < self.base || range.start > held {
            self.bytes.clear();
            self.base = range.start;
        } else {
            let before = usize::try_from(range.start - self.base).map_err(|_| too_long())?;
            self.bytes.drain(..before);
            self.base = range.start;
        }
        // Read at least a chunk, so short steps do not each cost a transfer.
        let offset = self.window().end();
        let wanted = (end - offset).max(self.chunk as u64);
        let length = usize::try_from(wanted.min(self.length - offset)).map_err(|_| too_long())?;
        self.access
            .read_append(
                self.handle,
                Span { offset, length },
                self.chunk,
                &mut self.bytes,
            )
            .await?;
        Ok(())
    }
}

fn too_long() -> WriterError {
    std::io::Error::from(std::io::ErrorKind::InvalidInput).into()
}
