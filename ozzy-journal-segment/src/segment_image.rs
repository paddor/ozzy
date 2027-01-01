//! Segment bytes held a window of the file at a time, and the scan over
//! them. A full length segment, such as a reused or zeroed one, or a long
//! sealed one, never sits in memory whole.

use crate::async_files::{Access, Span};
use crate::codec::{Scanner, Step, Window};
use crate::cooperative::Budget;
use crate::{
    ChainPosition, CodecError, DecodeLimits, DecodedGroup, SEGMENT_HEADER_BYTES, TailState,
};
use ozzy_io::Handle;
use std::{io, ops::Range};

/// Bytes of one segment file, held a window at a time.
pub(crate) trait Image {
    /// Bytes in the file.
    fn length(&self) -> u64;

    /// The bytes held now.
    fn window(&self) -> Window<'_>;

    /// Hold `range`, which lies within the file. Bytes before it may go.
    async fn load(&mut self, range: Range<u64>) -> io::Result<()>;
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

    fn load(&mut self, _: Range<u64>) -> impl Future<Output = io::Result<()>> {
        std::future::ready(Ok(()))
    }
}

/// The open segment file at `handle`, read one transfer chunk at a time.
pub(crate) struct FileImage<'a> {
    access: &'a Access,
    handle: &'a Handle,
    length: u64,
    /// Most bytes of one transfer. A load also reads at least this much.
    chunk: usize,
    /// File offset of the first of `bytes`.
    base: u64,
    bytes: Vec<u8>,
}

impl<'a> FileImage<'a> {
    /// The first `length` bytes of the file at `handle`, read `chunk` bytes
    /// at a time. The caller checks the file holds them.
    pub(crate) const fn new(
        access: &'a Access,
        handle: &'a Handle,
        length: u64,
        chunk: usize,
    ) -> Self {
        Self {
            access,
            handle,
            length,
            chunk,
            base: 0,
            bytes: Vec::new(),
        }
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

    async fn load(&mut self, range: Range<u64>) -> io::Result<()> {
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

fn too_long() -> io::Error {
    io::ErrorKind::InvalidInput.into()
}

/// A scan of the segment in `image`, its header loaded.
pub(crate) async fn scanner<E>(
    image: &mut impl Image,
    start: (u64, ChainPosition),
    limits: DecodeLimits,
    damaged_tail: bool,
) -> Result<Scanner, E>
where
    E: From<io::Error> + From<CodecError>,
{
    image.load(0..SEGMENT_HEADER_BYTES as u64).await?;
    Ok(Scanner::new(
        image.window(),
        image.length(),
        start,
        limits,
        damaged_tail,
    )?)
}

/// Scan the rest of `image`, handing each group to `group` as it decodes.
/// Groups go once handled, so the scan holds neither the bytes nor the
/// decoded groups whole. Returns the bytes after the valid prefix.
pub(crate) async fn scan_groups<E>(
    image: &mut impl Image,
    scanner: &mut Scanner,
    mut group: impl AsyncFnMut(&DecodedGroup<'_>) -> Result<(), E>,
) -> Result<TailState, E>
where
    E: From<io::Error> + From<CodecError>,
{
    let mut budget = Budget::default();
    loop {
        let work = match scanner.step(image.window())? {
            Step::Need(range) => {
                image.load(range).await?;
                continue;
            }
            Step::Zeros(work) => work,
            Step::Group(decoded, work) => {
                group(&decoded).await?;
                work
            }
            Step::Tail(tail) => return Ok(tail),
        };
        budget.charge(work).await;
    }
}
