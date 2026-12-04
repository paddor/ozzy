//! Recovery through a file read in windows matches recovery of the whole
//! image and holds only a bounded part of the file.

use super::*;
use crate::async_files::Access;
use crate::codec::Window;
use crate::test_io::drive;
use crate::{SegmentOptions, SegmentWriteMode};
use ozzy_io::simulation::{self, Controller, ImageLimits};
use ozzy_io::{Local, OpenMode, Quota};

const TAIL: usize = 512 * 1024;

/// An image that records the most bytes its window held.
struct Tracked<'a, I> {
    inner: I,
    held: &'a mut usize,
}

impl<I: Image> Image for Tracked<'_, I> {
    fn length(&self) -> u64 {
        self.inner.length()
    }

    fn window(&self) -> Window<'_> {
        self.inner.window()
    }

    async fn load(&mut self, range: Range<u64>) -> Result<(), WriterError> {
        self.inner.load(range).await?;
        *self.held = (*self.held).max(self.inner.window().bytes.len());
        Ok(())
    }
}

/// Recover `image` from a simulated file read `chunk` bytes at a time.
/// Returns the result and the most bytes the window held.
fn windowed(
    image: &[u8],
    chunk: usize,
    validation: RecoveryValidation,
) -> (Result<Recovery, WriterError>, usize) {
    let quota = Quota {
        operations: 4,
        bytes: 2 * 1024 * 1024,
    };
    let (mut controller, mut clients) = Controller::new(
        simulation::Config {
            limits: ozzy_io::Limits {
                shards: 1,
                data: quota,
                progress: quota,
            },
            handles: 8,
            image: ImageLimits {
                nodes: 8,
                directory_entries: 8,
                file_bytes: 2 * 1024 * 1024,
                total_bytes: 4 * 1024 * 1024,
            },
            trace_events: 10_000,
        },
        simulation::Image::default(),
    )
    .unwrap();
    let access = Access::new(Local::new(clients.remove(0)), None);
    let handle = drive(
        &mut controller,
        access.open("/segment".into(), OpenMode::CreateNew, false, false),
    )
    .unwrap();
    drive(&mut controller, access.write_all(&handle, 0, image)).unwrap();
    let options = SegmentOptions {
        max_segment_bytes: 2 * 1024 * 1024,
        chunk_bytes: chunk,
        direct: false,
        write_mode: SegmentWriteMode::Buffered,
    };
    let mut held = 0;
    let file = drive(&mut controller, FileImage::open(&access, &handle, options)).unwrap();
    let start = Start {
        generation: JournalGeneration(2),
        first_group_number: 1,
        initial_chain: ChainPosition::GENESIS,
    };
    let tracked = Tracked {
        inner: file,
        held: &mut held,
    };
    let result = drive(
        &mut controller,
        prepare_async(tracked, start, DecodeLimits::default(), validation),
    );
    (result, held)
}

/// What a recovery decided, comparable across both paths.
fn outcome(result: &Result<Recovery, WriterError>) -> String {
    match result {
        Ok(recovery) => format!(
            "{:?} {:?} {:?} {:?}",
            recovery.writer.written_position(),
            recovery.writer.structural_digest(),
            recovery.truncate,
            recovery.invalidate
        ),
        Err(error) => format!("{error:?}"),
    }
}

/// A segment with one group of two 50 KiB operations.
fn large_group() -> Vec<u8> {
    let header = SegmentHeader::new(
        GroupId::from_bytes([1; 16]),
        1,
        None,
        Digest::ZERO,
        2 * 1024 * 1024,
    )
    .unwrap();
    let body = vec![7; 50 * 1024];
    let first = CanonicalOperation {
        group_id: header.group_id(),
        configuration_epoch: 1,
        original_view: 1,
        op_number: 1,
        previous_digest: Digest::ZERO,
        kind: OperationKind::Barrier,
        body: &body,
    };
    let second = CanonicalOperation {
        op_number: 2,
        previous_digest: logical_operation_digest(&first),
        ..first
    };
    let mut image = encode_segment_header(&header).to_vec();
    let start = crate::GroupStart::new(1, image.len() as u64, ChainPosition::GENESIS);
    let group = encode_group(&header, start, &[first, second]).unwrap();
    image.extend_from_slice(group.as_bytes());
    image
}

fn images() -> Vec<Vec<u8>> {
    let mut images = Vec::new();
    let (group, _) = fixture(ChainPosition::GENESIS, 0);
    // A long zero tail after a group larger than a chunk.
    let mut image = group.clone();
    image.resize(image.len() + TAIL, 0);
    images.push(image);
    // Bytes from an earlier use, then zeros.
    let mut image = group.clone();
    image.extend_from_slice(&[99; 4096]);
    image.resize(image.len() + TAIL, 0);
    images.push(image);
    // Zeros, then stale bytes far past the window of the log end.
    let mut image = group.clone();
    image.resize(image.len() + TAIL / 2, 0);
    image.extend_from_slice(&[99; 4096]);
    image.resize(image.len() + TAIL / 2, 0);
    images.push(image);
    // Zeros, then stale bytes that end the file.
    let mut image = group.clone();
    image.resize(image.len() + TAIL, 0);
    image.extend_from_slice(&[99; 4096]);
    images.push(image);
    // A torn group at the end of the file.
    let mut image = group;
    image.truncate(image.len() - 1);
    images.push(image);
    // A group longer than the first window, whole and torn.
    let mut image = large_group();
    image.resize(image.len() + TAIL, 0);
    images.push(image);
    let mut image = large_group();
    image.truncate(image.len() - 1);
    images.push(image);
    // A damaged group that a later group marks durable, and one it does not.
    for marks in [[0, 1, 2], [0, 1, 1]] {
        let (mut image, ends) = marked_groups(marks);
        image[ends[0] as usize + 200] ^= 1;
        image.resize(image.len() + TAIL, 0);
        images.push(image);
    }
    images
}

#[test]
fn windowed_recovery_matches_whole_image_recovery_in_bounded_memory() {
    for image in images() {
        for strict in [false, true] {
            let mut validation = validation([None; 2]);
            validation.discard_damaged_tail = !strict;
            let (whole, _) = run(prepare_async(
                image.as_slice(),
                Start {
                    generation: JournalGeneration(2),
                    first_group_number: 1,
                    initial_chain: ChainPosition::GENESIS,
                },
                DecodeLimits::default(),
                validation,
            ));
            for chunk in [4096, 12 * 1024, 64 * 1024] {
                let (result, held) = windowed(&image, chunk, validation);
                assert_eq!(outcome(&result), outcome(&whole), "chunk {chunk}");
                assert!(
                    held <= 2 * 64 * 1024 + chunk,
                    "chunk {chunk} held {held} of {}",
                    image.len()
                );
            }
        }
    }
}
