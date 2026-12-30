use super::*;
use crate::{IndexBuildLimits, IndexStages, PreparedOperationRecords, SharedJournalOperation};
use ozzy_journal::operation::canonical_body_digest;
use std::path::PathBuf;

fn stage_limits() -> IndexBuildLimits {
    IndexBuildLimits {
        max_entry_buffer_bytes: 1024,
        ..indexes::build_limits()
    }
}

/// Write APPENDs `numbers` and a barrier as one group through a pipeline, as
/// the owner does, and stage their rows unless `stages` is `None`. Barrier IDs
/// descend, so their runs need sorting. Returns why staging stopped, if it did.
fn write(
    controller: &mut Controller,
    journal: Journal,
    stages: Option<&mut IndexStages>,
    numbers: std::ops::RangeInclusive<u8>,
) -> (Journal, Option<crate::IndexBuildError>) {
    let barrier = vec![0xff - numbers.end(); 16];
    let bodies: Vec<_> = numbers
        .map(|number| (OperationKind::Append, indexes::append_body(number)))
        .chain([(OperationKind::Barrier, barrier)])
        .collect();
    let mut chain = journal.writer.written_position().next_chain();
    let mut records = Vec::new();
    let mut operations = Vec::new();
    for (kind, bytes) in &bodies {
        let operation = CanonicalOperation {
            kind: *kind,
            body: bytes,
            op_number: chain.next_op_number(),
            previous_digest: chain.previous_digest(),
            ..operation(&journal)
        };
        chain = crate::ChainPosition::new(
            operation.op_number + 1,
            ozzy_journal::operation::logical_operation_digest(&operation),
        );
        records.push(
            PreparedOperationRecords::new(
                operation.header(),
                bytes.clone().into(),
                limits().operations,
            )
            .unwrap(),
        );
        operations.push(SharedJournalOperation {
            header: operation.header(),
            body_digest: canonical_body_digest(bytes),
            body: bytes.clone().into(),
        });
    }
    let backing = bodies.iter().map(|(_, bytes)| bytes.len()).sum();
    let mut pipeline = Pipeline::begin(Box::new(journal), 1).unwrap();
    let group = pipeline
        .begin_group_encoding()
        .unwrap()
        .encode(operations)
        .unwrap();
    let work = pipeline.prepare(group, backing).unwrap();
    let completed = drive(controller, work.write());
    let locations = pipeline.complete(completed).unwrap();
    let journal = pipeline.finish().unwrap();
    let stopped =
        stages.and_then(|stages| stages.written(&journal, &locations, &records, stage_limits()));
    (journal, stopped)
}

/// Run staging jobs until none is left. Returns the paths they opened or
/// removed.
fn run_stage_work(controller: &mut Controller, stages: &mut IndexStages) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    while let Some(work) = stages.take_work() {
        let done = drive_with(controller, work.run(), |operation| {
            if let ozzy_io::Operation::RemoveDirectory { path } = operation {
                paths.push(path.clone());
            }
            ozzy_io::simulation::Effect::Normal
        });
        assert!(stages.complete_work(done).is_none());
    }
    paths
}

/// Write APPENDs `first..first + count` in groups of `group`, staging their
/// rows and running staging jobs after each group.
fn write_staged(
    controller: &mut Controller,
    mut journal: Journal,
    stages: &mut IndexStages,
    first: u8,
    count: u8,
) -> Journal {
    for start in (first..first + count).step_by(5) {
        let stopped;
        let numbers = start..=(start + 4).min(first + count - 1);
        (journal, stopped) = write(controller, journal, Some(stages), numbers);
        assert!(stopped.is_none());
        run_stage_work(controller, stages);
    }
    journal
}

fn roll(controller: &mut Controller, journal: &mut Journal, stages: &mut IndexStages) {
    drive(controller, journal.roll_active(32768, 4)).unwrap();
    stages.rolled(journal);
}

/// Run the next index job. Returns the segment files it opened.
fn index_job(
    controller: &mut Controller,
    journal: &Journal,
    stages: &mut IndexStages,
) -> Vec<PathBuf> {
    let job = journal
        .prepare_index_job(stage_limits(), stages)
        .unwrap()
        .unwrap();
    let mut opened = Vec::new();
    let built = drive_with(controller, job.run(), |operation| {
        if let ozzy_io::Operation::Open { path, .. } = operation
            && path.starts_with("/group/segments")
        {
            opened.push(path.clone());
        }
        ozzy_io::simulation::Effect::Normal
    });
    assert!(built.valid(), "{:?}", built.failure());
    opened
}

const NONE: [PathBuf; 0] = [];

#[test]
fn staged_indexes_match_ones_built_from_the_sealed_segments_without_reading_them() {
    let (mut controller, journal) = empty_journal();
    let mut stages = IndexStages::default();
    let mut journal = write_staged(&mut controller, journal, &mut stages, 0, 20);
    roll(&mut controller, &mut journal, &mut stages);
    assert_eq!(index_job(&mut controller, &journal, &mut stages), NONE);
    journal = write_staged(&mut controller, journal, &mut stages, 20, 20);
    roll(&mut controller, &mut journal, &mut stages);
    assert_eq!(index_job(&mut controller, &journal, &mut stages), NONE);
    assert!(journal.sealed_indexes_validated());

    for segment in [1, 2] {
        let (_, source) = journal.index_source(segment).unwrap();
        let path = journal
            .root()
            .join("indexes")
            .join(crate::segment_index_name(source));
        let published = controller.image().bytes(&path, false).unwrap().to_vec();
        drive(
            &mut controller,
            journal.access.done(ozzy_io::Operation::RemoveFile { path }),
        )
        .unwrap();
        let read = drive(
            &mut controller,
            journal.build_sealed_index(segment, stage_limits()),
        )
        .unwrap();
        assert_eq!((read.batch_count(), read.operation_count()), (20, 4));
        assert_eq!(read.as_bytes(), published);
    }
}

/// As after a view change that keeps the log.
#[test]
fn a_new_writer_of_the_same_segment_goes_on_with_its_stage() {
    let (mut controller, journal) = empty_journal();
    let mut stages = IndexStages::default();
    let mut journal = write_staged(&mut controller, journal, &mut stages, 0, 10);
    let written = journal.writer.written_position();
    drive(&mut controller, journal.sync_through(written)).unwrap();
    let request = suffix::keeping(&journal);
    let journal = drive(&mut controller, journal.keep_suffix(request))
        .unwrap()
        .unwrap();
    stages.rebind(&journal);
    let mut journal = write_staged(&mut controller, journal, &mut stages, 10, 10);
    roll(&mut controller, &mut journal, &mut stages);
    assert_eq!(index_job(&mut controller, &journal, &mut stages), NONE);
    assert!(journal.sealed_indexes_validated());
}

#[test]
fn a_gap_abandons_the_stage_and_the_index_reads_the_sealed_segment() {
    let (mut controller, journal) = empty_journal();
    let mut stages = IndexStages::default();
    let journal = write_staged(&mut controller, journal, &mut stages, 0, 12);
    let (journal, stopped) = write(&mut controller, journal, None, 12..=12);
    assert!(stopped.is_none());
    let (mut journal, stopped) = write(&mut controller, journal, Some(&mut stages), 13..=13);
    assert!(matches!(
        stopped,
        Some(crate::IndexBuildError::SourceMismatch)
    ));
    let removed = run_stage_work(&mut controller, &mut stages);
    assert_eq!(removed.len(), 1, "{removed:?}");
    assert!(removed[0].starts_with("/group/staging"));
    roll(&mut controller, &mut journal, &mut stages);
    assert_ne!(index_job(&mut controller, &journal, &mut stages), NONE);
    assert!(journal.sealed_indexes_validated());
}

#[test]
fn rows_that_outrun_their_staging_runs_leave_the_index_to_the_sealed_segment() {
    let (mut controller, mut journal) = empty_journal();
    let mut stages = IndexStages::default();
    let mut stopped = None;
    for first in (0..35).step_by(5) {
        (journal, stopped) = write(
            &mut controller,
            journal,
            Some(&mut stages),
            first..=first + 4,
        );
        if stopped.is_some() {
            break;
        }
    }
    let limit = stage_limits().max_entry_buffer_bytes;
    assert!(
        matches!(stopped, Some(crate::IndexBuildError::StagingBehind { limit: l }) if l == limit),
        "{stopped:?}"
    );
    run_stage_work(&mut controller, &mut stages);
    roll(&mut controller, &mut journal, &mut stages);
    assert_ne!(index_job(&mut controller, &journal, &mut stages), NONE);
    assert!(journal.sealed_indexes_validated());
}

#[test]
fn a_segment_written_before_staging_is_not_staged() {
    let (mut controller, journal) = empty_journal();
    let mut stages = IndexStages::default();
    let (journal, stopped) = write(&mut controller, journal, None, 0..=0);
    assert!(stopped.is_none());
    let mut journal = write_staged(&mut controller, journal, &mut stages, 1, 15);
    assert!(stages.take_work().is_none());
    roll(&mut controller, &mut journal, &mut stages);
    assert_ne!(index_job(&mut controller, &journal, &mut stages), NONE);
}
