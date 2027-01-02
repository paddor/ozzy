use super::*;
use crate::replica_journal::ShardJournalConfig;
use std::path::Path;

/// The seeded journal, whose partition may keep 32 KiB from now on.
fn bounded() -> (Controller, OwnedJournal, Driver) {
    let (mut controller, io) = setup();
    let (mut journal, mut driver) = seed(&mut controller, io, local_config());
    let body = OperationBody::PartitionPolicy(PartitionPolicy {
        partition: partition(),
        expected_revision: 1,
        new_revision: 2,
        retention: RetentionPolicy {
            max_age_millis: None,
            max_bytes: NonZeroU64::new(32768),
        },
        operation_id: OperationId::from_bytes([97; 16]),
    });
    let mut buffer = journal.lease_proposal_buffer().unwrap();
    buffer
        .push(
            body.kind(),
            &encode_operation_body(&body, journal.limits.operations).unwrap(),
        )
        .unwrap();
    commit(&mut controller, &mut journal, &mut driver, buffer);
    (controller, journal, driver)
}

#[test]
fn local_retention_drains_eligible_debt_at_fixed_time_and_confirms_foreground_work() {
    use crate::replica_actor::{LocalActor, LocalActorConfig, PartitionActor, PartitionActors};
    let (mut controller, journal, driver) = bounded();
    let before = driver.snapshot().applied;
    let mut actor = LocalActor::new(
        journal,
        driver,
        LocalActorConfig {
            retention_interval: Some(std::time::Duration::from_secs(1)),
            ..Default::default()
        },
        || 999,
    )
    .unwrap();
    let mut buffer = actor.lease_proposal_buffer().unwrap();
    buffer
        .push(ozzy_journal::operation::OperationKind::Barrier, &[98; 16])
        .unwrap();
    let mut foreground = Box::pin(actor.take_submitter().unwrap().try_submit(buffer).unwrap());
    let mut actors =
        PartitionActors::new(vec![PartitionActor::Local(Box::new(actor))], 1, 1).unwrap();
    let mut confirmed = false;
    let mut segments = Vec::new();
    for _ in 0..10000 {
        assert!(
            actors
                .poll_progress(
                    &mut Context::from_waker(Waker::noop()),
                    std::time::Duration::from_secs(1),
                    |_, _| panic!("local actor has no replica transport"),
                )
                .is_pending()
        );
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
        if !confirmed && let Poll::Ready(result) = poll(foreground.as_mut()) {
            assert!(matches!(
                result.unwrap().outcome,
                crate::replica_actor::ProposalOutcome::Committed { through, .. }
                    if through.op.0 == before.op.0 + 1
            ));
            confirmed = true;
        }
        let manifest = selected_manifest(&controller);
        segments = manifest.segments.iter().map(|r| r.segment_id).collect();
        if confirmed && segments == [3] {
            break;
        }
    }
    assert!(
        confirmed,
        "eligible retention debt starved foreground confirmation"
    );
    assert_eq!(segments, [3], "eligible debt waited for another timer tick");
    drop(foreground);
    drive(&mut controller, actors.shutdown()).unwrap();
}

/// The due turn waits for the write in flight, and the next proposal for the
/// turn. Both take as long as the disk, so neither may ask for more rounds.
#[test]
fn a_proposal_behind_a_due_retention_turn_waits_without_rounds() {
    use crate::replica_actor::{LocalActor, LocalActorConfig, PartitionActor, PartitionActors};
    use std::sync::atomic::{AtomicUsize, Ordering};
    struct Wakes(AtomicUsize);
    impl std::task::Wake for Wakes {
        fn wake(self: std::sync::Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }
    let (mut controller, journal, driver) = bounded();
    let config = LocalActorConfig {
        retention_interval: Some(std::time::Duration::from_secs(1)),
        ..Default::default()
    };
    let mut actor = LocalActor::new(journal, driver, config, || 999).unwrap();
    let mut buffers = [98, 99].map(|id| {
        let mut buffer = actor.lease_proposal_buffer().unwrap();
        buffer
            .push(ozzy_journal::operation::OperationKind::Barrier, &[id; 16])
            .unwrap();
        Some(buffer)
    });
    let mut submitter = actor.take_submitter().unwrap();
    let mut submit = |n: usize| {
        let buffer = buffers[n].take().unwrap();
        Box::pin(submitter.try_submit(buffer).unwrap())
    };
    let mut actors =
        PartitionActors::new(vec![PartitionActor::Local(Box::new(actor))], 1, 1).unwrap();
    let counted = std::sync::Arc::new(Wakes(AtomicUsize::new(0)));
    let waker = Waker::from(counted.clone());
    let mut turns = |millis, count| {
        for _ in 0..count {
            let polled = actors.poll_progress(
                &mut Context::from_waker(&waker),
                std::time::Duration::from_millis(millis),
                |_, _| panic!("local actor has no replica transport"),
            );
            assert!(polled.is_pending());
        }
    };
    let mut first = submit(0);
    turns(1, 20);
    assert!(
        !controller.jobs().is_empty(),
        "the write waits for the disk"
    );
    let mut second = submit(1);
    turns(2000, 20);
    let before = counted.0.load(Ordering::Relaxed);
    turns(2000, 20);
    assert_eq!(counted.0.load(Ordering::Relaxed), before);
    for _ in 0..1000 {
        turns(2000, 1);
        for (id, _) in controller.jobs() {
            controller.execute(id, Effect::Normal).unwrap();
            controller.deliver(id).unwrap();
        }
    }
    assert!(poll(first.as_mut()).is_ready());
    assert!(poll(second.as_mut()).is_ready());
    drop((first, second));
    drive(&mut controller, actors.shutdown()).unwrap();
}

#[test]
fn automatic_retention_reuses_a_checkpoint_without_an_intervening_append() {
    let (mut controller, mut journal, driver) = bounded();
    let ticket = driver.begin_validation().unwrap();
    let selected = retire(&mut controller, &mut journal, ticket, 92, &[1]);
    let mut adapter = journal
        .into_shard_journal(ShardJournalConfig::default(), || 999)
        .unwrap();
    for id in [93, 94, 95] {
        let mut completion = Box::pin(
            adapter
                .retention_turn(ticket, OperationId::from_bytes([id; 16]), true)
                .unwrap(),
        );
        let turn = drive(
            &mut controller,
            std::future::poll_fn(|cx| {
                assert!(
                    adapter.poll_stopped(cx).is_pending(),
                    "retention must not fence the journal"
                );
                completion.as_mut().poll(cx)
            }),
        )
        .unwrap();
        assert!(turn.enabled);
        assert!(turn.proposal.is_none());
        drive(
            &mut controller,
            std::future::poll_fn(|cx| {
                assert!(adapter.poll_stopped(cx).is_pending());
                if adapter.retention_busy() {
                    cx.waker().wake_by_ref();
                    Poll::Pending
                } else {
                    Poll::Ready(())
                }
            }),
        );
        let manifest = selected_manifest(&controller);
        assert_eq!(manifest.checkpoint, Some(selected));
        assert_eq!(
            manifest
                .segments
                .iter()
                .map(|r| r.segment_id)
                .collect::<Vec<_>>(),
            [3]
        );
        assert_eq!(prefix(manifest.accepted), ticket.accepted());
        assert_eq!(prefix(manifest.committed), ticket.committed());
    }
    drive(&mut controller, adapter.shutdown()).unwrap();
}

fn selected_manifest(controller: &Controller) -> ozzy_journal_segment::Manifest {
    let image = controller.image();
    let current = ozzy_journal_segment::decode_current(
        image.bytes(Path::new("/local/CURRENT"), false).unwrap(),
    )
    .unwrap();
    ozzy_journal_segment::decode_manifest(
        image
            .bytes(
                &Path::new("/local").join(format!("MANIFEST.{}", current.generation)),
                false,
            )
            .unwrap(),
        ozzy_journal_segment::MetadataLimits::default(),
    )
    .unwrap()
}
