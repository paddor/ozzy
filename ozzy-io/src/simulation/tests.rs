// Fault schedules are driven explicitly, with no wall-clock sleeps.

mod lane;
mod namespace;

use super::*;
use crate::{Completed, Handle, OpenMode, Quota, SyncMode, WriteBuffer};
use std::future::Future;
use std::path::PathBuf;

fn config() -> Config {
    Config {
        limits: Limits {
            shards: 2,
            data: Quota {
                operations: 16,
                bytes: 512 * 1024,
            },
            progress: Quota {
                operations: 8,
                bytes: 512 * 1024,
            },
        },
        handles: 16,
        image: ImageLimits {
            nodes: 128,
            directory_entries: 512,
            file_bytes: 1024 * 1024,
            total_bytes: 4 * 1024 * 1024,
        },
        trace_events: 10_000,
    }
}

#[test]
fn local_partition_tasks_share_one_lane_without_holding_it_across_awaits() {
    let (mut controller, mut clients) = Controller::new(config(), Image::default()).unwrap();
    let lane = crate::Local::new(clients.remove(0));
    let other = lane.clone();
    let mut first = std::pin::pin!(lane.execute(
        Class::Data,
        Operation::CreateDirectory {
            path: "/first".into()
        }
    ));
    let mut second = std::pin::pin!(other.execute(
        Class::Data,
        Operation::CreateDirectory {
            path: "/second".into()
        }
    ));
    let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
    assert!(first.as_mut().poll(&mut cx).is_pending());
    assert!(second.as_mut().poll(&mut cx).is_pending());
    let jobs = controller.jobs();
    assert_eq!(jobs.len(), 2);
    assert_eq!(lane.admission().used(0, Class::Data).operations, 2);
    controller.execute(jobs[1].0, Effect::Normal).unwrap();
    controller.deliver(jobs[1].0).unwrap();
    assert!(matches!(
        second.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(_))
    ));
    assert!(first.as_mut().poll(&mut cx).is_pending());
    controller.execute(jobs[0].0, Effect::Normal).unwrap();
    controller.deliver(jobs[0].0).unwrap();
    assert!(matches!(
        first.as_mut().poll(&mut cx),
        std::task::Poll::Ready(Ok(_))
    ));
    assert!(
        controller
            .image()
            .exists(std::path::Path::new("/first"), false)
    );
    assert!(
        controller
            .image()
            .exists(std::path::Path::new("/second"), false)
    );
}

struct Harness {
    controller: Controller,
    clients: Vec<Client>,
}

impl Harness {
    fn new() -> Self {
        Self::from_image(Image::default())
    }
    fn from_image(image: Image) -> Self {
        let (controller, clients) = Controller::new(config(), image).unwrap();
        Self {
            controller,
            clients,
        }
    }

    fn submit(&mut self, operation: Operation) -> (JobId, Completion) {
        let completion = self.clients[0].submit(Class::Data, operation).unwrap();
        let id = self.controller.jobs().last().unwrap().0;
        (id, completion)
    }

    async fn perform(&mut self, operation: Operation, effect: Effect) -> io::Result<Completed> {
        let (id, completion) = self.submit(operation);
        self.controller.execute(id, effect).unwrap();
        self.controller.deliver(id).unwrap();
        completion.await
    }

    async fn run(&mut self, operation: Operation) -> Completed {
        self.perform(operation, Effect::Normal).await.unwrap()
    }

    async fn open(&mut self, path: &str, mode: OpenMode) -> Handle {
        let value = self
            .run(Operation::Open {
                path: path.into(),
                mode,
                direct: false,
                data_sync: false,
            })
            .await;
        let Outcome::Opened(handle) = &*value else {
            panic!("opened file")
        };
        handle.clone()
    }

    async fn directory(&mut self, path: &str) -> Handle {
        let value = self
            .run(Operation::OpenDirectory { path: path.into() })
            .await;
        let Outcome::Opened(handle) = &*value else {
            panic!("opened directory")
        };
        handle.clone()
    }

    async fn sync(&mut self, handle: &Handle) {
        self.run(Operation::Sync {
            handle: handle.clone(),
            mode: SyncMode::All,
        })
        .await;
    }

    async fn established(&mut self, bytes: &[u8]) -> Handle {
        let file = self.open("/data", OpenMode::CreateNew).await;
        self.run(write(&file, 0, bytes)).await;
        self.sync(&file).await;
        let root = self.directory("/").await;
        self.sync(&root).await;
        file
    }
}

fn write(handle: &Handle, offset: u64, bytes: &[u8]) -> Operation {
    Operation::Write {
        handle: handle.clone(),
        offset,
        data: WriteBuffer::from_vec(bytes.to_vec()),
    }
}

#[tokio::test]
async fn file_and_directory_barriers_are_independent() {
    for sync_file in [false, true] {
        for sync_directory in [false, true] {
            let mut harness = Harness::new();
            let file = harness.open("/data", OpenMode::CreateNew).await;
            harness.run(write(&file, 0, b"payload")).await;
            if sync_file {
                harness.sync(&file).await;
            }
            if sync_directory {
                let root = harness.directory("/").await;
                harness.sync(&root).await;
            }
            let (image, _) = harness.controller.crash(true).unwrap();
            assert_eq!(image.exists(Path::new("/data"), false), sync_directory);
            if sync_directory {
                assert_eq!(
                    image.bytes(Path::new("/data"), false).unwrap(),
                    if sync_file {
                        b"payload".as_slice()
                    } else {
                        &[]
                    }
                );
            }
        }
    }
}

#[tokio::test]
async fn crash_between_physical_durability_and_observation_keeps_bytes_not_success() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    let (write_id, mut written) = harness.submit(write(&file, 0, b"new"));
    harness
        .controller
        .execute(write_id, Effect::Normal)
        .unwrap();
    let (sync_id, mut synced) = harness.submit(Operation::Sync {
        handle: file,
        mode: SyncMode::Data,
    });
    harness.controller.execute(sync_id, Effect::Normal).unwrap();
    assert!(futures::poll!(&mut written).is_pending());
    assert!(futures::poll!(&mut synced).is_pending());
    let (image, trace) = harness.controller.crash(true).unwrap();
    assert_eq!(image.bytes(Path::new("/data"), false).unwrap(), b"new");
    assert_eq!(written.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(synced.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert!(!trace.contains(&Event::Deliver(sync_id)));
}

#[tokio::test]
async fn execution_order_and_delivery_order_are_independent() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    let (first_id, mut first) = harness.submit(write(&file, 0, b"one"));
    let (read_id, read) = harness.submit(Operation::Read {
        handle: file.clone(),
        offset: 0,
        length: 3,
    });
    let (second_id, second) = harness.submit(write(&file, 0, b"two"));
    harness
        .controller
        .execute(first_id, Effect::Normal)
        .unwrap();
    harness.controller.execute(read_id, Effect::Normal).unwrap();
    harness
        .controller
        .execute(second_id, Effect::Normal)
        .unwrap();
    harness.controller.deliver(second_id).unwrap();
    assert!(matches!(*second.await.unwrap(), Outcome::Written(3)));
    assert!(futures::poll!(&mut first).is_pending());
    harness.controller.deliver(read_id).unwrap();
    let value = read.await.unwrap();
    let Outcome::Read(bytes) = &*value else {
        panic!("read response")
    };
    assert_eq!(bytes.as_slice(), b"one");
    harness.controller.deliver(first_id).unwrap();
    assert!(matches!(*first.await.unwrap(), Outcome::Written(3)));
    assert_eq!(
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), false)
            .unwrap(),
        b"two"
    );
    assert_eq!(
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), true)
            .unwrap(),
        b"old"
    );
}

#[tokio::test]
async fn later_write_can_reach_media_while_an_earlier_group_is_a_hole() {
    let mut harness = Harness::new();
    let file = harness.established(b"protect!").await;
    harness
        .run(Operation::SetLength {
            handle: file.clone(),
            length: 24,
        })
        .await;
    harness.sync(&file).await;
    let (_missing_id, missing) = harness.submit(write(&file, 8, b"BBBBBBBB"));
    let (late_id, late) = harness.submit(write(&file, 16, b"CCCCCCCC"));
    harness.controller.execute(late_id, Effect::Normal).unwrap();
    harness
        .controller
        .persist_range(Path::new("/data"), 16..24)
        .unwrap();
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(
        image.bytes(Path::new("/data"), false).unwrap(),
        b"protect!\0\0\0\0\0\0\0\0CCCCCCCC"
    );
    assert_eq!(missing.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
    assert_eq!(late.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
}

#[tokio::test]
async fn extend_grows_with_zeros_never_shrinks_and_waits_for_a_barrier() {
    let mut harness = Harness::new();
    let file = harness.established(b"protect!").await;
    for length in [16, 4] {
        harness
            .run(Operation::Extend {
                handle: file.clone(),
                length,
            })
            .await;
    }
    let bytes = |harness: &Harness, durable| {
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), durable)
            .unwrap()
            .to_vec()
    };
    assert_eq!(bytes(&harness, false), b"protect!\0\0\0\0\0\0\0\0");
    assert_eq!(bytes(&harness, true), b"protect!");
    harness.sync(&file).await;
    assert_eq!(bytes(&harness, true), b"protect!\0\0\0\0\0\0\0\0");
}

#[tokio::test]
async fn unsynced_runs_list_cached_blocks_once_per_file() {
    let mut harness = Harness::new();
    let file = harness.established(b"protect!").await;
    harness
        .run(Operation::HardLink {
            source: "/data".into(),
            destination: "/link".into(),
        })
        .await;
    harness.run(write(&file, 2, b"XY")).await;
    harness.run(write(&file, 12, b"ZZ")).await;
    let new = harness.open("/new", OpenMode::CreateNew).await;
    harness.run(write(&new, 0, b"n")).await;
    assert_eq!(
        harness.controller.image().unsynced_runs(4),
        [
            (PathBuf::from("/data"), 0..4),
            (PathBuf::from("/data"), 8..14),
            (PathBuf::from("/new"), 0..1)
        ]
    );
    harness
        .controller
        .persist_range(Path::new("/data"), 8..14)
        .unwrap();
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(
        image.bytes(Path::new("/data"), true).unwrap(),
        b"protect!\0\0\0\0ZZ"
    );
    assert_eq!(image.unsynced_runs(4), []);
}

#[tokio::test]
async fn short_writes_errors_and_torn_persistence_are_explicit() {
    let mut harness = Harness::new();
    let file = harness.established(b"original").await;
    let result = harness
        .perform(write(&file, 0, b"01234567"), Effect::Short(3))
        .await
        .unwrap();
    assert!(matches!(*result, Outcome::Written(3)));
    drop(result);
    assert_eq!(
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), false)
            .unwrap(),
        b"012ginal"
    );
    let error = harness
        .perform(
            write(&file, 3, b"ABCDE"),
            Effect::WriteThenError {
                bytes: 2,
                error: io::ErrorKind::Other,
            },
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::Other);
    harness
        .controller
        .persist_range(Path::new("/data"), 1..4)
        .unwrap();
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(image.bytes(Path::new("/data"), false).unwrap(), b"o12Ainal");
}

#[tokio::test]
async fn failed_barrier_may_have_persisted_data_but_never_returns_success() {
    for effect in [
        Effect::FailBefore(io::ErrorKind::Other),
        Effect::FailAfter(io::ErrorKind::Other),
    ] {
        let mut harness = Harness::new();
        let file = harness.established(b"old").await;
        harness.run(write(&file, 0, b"new")).await;
        let error = harness
            .perform(
                Operation::Sync {
                    handle: file,
                    mode: SyncMode::All,
                },
                effect,
            )
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::Other);
        let (image, _) = harness.controller.crash(true).unwrap();
        assert_eq!(
            image.bytes(Path::new("/data"), false).unwrap(),
            if matches!(effect, Effect::FailBefore(_)) {
                b"old"
            } else {
                b"new"
            }
        );
    }
}

#[tokio::test]
async fn process_death_is_not_power_loss_and_old_handles_never_reactivate() {
    for power_loss in [false, true] {
        let mut harness = Harness::new();
        let file = harness.established(b"old").await;
        harness.run(write(&file, 0, b"new")).await;
        let (old_id, pending) = harness.submit(write(&file, 0, b"bad"));
        let (image, _) = harness.controller.crash(power_loss).unwrap();
        assert_eq!(pending.await.unwrap_err().kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(
            harness.clients[0]
                .submit(
                    Class::Data,
                    Operation::Metadata {
                        handle: file.clone()
                    }
                )
                .unwrap_err()
                .error
                .kind(),
            io::ErrorKind::BrokenPipe
        );
        let mut restarted = Harness::from_image(image);
        let error = restarted
            .perform(Operation::Metadata { handle: file }, Effect::Normal)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(
            restarted
                .controller
                .image()
                .bytes(Path::new("/data"), false)
                .unwrap(),
            if power_loss { b"old" } else { b"new" }
        );
        let (_id, _completion) = restarted.submit(Operation::OpenDirectory { path: "/".into() });
        assert_eq!(
            restarted
                .controller
                .execute(old_id, Effect::Normal)
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidInput
        );
    }
}

#[tokio::test]
async fn canceled_observation_keeps_admitted_work_and_charges_until_release() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    let (id, completion) = harness.submit(write(&file, 0, b"new"));
    drop(completion);
    assert_eq!(
        harness
            .controller
            .admission()
            .used(0, Class::Data)
            .operations,
        1
    );
    harness.controller.execute(id, Effect::Normal).unwrap();
    assert_eq!(
        harness
            .controller
            .admission()
            .used(0, Class::Data)
            .operations,
        1
    );
    harness.controller.deliver(id).unwrap();
    assert_eq!(
        harness.controller.admission().used(0, Class::Data),
        Quota::default()
    );
    assert_eq!(
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), false)
            .unwrap(),
        b"new"
    );
}

#[tokio::test]
async fn shutdown_waits_for_execution_not_for_result_observation() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    let (id, mut completion) = harness.submit(write(&file, 0, b"new"));
    let drain = harness.controller.begin_shutdown().unwrap().wait();
    tokio::pin!(drain);
    assert!(futures::poll!(&mut drain).is_pending());
    assert_eq!(
        harness.clients[0]
            .submit(Class::Progress, Operation::Metadata { handle: file })
            .unwrap_err()
            .error
            .kind(),
        io::ErrorKind::BrokenPipe
    );
    harness.controller.execute(id, Effect::Normal).unwrap();
    drain.await;
    assert!(futures::poll!(&mut completion).is_pending());
    harness.controller.deliver(id).unwrap();
    assert!(matches!(*completion.await.unwrap(), Outcome::Written(3)));
}

#[tokio::test]
async fn file_length_can_persist_without_its_new_bytes() {
    let mut harness = Harness::new();
    let file = harness.established(b"safe").await;
    harness.run(write(&file, 4, b"lost")).await;
    harness
        .controller
        .persist_length(Path::new("/data"))
        .unwrap();
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(
        image.bytes(Path::new("/data"), false).unwrap(),
        b"safe\0\0\0\0"
    );
}

#[tokio::test]
async fn data_sync_write_does_not_flush_other_dirty_ranges() {
    let mut harness = Harness::new();
    let buffered = harness.established(b"old-old").await;
    let value = harness
        .run(Operation::Open {
            path: "/data".into(),
            mode: OpenMode::ReadWrite,
            direct: false,
            data_sync: true,
        })
        .await;
    let Outcome::Opened(handle) = &*value else {
        panic!("open response")
    };
    let synced = handle.clone();
    drop(value);
    harness.run(write(&buffered, 0, b"bad")).await;
    harness.run(write(&synced, 4, b"new")).await;
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(image.bytes(Path::new("/data"), false).unwrap(), b"old-new");
}

/// The file after `effect` on writing `new` at 0 and at 4, with a barrier: as
/// the page cache holds it, and as a power loss leaves it.
async fn write_synced(effect: Effect) -> (io::Result<usize>, Vec<u8>, Vec<u8>) {
    let mut harness = Harness::new();
    let handle = harness.established(b"old-old").await;
    let operation = Operation::WriteSynced {
        handle,
        offset: 0,
        copy: Some(4),
        data: b"new"[..].into(),
    };
    let result = harness.perform(operation, effect).await;
    let result = result.map(|done| match *done {
        Outcome::Written(bytes) => bytes,
        _ => panic!("a write result"),
    });
    let path = Path::new("/data");
    let cached = harness.controller.image().bytes(path, false).unwrap();
    let cached = cached.to_vec();
    let (image, _) = harness.controller.crash(true).unwrap();
    (result, cached, image.bytes(path, false).unwrap().to_vec())
}

#[tokio::test]
async fn a_synced_write_is_durable_only_as_a_whole() {
    let (result, cached, durable) = write_synced(Effect::Normal).await;
    assert_eq!(result.unwrap(), 6);
    assert_eq!((&cached[..], &durable[..]), (&b"new-new"[..], &cached[..]));
    let prefixes = [
        "old-old", "nld-old", "ned-old", "new-old", "new-nld", "new-ned",
    ];
    for (bytes, expected) in prefixes.into_iter().enumerate() {
        let error = io::ErrorKind::Other;
        let short = write_synced(Effect::Short(bytes)).await;
        assert_eq!(short.0.unwrap(), bytes);
        let failed = write_synced(Effect::WriteThenError { bytes, error }).await;
        assert_eq!(failed.0.unwrap_err().kind(), error);
        for (cached, durable) in [(short.1, short.2), (failed.1, failed.2)] {
            assert_eq!(cached, expected.as_bytes());
            assert_eq!(durable, b"old-old");
        }
    }
    let (result, cached, durable) = write_synced(Effect::SkipBarrier).await;
    assert_eq!(result.unwrap(), 6);
    assert_eq!(
        (&cached[..], &durable[..]),
        (&b"new-new"[..], &b"old-old"[..])
    );
}

#[tokio::test]
async fn invalid_schedule_and_storage_limits_leave_operation_or_image_intact() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    let (id, completion) = harness.submit(Operation::Sync {
        handle: file.clone(),
        mode: SyncMode::Data,
    });
    assert_eq!(
        harness
            .controller
            .execute(id, Effect::Short(1))
            .unwrap_err()
            .kind(),
        io::ErrorKind::InvalidInput
    );
    assert_eq!(
        harness.controller.deliver(id).unwrap_err().kind(),
        io::ErrorKind::InvalidInput
    );
    harness.controller.execute(id, Effect::Normal).unwrap();
    harness.controller.deliver(id).unwrap();
    completion.await.unwrap();
    let error = harness
        .perform(
            Operation::SetLength {
                handle: file,
                length: 2 * 1024 * 1024,
            },
            Effect::Normal,
        )
        .await
        .unwrap_err();
    assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    assert_eq!(
        harness
            .controller
            .image()
            .bytes(Path::new("/data"), false)
            .unwrap(),
        b"old"
    );
}

#[tokio::test]
async fn device_space_refuses_growth_but_not_allocated_or_freed_space() {
    let allocate = |handle: &Handle, length| Operation::Allocate {
        handle: handle.clone(),
        offset: 0,
        length,
    };
    let mut harness = Harness::new();
    let file = harness.open("/data", OpenMode::CreateNew).await;
    let other = harness.open("/other", OpenMode::CreateNew).await;
    harness.controller.limit_space(Some(8192));
    harness.run(allocate(&file, 4096)).await;
    harness.run(write(&file, 0, &[1; 4096])).await;
    harness.run(allocate(&file, 4096)).await;
    for operation in [allocate(&other, 8192), write(&other, 0, &[2; 8192])] {
        let error = harness
            .perform(operation, Effect::Normal)
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::StorageFull);
    }
    harness
        .run(Operation::RemoveFile {
            path: "/data".into(),
        })
        .await;
    harness.run(Operation::Close { handle: file }).await;
    harness.run(allocate(&other, 8192)).await;
    assert_eq!(harness.controller.image().used_space(), 8192);
    harness.controller.limit_space(None);
    harness.run(write(&other, 8192, &[3; 4096])).await;
}

#[tokio::test]
async fn free_space_is_what_growth_can_still_claim() {
    async fn free(harness: &mut Harness, path: &str) -> io::Result<u64> {
        let operation = Operation::FreeSpace { path: path.into() };
        let completed = harness.perform(operation, Effect::Normal).await?;
        let Outcome::FreeSpace(bytes) = &*completed else {
            panic!("free space response")
        };
        Ok(*bytes)
    }
    let mut harness = Harness::new();
    let file = harness.open("/data", OpenMode::CreateNew).await;
    assert_eq!(free(&mut harness, "/").await.unwrap(), u64::MAX);
    harness.controller.limit_space(Some(8192));
    assert_eq!(free(&mut harness, "/").await.unwrap(), 8192);
    harness
        .run(Operation::Allocate {
            handle: file,
            offset: 0,
            length: 4096,
        })
        .await;
    assert_eq!(free(&mut harness, "/data").await.unwrap(), 4096);
    harness.controller.limit_space(Some(1024));
    assert_eq!(free(&mut harness, "/").await.unwrap(), 0);
    assert_eq!(
        free(&mut harness, "/missing").await.unwrap_err().kind(),
        io::ErrorKind::NotFound
    );
}

#[tokio::test]
async fn trace_limit_refuses_the_next_event_without_losing_the_pending_reply() {
    let mut configuration = config();
    configuration.trace_events = 1;
    let (controller, clients) = Controller::new(configuration, Image::default()).unwrap();
    let mut harness = Harness {
        controller,
        clients,
    };
    let (id, mut completion) = harness.submit(Operation::OpenDirectory { path: "/".into() });
    harness.controller.execute(id, Effect::Normal).unwrap();
    assert_eq!(
        harness.controller.deliver(id).unwrap_err().kind(),
        io::ErrorKind::StorageFull
    );
    assert_eq!(harness.controller.jobs(), [(id, Stage::Executed)]);
    assert!(futures::poll!(&mut completion).is_pending());
    drop(harness.controller);
    assert_eq!(
        completion.await.unwrap_err().kind(),
        io::ErrorKind::BrokenPipe
    );
}

async fn seeded_schedule(mut seed: u64) -> (Vec<Event>, Vec<u8>) {
    let mut random = || {
        seed ^= seed << 13;
        seed ^= seed >> 7;
        seed ^= seed << 17;
        seed
    };
    let mut harness = Harness::new();
    let file = harness.established(&[0; 32]).await;
    let mut dirty = [0_u8; 32];
    let mut stable = dirty;
    for group in 0..8 {
        let mut jobs = Vec::new();
        for index in group * 4..group * 4 + 4 {
            let byte = (random() % 255 + 1) as u8;
            let (id, completion) = harness.submit(write(&file, index as u64, &[byte]));
            jobs.push((id, Some(completion), index, byte, Effect::Normal));
        }
        if random() & 1 != 0 {
            jobs.reverse();
        }
        for (id, completion, index, byte, expected) in &mut jobs {
            let effect = match random() % 3 {
                0 => Effect::Normal,
                1 => Effect::Short(0),
                _ => Effect::WriteThenError {
                    bytes: 1,
                    error: io::ErrorKind::Other,
                },
            };
            harness.controller.execute(*id, effect).unwrap();
            *expected = effect;
            if effect != Effect::Short(0) {
                dirty[*index] = *byte;
            }
            if random() & 1 != 0 {
                harness
                    .controller
                    .persist_range(Path::new("/data"), *index..*index + 1)
                    .unwrap();
                stable[*index] = dirty[*index];
            }
            if random() & 1 != 0 {
                drop(completion.take());
            }
        }
        if random() & 1 != 0 {
            jobs.reverse();
        }
        for (id, completion, _, _, expected) in jobs {
            harness.controller.deliver(id).unwrap();
            if let Some(completion) = completion {
                let result = completion.await;
                match expected {
                    Effect::WriteThenError { error, .. } => {
                        assert_eq!(result.unwrap_err().kind(), error);
                    }
                    Effect::Short(count) => assert!(
                        matches!(*result.unwrap(), Outcome::Written(actual) if actual == count)
                    ),
                    Effect::Normal => assert!(matches!(*result.unwrap(), Outcome::Written(1))),
                    _ => unreachable!(),
                }
            }
        }
        if random() % 4 == 0 {
            harness.sync(&file).await;
            stable = dirty;
        }
        assert_eq!(
            harness
                .controller
                .image()
                .bytes(Path::new("/data"), false)
                .unwrap(),
            dirty
        );
        assert_eq!(
            harness
                .controller
                .image()
                .bytes(Path::new("/data"), true)
                .unwrap(),
            stable
        );
    }
    let (image, trace) = harness.controller.crash(true).unwrap();
    let bytes = image.bytes(Path::new("/data"), false).unwrap().to_vec();
    assert_eq!(bytes, stable);
    (trace, bytes)
}

#[tokio::test]
async fn seeded_schedules_reproduce_exact_events_and_independent_byte_oracle() {
    for seed in 1..=16 {
        assert_eq!(
            seeded_schedule(seed).await,
            seeded_schedule(seed).await,
            "seed {seed}"
        );
    }
}

#[tokio::test]
async fn skipped_barriers_report_success_without_persisting() {
    let mut harness = Harness::new();
    let file = harness.established(b"old").await;
    harness.run(write(&file, 0, b"new")).await;
    let sync = Operation::Sync {
        handle: file.clone(),
        mode: SyncMode::All,
    };
    harness.perform(sync, Effect::SkipBarrier).await.unwrap();
    let value = harness
        .run(Operation::Open {
            path: "/data".into(),
            mode: OpenMode::ReadWrite,
            direct: false,
            data_sync: true,
        })
        .await;
    let Outcome::Opened(synced) = &*value else {
        panic!("open response")
    };
    let synced = synced.clone();
    drop(value);
    harness
        .perform(write(&synced, 3, b"!"), Effect::SkipBarrier)
        .await
        .unwrap();
    drop(synced);
    let (image, _) = harness.controller.crash(true).unwrap();
    assert_eq!(image.bytes(Path::new("/data"), false).unwrap(), b"old");
}

#[tokio::test]
async fn a_created_file_is_durable_as_a_whole_once_its_directory_is() {
    let error = io::ErrorKind::Other;
    for (effect, cached, durable) in [
        (Effect::Normal, Some("bytes"), "bytes"),
        (Effect::SkipBarrier, Some("bytes"), ""),
        (Effect::WriteThenError { bytes: 2, error }, Some("by"), ""),
        (Effect::FailAfter(error), Some("bytes"), "bytes"),
        (Effect::FailBefore(error), None, ""),
    ] {
        for synced in [false, true] {
            let mut harness = Harness::new();
            let create = Operation::CreateFile {
                path: "/file".into(),
                data: b"bytes"[..].into(),
            };
            let created = harness.perform(create, effect).await;
            let whole = matches!(effect, Effect::Normal | Effect::SkipBarrier);
            assert_eq!(created.is_ok(), whole);
            if synced {
                let root = harness.directory("/").await;
                harness.sync(&root).await;
            }
            let path = Path::new("/file");
            let read = |image: &Image| {
                let bytes = image.bytes(path, false).ok()?;
                Some(String::from_utf8(bytes.to_vec()).unwrap())
            };
            assert_eq!(read(harness.controller.image()).as_deref(), cached);
            let (image, _) = harness.controller.crash(true).unwrap();
            let expected = (synced && cached.is_some()).then_some(durable);
            assert_eq!(read(&image).as_deref(), expected, "{effect:?} {synced}");
        }
    }
}
