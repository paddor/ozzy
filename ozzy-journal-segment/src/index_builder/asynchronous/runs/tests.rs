use super::*;
use crate::test_io::drive_with;
use ozzy_io::{
    Limits, Local, Quota,
    simulation::{Config, Controller, Effect, Image, ImageLimits},
};
use std::path::Path;

fn controller() -> (Controller, Access) {
    let quota = Quota {
        operations: 4,
        bytes: 1024 * 1024,
    };
    let (controller, mut clients) = Controller::new(
        Config {
            limits: Limits {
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
        Image::default(),
    )
    .unwrap();
    (controller, Access::new(Local::new(clients.remove(0)), None))
}

/// Write `bytes` through an output in 64 KiB chunks; the ranges each
/// write-behind started.
fn write(image: bool, bytes: &[u8]) -> (Controller, Vec<(u64, u64)>) {
    let (mut controller, access) = controller();
    let mut ranges = Vec::new();
    let written = drive_with(
        &mut controller,
        async {
            let file = access
                .open("/index".into(), OpenMode::CreateNew, false, false)
                .await?;
            let chunk = 64 * 1024;
            let mut output = if image {
                Output::image(&access, &file, chunk, bytes.len())
            } else {
                Output::new(&access, &file, chunk)
            };
            output.push(bytes).await?;
            output.flush().await?;
            if image {
                output.write_behind().await?;
                assert_eq!(output.into_image()?.0, bytes);
            }
            Ok::<_, IndexBuildError>(())
        },
        |operation| {
            if let Operation::WriteBehind { offset, length, .. } = operation {
                ranges.push((*offset, *length));
            }
            Effect::Normal
        },
    );
    written.unwrap();
    (controller, ranges)
}

#[test]
fn index_files_and_runs_write_behind_their_bytes_in_order() {
    let bytes: Vec<u8> = (0..600 * 1024).map(|byte| byte as u8).collect();
    let (controller, ranges) = write(true, &bytes);
    let window = 256 * 1024;
    // Each starts where the last ended, once its bytes are written; the
    // last covers the tail.
    assert_eq!(
        ranges,
        [(0, window), (window, window), (2 * window, 88 * 1024)]
    );
    let file = controller
        .image()
        .bytes(Path::new("/index"), false)
        .unwrap();
    assert_eq!(file, bytes);
    // A run writes behind each full window and leaves its tail to the
    // kernel.
    let (_, ranges) = write(false, &bytes);
    assert_eq!(ranges, [(0, window), (window, window)]);
}
