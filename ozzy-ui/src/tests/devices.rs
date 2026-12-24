//! Devices that run out of room.

use super::*;
use ozzy_proto::admin::{DeviceRow, Space};

const GIB: u64 = 1 << 30;

fn device(name: &str, shards: Vec<u32>, available: u64) -> DeviceRow {
    DeviceRow {
        name: name.into(),
        root: format!("/data/{name}"),
        shards,
        space: Some(Space {
            total: 1024 * GIB,
            available,
        }),
    }
}

fn devices(app: &mut App, rows: &[DeviceRow]) {
    app.reply(0, Reply::Devices(rows.to_vec()));
}

#[test]
fn a_device_with_little_room_is_a_problem() {
    let mut app = connected();
    // 1 TiB: 64 GiB count as little, not a tenth of it.
    devices(&mut app, &[device("ssd", vec![0], 65 * GIB)]);
    assert_eq!(wrong(&app), []);
    let expected = [
        "ssd: 65.0 GiB free of 1.00 TiB",
        "/data/ssd holds 0 B",
        "6%",
    ];
    assert_shows(&mut app, &expected);
    for (left, severity, says) in [
        (63, Severity::Warning, "63.0 GiB"),
        (15, Severity::Critical, "15.0 GiB"),
    ] {
        devices(&mut app, &[device("ssd", vec![0], left * GIB)]);
        let what = format!("broker-a: device ssd has {says} left");
        assert_eq!(wrong(&app), [(severity, what)]);
    }
    let silent = DeviceRow {
        space: None,
        ..device("ssd", vec![0], 0)
    };
    devices(&mut app, &[silent]);
    assert_eq!(wrong(&app), []);
    assert_shows(&mut app, &["ssd: unknown free space"]);
}

/// Each device counts the partitions of its own shards.
#[test]
fn topics_that_may_outgrow_their_device_are_a_problem() {
    let mut app = connected();
    let keeping = |index, bytes: u64| {
        let mut row = status(index, 10, A);
        let mut log = log(10, Vec::new(), Vec::new());
        log.retention_bytes = NonZeroU64::new(log.segment_bytes + bytes);
        row.log = Some(log);
        row
    };
    // Shard 0 has partitions 0 and 2, shard 1 has partition 1.
    let rows = vec![
        keeping(0, 60 * GIB),
        keeping(1, 80 * GIB),
        keeping(2, 60 * GIB),
    ];
    app.reply(0, reported(rows));
    let rows = [
        device("fast", vec![0], 100 * GIB),
        device("slow", vec![1], 100 * GIB),
    ];
    devices(&mut app, &rows);
    let what = "broker-a: device fast has 100 GiB left, and topics may take 120 GiB";
    assert_eq!(wrong(&app), [(Severity::Warning, what.to_owned())]);
}
