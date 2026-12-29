//! What a Prometheus server gets.

use super::*;
use crate::metrics::page;
use ozzy_proto::admin::{DeviceRow, Space};

fn assert_has(page: &str, lines: &[&str]) {
    for line in lines {
        let found = page.lines().any(|one| one == *line);
        assert!(found, "no line {line:?} in\n{page}");
    }
}

#[test]
fn metrics_name_brokers_partitions_groups_and_devices() {
    let mut app = connected();
    app.reply(0, counters(2_500, 10));
    app.reply(0, grouped(2_500, true));
    app.reply(
        0,
        Reply::Connections(Connections {
            brokers: vec![(B, true), (C, false)],
            clients: 3,
            clock_paused: false,
            clock_offsets: Vec::new(),
        }),
    );
    app.reply(
        0,
        Reply::Devices(vec![DeviceRow {
            name: "a \"fast\" one".into(),
            root: "/data".into(),
            shards: vec![0],
            space: Some(Space {
                total: 1 << 40,
                available: 1 << 39,
            }),
        }]),
    );
    let text = page(&app.cluster);
    assert_has(
        &text,
        &[
            "# TYPE ozzy_up gauge",
            "ozzy_up{broker=\"broker-b\"} 1",
            "ozzy_uptime_seconds{broker=\"broker-a\"} 2.5",
            "ozzy_clients{broker=\"broker-a\"} 3",
            "ozzy_clients_limit{broker=\"broker-c\"} 64",
            "ozzy_link_up{broker=\"broker-a\",to=\"broker-b\"} 1",
            "ozzy_link_up{broker=\"broker-a\",to=\"broker-c\"} 0",
            "ozzy_device_free_bytes{broker=\"broker-a\",device=\"a \\\"fast\\\" one\"} 549755813888",
            "# TYPE ozzy_events_total counter",
            "ozzy_events_total{broker=\"broker-a\",event=\"io_write_bytes\"} 40960",
            "ozzy_level{broker=\"broker-a\",event=\"dedup_live_entries\"} 5",
            "ozzy_partition_leader{broker=\"broker-a\",topic=\"orders\",partition=\"0\"} 1",
            "ozzy_partition_leader{broker=\"broker-b\",topic=\"orders\",partition=\"0\"} 0",
            "ozzy_partition_serves{topic=\"orders\",partition=\"1\"} 1",
            "ozzy_partition_next_offset{topic=\"orders\",partition=\"0\"} 40",
            "ozzy_partition_damaged_segments{broker=\"broker-a\",topic=\"orders\",partition=\"0\"} 0",
            "ozzy_group_members{topic=\"orders\",group=\"workers\"} 1",
            "ozzy_group_lag_records{topic=\"orders\",group=\"workers\",partition=\"0\"} 10",
        ],
    );
    // A scraper takes each metric once, with all its samples together.
    let types = text.lines().filter(|line| line.starts_with("# TYPE "));
    let mut names: Vec<_> = types.collect();
    let all = names.len();
    names.sort_unstable();
    names.dedup();
    assert_eq!(names.len(), all);
}

#[test]
fn a_broker_that_is_gone_only_says_so() {
    let mut app = connected();
    app.reply(0, counters(2_500, 10));
    app.reply(0, partitions(2_500, 10));
    app.link(0, false);
    let text = page(&app.cluster);
    assert_has(
        &text,
        &[
            "ozzy_up{broker=\"broker-a\"} 0",
            "ozzy_up{broker=\"broker-b\"} 1",
            "ozzy_problems{severity=\"warning\"} 1",
        ],
    );
    assert!(!text.contains("ozzy_uptime_seconds{broker=\"broker-a\"}"));
    assert!(!text.contains("ozzy_events_total"), "{text}");
    for broker in [1, 2] {
        app.link(broker, false);
    }
    // Nobody is there to ask, but that nobody serves them is known.
    let text = page(&app.cluster);
    assert_has(
        &text,
        &[
            "ozzy_problems{severity=\"critical\"} 1",
            "ozzy_partition_serves{topic=\"orders\",partition=\"0\"} 0",
        ],
    );
    let known = ["ozzy_partition_leader", "ozzy_partition_next", "ozzy_group"];
    assert!(!known.iter().any(|name| text.contains(name)), "{text}");
}
