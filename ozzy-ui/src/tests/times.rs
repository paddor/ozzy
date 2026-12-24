//! What the counters of a broker say: how long things take, and whom it
//! refuses.

use super::*;

/// Totals of the events that times come from.
fn taken(uptime_ms: u64, totals: [u64; 5]) -> Reply {
    let events = [
        "append_timed",
        "append_confirm_us",
        "io_sync",
        "io_sync_us",
        "io_slow",
    ];
    Reply::Counters(Counters {
        uptime_ms,
        events: events.map(|name| (name.into(), EventKind::Count)).into(),
        totals: totals.into(),
        threads: Vec::new(),
    })
}

#[test]
fn a_broker_shows_what_things_took_since_the_last_look() {
    let mut app = connected();
    app.reply(0, taken(1_000, [10, 1_000_000, 5, 5_000_000, 0]));
    assert_shows(&mut app, &["Disk           write -, sync -"]);
    // Four appends in 5 ms together, and two syncs in 170 us. What was before
    // does not count.
    app.reply(0, taken(3_000, [14, 1_005_000, 7, 5_000_170, 0]));
    assert_shows(
        &mut app,
        &["Confirm        1.25 ms", "write -, sync 85.0 us"],
    );
    assert_eq!(wrong(&app), []);
    app.reply(0, taken(5_000, [14, 1_005_000, 9, 5_300_170, 2]));
    assert_shows(&mut app, &["Confirm        -", "write -, sync 150 ms"]);
    let slow = "broker-a: 1.00 disk operations a second take over 100 ms";
    assert_eq!(wrong(&app), [(Severity::Warning, slow.to_owned())]);
    app.reply(0, taken(7_000, [15, 1_005_100, 9, 5_300_170, 2]));
    assert_eq!(wrong(&app), []);
}

/// The refused client only sees that nobody answers.
#[test]
fn a_connection_with_an_unknown_key_is_a_problem_while_it_is_tried() {
    let mut app = connected();
    let refused = |uptime_ms, total| {
        Reply::Counters(Counters {
            uptime_ms,
            events: vec![("client_key_refusal".into(), EventKind::Count)],
            totals: vec![total],
            threads: Vec::new(),
        })
    };
    app.reply(0, refused(1_000, 3));
    assert_eq!(wrong(&app), []);
    app.reply(0, refused(3_000, 7));
    let told = "broker-a: refuses 2.00 connections a second";
    assert_eq!(wrong(&app), [(Severity::Warning, told.to_owned())]);
    app.reply(0, refused(5_000, 7));
    assert_eq!(wrong(&app), []);
}
