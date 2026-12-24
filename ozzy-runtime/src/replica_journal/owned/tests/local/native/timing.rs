//! How long appends take to confirm, as telemetry counts it.

use super::*;
use crate::profiling::events;

/// Appends this thread timed.
fn timed() -> u64 {
    let name = "append_timed";
    let mut events = events().into_iter();
    events.find(|(event, _)| *event == name).unwrap().1
}

#[test]
fn a_partition_times_one_append_at_a_time() {
    let (mut controller, io) = setup();
    let mut actor = actor(&mut controller, io, 1);
    let mut intake = intake(&mut actor);
    let hint = actor.authority_hint();
    let mut output = Vec::new();
    let peer = link(70, 80);
    let opened = open(hint.authority, peer, Mode::Resume, None, 42);
    intake.receive(&opened, peer, hint).unwrap();
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(timed(), 0, "opening a producer is no append");
    // Both are in flight together.
    for (writer, peer) in [(40, peer), (30, link(71, 81))] {
        let hint = actor.authority_hint();
        let request = append(hint.authority, peer, writer, 0, 1);
        let received = intake.receive(&request, peer, hint).unwrap();
        assert_eq!(received, NativeReceive::Accepted);
    }
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(timed(), 1);
    let hint = actor.authority_hint();
    let request = append(hint.authority, peer, 40, 1, 1);
    intake.receive(&request, peer, hint).unwrap();
    settle(&mut controller, &mut actor, &mut intake, &mut output);
    assert_eq!(timed(), 2, "the next one is timed again");
    close(&mut controller, actor);
}
