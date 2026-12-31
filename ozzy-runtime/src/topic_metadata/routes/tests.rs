use super::*;
use ozzy_proto::RequestId;

const EARLIER: LinkSessionId = LinkSessionId::from_bytes([4; 16]);
const CURRENT: LinkSessionId = LinkSessionId::from_bytes([5; 16]);

fn peer(value: u8) -> NodeId {
    NodeId::from_bytes([value; 16])
}

fn route(view: u64, leader: Option<NodeId>) -> RouteState {
    let partition = &crate::topic_metadata::tests::page(0, 4).partitions[0];
    RouteState {
        group: partition.group,
        config_epoch: partition.config_epoch,
        partition: partition.incarnation,
        members: partition.members.clone().into(),
        view,
        leader,
    }
}

fn watched() -> WatchedRoute {
    let pages = [crate::topic_metadata::tests::page(0, 4)];
    let topic = TopicMetadata::from_pages(pages, 4).unwrap();
    WatchedRoute::new(Arc::new(topic), route(0, None).group)
}

fn snapshot(routes: Vec<RouteState>) -> Snapshot {
    Snapshot {
        watch: RequestId::from_bytes([5; 16]),
        partitions: 4,
        routes,
    }
}

/// What the brokers 1, 2, and so on report, all on their current session.
fn reported(routes: &[RouteState]) -> RouteObservations {
    (1..)
        .zip(routes)
        .fold(RouteObservations::default(), |seen, (broker, route)| {
            seen.replacing(peer(broker), CURRENT, Some(route))
        })
}

fn selected(seen: &RouteObservations) -> Result<Option<RouteState>, RouteHintError> {
    seen.matching(|_, session| session == CURRENT)
}

fn leader(seen: &RouteObservations) -> Result<Option<NodeId>, RouteHintError> {
    Ok(selected(seen)?.and_then(|route| route.leader))
}

#[test]
fn only_observations_of_current_sessions_count() {
    let old = route(99, Some(peer(1)));
    let new = route(7, Some(peer(2)));
    let seen = RouteObservations::default()
        .replacing(peer(1), EARLIER, Some(&old))
        .replacing(peer(2), CURRENT, Some(&new));
    assert_eq!(selected(&seen), Ok(Some(new.clone())));
    assert_eq!(seen.matching(|_, _| true), Ok(Some(old)));
    // A broker has one observation, that of its last session.
    let newest = route(100, Some(peer(3)));
    let seen = seen.replacing(peer(1), CURRENT, Some(&newest));
    assert_eq!(selected(&seen), Ok(Some(newest)));
    let seen = seen.replacing(peer(1), CURRENT, None);
    assert_eq!(selected(&seen), Ok(Some(new)));
}

#[test]
fn a_delayed_snapshot_keeps_a_newer_update() {
    let mut watched = watched();
    watched.update(route(8, Some(peer(2)))).unwrap();
    // Nothing counts before the snapshot.
    assert!(watched.needs_snapshot());
    assert_eq!(watched.observed(), None);
    let late = snapshot(vec![route(7, Some(peer(1)))]);
    watched.snapshot(late).unwrap();
    assert!(!watched.needs_snapshot());
    assert_eq!(watched.observed(), Some(&route(8, Some(peer(2)))));
    watched.update(route(6, Some(peer(3)))).unwrap();
    assert_eq!(watched.observed(), Some(&route(8, Some(peer(2)))));
}

#[test]
fn a_lost_notice_hides_the_route_until_the_next_snapshot() {
    let mut watched = watched();
    let current = route(7, Some(peer(1)));
    watched.snapshot(snapshot(vec![current.clone()])).unwrap();
    watched.resync();
    assert!(watched.needs_snapshot());
    assert_eq!(watched.observed(), None);
    watched.snapshot(snapshot(vec![current.clone()])).unwrap();
    assert_eq!(watched.observed(), Some(&current));
}

#[test]
fn an_update_can_name_the_leader_of_a_view_once() {
    let mut watched = watched();
    watched.snapshot(snapshot(vec![route(7, None)])).unwrap();
    let led = route(7, Some(peer(2)));
    watched.update(led.clone()).unwrap();
    watched.update(route(7, None)).unwrap();
    assert_eq!(watched.observed(), Some(&led));
    let other = route(7, Some(peer(3)));
    assert_eq!(watched.update(other), Err(RouteHintError::Conflict));
    assert_eq!(watched.observed(), Some(&led));
}

#[test]
fn a_foreign_route_changes_nothing_at_any_view() {
    let mut watched = watched();
    let current = route(7, Some(peer(1)));
    watched.snapshot(snapshot(vec![current.clone()])).unwrap();
    let mut members = route(u64::MAX, Some(peer(2)));
    members.members = [peer(3), peer(2), peer(1)].into();
    let mut epoch = route(u64::MAX, Some(peer(2)));
    epoch.config_epoch += 1;
    for foreign in [members, epoch] {
        let refused = Err(RouteHintError::Invalid);
        assert_eq!(watched.update(foreign.clone()), refused);
        assert_eq!(watched.snapshot(snapshot(vec![foreign])), refused);
    }
    // Another partition of the same topic, and not exactly one route.
    let page = crate::topic_metadata::tests::page(0, 4);
    let mut other = route(u64::MAX, None);
    other.group = page.partitions[1].group;
    other.config_epoch = page.partitions[1].config_epoch;
    other.partition = page.partitions[1].incarnation;
    other.members = page.partitions[1].members.clone().into();
    assert_eq!(watched.update(other.clone()), Err(RouteHintError::Stale));
    for routes in [vec![other], vec![], vec![current.clone(), current.clone()]] {
        let refused = Err(RouteHintError::Conflict);
        assert_eq!(watched.snapshot(snapshot(routes)), refused);
    }
    assert_eq!(watched.observed(), Some(&current));
    assert!(!watched.needs_snapshot());
}

#[test]
fn the_highest_view_resolves_old_conflicts() {
    let seen = reported(&[
        route(7, Some(peer(1))),
        route(7, Some(peer(2))),
        route(8, Some(peer(3))),
    ]);
    assert_eq!(leader(&seen), Ok(Some(peer(3))));
}

#[test]
fn one_copys_newer_view_without_a_leader_does_not_hide_the_leader() {
    // A recovering copy can report a view the other two never joined.
    let led = route(7, Some(peer(2)));
    let seen = reported(&[led.clone(), led.clone(), route(8, None)]);
    assert_eq!(selected(&seen), Ok(Some(led)));
}

#[test]
fn a_majority_in_a_newer_view_hides_the_old_leader_until_it_names_a_new_one() {
    let seen = reported(&[route(7, Some(peer(2))), route(8, None), route(8, None)]);
    assert_eq!(selected(&seen), Ok(Some(route(8, None))));
    // The new leader's own word is enough.
    let led = route(8, Some(peer(3)));
    let seen = seen.replacing(peer(3), CURRENT, Some(&led));
    assert_eq!(selected(&seen), Ok(Some(led)));
}

/// The followers finished view 8 before its leader, broker 2, did.
#[test]
fn a_leader_that_still_starts_its_view_is_waited_for() {
    let follows = route(8, Some(peer(2)));
    let seen = reported(&[follows.clone(), route(8, None), follows.clone()]);
    assert_eq!(selected(&seen), Ok(Some(route(8, None))));
    let ready = seen.replacing(peer(2), CURRENT, Some(&follows));
    assert_eq!(leader(&ready), Ok(Some(peer(2))));
    // Without its own word, or with an old one, the others count.
    let silent = seen.replacing(peer(2), CURRENT, None);
    assert_eq!(leader(&silent), Ok(Some(peer(2))));
    let behind = seen.replacing(peer(2), CURRENT, Some(&route(7, None)));
    assert_eq!(leader(&behind), Ok(Some(peer(2))));
}

#[test]
fn a_newer_view_is_followed_when_no_older_leader_is_known() {
    let seen = reported(&[route(7, None), route(8, None)]);
    assert_eq!(selected(&seen), Ok(Some(route(8, None))));
}

#[test]
fn a_lone_newer_view_naming_a_leader_wins() {
    let old = route(7, Some(peer(2)));
    let seen = reported(&[old.clone(), old, route(8, Some(peer(3)))]);
    assert_eq!(leader(&seen), Ok(Some(peer(3))));
}

#[test]
fn conflicting_leaders_fail_unless_a_newer_view_is_reported() {
    let seen = reported(&[route(7, Some(peer(1))), route(7, Some(peer(2)))]);
    assert_eq!(selected(&seen), Err(RouteHintError::Conflict));
    let seen = seen.replacing(peer(3), CURRENT, Some(&route(8, None)));
    assert_eq!(selected(&seen), Ok(Some(route(8, None))));
}
