//! The Clients screen, and the clients of a group's members.

use super::*;
use ozzy_proto::admin::ClientRow;

const OTHER: NodeId = NodeId::from_bytes([4; 16]);

fn client(node: NodeId, connected_ms: u64) -> ClientRow {
    ClientRow {
        node,
        holder: Some("principal billing".into()),
        address: Some("10.0.0.7".parse().unwrap()),
        connected_ms,
        produces: false,
        consumes: true,
    }
}

/// The screen's line about `node`.
fn line(app: &mut App, node: NodeId) -> String {
    let text = screen(app);
    let node = node.to_string();
    let line = text.lines().find(|line| line.contains(&node));
    line.unwrap_or_else(|| panic!("no {node}:\n{text}")).into()
}

/// A client of two brokers is one line, with its group and the longer of its
/// connections.
#[test]
fn a_client_shows_its_holder_its_brokers_and_its_groups() {
    let mut app = connected();
    assert!(!app.requests(0).contains(&Request::Clients));
    app.reply(0, grouped(1_000, true));
    show(&mut app, Screen::Clients);
    assert_eq!(app.screen(), Screen::Clients);
    for broker in 0..3 {
        assert!(app.requests(broker).contains(&Request::Clients));
    }
    let local = ClientRow {
        holder: None,
        address: None,
        produces: true,
        consumes: false,
        ..client(OTHER, 1_000)
    };
    app.reply(0, Reply::Clients(vec![client(C, 5_000), local]));
    app.reply(1, Reply::Clients(vec![client(C, 65_000)]));
    let reader = line(&mut app, C);
    for expected in [
        "principal billing",
        "10.0.0.7",
        "reads",
        "00:01:05",
        "broker-a broker-b",
        "orders/workers",
    ] {
        assert!(reader.contains(expected), "{expected}: {reader}");
    }
    let writer = line(&mut app, OTHER);
    for expected in ["local", "writes", "00:00:01", "broker-a"] {
        assert!(writer.contains(expected), "{expected}: {writer}");
    }
    // What a broker said before it went away is over.
    app.link(0, false);
    assert!(!screen(&mut app).contains(&OTHER.to_string()));
}

#[test]
fn a_group_shows_where_its_members_are() {
    let mut app = connected();
    app.reply(0, grouped(1_000, true));
    show(&mut app, Screen::Groups);
    assert!(app.requests(1).contains(&Request::Clients));
    app.reply(1, Reply::Clients(vec![client(C, 5_000)]));
    let member = line(&mut app, C);
    assert!(member.contains("principal billing"), "{member}");
    assert!(member.contains("10.0.0.7"), "{member}");
}
