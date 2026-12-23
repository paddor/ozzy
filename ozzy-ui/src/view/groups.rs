//! The Groups screen: consumer groups, and the members and cursors of one.

use super::list::plain;
use crate::{
    App,
    app::Selectable,
    model::{ClientLinks, GroupRow},
    table::{Column, Line, Value, column},
};
use ozzy_proto::{ConsumerMemberId, NodeId};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
};

const MEMBERS: [Column; 5] = [
    column("Member", 8, true),
    column("Owns", 4, true),
    column("Client", 36, false),
    column("Holder", 20, false),
    column("Address", 15, true),
];

pub(super) fn draw(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let [list, below] =
        Layout::vertical([Constraint::Percentage(45), Constraint::Min(0)]).areas(area);
    app.draw_list(frame, list, Selectable::Groups, "Groups");
    let Some(group) = app.selected_group() else {
        return app.draw_list(frame, below, Selectable::Cursors, "Cursors");
    };
    let title = format!("Cursors of {} (record offsets)", group.label);
    let members = members(&group, &app.cluster.clients());
    let shown = (members.len() as u16 + 3).min(below.height / 2);
    let [top, bottom] =
        Layout::vertical([Constraint::Length(shown), Constraint::Min(0)]).areas(below);
    let revision = group.status.map(|status| status.revision);
    let heading = match revision {
        Some(revision) => format!("Members (plan revision {revision})"),
        None => "Members (no plan here)".into(),
    };
    frame.render_widget(plain(&MEMBERS, &members, heading, top), top);
    app.draw_list(frame, bottom, Selectable::Cursors, title);
}

/// The members of the committed plan, how many cursors each owns, and where
/// its client is.
fn members(group: &GroupRow<'_>, clients: &[ClientLinks<'_>]) -> Vec<Line> {
    let line = |(member, node): &(ConsumerMemberId, NodeId)| {
        let cursors = group.cursors.iter();
        let owns = cursors.filter(|row| row.cursor.member == Some(*member));
        let member = member.to_string();
        let client = clients.iter().find(|client| client.row.node == *node);
        let holder = client.and_then(|client| client.row.holder.clone());
        let values = vec![
            Value::text(member.clone()),
            Value::count(owns.count() as u64),
            Value::text(node.to_string()),
            Value::text(holder.unwrap_or_default()),
            Value::maybe(client, |client| Value::text(client.address())),
        ];
        Line::new(member, values)
    };
    let members = group.status.iter().flat_map(|status| &status.members);
    members.map(line).collect()
}
