//! The Partitions and Replication screens.

use super::{CONTEXT, counters, list::plain};
use crate::{
    App,
    app::Selectable,
    cluster::Cluster,
    counters::REPAIRS,
    format,
    model::PartitionRow,
    rows::copies,
    table::{Column, Line, Value, column},
};
use ozzy_proto::{NodeId, admin::PartitionLog};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Stylize},
};
use std::borrow::Cow;

pub(super) fn draw(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let [list, below] = Layout::vertical([Constraint::Min(0), Constraint::Length(1)]).areas(area);
    app.draw_list(frame, list, Selectable::Partitions, "Partitions");
    let rows = app.partitions();
    if let Some(row) = chosen(app, Selectable::Partitions, &rows) {
        frame.render_widget(detail(row).fg(CONTEXT), below);
    }
}

pub(super) fn draw_replication(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let brokers = app.cluster.brokers().len() as u16;
    // A box takes three lines beside its rows: its borders and the titles.
    let [top, list, below] = Layout::vertical([
        Constraint::Length((brokers.max(REPAIRS.len() as u16)) + 3),
        Constraint::Min(0),
        Constraint::Length(brokers + 3),
    ])
    .areas(area);
    let [links_area, repairs] =
        Layout::horizontal([Constraint::Percentage(50), Constraint::Min(0)]).areas(top);
    let (columns, lines) = links(&app.cluster);
    let table = plain(&columns, &lines, "Links (from, to)", links_area);
    frame.render_widget(table, links_area);
    if let Some(member) = app.cluster.current() {
        let title = format!("Repairs of {}", member.name());
        let rows = member.facts.labeled(&REPAIRS);
        frame.render_widget(counters(&rows, title, repairs), repairs);
    }
    let title = "Replication (broker columns: operations behind)";
    app.draw_list(frame, list, Selectable::Replicas, title);
    let rows = app.partitions();
    if let Some(row) = chosen(app, Selectable::Replicas, &rows) {
        let (columns, lines) = copies(&app.cluster, row);
        let table = plain(
            &columns,
            &lines,
            format!("Copies of {}", row.label()),
            below,
        );
        frame.render_widget(table, below);
    }
}

/// The row that `table` selects.
fn chosen<'r, 'a>(
    app: &App,
    table: Selectable,
    rows: &'r [PartitionRow<'a>],
) -> Option<&'r PartitionRow<'a>> {
    let key = app.chosen(table)?;
    rows.iter().find(|row| row.group.to_string() == key)
}

/// Which broker reaches which, as each one says.
fn links(cluster: &Cluster) -> (Vec<Column>, Vec<Line>) {
    let to = |(name, _): &(String, NodeId)| Column {
        title: Cow::Owned(name.clone()),
        width: (name.len() as u16).max(6),
        keep: true,
    };
    let mut columns = vec![column("Broker", 8, true)];
    columns.extend(cluster.brokers().iter().map(to));
    let line = |(name, from): &(String, NodeId)| {
        let member = cluster.member(*from);
        let links = member.and_then(|member| member.facts.connections.as_ref());
        let link = |(_, to): &(String, NodeId)| {
            if from == to {
                return Value::text("-").color(Color::DarkGray);
            }
            let mut links = links.iter().flat_map(|links| &links.brokers);
            match links.find(|(id, _)| id == to) {
                Some((_, true)) => Value::text("up").color(Color::Green),
                Some((_, false)) => Value::text("down").color(Color::Red),
                None => Value::text("?").color(Color::DarkGray),
            }
        };
        let mut values = vec![Value::text(name.clone())];
        values.extend(cluster.brokers().iter().map(link));
        Line::new(name.clone(), values)
    };
    (columns, cluster.brokers().iter().map(line).collect())
}

/// The selected partition's group, its limits, and what it waits for.
fn detail(row: &PartitionRow<'_>) -> String {
    let note = match row.best() {
        None => "no answer from its shard",
        Some(best) if best.status.disk_pending => "journal action outstanding",
        Some(_) => "",
    };
    let limits = row.log().map(|(log, _)| limits(log)).unwrap_or_default();
    format!(" group {}{limits}  {note}", row.group)
}

fn limits(log: &PartitionLog) -> String {
    let age = log.retention_age_millis;
    let age = age.map(|age| format!("age {}", format::age(age.get())));
    let bytes = log.retention_bytes;
    let bytes = bytes.map(|bytes| format!("size {}", format::bytes(bytes.get() as f64)));
    let mut retention = age.into_iter().chain(bytes).collect::<Vec<_>>().join(", ");
    if retention.is_empty() {
        retention = "keep all".into();
    }
    let dedup = log.dedup_limit.map_or_else(String::new, |limit| {
        let (taken, limit) = (format::count(log.dedup_entries), format::count(limit.get()));
        format!("  dedup {taken} of {limit}")
    });
    let revision = log.policy_revision;
    format!("  retention {retention} (revision {revision}){dedup}")
}
