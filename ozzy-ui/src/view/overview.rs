//! The Overview screen: what is wrong, every broker, and how much goes on.

use super::{CONTEXT, counters, pairs};
use crate::{
    App,
    app::Selectable,
    cluster::{Cluster, Link, Member},
    counters::{CONFIRM, OVERVIEW, SYNC, WRITE},
    devices::Device,
    facts::Facts,
    format,
    health::problems,
    history::{History, Series},
    model::Copies,
};
use ratatui::{
    Frame,
    layout::{Constraint, Layout, Rect},
    style::{Color, Stylize},
    text::Line,
    widgets::{Block, Paragraph, Sparkline},
};

/// Width of the selected broker's facts; fits a UUID.
const FACTS: u16 = 53;
/// Lines of each graph below its title.
const GRAPH: u16 = 2;

pub(super) fn draw(app: &mut App, frame: &mut Frame<'_>, area: Rect) {
    let problems = problems(&app.cluster);
    // Borders and titles.
    let listed = (problems.len() as u16 + 3).clamp(4, (area.height / 3).max(4));
    let brokers = app.cluster.members.len() as u16 + 3;
    let [top, hint, middle, bottom] = Layout::vertical([
        Constraint::Length(if problems.is_empty() { 3 } else { listed }),
        Constraint::Length(u16::from(!problems.is_empty())),
        Constraint::Length(brokers),
        Constraint::Min(0),
    ])
    .areas(area);
    if problems.is_empty() {
        let fine = Paragraph::new("nothing wrong".green());
        frame.render_widget(fine.block(Block::bordered().title("Problems")), top);
    } else {
        let title = format!("Problems ({})", problems.len());
        app.draw_list(frame, top, Selectable::Problems, title);
        let chosen = app.chosen(Selectable::Problems);
        let chosen = problems.iter().find(|one| Some(one.key()) == chosen);
        if let Some(problem) = chosen {
            let screen = problem.screen.title();
            let more = format!(" {}  (Enter: {screen})", problem.hint);
            frame.render_widget(more.fg(CONTEXT), hint);
        }
    }
    app.draw_list(frame, middle, Selectable::Brokers, "Brokers");
    let [facts, right] =
        Layout::horizontal([Constraint::Length(FACTS), Constraint::Min(0)]).areas(bottom);
    let [graphs, activity] =
        Layout::vertical([Constraint::Length((GRAPH + 1) * 3 + 2), Constraint::Min(0)])
            .areas(right);
    if let Some(member) = app.cluster.current() {
        let seen = match member.link {
            Link::Lost => " (gone, as last seen)",
            _ => "",
        };
        let title = format!("{}{seen}", member.name());
        frame.render_widget(pairs(title, facts_of(member)), facts);
        let events = OVERVIEW.into_iter();
        // A single broker replicates nothing.
        let single = app.cluster.single();
        let events = events.filter(|(name, _)| !single || !name.starts_with("replica_"));
        let events: Vec<_> = events.collect();
        let title = format!("Activity of {}{seen}", member.name());
        let rows = member.facts.labeled(&events);
        frame.render_widget(counters(&rows, title, activity), activity);
    }
    draw_graphs(&app.cluster, frame, graphs);
}

/// What `member` says about itself, under its line of the table.
fn facts_of(member: &Member) -> Vec<(&'static str, String)> {
    let facts = &member.facts;
    let mut pairs = vec![("Admin", member.endpoint.clone())];
    let Some(broker) = &facts.broker else {
        pairs.push(("", "waiting for the broker".into()));
        return pairs;
    };
    let own = Copies::of(facts);
    let access = if broker.keys {
        "with keys"
    } else {
        "no keys: open to all who reach it"
    };
    pairs.extend([
        ("ID", broker.id.to_string()),
        ("PID", broker.pid.to_string()),
        (
            "Release",
            facts.release.clone().unwrap_or_else(|| "unknown".into()),
        ),
        ("Uptime", format::uptime(facts.uptime_ms())),
        ("Access", access.to_owned()),
        ("Shards", broker.shards.to_string()),
        (
            "Partitions",
            format!("{} ready of {}", own.ready, own.partitions),
        ),
        ("Stored", format::bytes(own.segment_bytes as f64)),
        ("Reclaimed", format::bytes(own.reclaimed_bytes as f64)),
        (
            "Pending",
            format!(
                "{} ops, {}",
                format::count(own.pending_operations),
                format::bytes(own.pending_bytes as f64)
            ),
        ),
        ("Disk pending", own.disk_pending.to_string()),
        ("Confirm", average(facts, CONFIRM)),
        (
            "Disk",
            format!(
                "write {}, sync {}",
                average(facts, WRITE),
                average(facts, SYNC)
            ),
        ),
    ]);
    pairs.extend(devices_of(facts));
    if let Some(links) = &facts.connections {
        let limit = format::count(broker.max_clients.into());
        let clients = format!("{} of {limit}", format::count(links.clients.into()));
        pairs.push(("Clients", clients));
        if links.clock_paused {
            let offsets = links.clock_offsets.iter();
            let offsets: Vec<_> = offsets.map(|(_, ms)| format!("{ms} ms")).collect();
            pairs.push(("Clock", format!("paused {}", offsets.join(", "))));
        }
    }
    pairs
}

/// Each storage device: its free space, and what its partitions take.
fn devices_of(facts: &Facts) -> Vec<(&'static str, String)> {
    let mut pairs = Vec::new();
    for device in Device::all(facts) {
        let room = device.row.space.map_or_else(
            || "unknown free space".into(),
            |space| {
                let (free, all) = (space.available as f64, space.total as f64);
                format!("{} free of {}", format::bytes(free), format::bytes(all))
            },
        );
        pairs.push(("Device", format!("{}: {room}", device.row.name)));
        let stored = format::bytes(device.stored as f64);
        pairs.push(("", format!("{} holds {stored}", device.row.root)));
    }
    pairs
}

/// The average of `time` since the last refresh.
fn average(facts: &Facts, time: (&str, &str)) -> String {
    let average = facts.average(time).map(format::micros);
    average.unwrap_or_else(|| "-".into())
}

/// The last minutes of every watched broker together.
fn draw_graphs(cluster: &Cluster, frame: &mut Frame<'_>, area: Rect) {
    let block = Block::bordered().title("All brokers");
    let inner = block.inner(area);
    frame.render_widget(block, area);
    let sum = |series: fn(&History) -> &Series| {
        let mut sum = Series::default();
        for member in &cluster.members {
            sum.add(series(&member.history));
        }
        sum
    };
    let rate: fn(f64) -> String = format::rate;
    let graphs = [
        ("Records/s", sum(|history| &history.records), rate),
        ("Writes/s", sum(|history| &history.written), format::bytes),
        ("Reads/s", sum(|history| &history.read), format::bytes),
    ];
    let areas: [Rect; 3] = Layout::vertical([Constraint::Length(GRAPH + 1); 3]).areas(inner);
    for ((title, series, show), area) in graphs.into_iter().zip(areas) {
        draw_graph(title, &series, show, (frame, area));
    }
}

fn draw_graph(
    title: &'static str,
    series: &Series,
    show: fn(f64) -> String,
    (frame, area): (&mut Frame<'_>, Rect),
) {
    let [line, graph] = Layout::vertical([Constraint::Length(1), Constraint::Min(0)]).areas(area);
    let width = usize::from(area.width);
    let shown: Vec<_> = series.tail(width).collect();
    let most = shown.iter().copied().fold(0.0, f64::max);
    let latest = series.latest().map(show).unwrap_or_default();
    let text = Line::from(vec![
        format!("{title:<10}").fg(CONTEXT),
        latest.bold(),
        format!("  (most {})", show(most)).fg(CONTEXT),
    ]);
    frame.render_widget(text, line);
    // The latest sample is at the right edge. Bars are whole numbers, so
    // small rates need a scale.
    let missing = std::iter::repeat_n(0, width - shown.len());
    let bars = shown.iter().map(|value| (value * 1000.0) as u64);
    let bars: Vec<u64> = missing.chain(bars).collect();
    let bars = Sparkline::default().data(bars).style(Color::Cyan);
    frame.render_widget(bars, graph);
}
