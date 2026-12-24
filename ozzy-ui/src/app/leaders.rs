//! What moves leaders: one partition's, all of a broker's, or as many as it
//! takes to spread them evenly.

use super::{App, Command, Screen};
use crate::{
    format::{self, plural},
    leaders::Leaders,
};

impl App {
    /// Ask before the selected partition gets another leader, or before the
    /// selected broker leads nothing any more.
    pub(super) fn ask_move(&self) -> Command {
        if self.cluster.single() {
            return Command::Failed("a single broker leads everything".into());
        }
        if self.screen == Screen::Overview {
            return self.ask_drain();
        }
        let table = self.focused();
        let chosen = self.chosen(table);
        let rows = self.partitions();
        let mut rows = rows.iter();
        let Some(row) = rows.find(|row| Some(row.group.to_string()) == chosen) else {
            return Command::Failed("no partition to move".into());
        };
        let choices = Leaders::new(&self.cluster).choices(row.group);
        let asked = Command::move_leader(&self.cluster, choices);
        asked.unwrap_or_else(|| {
            let label = row.label();
            Command::Failed(format!("no other broker can lead {label} now"))
        })
    }

    fn ask_drain(&self) -> Command {
        let current = self.cluster.current();
        let Some((name, id)) = current.and_then(|one| Some((one.name(), one.id()?))) else {
            return Command::Failed("the broker has not said who it is yet".into());
        };
        let mut leaders = Leaders::new(&self.cluster);
        let unknown = leaders.unknown(Some(id));
        let mut stuck = leaders.drain(id);
        let steps = leaders.steps(&self.cluster);
        if steps.is_empty() {
            return Command::Failed(match (stuck.len(), unknown.len()) {
                (0, 0) => format!("{name} leads nothing"),
                (0, _) => nobody(&unknown),
                _ => format!("no other broker can lead {} now", format::some(&stuck)),
            });
        }
        stuck.extend(unknown);
        let count = plural(steps.len(), "partition");
        let stay = match stuck.len() {
            0 => String::new(),
            _ => format!(" All but {}, which stay.", format::some(&stuck)),
        };
        let text = format!("Have other brokers lead the {count} of {name}?{stay} y moves them");
        Command::move_leaders(text, steps, format!("the leaders of {count} off {name}"))
    }

    /// Ask before leaders move until every broker has as many.
    pub(super) fn ask_balance(&self) -> Command {
        let mut leaders = Leaders::new(&self.cluster);
        leaders.balance();
        let steps = leaders.steps(&self.cluster);
        if steps.is_empty() {
            let unknown = leaders.unknown(None);
            return Command::Failed(match leaders.uneven(&self.cluster) {
                Some((uneven, _)) => format!("{uneven}, and cannot lead more now"),
                None if unknown.is_empty() => "the leaders are spread evenly".into(),
                None => nobody(&unknown),
            });
        }
        let count = plural(steps.len(), "partition");
        let text = format!("Spread the leaders evenly? y moves those of {count}");
        Command::move_leaders(text, steps, format!("the leaders of {count}"))
    }
}

/// No broker says that it leads `partitions`: they may be in an election.
fn nobody(partitions: &[String]) -> String {
    format!("nobody says who leads {} now", format::some(partitions))
}
