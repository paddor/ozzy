//! What each table shows: its columns, and one line for each thing in it.

use crate::{
    App,
    app::{Records, Selectable},
    cluster::Cluster,
    table::{Column, Line},
};

mod brokers;
mod clients;
mod groups;
mod logs;
mod partitions;
mod principals;
mod records;
mod topics;

pub(crate) use {brokers::amounts, partitions::copies};

impl App {
    pub(crate) fn columns(&self, table: Selectable) -> Vec<Column> {
        let single = self.cluster.single();
        match table {
            Selectable::Problems => brokers::PROBLEMS.to_vec(),
            Selectable::Brokers => brokers::columns(single),
            Selectable::Topics => topics::COLUMNS.to_vec(),
            Selectable::Partitions => partitions::columns(single),
            Selectable::Replicas => partitions::replica_columns(self.cluster.brokers()),
            Selectable::Groups => groups::GROUPS.to_vec(),
            Selectable::Cursors => groups::CURSORS.to_vec(),
            Selectable::Clients => clients::COLUMNS.to_vec(),
            Selectable::Principals => principals::COLUMNS.to_vec(),
            Selectable::Logs => logs::COLUMNS.to_vec(),
            Selectable::Threads => brokers::THREADS.to_vec(),
            Selectable::Events => brokers::EVENTS.to_vec(),
            Selectable::Records => records::COLUMNS.to_vec(),
        }
    }

    /// Every line of `table`, before its filter and its order.
    pub(crate) fn content(&self, table: Selectable) -> Vec<Line> {
        let cluster = &self.cluster;
        match table {
            Selectable::Problems => brokers::problems(cluster),
            Selectable::Brokers => brokers::brokers(cluster),
            Selectable::Topics => topics::lines(cluster),
            Selectable::Partitions => partitions::lines(cluster),
            Selectable::Replicas => partitions::replicas(cluster),
            Selectable::Groups => {
                let groups = Cluster::groups(&self.partitions());
                groups.iter().map(groups::group).collect()
            }
            Selectable::Cursors => {
                let group = self.selected_group();
                let cursors = group.iter().flat_map(|group| &group.cursors);
                cursors.map(groups::cursor).collect()
            }
            Selectable::Clients => clients::lines(cluster),
            Selectable::Principals => {
                let rows = self.principals.iter().flatten().flatten();
                rows.map(principals::line).collect()
            }
            Selectable::Logs => logs::lines(cluster),
            Selectable::Threads => brokers::threads(cluster),
            Selectable::Events => {
                let thread = self.chosen(Selectable::Threads);
                brokers::events(cluster, thread.as_deref(), self.show_zero)
            }
            Selectable::Records => {
                let records = self.records.iter().flat_map(Records::records);
                records.map(records::line).collect()
            }
        }
    }
}
