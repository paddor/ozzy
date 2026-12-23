//! Where a consumer group goes on.

use super::{
    UNEXPECTED,
    brokers::{Brokers, ask},
    print,
    print::Listing,
    read::ago,
};
use crate::{
    client::COMMAND_TIMEOUT,
    reading::NO_CONFIG,
    records::{Span, Start as From},
    units,
};
use ozzy::{
    Offset,
    admin::{Admin, Reply, Request},
};
use ozzy_proto::group::Start;

/// Where a group goes on, on one partition or on all of its topic.
#[derive(Clone, Debug, clap::Args)]
#[command(group = clap::ArgGroup::new("to").required(true))]
pub struct ResetGroup {
    /// Topic the group reads.
    topic: String,
    /// Group name.
    name: String,
    /// At the earliest record that is there.
    #[arg(long, group = "to")]
    earliest: bool,
    /// At the end, so only at new records.
    #[arg(long, group = "to")]
    latest: bool,
    /// At this offset.
    #[arg(long, group = "to")]
    offset: Option<u64>,
    /// At the first record of this long ago, for example `2h`. It needs
    /// `--config`, and the right to read the topic.
    #[arg(long, group = "to", value_name = "AGE", value_parser = units::age)]
    since: Option<u64>,
    /// Only this partition. The others stay where they are.
    #[arg(long, value_name = "NUMBER")]
    partition: Option<u32>,
}

impl ResetGroup {
    pub(super) async fn run(self, brokers: &Brokers) -> Result<Listing, String> {
        let admin = brokers.any().await?;
        let to = match (self.offset, self.since) {
            (Some(offset), _) => Start::Offset(Offset::new(offset)),
            (_, Some(age)) => return self.since(brokers, admin, ago(age)).await,
            _ if self.latest => Start::Latest,
            _ => Start::Earliest,
        };
        let reset = self.reset(admin, self.partition, to).await?;
        Ok(print::offsets(&self.topic, &reset))
    }

    async fn reset(
        &self,
        admin: &Admin,
        partition: Option<u32>,
        to: Start,
    ) -> Result<Vec<(u32, Offset)>, String> {
        let request = Request::ResetGroup {
            topic: self.topic.clone(),
            name: self.name.clone(),
            partition,
            to,
        };
        match ask(admin, &request, COMMAND_TIMEOUT).await? {
            Reply::GroupReset(Some(reset)) => Ok(reset),
            Reply::GroupReset(None) => Err(format!("no group {}/{}", self.topic, self.name)),
            _ => Err(UNEXPECTED.into()),
        }
    }

    /// Look up where the records since Unix time `time` begin on each
    /// partition, then reset one after another.
    async fn since(&self, brokers: &Brokers, admin: &Admin, time: u64) -> Result<Listing, String> {
        let reader = brokers.reader().ok_or(NO_CONFIG)?;
        let cluster = brokers.observe(&[]).await?;
        let rows = cluster.partitions();
        let names = rows.iter().filter_map(|row| row.name);
        let names = names.filter(|name| name.topic == self.topic);
        let wanted = |number: &u32| self.partition.is_none_or(|only| only == *number);
        let mut starts = Vec::new();
        for partition in names.map(|name| name.partition).filter(wanted) {
            let span = Span {
                topic: self.topic.clone(),
                partition,
                from: From::Since(time),
                count: 0,
            };
            let page = reader.read(cluster.brokers(), &span).await?;
            starts.push((partition, Offset::new(page.start)));
        }
        if starts.is_empty() {
            return Err(format!("no such partition of topic {}", self.topic));
        }
        let mut reset = Vec::with_capacity(starts.len());
        for (partition, offset) in starts {
            reset.extend(
                self.reset(admin, Some(partition), Start::Offset(offset))
                    .await?,
            );
        }
        Ok(print::offsets(&self.topic, &reset))
    }
}
