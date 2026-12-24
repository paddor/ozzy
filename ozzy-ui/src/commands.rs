//! Administration from the command line: one change or one list per call.

use crate::{
    client::COMMAND_TIMEOUT,
    cluster::Cluster,
    format,
    health::Severity,
    model::PartitionRow,
    topic::{self, Retention},
    units,
};
use clap::Subcommand;
use ozzy::admin::{
    Admin, GroupPattern, NewTopic, Password, Principal, PrincipalRow, PublicKey, Reply, Request,
    TopicPattern, TopicRow, TopicState, Topics,
};
use std::path::PathBuf;

mod brokers;
mod leaders;
mod metrics;
mod print;
mod read;
mod reset;
mod status;
#[cfg(test)]
mod tests;

pub use brokers::Brokers;
pub use metrics::Metrics;
use print::Listing;
pub use read::Read;
pub use reset::ResetGroup;

/// What `ozzy-admin` does.
#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// Say what is wrong, and what every broker does. Exits with 1 for
    /// warnings and with 2 when something is critical.
    Status,
    /// Print what every broker says as metrics for Prometheus, or serve them.
    Metrics(Metrics),
    /// List partitions with their leader, records, and copies.
    Partitions,
    /// Show the newest records of a partition, or others. Needs `--config`,
    /// and the right to read the topic.
    Read(Read),
    /// Have another broker lead a partition. It needs a copy that is up to
    /// date. Ends once the broker serves the partition.
    MoveLeader {
        /// Topic and partition number, as in `orders/0`.
        partition: String,
        /// Name of the broker to lead it.
        broker: String,
    },
    /// Have the other brokers lead everything a broker leads, before it is
    /// stopped. Clients wait for much less than when it just stops.
    Drain {
        /// Broker name.
        broker: String,
    },
    /// Have every broker lead as many partitions as the others, for example
    /// after one was stopped for a while.
    Balance,
    /// List topics with their partitions, state, and limits.
    Topics,
    /// Create a topic on every broker. The deployment needs `[runtime_topics]`.
    CreateTopic(CreateTopic),
    /// Change how much every partition of a topic keeps. Only a topic that was
    /// created at run time. Records beyond the limits go for good.
    SetRetention(SetRetention),
    /// Delete a topic that was created at run time, with its records.
    DeleteTopic {
        /// Topic name.
        name: String,
    },
    /// List consumer groups with their members and lag.
    Groups,
    /// Have a consumer group go on from somewhere else, so it repeats or skips
    /// records. Stop its members first.
    ResetGroup(ResetGroup),
    /// Delete a consumer group with its committed offsets.
    DeleteGroup {
        /// Topic the group reads.
        topic: String,
        /// Group name.
        name: String,
    },
    /// List every broker's storage devices with their free space.
    Devices,
    /// List the connected clients: whose they are and where they come from.
    Clients,
    /// List principals with their keys and rights.
    Principals,
    /// Give a principal these keys and rights, in place of all it had. Only a
    /// password stays unless told otherwise.
    SetPrincipal(SetPrincipal),
    /// Take a principal's keys and rights away, and disconnect its clients.
    RemovePrincipal {
        /// Principal name.
        name: String,
    },
    /// Remove every principal, also what a damaged catalog holds of them.
    ResetPrincipals {
        /// Do it.
        #[arg(long)]
        yes: bool,
    },
}

/// A topic to create. Omitted limits are off.
#[derive(Clone, Debug, clap::Args)]
pub struct CreateTopic {
    /// Topic name.
    name: String,
    /// Partition count. It never changes.
    #[arg(long)]
    partitions: u32,
    #[command(flatten)]
    limits: topic::Limits,
}

/// Other retention limits for a topic. An omitted one stays.
#[derive(Clone, Debug, clap::Args)]
#[command(group = clap::ArgGroup::new("limits").args(["age", "bytes"]).required(true).multiple(true))]
pub struct SetRetention {
    /// Topic name.
    name: String,
    /// Delete records older than this, for example `7d`. 0 is no limit.
    #[arg(long, value_name = "AGE", value_parser = units::age)]
    age: Option<u64>,
    /// Delete the oldest records of a partition beyond this, for example
    /// `50GiB`. 0 is no limit.
    #[arg(long, value_name = "SIZE", value_parser = units::size)]
    bytes: Option<u64>,
}

/// A principal as it is to be.
#[derive(Clone, Debug, clap::Args)]
pub struct SetPrincipal {
    /// Principal name.
    name: String,
    /// Public key its clients may hold. Repeat it while keys rotate.
    #[arg(long = "public-key", value_name = "KEY")]
    keys: Vec<PublicKey>,
    /// File whose first line is its new password, with which Kafka clients
    /// sign in to a gateway. `-` reads standard input.
    #[arg(long, value_name = "FILE", conflicts_with = "no_password")]
    password_file: Option<PathBuf>,
    /// Take its password away.
    #[arg(long)]
    no_password: bool,
    /// Topic it may read, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    read: Vec<TopicPattern>,
    /// Topic it may append to, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    write: Vec<TopicPattern>,
    /// Topic it may create, change, and delete, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    manage: Vec<TopicPattern>,
    /// Consumer group it may use through a Kafka gateway, or a prefix and
    /// `*`. Repeatable.
    #[arg(long = "group", value_name = "GROUP")]
    groups: Vec<GroupPattern>,
    /// Let it query brokers, for example with the console.
    #[arg(long)]
    observe: bool,
    /// Let it sign users in, as a Kafka gateway does.
    #[arg(long)]
    gateway: bool,
}

impl SetPrincipal {
    /// What its password is checked against from now on: `old`, unless the
    /// command changes it.
    fn password(&self, old: Option<Box<Password>>) -> Result<Option<Box<Password>>, String> {
        let Some(path) = &self.password_file else {
            return Ok(old.filter(|_| !self.no_password));
        };
        let wrong = |error: std::io::Error| format!("{}: {error}", path.display());
        let text = if path.as_os_str() == "-" {
            std::io::read_to_string(std::io::stdin())
        } else {
            std::fs::read_to_string(path)
        };
        let text = text.map_err(wrong)?;
        let line = text.lines().next().unwrap_or_default();
        let password = Password::of(line).map(Box::new);
        password.map(Some).map_err(wrong)
    }
}

/// What a command found or did.
#[derive(Debug)]
pub struct Answer {
    said: Said,
    /// The worst problem `status` found.
    pub worst: Option<Severity>,
}

#[derive(Debug)]
enum Said {
    Done(String),
    Listed(Listing),
    /// In a format of its own.
    Page(String),
    Status {
        brokers: Listing,
        problems: Listing,
    },
}

impl Answer {
    /// Aligned text for people, or one JSON document for programs.
    pub fn show(&self, json: bool) -> String {
        match &self.said {
            Said::Done(done) if json => print::done(done),
            Said::Done(done) => format!("{done}\n"),
            Said::Listed(listing) if json => print::document(&listing.json()),
            Said::Listed(listing) => listing.text(),
            Said::Page(page) => page.clone(),
            Said::Status { brokers, problems } if json => print::document(&serde_json::json!({
                "brokers": brokers.json(),
                "problems": problems.json(),
            })),
            Said::Status { brokers, problems } => match self.worst {
                Some(_) => format!("{}\n{}", brokers.text(), problems.text()),
                None => format!("{}\nnothing wrong\n", brokers.text()),
            },
        }
    }
}

impl From<Said> for Answer {
    fn from(said: Said) -> Self {
        Self { said, worst: None }
    }
}

impl Command {
    /// Do it at the first of `brokers` that is connected, or ask them all.
    ///
    /// # Errors
    ///
    /// Says what the broker refused, or that it did not answer.
    pub async fn run(self, brokers: &Brokers) -> Result<Answer, String> {
        match self {
            Self::Status => Ok(status::status(brokers).await),
            Self::Metrics(metrics) => metrics.run(brokers).await,
            Self::Partitions => {
                let cluster = brokers.observe(&[]).await?;
                Ok(Said::Listed(print::partitions(&cluster)).into())
            }
            Self::Devices => {
                let cluster = brokers.observe(&[]).await?;
                Ok(Said::Listed(print::devices(&cluster)).into())
            }
            Self::Clients => {
                let cluster = brokers.observe(&[Request::Clients]).await?;
                Ok(Said::Listed(print::clients(&cluster)).into())
            }
            Self::Groups => Ok(Said::Listed(groups(brokers).await?).into()),
            Self::Read(read) => Ok(Said::Listed(read.run(brokers).await?).into()),
            Self::ResetGroup(reset) => Ok(Said::Listed(reset.run(brokers).await?).into()),
            Self::MoveLeader { partition, broker } => {
                let moved = leaders::move_leader(brokers, &partition, &broker);
                Ok(Said::Done(moved.await?).into())
            }
            Self::Drain { broker } => {
                Ok(Said::Done(leaders::drain(brokers, &broker).await?).into())
            }
            Self::Balance => Ok(Said::Done(leaders::balance(brokers).await?).into()),
            change => {
                let said = change.at(Asked(brokers.any().await?)).await?;
                Ok(said.into())
            }
        }
    }

    /// Do what one broker can.
    async fn at(self, broker: Asked<'_>) -> Result<Said, String> {
        Ok(Said::Done(match self {
            Self::Status
            | Self::Metrics(_)
            | Self::Partitions
            | Self::Read(_)
            | Self::ResetGroup(_)
            | Self::MoveLeader { .. }
            | Self::Drain { .. }
            | Self::Balance
            | Self::Devices
            | Self::Clients
            | Self::Groups => {
                return Err(UNEXPECTED.into());
            }
            Self::Topics => {
                let topics = broker.topics().await?;
                return Ok(Said::Listed(print::topics(&topics)));
            }
            Self::Principals => {
                let rows = broker.principals().await?;
                return Ok(Said::Listed(print::principals(&rows)));
            }
            Self::CreateTopic(new) => broker.create_topic(new).await?,
            Self::SetRetention(set) => broker.set_retention(set).await?,
            Self::DeleteTopic { name } => broker.delete_topic(&name).await?,
            Self::DeleteGroup { topic, name } => broker.delete_group(topic, name).await?,
            Self::SetPrincipal(set) => broker.set_principal(set).await?,
            Self::RemovePrincipal { name } => {
                let row = broker.principal(&name).await?;
                let row = row.ok_or_else(|| format!("no principal {name}"))?;
                let done = format!("removed principal {name}");
                let replaces = row.version;
                broker
                    .change(&Request::RemovePrincipal { name, replaces })
                    .await?;
                done
            }
            Self::ResetPrincipals { yes: false } => {
                return Err("this takes every client's rights away; repeat it with --yes".into());
            }
            Self::ResetPrincipals { yes: true } => {
                broker.change(&Request::ResetPrincipals).await?;
                "removed every principal".into()
            }
        }))
    }
}

/// The consumer groups, once every partition shows its records and cursors as
/// they are now. A lag without one of them, or from a copy that is behind,
/// would be too small.
async fn groups(brokers: &Brokers) -> Result<Listing, String> {
    let hidden = |cluster: &Cluster| {
        let rows = cluster.partitions();
        let hidden = rows.iter().filter(|row| !row.current());
        hidden.map(PartitionRow::label).collect()
    };
    let (cluster, hidden) = brokers.settled(hidden).await?;
    if !hidden.is_empty() {
        let hidden = format::some(&hidden);
        return Err(format!(
            "no answer about the records of {hidden}, so the lag is not known: \
             a journal is busy, a shard does not answer, or only a copy that is behind does"
        ));
    }
    Ok(print::groups(&Cluster::groups(&cluster.partitions())))
}

const UNEXPECTED: &str = "the broker sent another reply than expected";

/// How many topics of one name a command deletes in search of the live one.
const DELETIONS: usize = 3;

/// The broker a command asks.
#[derive(Debug)]
struct Asked<'a>(&'a Admin);

impl Asked<'_> {
    async fn change(&self, request: &Request) -> Result<Reply, String> {
        brokers::ask(self.0, request, COMMAND_TIMEOUT).await
    }

    async fn topics(&self) -> Result<Topics, String> {
        match brokers::observe(self.0, &Request::Topics).await? {
            Reply::Topics(topics) => Ok(topics),
            _ => Err(UNEXPECTED.into()),
        }
    }

    async fn topic(&self, name: &str) -> Result<TopicRow, String> {
        let topic = self.named(name).await?;
        topic.ok_or_else(|| format!("no topic {name}"))
    }

    /// The topic called `name`, if there is one: rather the one that stays
    /// than one that is being deleted.
    async fn named(&self, name: &str) -> Result<Option<TopicRow>, String> {
        let rows = self.topics().await?.rows.into_iter();
        let rows = rows.filter(|row| row.name == name);
        Ok(rows.max_by_key(|row| row.state != TopicState::Deleting))
    }

    async fn create_topic(&self, new: CreateTopic) -> Result<String, String> {
        let name = new.name.clone();
        let topic = NewTopic {
            name: new.name,
            partitions: new.partitions,
            policy: new.limits.policy(),
        };
        match self.change(&Request::CreateTopic(topic)).await? {
            Reply::TopicCreated(id) => Ok(format!("created topic {name} ({id})")),
            _ => Err(UNEXPECTED.into()),
        }
    }

    /// Delete the topic that is called `name` now. The broker may still list
    /// an earlier one, and hears of its deletion with this one.
    async fn delete_topic(&self, name: &str) -> Result<String, String> {
        let mut topic = self.topic(name).await?;
        for _ in 0..DELETIONS {
            let deleted = self.change(&Request::DeleteTopic(topic.id)).await?;
            let Reply::TopicDeleted { live } = deleted else {
                return Err(UNEXPECTED.into());
            };
            let other = if live { None } else { self.named(name).await? };
            match other.filter(|other| other.id != topic.id) {
                Some(other) => topic = other,
                None => return Ok(format!("deleted topic {name}")),
            }
        }
        Err(format!("topic {name} was created again each time"))
    }

    async fn set_retention(&self, set: SetRetention) -> Result<String, String> {
        let topic = self.topic(&set.name).await?;
        let request = Request::SetRetention {
            topic: topic.id,
            age_secs: set.age,
            bytes: set.bytes,
        };
        self.change(&request).await?;
        // The broker may have missed other changes until now.
        let topic = self.topic(&set.name).await?;
        let keeps = Retention::of(&topic.policy);
        Ok(format!("topic {} keeps {keeps}", set.name))
    }

    async fn delete_group(&self, topic: String, name: String) -> Result<String, String> {
        let label = format!("group {topic}/{name}");
        let request = Request::DeleteGroup { topic, name };
        match self.change(&request).await? {
            Reply::GroupDeleted(Some(id)) => Ok(format!("deleted {label} ({id})")),
            Reply::GroupDeleted(None) => Err(format!("no {label}")),
            _ => Err(UNEXPECTED.into()),
        }
    }

    async fn principals(&self) -> Result<Vec<PrincipalRow>, String> {
        match brokers::observe(self.0, &Request::Principals).await? {
            Reply::Principals(rows) => Ok(rows),
            _ => Err(UNEXPECTED.into()),
        }
    }

    /// The principal called `name`, if there is one.
    async fn principal(&self, name: &str) -> Result<Option<PrincipalRow>, String> {
        let mut rows = self.principals().await?.into_iter();
        Ok(rows.find(|row| row.principal.name == name))
    }

    async fn set_principal(&self, set: SetPrincipal) -> Result<String, String> {
        let old = self.principal(&set.name).await?;
        let done = if old.is_some() { "replaced" } else { "created" };
        let replaces = old.as_ref().map(|row| row.version);
        let done = format!("{done} principal {}", set.name);
        let principal = Principal {
            password: set.password(old.and_then(|row| row.principal.password))?,
            name: set.name,
            keys: set.keys,
            read: set.read,
            write: set.write,
            manage: set.manage,
            groups: set.groups,
            observe: set.observe,
            gateway: set.gateway,
        };
        principal.check().map_err(|error| error.to_string())?;
        let request = Request::SetPrincipal {
            principal,
            replaces,
        };
        self.change(&request).await.map(|_| done)
    }
}
