//! Administration from the command line: one change or one list per call.

use crate::{
    client::{COMMAND_TIMEOUT, REPLY_TIMEOUT},
    facts::Facts,
    topic,
};
use clap::Subcommand;
use ozzy::admin::{Admin, NewTopic, Principal, PublicKey, Reply, Request, TopicPattern};
use std::time::Duration;
use tokio::time::Instant;

mod print;

/// What `ozzy-admin` does.
#[derive(Clone, Debug, Subcommand)]
pub enum Command {
    /// List topics with their partitions, state, and limits.
    Topics,
    /// Create a topic on every broker. The deployment needs `[runtime_topics]`.
    CreateTopic(CreateTopic),
    /// Delete a topic that was created at run time, with its records.
    DeleteTopic {
        /// Topic name.
        name: String,
    },
    /// List consumer groups with their members and lag.
    Groups,
    /// Delete a consumer group with its committed offsets.
    DeleteGroup {
        /// Topic the group reads.
        topic: String,
        /// Group name.
        name: String,
    },
    /// List principals with their keys and rights.
    Principals,
    /// Give a principal these keys and rights, in place of all it had.
    SetPrincipal(SetPrincipal),
    /// Take a principal's keys and rights away, and disconnect its clients.
    RemovePrincipal {
        /// Principal name.
        name: String,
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

/// A principal as it is to be.
#[derive(Clone, Debug, clap::Args)]
pub struct SetPrincipal {
    /// Principal name.
    name: String,
    /// Public key its clients may hold. Repeat it while keys rotate.
    #[arg(long = "public-key", required = true, value_name = "KEY")]
    keys: Vec<PublicKey>,
    /// Topic it may read, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    read: Vec<TopicPattern>,
    /// Topic it may append to, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    write: Vec<TopicPattern>,
    /// Topic it may create and delete, or a prefix and `*`. Repeatable.
    #[arg(long, value_name = "TOPIC")]
    manage: Vec<TopicPattern>,
    /// Let it query brokers, for example with the console.
    #[arg(long)]
    observe: bool,
}

impl Command {
    /// Ask the broker behind `admin`. Returns what to print.
    ///
    /// # Errors
    ///
    /// Says what the broker refused, or that it did not answer.
    pub async fn run(self, admin: &Admin) -> Result<String, String> {
        let broker = Asked(admin);
        match self {
            Self::Topics => broker.topics().await.map(|topics| print::topics(&topics)),
            Self::CreateTopic(new) => {
                let request = Request::CreateTopic(NewTopic {
                    name: new.name.clone(),
                    partitions: new.partitions,
                    policy: new.limits.policy(),
                });
                match broker.change(&request).await? {
                    Reply::TopicCreated(id) => Ok(format!("created topic {} ({id})\n", new.name)),
                    _ => Err(UNEXPECTED.into()),
                }
            }
            Self::DeleteTopic { name } => {
                let topics = broker.topics().await?;
                let topic = topics.rows.iter().find(|row| row.name == name);
                let topic = topic.ok_or_else(|| format!("no topic {name}"))?;
                broker.change(&Request::DeleteTopic(topic.id)).await?;
                Ok(format!("deleted topic {name}\n"))
            }
            Self::Groups => broker.groups().await,
            Self::DeleteGroup { topic, name } => {
                let label = format!("group {topic}/{name}");
                let request = Request::DeleteGroup { topic, name };
                match broker.change(&request).await? {
                    Reply::GroupDeleted(Some(id)) => Ok(format!("deleted {label} ({id})\n")),
                    Reply::GroupDeleted(None) => Err(format!("no {label}")),
                    _ => Err(UNEXPECTED.into()),
                }
            }
            Self::Principals => {
                let rows = broker.principals().await?;
                Ok(print::principals(&rows))
            }
            Self::SetPrincipal(set) => broker.set_principal(set).await,
            Self::RemovePrincipal { name } => {
                let replaces = broker.version(&name).await?;
                let replaces = replaces.ok_or_else(|| format!("no principal {name}"))?;
                let done = format!("removed principal {name}\n");
                let request = Request::RemovePrincipal { name, replaces };
                broker.change(&request).await.map(|_| done)
            }
        }
    }
}

const UNEXPECTED: &str = "the broker sent another reply than expected";

/// The broker a command asks.
#[derive(Debug)]
struct Asked<'a>(&'a Admin);

impl Asked<'_> {
    async fn ask(&self, request: &Request, wait: Duration) -> Result<Reply, String> {
        match self.0.ask(request, Instant::now() + wait).await {
            Ok(Reply::Error(refusal)) => Err(refusal),
            Ok(reply) => Ok(reply),
            Err(error) => Err(error.to_string()),
        }
    }

    async fn change(&self, request: &Request) -> Result<Reply, String> {
        self.ask(request, COMMAND_TIMEOUT).await
    }

    async fn topics(&self) -> Result<ozzy::admin::Topics, String> {
        match self.ask(&Request::Topics, REPLY_TIMEOUT).await? {
            Reply::Topics(topics) => Ok(topics),
            _ => Err(UNEXPECTED.into()),
        }
    }

    async fn principals(&self) -> Result<Vec<ozzy::admin::PrincipalRow>, String> {
        match self.ask(&Request::Principals, REPLY_TIMEOUT).await? {
            Reply::Principals(rows) => Ok(rows),
            _ => Err(UNEXPECTED.into()),
        }
    }

    /// The version of the principal called `name`, if there is one.
    async fn version(&self, name: &str) -> Result<Option<u64>, String> {
        let rows = self.principals().await?;
        let row = rows.iter().find(|row| row.principal.name == name);
        Ok(row.map(|row| row.version))
    }

    async fn set_principal(&self, set: SetPrincipal) -> Result<String, String> {
        let replaces = self.version(&set.name).await?;
        let done = if replaces.is_some() {
            "replaced"
        } else {
            "created"
        };
        let done = format!("{done} principal {}\n", set.name);
        let principal = Principal {
            name: set.name,
            keys: set.keys,
            read: set.read,
            write: set.write,
            manage: set.manage,
            observe: set.observe,
        };
        let request = Request::SetPrincipal {
            principal,
            replaces,
        };
        self.change(&request).await.map(|_| done)
    }

    /// The groups as the console derives them from the partitions.
    async fn groups(&self) -> Result<String, String> {
        let mut facts = Facts::new();
        for request in [Request::Broker, Request::Partitions] {
            match self.ask(&request, REPLY_TIMEOUT).await? {
                Reply::Broker(broker) => facts.take_broker(broker),
                Reply::Partitions(partitions) => facts.take_partitions(partitions),
                _ => return Err(UNEXPECTED.into()),
            }
        }
        let note = match facts.missing_shards() {
            0 => String::new(),
            silent => format!("{silent} shards did not answer, so groups can be missing\n"),
        };
        Ok(print::groups(&facts.group_rows()) + &note)
    }
}
