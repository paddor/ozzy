//! What the operator has brokers do: asked about, on its way, and done.

use super::joined;
use crate::{cluster::Cluster, leaders::Step};
use ozzy_proto::{
    Offset,
    admin::{Reply, Request},
    group::Start,
};

/// A request that changes something.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Order {
    /// The broker that has to do it. Any can when it is absent.
    pub(super) broker: Option<usize>,
    pub(super) request: Request,
}

impl From<Request> for Order {
    fn from(request: Request) -> Self {
        Self {
            broker: None,
            request,
        }
    }
}

impl From<Step> for Order {
    fn from(step: Step) -> Self {
        Self {
            broker: Some(step.from),
            request: step.request(),
        }
    }
}

/// The latest command, shown under the screen until the next one, or once it is
/// over until another screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) enum Command {
    /// It waits for `y`; other keys cancel.
    Asking(Question),
    Running(Running),
    Done(String),
    Failed(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Question {
    pub(crate) text: String,
    pub(super) orders: Vec<Order>,
    /// What it does to what: "deleting", "group orders/billing".
    pub(super) doing: &'static str,
    pub(super) label: String,
    /// What `m` asks in its place.
    pub(super) other: Option<Box<Self>>,
}

impl Question {
    /// Ask before group `name` of `topic` goes on from `to`, on `partition` or
    /// on all.
    pub(super) fn reset(topic: String, name: String, partition: Option<u32>, to: Start) -> Self {
        let label = format!("group {topic}/{name}");
        let to_text = match to {
            Start::Earliest => "the earliest records".to_owned(),
            Start::Latest => "the end".to_owned(),
            Start::Offset(offset) => format!("offset {offset}"),
        };
        let of = partition.map_or_else(
            || "every partition".to_owned(),
            |number| format!("partition {number}"),
        );
        let text = format!(
            "Have {label} go on from {to_text} of {of}? It repeats or skips records. y applies it"
        );
        let request = Request::ResetGroup {
            topic,
            name,
            partition,
            to,
        };
        Self {
            text,
            orders: vec![request.into()],
            doing: "resetting",
            label,
            other: None,
        }
    }

    /// Turn to the other question, which then has this one as its other.
    pub(super) fn turn(mut self) -> Self {
        match self.other.take() {
            Some(mut other) => {
                other.other = Some(Box::new(self));
                *other
            }
            None => self,
        }
    }
}

/// Partitions with an offset each, as in `0:17, 1:4`.
pub(crate) fn offsets(reset: &[(u32, Offset)]) -> String {
    let offsets = reset.iter();
    let offsets = offsets.map(|(partition, offset)| format!("{partition}:{offset}"));
    joined(&offsets.collect::<Vec<_>>(), ", ")
}

/// Orders on their way. They go out one after another.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Running {
    pub(crate) doing: &'static str,
    pub(crate) label: String,
    /// Orders without a reply yet.
    left: usize,
    refused: usize,
    /// Why the first of the refused orders was.
    refusal: Option<String>,
}

impl Running {
    pub(super) const fn new(doing: &'static str, label: String, orders: usize) -> Self {
        Self {
            doing,
            label,
            left: orders,
            refused: 0,
            refusal: None,
        }
    }

    /// Take the reply to the next order, or why there is none. Returns how
    /// it all ended after the last one.
    pub(super) fn answered(mut self, reply: Result<Reply, String>) -> Command {
        let label = &self.label;
        let done = match reply {
            Ok(Reply::GroupReset(Some(reset))) => {
                Ok(format!("{label} goes on from {}", offsets(&reset)))
            }
            Ok(Reply::GroupDeleted(None) | Reply::GroupReset(None)) => Ok(format!("no {label}")),
            Ok(Reply::TopicCreated(_)) => Ok(format!("created {label}")),
            Ok(
                Reply::GroupDeleted(Some(_))
                | Reply::TopicDeleted { live: true }
                | Reply::PrincipalRemoved,
            ) => Ok(format!("deleted {label}")),
            Ok(Reply::TopicDeleted { live: false }) => {
                let hint = "a topic listed under its name now is another one";
                Err(format!("{label} was deleted before; {hint}"))
            }
            Ok(Reply::PrincipalSet | Reply::RetentionSet | Reply::PartitionsAdded) => {
                Ok(format!("set {label}"))
            }
            Ok(Reply::PrincipalsReset) => Ok(format!("removed {label}")),
            Ok(Reply::LeaderMoving) => Ok(format!("moved {label}")),
            Ok(Reply::Refused(refusal)) => Err(refusal.message),
            Ok(_) => Err(format!("{label}: unexpected reply")),
            Err(message) => Err(format!("{label}: {message}")),
        };
        self.left = self.left.saturating_sub(1);
        self.refused += usize::from(done.is_err());
        let (done, refusal) = match done {
            Ok(done) => (done, None),
            Err(refusal) => (String::new(), Some(refusal)),
        };
        self.refusal = self.refusal.take().or(refusal);
        match (self.left, self.refusal) {
            (0, None) => Command::Done(done),
            (0, Some(refusal)) if self.refused == 1 => Command::Failed(refusal),
            (0, Some(refusal)) => {
                Command::Failed(format!("{} refused, the first: {refusal}", self.refused))
            }
            (_, refusal) => Command::Running(Self { refusal, ..self }),
        }
    }
}

impl Command {
    /// Ask before `request` deletes what `label` names.
    pub(super) fn delete(label: String, request: Request) -> Self {
        Self::Asking(Question {
            text: format!("Delete {label}? y deletes"),
            orders: vec![request.into()],
            doing: "deleting",
            label,
            other: None,
        })
    }

    /// Ask before one partition gets another leader: the best of `choices`,
    /// or the next one.
    pub(super) fn move_leader(cluster: &Cluster, choices: Vec<Step>) -> Option<Self> {
        let name = |step: &Step| {
            let name = cluster.broker_name(step.to);
            name.map_or_else(|| step.to.to_string(), str::to_owned)
        };
        let second = choices.get(1).map(name);
        let first = choices.first().map(name);
        let others = [second, first];
        let mut questions = choices.into_iter().zip(others).map(|(step, other)| {
            let (partition, to) = (step.partition.clone(), name(&step));
            let other = other.filter(|other| *other != to);
            let other = other.map(|other| format!(", m takes {other}"));
            let other = other.unwrap_or_default();
            Question {
                text: format!("Have {to} lead {partition}? y moves it{other}"),
                orders: vec![step.into()],
                doing: "moving",
                label: format!("the leader of {partition} to {to}"),
                other: None,
            }
        });
        let mut question = questions.next()?;
        question.other = questions.next().map(Box::new);
        Some(Self::Asking(question))
    }

    /// Ask `text` before all of `steps`, which `label` names.
    pub(super) fn move_leaders(text: String, steps: Vec<Step>, label: String) -> Self {
        Self::Asking(Question {
            text,
            orders: steps.into_iter().map(Order::from).collect(),
            doing: "moving",
            label,
            other: None,
        })
    }
}
