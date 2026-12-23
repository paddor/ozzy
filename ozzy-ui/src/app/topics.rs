//! What the Topics screen does.

use super::{Command, Form};
use ozzy_proto::admin::{Request, TopicOrigin, TopicRow, Topics};

/// The form for a new topic, or why this deployment creates none.
pub(super) fn create(topics: Option<&Topics>) -> Result<Form, Command> {
    match topics.map(|topics| topics.max_topics) {
        None => Err(Command::Failed("no topics from the broker yet".into())),
        Some(0) => {
            let off = "this deployment creates no topics at run time";
            Err(Command::Failed(off.into()))
        }
        Some(_) => Ok(Form::topic()),
    }
}

/// The question before `topic` is deleted, or why it stays.
pub(super) fn ask_delete(topic: Option<&TopicRow>) -> Command {
    let Some(topic) = topic else {
        return Command::Failed("no topic to delete".into());
    };
    if topic.origin == TopicOrigin::Configured {
        return Command::Failed(format!("topic {} is configured and stays", topic.name));
    }
    let label = format!("topic {}", topic.name);
    Command::delete(label, Request::DeleteTopic(topic.id))
}
