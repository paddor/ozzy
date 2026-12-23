//! What the Topics screen lists and does.

use super::{Command, Form};
use ozzy_proto::admin::{Request, TopicOrigin, TopicRow, Topics};
use ratatui::widgets::TableState;

/// The topics the screen lists: none before the broker's first reply.
pub(crate) fn rows(topics: Option<&Topics>) -> &[TopicRow] {
    topics.map_or(&[], |topics| &topics.rows)
}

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

/// The question before the topic `table` selects is deleted, or why it
/// stays.
pub(super) fn ask_delete(topics: Option<&Topics>, table: &TableState) -> Command {
    let rows = rows(topics);
    let selected = table.selected().unwrap_or(0);
    let Some(topic) = rows.get(selected.min(rows.len().saturating_sub(1))) else {
        return Command::Failed("no topic to delete".into());
    };
    if topic.origin == TopicOrigin::Configured {
        return Command::Failed(format!("topic {} is configured and stays", topic.name));
    }
    Command::Asking {
        request: Box::new(Request::DeleteTopic(topic.id)),
        label: format!("topic {}", topic.name),
    }
}
