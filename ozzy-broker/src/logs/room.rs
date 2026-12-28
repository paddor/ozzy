//! Whether a configuration has room for what brokers created under another.

use crate::{StartupError, failure};
use ozzy_config::{LogClass, LogRecord, LogState, TopicClass};
use ozzy_proto::access::internal_topic;

/// An error if one device has more ready logs or partitions of created topics
/// in `records` than the classes of the configuration allow a broker. It could
/// not serve them all, and clients would find some of them gone.
pub(crate) fn check(
    records: &[LogRecord],
    logs: Option<LogClass>,
    topics: Option<TopicClass>,
) -> Result<(), StartupError> {
    let ready = || {
        let records = records.iter();
        records.filter(|record| record.state == LogState::Ready)
    };
    let held = ready().filter(|record| record.topic.is_none()).count();
    let room = logs.map_or(0, |class| class.max_logs);
    if held > room {
        return Err(failure(format!(
            "this broker has {held} logs that were created at run time, and max_logs in [logs] \
             allows {room}. Raise it"
        )));
    }
    let topic = |record: &&LogRecord| {
        let topic = record.topic.as_ref();
        topic.is_some_and(|topic| !internal_topic(&topic.name))
    };
    let held = ready().filter(topic).count();
    let room = topics.map_or(0, |class| class.max_partitions);
    if held > room {
        return Err(failure(format!(
            "this broker has {held} partitions of created topics, and max_partitions in \
             [runtime_topics] allows {room}. Raise it, or delete topics before you lower it"
        )));
    }
    Ok(())
}
