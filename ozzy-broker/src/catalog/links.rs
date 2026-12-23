//! The catalog owner's link to every broker, with room for one writer and one
//! reader of the one catalog partition.

use crate::{CheckedConfig, StartupError, failure};
use ozzy_proto::{EnvelopeLimits, NodeId, data::DataLimits, handshake};
use ozzy_runtime::{
    SecretKey,
    replicated::{
        AppendLinkLimits, BrokerLinksConfig, ReaderLinkLimits, SdkClock, SharedTopicWriterConfig,
        TopicRoutes,
    },
};
use std::time::Duration;

/// A catalog entry is a small text record; one APPEND carries a few.
pub(super) const LIMITS: DataLimits = DataLimits {
    envelope: EnvelopeLimits {
        max_metadata_bytes: 16 * 1024,
        max_payload_bytes: 32 * 1024,
    },
    max_records: 4,
    max_parts: 4,
    max_record_bytes: 8 * 1024,
};

/// Producer and consumer links to every broker, with room for the one
/// partition of the catalog topic.
pub(super) fn config(
    checked: &CheckedConfig,
    clock: SdkClock,
    key: Option<&SecretKey>,
) -> Result<BrokerLinksConfig, StartupError> {
    let roles = handshake::PRODUCER | handshake::CONSUMER;
    let mut parameters = handshake::Parameters::streaming(LIMITS, roles).map_err(failure)?;
    parameters.capabilities |= handshake::OWNER_ROUTING | handshake::OWNER_READ;
    let brokers = checked.own_addresses(key)?;
    let mut reader = ReaderLinkLimits {
        subscriptions: 1,
        bytes: 0,
        queue_messages: 4,
    };
    reader.bytes = reader
        .reservation_bytes(LIMITS, brokers.len())
        .ok_or_else(|| failure("catalog reader overflow"))?;
    let mut config = BrokerLinksConfig {
        local: NodeId::from_bytes([0; 16]),
        key: key.cloned(),
        brokers,
        parameters,
        requests: 8,
        control_bytes: 0,
        routing_bytes: TopicRoutes::reservation_bytes(1)
            .ok_or_else(|| failure("catalog routing overflow"))?,
        append: Some(append_limits()?),
        reader: Some(reader),
        maximum_partitions: 1,
        request_timeout: Duration::from_secs(5),
        retry_interval: Duration::from_millis(100),
        clock,
    };
    config.control_bytes = config
        .control_reservation_bytes()
        .ok_or_else(|| failure("catalog control overflow"))?;
    Ok(config)
}

/// Room for the one writer of the one catalog partition.
fn append_limits() -> Result<AppendLinkLimits, StartupError> {
    let writer = SharedTopicWriterConfig::new(LIMITS);
    let reservation = writer.link_reservation(LIMITS.envelope.max_metadata_bytes);
    let requests = writer.inflight_appends;
    let bytes = reservation.and_then(|reservation| {
        let sending = (requests + 1).checked_mul(reservation.request_bytes)?;
        reservation.idle_bytes.checked_add(sending)
    });
    Ok(AppendLinkLimits {
        writers: 1,
        requests,
        records: requests * LIMITS.max_records,
        bytes: bytes.ok_or_else(|| failure("catalog writer overflow"))?,
    })
}
