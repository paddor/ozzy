//! Metadata requests and answers, versions 4 to 9, and `DescribeCluster`,
//! versions 0 to 2, which names the same gateways.

use crate::api::{Api, error};
use crate::wire::{Malformed, Reader, Writer};

/// "Not asked for" in the authorized-operations fields.
const NO_OPERATIONS: i32 = i32::MIN;

/// Kafka's endpoint type of brokers, which a gateway is.
pub const BROKERS: i8 = 1;

/// Kafka's endpoint type of controllers.
pub const CONTROLLERS: i8 = 2;

/// Which topics a client asks about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Request<'a> {
    /// The topics by name, or `None` for every topic.
    pub topics: Option<Vec<&'a str>>,
}

impl<'a> Request<'a> {
    /// Read a request body that names at most `most` topics.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::Metadata.flexible(version);
        // A name takes two bytes at least in either encoding.
        let topics = match reader.count(flexible, 2)? {
            None => None,
            Some(count) if count > most => return Err(Malformed),
            Some(count) => {
                let mut topics = Vec::with_capacity(count);
                for _ in 0..count {
                    topics.push(reader.string(flexible)?);
                    if flexible {
                        reader.tags()?;
                    }
                }
                Some(topics)
            }
        };
        // Topics are never created by a Metadata request.
        let _allow_auto_topic_creation = reader.bool()?;
        if version >= 8 {
            let _include_cluster_authorized_operations = reader.bool()?;
            let _include_topic_authorized_operations = reader.bool()?;
        }
        if flexible {
            reader.tags()?;
        }
        Ok(Self { topics })
    }
}

/// One gateway, as Kafka clients see a broker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Broker {
    /// Kafka node ID.
    pub id: i32,
    /// Host clients connect to.
    pub host: String,
    /// Port clients connect to.
    pub port: i32,
}

/// One partition of a topic.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Partition {
    /// Kafka error code.
    pub error: i16,
    /// Partition number.
    pub index: i32,
    /// Node ID of the leader, or -1.
    pub leader: i32,
    /// Leader epoch, or -1. Sent from version 7.
    pub epoch: i32,
    /// Node IDs of every copy. Sent as the in-sync copies too.
    pub replicas: Vec<i32>,
}

/// One topic the client asked about.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Topic {
    /// Kafka error code.
    pub error: i16,
    /// The topic's name, as asked.
    pub name: String,
    /// Its partitions in numeric order. Empty with an error.
    pub partitions: Vec<Partition>,
}

/// The gateways of a deployment, as Metadata and `DescribeCluster` name
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Nodes<'a> {
    /// Every gateway of the deployment.
    pub brokers: &'a [Broker],
    /// The cluster's ID.
    pub cluster: &'a str,
    /// Node ID clients send administrative requests to.
    pub controller: i32,
}

/// The answer to a Metadata request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Response<'a> {
    /// The gateways.
    pub nodes: Nodes<'a>,
    /// The topics asked about.
    pub topics: Vec<Topic>,
}

impl Response<'_> {
    /// Write the answer's body.
    pub fn write(&self, writer: &mut Writer<'_>, version: i16) {
        let flexible = Api::Metadata.flexible(version);
        // Throttle time: the gateway never throttles.
        writer.i32(0);
        let nodes = &self.nodes;
        writer.count(Some(nodes.brokers.len()), flexible);
        for broker in nodes.brokers {
            writer.i32(broker.id);
            writer.string(&broker.host, flexible);
            writer.i32(broker.port);
            writer.nullable_string(None, flexible);
            writer.tags(flexible);
        }
        writer.nullable_string(Some(nodes.cluster), flexible);
        writer.i32(nodes.controller);
        writer.count(Some(self.topics.len()), flexible);
        for topic in &self.topics {
            writer.i16(topic.error);
            writer.string(&topic.name, flexible);
            writer.bool(false);
            writer.count(Some(topic.partitions.len()), flexible);
            for partition in &topic.partitions {
                partition.write(writer, version);
            }
            if version >= 8 {
                writer.i32(NO_OPERATIONS);
            }
            writer.tags(flexible);
        }
        if version >= 8 {
            writer.i32(NO_OPERATIONS);
        }
        writer.tags(flexible);
    }
}

/// A `DescribeCluster` request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Describe {
    /// The endpoint type asked for: brokers before version 1.
    pub endpoints: i8,
}

impl Describe {
    /// Read a request body. Every version is flexible.
    pub fn read(reader: &mut Reader<'_>, version: i16) -> Result<Self, Malformed> {
        // The gateway has no authorization, so no operations to tell.
        let _include_cluster_authorized_operations = reader.bool()?;
        let endpoints = if version >= 1 { reader.i8()? } else { BROKERS };
        if version >= 2 {
            // A gateway is never fenced.
            let _include_fenced_brokers = reader.bool()?;
        }
        reader.tags()?;
        Ok(Self { endpoints })
    }
}

impl Nodes<'_> {
    /// Write the answer to `asked`. A gateway is a broker endpoint: one
    /// asked for controllers answers error 114, as a Kafka broker does,
    /// and no nodes.
    pub fn describe(&self, writer: &mut Writer<'_>, version: i16, asked: Describe) {
        let (code, message) = match asked.endpoints {
            BROKERS => (error::NONE, None),
            CONTROLLERS => (
                error::MISMATCHED_ENDPOINT_TYPE,
                Some("a Kafka gateway is a broker endpoint"),
            ),
            _ => (
                error::UNSUPPORTED_ENDPOINT_TYPE,
                Some("unknown endpoint type"),
            ),
        };
        let (brokers, controller) = match code {
            error::NONE => (self.brokers, self.controller),
            _ => (&[][..], -1),
        };
        // Throttle time: the gateway never throttles.
        writer.i32(0);
        writer.i16(code);
        writer.nullable_string(message, true);
        if version >= 1 {
            writer.i8(asked.endpoints);
        }
        writer.string(self.cluster, true);
        writer.i32(controller);
        writer.count(Some(brokers.len()), true);
        for broker in brokers {
            writer.i32(broker.id);
            writer.string(&broker.host, true);
            writer.i32(broker.port);
            writer.nullable_string(None, true);
            if version >= 2 {
                writer.bool(false);
            }
            writer.tags(true);
        }
        writer.i32(NO_OPERATIONS);
        writer.tags(true);
    }
}

impl Partition {
    fn write(&self, writer: &mut Writer<'_>, version: i16) {
        let flexible = Api::Metadata.flexible(version);
        writer.i16(self.error);
        writer.i32(self.index);
        writer.i32(self.leader);
        if version >= 7 {
            writer.i32(self.epoch);
        }
        writer.i32s(&self.replicas, flexible);
        writer.i32s(&self.replicas, flexible);
        if version >= 5 {
            // Offline copies: followers are invisible to Kafka clients.
            writer.i32s(&[], flexible);
        }
        writer.tags(flexible);
    }
}

#[cfg(test)]
pub(crate) mod tests;
