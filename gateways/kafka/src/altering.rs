//! Config changes on the wire: `AlterConfigs` 0 to 2, which sets every
//! config of a resource anew, and `IncrementalAlterConfigs` 0 to 1, which
//! changes the ones it names. Layouts follow Kafka's message schemas;
//! [`crate::catalog`] checks and carries out what a request asks.

use crate::api::Api;
use crate::wire::{Malformed, Reader, Writer};

/// What becomes of a config.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Operation {
    /// It gets the value.
    Set,
    /// It gets its default.
    Delete,
    /// The value joins a list, leaves it, or Kafka has no such operation.
    Other,
}

/// One config a request changes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Change<'a> {
    /// Kafka's name of the config.
    pub name: &'a str,
    /// What becomes of it.
    pub operation: Operation,
    /// The value, for an operation that takes one.
    pub value: Option<&'a str>,
}

/// One resource whose configs a request changes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alterable<'a> {
    /// Kafka's resource type, as in [`crate::configs::Resource`].
    pub kind: i8,
    /// The topic's name, or the broker's node ID.
    pub name: &'a str,
    /// The changes, in request order.
    pub changes: Vec<Change<'a>>,
}

impl Alterable<'_> {
    /// Whether `self` and `other` are the same resource.
    pub fn is(&self, other: &Self) -> bool {
        (self.kind, self.name) == (other.kind, other.name)
    }
}

/// An `AlterConfigs` or `IncrementalAlterConfigs` request.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Alter<'a> {
    /// The resources to change.
    pub resources: Vec<Alterable<'a>>,
    /// Whether a config the request does not name gets its default.
    pub replaces: bool,
    /// Check the changes without making them.
    pub validate_only: bool,
}

impl<'a> Alter<'a> {
    /// Read a request body of `api` that names at most `most` resources, and
    /// at most `most` configs in all.
    pub fn read(
        reader: &mut Reader<'a>,
        api: Api,
        version: i16,
        mut most: usize,
    ) -> Result<Self, Malformed> {
        let flexible = api.flexible(version);
        let replaces = api == Api::AlterConfigs;
        let mut room = most;
        let count = reader.array_within(flexible, 3, &mut most)?;
        let mut resources = Vec::with_capacity(count);
        for _ in 0..count {
            let kind = reader.i8()?;
            let name = reader.string(flexible)?;
            let configs = reader.array_within(flexible, 2, &mut room)?;
            let mut changes = Vec::with_capacity(configs);
            for _ in 0..configs {
                let name = reader.string(flexible)?;
                let operation = if replaces { 0 } else { reader.i8()? };
                let operation = match operation {
                    0 => Operation::Set,
                    1 => Operation::Delete,
                    _ => Operation::Other,
                };
                let value = reader.nullable_string(flexible)?;
                reader.tags(flexible)?;
                changes.push(Change {
                    name,
                    operation,
                    value,
                });
            }
            reader.tags(flexible)?;
            resources.push(Alterable {
                kind,
                name,
                changes,
            });
        }
        let validate_only = reader.bool()?;
        reader.tags(flexible)?;
        Ok(Self {
            resources,
            replaces,
            validate_only,
        })
    }
}

/// One resource's answer.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Altered<'a> {
    /// Its code.
    pub error: i16,
    /// Why, for a code other than 0.
    pub message: Option<String>,
    /// The resource type asked.
    pub kind: i8,
    /// The name asked.
    pub name: &'a str,
}

/// Write the answer to a request of `api`.
pub fn write(writer: &mut Writer<'_>, api: Api, version: i16, altered: &[Altered<'_>]) {
    let flexible = api.flexible(version);
    // Throttle time: the gateway never throttles.
    writer.i32(0);
    writer.count(Some(altered.len()), flexible);
    for one in altered {
        writer.i16(one.error);
        writer.nullable_string(one.message.as_deref(), flexible);
        writer.i8(one.kind);
        writer.string(one.name, flexible);
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

#[cfg(test)]
mod tests;
