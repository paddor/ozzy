//! What admin tools ask of groups: `DescribeGroups` 0 to 6 and
//! `ListGroups` 0 to 5. Layouts follow Kafka's message schemas.

use crate::api::{Api, error};
use crate::coordinator::{Described, Listed};
use crate::wire::{Malformed, Reader, Writer};

/// Kafka's value for authorized operations that were not asked for.
const NO_OPERATIONS: i32 = i32::MIN;

/// Read a `DescribeGroups` request body: at most `most` groups.
pub fn read_describe<'a>(
    reader: &mut Reader<'a>,
    version: i16,
    most: usize,
) -> Result<Vec<&'a str>, Malformed> {
    let flexible = Api::DescribeGroups.flexible(version);
    let count = reader.count(flexible, 1)?.ok_or(Malformed)?;
    if count > most {
        return Err(Malformed);
    }
    let mut groups = Vec::with_capacity(count);
    for _ in 0..count {
        groups.push(reader.string(flexible)?);
    }
    if version >= 3 {
        // Whether to list authorized operations: the gateway has none.
        reader.bool()?;
    }
    if flexible {
        reader.tags()?;
    }
    Ok(groups)
}

/// Write a `DescribeGroups` answer: each group with its code. Before
/// version 6 an unknown group is `Dead` without an error, as Kafka gave it.
pub fn write_describe(writer: &mut Writer<'_>, version: i16, groups: &[(&str, i16, Described)]) {
    let flexible = Api::DescribeGroups.flexible(version);
    if version >= 1 {
        writer.i32(0);
    }
    writer.count(Some(groups.len()), flexible);
    for &(name, code, ref described) in groups {
        let unknown = code == error::GROUP_ID_NOT_FOUND;
        writer.i16(if unknown && version < 6 {
            error::NONE
        } else {
            code
        });
        if version >= 6 {
            writer.nullable_string(unknown.then_some("the group is unknown"), flexible);
        }
        writer.string(name, flexible);
        writer.string(described.state, flexible);
        writer.string(&described.protocol_type, flexible);
        writer.string(&described.protocol, flexible);
        writer.count(Some(described.members.len()), flexible);
        for member in &described.members {
            writer.string(&member.member, flexible);
            if version >= 4 {
                writer.nullable_string(member.instance.as_deref(), flexible);
            }
            writer.string(&member.client, flexible);
            writer.string(&member.host, flexible);
            writer.nullable_bytes(Some(&member.subscription), flexible);
            writer.nullable_bytes(Some(&member.assignment), flexible);
            writer.tags(flexible);
        }
        if version >= 3 {
            writer.i32(NO_OPERATIONS);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

/// A `ListGroups` request: the states and types to list, all when empty.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct List<'a> {
    /// States such as `Stable`, from version 4.
    pub states: Vec<&'a str>,
    /// Types such as `classic`, from version 5.
    pub types: Vec<&'a str>,
}

impl<'a> List<'a> {
    /// Read a request body that names at most `most` states and types.
    pub fn read(reader: &mut Reader<'a>, version: i16, most: usize) -> Result<Self, Malformed> {
        let flexible = Api::ListGroups.flexible(version);
        let mut list = Self::default();
        let names = |reader: &mut Reader<'a>| -> Result<Vec<&'a str>, Malformed> {
            let count = reader.count(flexible, 1)?.ok_or(Malformed)?;
            if count > most {
                return Err(Malformed);
            }
            (0..count).map(|_| reader.string(flexible)).collect()
        };
        if version >= 4 {
            list.states = names(reader)?;
        }
        if version >= 5 {
            list.types = names(reader)?;
        }
        if flexible {
            reader.tags()?;
        }
        Ok(list)
    }

    /// Whether `listed` is asked for. Every group is a classic one.
    pub fn admits(&self, listed: &Listed) -> bool {
        let state = self.states.is_empty()
            || (self.states.iter()).any(|state| state.eq_ignore_ascii_case(listed.state));
        let kind = self.types.is_empty()
            || (self.types.iter()).any(|kind| kind.eq_ignore_ascii_case("classic"));
        state && kind
    }
}

/// Write a `ListGroups` answer.
pub fn write_list(writer: &mut Writer<'_>, version: i16, error: i16, groups: &[Listed]) {
    let flexible = Api::ListGroups.flexible(version);
    if version >= 1 {
        writer.i32(0);
    }
    writer.i16(error);
    writer.count(Some(groups.len()), flexible);
    for listed in groups {
        writer.string(&listed.group, flexible);
        writer.string(&listed.protocol_type, flexible);
        if version >= 4 {
            writer.string(listed.state, flexible);
        }
        if version >= 5 {
            writer.string("classic", flexible);
        }
        writer.tags(flexible);
    }
    writer.tags(flexible);
}

#[cfg(test)]
mod tests;
