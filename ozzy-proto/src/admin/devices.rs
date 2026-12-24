//! The storage devices of a Devices reply.

use super::fields::{count, flag, list, read_text, text};
use crate::{data::CodecError, layout::Reader};

/// One storage device of the answering broker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeviceRow {
    /// Configured name.
    pub name: String,
    /// Its directory.
    pub root: String,
    /// The shards that store their partitions on it.
    pub shards: Vec<u32>,
    /// `None` when its file system does not say.
    pub space: Option<Space>,
}

/// The size of the file system a device is on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Space {
    /// All bytes.
    pub total: u64,
    /// Bytes the broker can still take.
    pub available: u64,
}

pub(super) fn encode(out: &mut Vec<u8>, rows: &[DeviceRow]) -> Result<(), CodecError> {
    count(out, rows.len())?;
    for row in rows {
        text(out, &row.name)?;
        text(out, &row.root)?;
        count(out, row.shards.len())?;
        for shard in &row.shards {
            out.extend_from_slice(&shard.to_be_bytes());
        }
        out.push(u8::from(row.space.is_some()));
        if let Some(space) = row.space {
            out.extend_from_slice(&space.total.to_be_bytes());
            out.extend_from_slice(&space.available.to_be_bytes());
        }
    }
    Ok(())
}

pub(super) fn decode(reader: &mut Reader<'_>) -> Result<Vec<DeviceRow>, CodecError> {
    list(reader, |reader| {
        Ok(DeviceRow {
            name: read_text(reader)?,
            root: read_text(reader)?,
            shards: list(reader, |reader| Ok(reader.u32()?))?,
            space: flag(reader)?
                .then(|| {
                    Ok::<_, CodecError>(Space {
                        total: reader.u64()?,
                        available: reader.u64()?,
                    })
                })
                .transpose()?,
        })
    })
}
