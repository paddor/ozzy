//! Where a consumer group goes on after a reset.

use super::fields::{count, flag, list};
use crate::{Offset, data::CodecError, group::Start, layout::Reader};

pub(super) fn encode_target(out: &mut Vec<u8>, partition: Option<u32>, to: Start) {
    out.push(u8::from(partition.is_some()));
    out.extend_from_slice(&partition.unwrap_or(0).to_be_bytes());
    let (tag, offset) = to.to_wire();
    out.push(tag);
    out.extend_from_slice(&offset.to_be_bytes());
}

pub(super) fn decode_target(reader: &mut Reader<'_>) -> Result<(Option<u32>, Start), CodecError> {
    let (one, number) = (flag(reader)?, reader.u32()?);
    if !one && number != 0 {
        return Err(CodecError::Profile);
    }
    let to = Start::from_wire(reader.u8()?, reader.u64()?);
    Ok((one.then_some(number), to.ok_or(CodecError::Profile)?))
}

pub(super) fn encode_reset(
    out: &mut Vec<u8>,
    reset: Option<&[(u32, Offset)]>,
) -> Result<(), CodecError> {
    out.push(u8::from(reset.is_some()));
    let Some(reset) = reset else {
        return Ok(());
    };
    count(out, reset.len())?;
    for (partition, offset) in reset {
        out.extend_from_slice(&partition.to_be_bytes());
        out.extend_from_slice(&offset.get().to_be_bytes());
    }
    Ok(())
}

pub(super) fn decode_reset(
    reader: &mut Reader<'_>,
) -> Result<Option<Vec<(u32, Offset)>>, CodecError> {
    if !flag(reader)? {
        return Ok(None);
    }
    let row = |reader: &mut Reader<'_>| Ok((reader.u32()?, Offset::new(reader.u64()?)));
    list(reader, row).map(Some)
}
