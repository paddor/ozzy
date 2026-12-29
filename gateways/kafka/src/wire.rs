//! Kafka's primitive encodings, without I/O.
//!
//! A [`Reader`] never trusts a length it reads: strings and byte ranges
//! must lie inside the request, and an array's count must fit the bytes
//! that are left. So a request's own size bounds what decoding it can
//! allocate.

/// The length Kafka writes for a null: no bytes, array, or record field.
pub const NULL_LENGTH: i32 = -1;

/// [`NULL_LENGTH`] in the `INT16` prefix of a `NULLABLE_STRING`.
pub const NULL_STRING_LENGTH: i16 = -1;

/// The request is not what its API key and version say it is.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Malformed;

impl std::fmt::Display for Malformed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("malformed Kafka request")
    }
}

impl std::error::Error for Malformed {}

/// Reads one request body from its bytes.
#[derive(Debug, Clone, Copy)]
pub struct Reader<'a> {
    rest: &'a [u8],
}

impl<'a> Reader<'a> {
    /// A reader at the start of `bytes`.
    pub const fn new(bytes: &'a [u8]) -> Self {
        Self { rest: bytes }
    }

    /// Bytes not read yet.
    pub const fn remaining(&self) -> usize {
        self.rest.len()
    }

    /// The next `count` bytes.
    pub fn bytes(&mut self, count: usize) -> Result<&'a [u8], Malformed> {
        let (taken, rest) = self.rest.split_at_checked(count).ok_or(Malformed)?;
        self.rest = rest;
        Ok(taken)
    }

    fn fixed<const N: usize>(&mut self) -> Result<[u8; N], Malformed> {
        self.bytes(N)?.try_into().map_err(|_| Malformed)
    }

    /// One `INT8`.
    pub fn i8(&mut self) -> Result<i8, Malformed> {
        self.fixed().map(i8::from_be_bytes)
    }

    /// One `BOOLEAN`: any nonzero byte is true.
    pub fn bool(&mut self) -> Result<bool, Malformed> {
        Ok(self.i8()? != 0)
    }

    /// One `INT16`.
    pub fn i16(&mut self) -> Result<i16, Malformed> {
        self.fixed().map(i16::from_be_bytes)
    }

    /// One `INT32`.
    pub fn i32(&mut self) -> Result<i32, Malformed> {
        self.fixed().map(i32::from_be_bytes)
    }

    /// One `INT64`.
    pub fn i64(&mut self) -> Result<i64, Malformed> {
        self.fixed().map(i64::from_be_bytes)
    }

    /// One `UNSIGNED_VARINT` of at most 32 bits.
    pub fn uvarint(&mut self) -> Result<u32, Malformed> {
        let mut value = 0_u32;
        for shift in (0..35).step_by(7) {
            let byte = self.i8()? as u8;
            let bits = u32::from(byte & 0x7f);
            // The fifth byte holds the top four bits only.
            if shift == 28 && bits > 0x0f {
                return Err(Malformed);
            }
            value |= bits << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(Malformed)
    }

    /// One `UNSIGNED_VARINT` of at most 64 bits.
    fn uvarlong(&mut self) -> Result<u64, Malformed> {
        let mut value = 0_u64;
        for shift in (0..70).step_by(7) {
            let byte = self.i8()? as u8;
            let bits = u64::from(byte & 0x7f);
            // The tenth byte holds the top bit only.
            if shift == 63 && bits > 1 {
                return Err(Malformed);
            }
            value |= bits << shift;
            if byte & 0x80 == 0 {
                return Ok(value);
            }
        }
        Err(Malformed)
    }

    /// One `VARINT`: zigzag in an unsigned varint.
    pub fn varint(&mut self) -> Result<i32, Malformed> {
        let raw = self.uvarint()?;
        Ok((raw >> 1).cast_signed() ^ -((raw & 1).cast_signed()))
    }

    /// One `VARLONG`: zigzag in an unsigned varint of 64 bits.
    pub fn varlong(&mut self) -> Result<i64, Malformed> {
        let raw = self.uvarlong()?;
        Ok((raw >> 1).cast_signed() ^ -((raw & 1).cast_signed()))
    }

    /// Bytes behind a `VARINT` length, or `None` for [`NULL_LENGTH`].
    pub fn varint_bytes(&mut self) -> Result<Option<&'a [u8]>, Malformed> {
        match self.varint()? {
            NULL_LENGTH => Ok(None),
            length => {
                let length = usize::try_from(length).map_err(|_| Malformed)?;
                self.bytes(length).map(Some)
            }
        }
    }

    /// `NULLABLE_BYTES`, or with `compact` `COMPACT_NULLABLE_BYTES`.
    pub fn nullable_bytes(&mut self, compact: bool) -> Result<Option<&'a [u8]>, Malformed> {
        match self.length(compact, true)? {
            None => Ok(None),
            Some(length) => self.bytes(length).map(Some),
        }
    }

    /// A length prefix: `INT16` or `INT32` with -1 for null, or with
    /// `compact` an unsigned varint of the length plus one with 0 for null.
    fn length(&mut self, compact: bool, wide: bool) -> Result<Option<usize>, Malformed> {
        if compact {
            return Ok(self.uvarint()?.checked_sub(1).map(|length| length as usize));
        }
        let length = if wide {
            self.i32()?
        } else {
            i32::from(self.i16()?)
        };
        match length {
            NULL_LENGTH => Ok(None),
            length => usize::try_from(length).map(Some).map_err(|_| Malformed),
        }
    }

    /// A `NULLABLE_STRING`, or with `compact` a `COMPACT_NULLABLE_STRING`.
    pub fn nullable_string(&mut self, compact: bool) -> Result<Option<&'a str>, Malformed> {
        let Some(length) = self.length(compact, false)? else {
            return Ok(None);
        };
        // Kafka refuses a compact string longer than a `STRING` can be,
        // and the gateway may write any string back as one.
        if length > i16::MAX as usize {
            return Err(Malformed);
        }
        std::str::from_utf8(self.bytes(length)?)
            .map(Some)
            .map_err(|_| Malformed)
    }

    /// A `STRING`, or with `compact` a `COMPACT_STRING`.
    pub fn string(&mut self, compact: bool) -> Result<&'a str, Malformed> {
        self.nullable_string(compact)?.ok_or(Malformed)
    }

    /// The count of an array whose elements take at least `least` bytes
    /// each, or `None` for a null array. A count the remaining bytes cannot
    /// hold is malformed, so the caller may allocate for it.
    pub fn count(&mut self, compact: bool, least: usize) -> Result<Option<usize>, Malformed> {
        let Some(count) = self.length(compact, true)? else {
            return Ok(None);
        };
        match count.checked_mul(least.max(1)) {
            Some(bytes) if bytes <= self.remaining() => Ok(Some(count)),
            _ => Err(Malformed),
        }
    }

    /// The count of an array that is not null, as [`Self::count`] reads it.
    pub fn array(&mut self, compact: bool, least: usize) -> Result<usize, Malformed> {
        self.count(compact, least)?.ok_or(Malformed)
    }

    /// An array of topics, each a name and an array of what `partition` reads
    /// for each of its partitions, at least `least` bytes. More than `most`
    /// partitions in all are malformed.
    pub fn topics<P>(
        &mut self,
        flexible: bool,
        least: usize,
        most: usize,
        mut partition: impl FnMut(&mut Self) -> Result<P, Malformed>,
    ) -> Result<Vec<(&'a str, Vec<P>)>, Malformed> {
        let mut room = most;
        // A topic takes a name and a count at least.
        let count = self.array(flexible, 3)?;
        let mut topics = Vec::with_capacity(count.min(most));
        for _ in 0..count {
            let name = self.string(flexible)?;
            let count = self.array_within(flexible, least, &mut room)?;
            let mut partitions = Vec::with_capacity(count);
            for _ in 0..count {
                partitions.push(partition(self)?);
                self.tags(flexible)?;
            }
            self.tags(flexible)?;
            topics.push((name, partitions));
        }
        Ok(topics)
    }

    /// [`Self::array`], taken from `room`: an array with more elements than
    /// `room` has left is malformed. A request bounds the elements of all
    /// its arrays of a kind this way.
    pub fn array_within(
        &mut self,
        compact: bool,
        least: usize,
        room: &mut usize,
    ) -> Result<usize, Malformed> {
        let count = self.array(compact, least)?;
        *room = room.checked_sub(count).ok_or(Malformed)?;
        Ok(count)
    }

    /// Skip the tagged fields that end a `flexible` structure; other
    /// structures have none.
    pub fn tags(&mut self, flexible: bool) -> Result<(), Malformed> {
        if !flexible {
            return Ok(());
        }
        for _ in 0..self.uvarint()? {
            let _tag = self.uvarint()?;
            let size = self.uvarint()?;
            self.bytes(size as usize)?;
        }
        Ok(())
    }
}

/// Appends one response to a buffer.
#[derive(Debug)]
pub struct Writer<'a> {
    out: &'a mut Vec<u8>,
}

impl<'a> Writer<'a> {
    /// A writer that appends to `out`.
    pub const fn new(out: &'a mut Vec<u8>) -> Self {
        Self { out }
    }

    /// Room for `additional` more bytes, so a large answer grows once.
    pub fn reserve(&mut self, additional: usize) {
        self.out.reserve(additional);
    }

    /// Bytes as they are.
    pub fn raw(&mut self, bytes: &[u8]) {
        self.out.extend_from_slice(bytes);
    }

    /// One `INT8`.
    pub fn i8(&mut self, value: i8) {
        self.out.extend_from_slice(&value.to_be_bytes());
    }

    /// One `BOOLEAN`.
    pub fn bool(&mut self, value: bool) {
        self.out.push(u8::from(value));
    }

    /// One `INT16`.
    pub fn i16(&mut self, value: i16) {
        self.out.extend_from_slice(&value.to_be_bytes());
    }

    /// One `INT32`.
    pub fn i32(&mut self, value: i32) {
        self.out.extend_from_slice(&value.to_be_bytes());
    }

    /// One `INT64`.
    pub fn i64(&mut self, value: i64) {
        self.out.extend_from_slice(&value.to_be_bytes());
    }

    /// One `UNSIGNED_VARINT`.
    pub fn uvarint(&mut self, mut value: u32) {
        while value >= 0x80 {
            self.out.push(value as u8 | 0x80);
            value >>= 7;
        }
        self.out.push(value as u8);
    }

    /// One `VARLONG`, or a `VARINT`, which is written the same: zigzag,
    /// then seven bits a byte.
    pub fn varlong(&mut self, value: i64) {
        let mut value = ((value << 1) ^ (value >> 63)).cast_unsigned();
        while value >= 0x80 {
            self.out.push(value as u8 | 0x80);
            value >>= 7;
        }
        self.out.push(value as u8);
    }

    /// The bytes [`Self::varlong`] writes for `value`.
    pub const fn varlong_len(value: i64) -> usize {
        let value = ((value << 1) ^ (value >> 63)).cast_unsigned();
        (64 - (value | 1).leading_zeros() as usize).div_ceil(7)
    }

    /// The bytes [`Self::varint_bytes`] writes for `value`.
    pub fn varint_bytes_len(value: Option<&[u8]>) -> usize {
        value.map_or(1, |value| {
            let length = i64::try_from(value.len()).unwrap_or(i64::MAX);
            Self::varlong_len(length) + value.len()
        })
    }

    /// Bytes after a varint length, [`NULL_LENGTH`] for null, as record
    /// fields are.
    pub fn varint_bytes(&mut self, value: Option<&[u8]>) {
        let length = value.map(|value| i64::try_from(value.len()).unwrap_or(i64::MAX));
        self.varlong(length.unwrap_or(i64::from(NULL_LENGTH)));
        self.raw(value.unwrap_or_default());
    }

    /// `NULLABLE_BYTES`, or with `compact` `COMPACT_NULLABLE_BYTES`.
    pub fn nullable_bytes(&mut self, value: Option<&[u8]>, compact: bool) {
        self.length(value.map(<[u8]>::len), compact, true);
        self.raw(value.unwrap_or_default());
    }

    /// A length prefix, as [`Reader`] reads it. Lengths past the prefix's
    /// range do not occur: the gateway bounds every name and list it sends.
    fn length(&mut self, length: Option<usize>, compact: bool, wide: bool) {
        if compact {
            let length = length.map(|length| u32::try_from(length).unwrap_or(u32::MAX));
            self.uvarint(length.map_or(0, |length| length.saturating_add(1)));
        } else if wide {
            let length = length.map(|length| i32::try_from(length).unwrap_or(i32::MAX));
            self.i32(length.unwrap_or(NULL_LENGTH));
        } else {
            let length = length.map(|length| i16::try_from(length).unwrap_or(i16::MAX));
            self.i16(length.unwrap_or(NULL_STRING_LENGTH));
        }
    }

    /// A `NULLABLE_STRING`, or with `compact` a `COMPACT_NULLABLE_STRING`.
    pub fn nullable_string(&mut self, value: Option<&str>, compact: bool) {
        self.length(value.map(str::len), compact, false);
        self.out.extend_from_slice(value.unwrap_or("").as_bytes());
    }

    /// A `STRING`, or with `compact` a `COMPACT_STRING`.
    pub fn string(&mut self, value: &str, compact: bool) {
        self.nullable_string(Some(value), compact);
    }

    /// The count that starts an array, or with `None` a null array.
    pub fn count(&mut self, count: Option<usize>, compact: bool) {
        self.length(count, compact, true);
    }

    /// An array of topics, each its name and an array of what `partition`
    /// writes for each of its partitions.
    pub fn topics<N: AsRef<str>, P>(
        &mut self,
        flexible: bool,
        topics: &[(N, Vec<P>)],
        mut partition: impl FnMut(&mut Self, &P),
    ) {
        self.count(Some(topics.len()), flexible);
        for (name, partitions) in topics {
            self.string(name.as_ref(), flexible);
            self.count(Some(partitions.len()), flexible);
            for each in partitions {
                partition(self, each);
                self.tags(flexible);
            }
            self.tags(flexible);
        }
    }

    /// An array of `INT32`.
    pub fn i32s(&mut self, values: &[i32], compact: bool) {
        self.count(Some(values.len()), compact);
        for &value in values {
            self.i32(value);
        }
    }

    /// No tagged fields, where `flexible` structures end with them.
    pub fn tags(&mut self, flexible: bool) {
        if flexible {
            self.uvarint(0);
        }
    }
}

#[cfg(test)]
pub(crate) mod tests;
