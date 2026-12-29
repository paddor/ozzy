//! Filters that say which batches cannot hold a message ID, for IDs whose
//! range says nothing.
//!
//! Generated IDs ascend with time and counted ones by one, so the ranges of the
//! batches tell them apart. IDs an application picks at random leave every range
//! open. Such a batch gets a Bloom filter over its IDs.

use crate::MessageIdRange;
use ozzy_proto::MessageId;
use xxhash_rust::xxh3::xxh3_64;

/// With eight probes, one batch in about 300 is read for nothing.
const BITS_PER_RECORD: usize = 12;
const PROBES: u32 = 8;
/// Few IDs in few bits would admit too many others.
const LEAST_BYTES: usize = 8;

/// IDs of a batch are counted if they are at most this far apart on average.
const COUNTED_GAP: u128 = 256;
/// IDs of a batch are generated if the times they begin with are at most this
/// far apart, and at most `CLOCK_MILLIS` from the append.
const GENERATED_MILLIS: u64 = 1000;
const CLOCK_MILLIS: u64 = 24 * 60 * 60 * 1000;

/// Append the filter of a batch of `records` with `ids` to `filters`, unless
/// `range` is narrow enough by itself.
pub(crate) fn push(
    filters: &mut Vec<u8>,
    (range, records): (MessageIdRange, usize),
    append_millis: u64,
    ids: impl Iterator<Item = MessageId>,
) {
    if narrow(range, records, append_millis) {
        return;
    }
    let start = filters.len();
    let bytes = (records * BITS_PER_RECORD).div_ceil(8).max(LEAST_BYTES);
    filters.resize(start + bytes, 0);
    let filter = &mut filters[start..];
    for id in ids {
        for bit in probes(id, filter.len()) {
            filter[bit / 8] |= 1 << (bit % 8);
        }
    }
}

/// Whether a batch with `filter` may hold `id`. An empty filter excludes
/// nothing.
pub(crate) fn may_contain(filter: &[u8], id: MessageId) -> bool {
    filter.is_empty() || probes(id, filter.len()).all(|bit| filter[bit / 8] & 1 << (bit % 8) != 0)
}

/// The bits that `id` sets in a filter of `bytes` bytes.
fn probes(id: MessageId, bytes: usize) -> impl Iterator<Item = usize> {
    let hash = xxh3_64(id.as_bytes());
    let (first, step) = (hash as u32, (hash >> 32) as u32 | 1);
    let bits = bytes as u64 * 8;
    (0..PROBES).map(move |probe| {
        let spread = first.wrapping_add(step.wrapping_mul(probe));
        // Below `bits`, so below what `bytes` counts.
        ((u64::from(spread) * bits) >> 32) as usize
    })
}

/// Whether the ranges of other batches hardly overlap `range`, the IDs of
/// `records` records appended at `append_millis`.
fn narrow(range: MessageIdRange, records: usize, append_millis: u64) -> bool {
    let number = |id: MessageId| u128::from_be_bytes(*id.as_bytes());
    let (lowest, highest) = (number(range.lowest), number(range.highest));
    if (highest - lowest) / COUNTED_GAP < records as u128 {
        return true;
    }
    // UUIDv7 and ULID begin with 48 bits of Unix milliseconds. IDs that share
    // a constant prefix instead begin with no time near the append.
    let millis = |id: u128| (id >> 80) as u64;
    millis(highest) - millis(lowest) <= GENERATED_MILLIS
        && millis(lowest).abs_diff(append_millis) <= CLOCK_MILLIS
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: u64 = 1_800_000_000_000;

    /// Spreads `number` over the whole ID space.
    fn random(number: u64) -> MessageId {
        let number = xxhash_rust::xxh3::xxh3_128(&number.to_be_bytes());
        MessageId::from_bytes(number.to_be_bytes())
    }

    fn generated(number: u64, millis: u64) -> MessageId {
        let random = u128::from_be_bytes(*random(number).as_bytes());
        MessageId::from_bytes((u128::from(millis) << 80 | random >> 48).to_be_bytes())
    }

    fn filter(ids: &[MessageId]) -> Vec<u8> {
        let range = MessageIdRange {
            lowest: *ids.iter().min().unwrap(),
            highest: *ids.iter().max().unwrap(),
        };
        let mut filter = Vec::new();
        push(&mut filter, (range, ids.len()), NOW, ids.iter().copied());
        filter
    }

    #[test]
    fn a_filter_never_denies_an_id_and_rarely_admits_another() {
        for records in [2, 3, 10, 100, 2048] {
            let (mut admitted, mut asked) = (0, 0);
            for batch in 0..20_u64 {
                let ids: Vec<_> = (0..records).map(|at| random(batch << 20 | at)).collect();
                let filter = filter(&ids);
                assert_eq!(filter.len() as u64, (records * 12).div_ceil(8).max(8));
                assert!(ids.iter().all(|id| may_contain(&filter, *id)));
                for other in 0..2000 {
                    asked += 1;
                    admitted +=
                        u64::from(may_contain(&filter, random(1 << 50 | batch << 20 | other)));
                }
            }
            assert!(admitted * 100 < asked, "{records}: {admitted} of {asked}");
        }
    }

    #[test]
    fn ids_that_a_range_tells_apart_get_no_filter() {
        let counted = |number: u64| MessageId::from_bytes(u128::from(number).to_be_bytes());
        let ids = |id: &dyn Fn(u64) -> MessageId| (1..500).map(id).collect::<Vec<_>>();
        let none: Vec<u8> = Vec::new();
        assert_eq!(filter(&ids(&counted)), none);
        assert_eq!(filter(&ids(&|at| generated(at, NOW - 50 + at / 100))), none);
        assert_eq!(filter(&[random(1)]), none, "one ID is its own range");
        assert!(may_contain(&none, random(1)));
        // The same prefix for all, times far apart, and times long gone.
        assert_ne!(filter(&ids(&|at| generated(at, 7))), none);
        assert_ne!(filter(&ids(&|at| generated(at, NOW + at * 1000))), none);
        assert_ne!(filter(&ids(&|at| generated(at, NOW / 2))), none);
    }
}
