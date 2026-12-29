#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::unreachable,
    clippy::too_many_lines,
    clippy::too_many_arguments,
    reason = "test code"
)]

use ozzy_core::reader::seek::{SeekError, resolve};
use ozzy_proto::{
    MessageId, Offset,
    reader::{IdPolicy, Start},
};

const FLOOR: Offset = Offset::new(2);
const END: Offset = Offset::new(5);

#[test]
fn a_timestamp_past_every_record_starts_at_the_end() {
    let start = Start::Timestamp(50);
    let matched = Some((Offset::new(3), Offset::new(4)));
    assert_eq!(resolve(start, FLOOR, END, matched), Ok(Offset::new(3)));
    assert_eq!(resolve(start, FLOOR, END, None), Ok(END));
}

#[test]
fn duplicate_ids_require_an_explicit_retained_match_policy() {
    let (first, last) = (Offset::new(2), Offset::new(4));
    for (policy, repeated) in [
        (
            IdPolicy::RequireUnique,
            Err(SeekError::Ambiguous { first, last }),
        ),
        (IdPolicy::FirstRetained, Ok(first)),
        (IdPolicy::LastRetained, Ok(last)),
    ] {
        let id = MessageId::from_bytes([1; 16]);
        let resolve = |matched| resolve(Start::RecordId { id, policy }, FLOOR, END, matched);
        assert_eq!(resolve(Some((first, last))), repeated);
        assert_eq!(resolve(Some((last, last))), Ok(last));
        assert_eq!(resolve(None), Err(SeekError::NotFound { earliest: FLOOR }));
    }
}
