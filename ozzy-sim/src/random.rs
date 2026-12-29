//! The seeded generator of every workload and fault schedule.

/// The next value of a xorshift generator. `state` must not be zero, which it
/// never leaves.
pub const fn next(state: &mut u64) -> u64 {
    *state ^= *state << 13;
    *state ^= *state >> 7;
    *state ^= *state << 17;
    *state
}

/// Bytes that do not compress, eight more with each call.
pub fn words(mut state: u64) -> impl Iterator<Item = u8> {
    std::iter::repeat_with(move || next(&mut state).to_le_bytes()).flatten()
}
