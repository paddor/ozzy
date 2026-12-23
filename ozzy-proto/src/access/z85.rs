//! Z85, the text form of keys: five characters for four bytes.

use std::fmt::{self, Write};

const DIGITS: &[u8; 85] =
    b"0123456789abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ.-:+=^!/*?&<>()[]{}@%$#";

/// Write `bytes`, whose length is a multiple of four.
pub(super) fn write(out: &mut impl Write, bytes: &[u8]) -> fmt::Result {
    let (words, _) = bytes.as_chunks::<4>();
    for word in words {
        let word = u32::from_be_bytes(*word);
        for power in [85_u32.pow(4), 85_u32.pow(3), 85_u32.pow(2), 85, 1] {
            let digit = word.checked_div(power).unwrap_or(0) % 85;
            let digit = DIGITS.get(digit as usize).copied().unwrap_or(b'0');
            out.write_char(char::from(digit))?;
        }
    }
    Ok(())
}

/// The `N` bytes `text` stands for, if it is the text of so many.
pub(super) fn read<const N: usize>(text: &str) -> Option<[u8; N]> {
    let (groups, rest) = text.as_bytes().as_chunks::<5>();
    if groups.len() != N / 4 || !rest.is_empty() {
        return None;
    }
    let mut bytes = [0; N];
    let (words, _) = bytes.as_chunks_mut::<4>();
    for (word, group) in words.iter_mut().zip(groups) {
        let value = group.iter().try_fold(0_u32, |value, digit| {
            let digit = DIGITS.iter().position(|known| known == digit)?;
            value
                .checked_mul(85)?
                .checked_add(u32::try_from(digit).ok()?)
        });
        *word = value?.to_be_bytes();
    }
    Some(bytes)
}
