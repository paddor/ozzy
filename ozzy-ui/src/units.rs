//! Ages and sizes as an operator types them: `7d`, `50GiB`.

const AGES: [(&str, u64); 5] = [("d", 86_400), ("h", 3600), ("m", 60), ("s", 1), ("", 1)];

const SIZES: [(&str, u64); 6] = [
    ("TiB", 1 << 40),
    ("GiB", 1 << 30),
    ("MiB", 1 << 20),
    ("KiB", 1 << 10),
    ("B", 1),
    ("", 1),
];

/// The seconds in `text`, which is a whole number of seconds, or of another
/// unit that it names.
pub(crate) fn age(text: &str) -> Result<u64, String> {
    parse(text, &AGES).ok_or_else(|| "a number with s, m, h, or d, as in 7d".into())
}

/// The bytes in `text`, which is a whole number of bytes, or of another unit
/// that it names.
pub(crate) fn size(text: &str) -> Result<u64, String> {
    parse(text, &SIZES).ok_or_else(|| "a number with KiB, MiB, GiB, or TiB, as in 50GiB".into())
}

/// `seconds` as [`age`] reads them, in the largest unit that is exact.
pub(crate) fn show_age(seconds: u64) -> String {
    show(seconds, &AGES)
}

/// `bytes` as [`size`] reads them, in the largest unit that is exact.
pub(crate) fn show_size(bytes: u64) -> String {
    show(bytes, &SIZES)
}

fn parse(text: &str, units: &[(&str, u64)]) -> Option<u64> {
    let text = text.trim();
    let digits = text.find(|char: char| !char.is_ascii_digit());
    let (number, unit) = text.split_at(digits.unwrap_or(text.len()));
    let unit = unit.trim_start();
    let named = units
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case(unit));
    number.parse::<u64>().ok()?.checked_mul(named?.1)
}

fn show(value: u64, units: &[(&str, u64)]) -> String {
    let mut whole = units.iter();
    let unit = whole.find(|(_, size)| value.is_multiple_of(*size));
    unit.map_or_else(
        || value.to_string(),
        |(name, size)| format!("{}{name}", value / size),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ages_and_sizes_read_as_typed_and_show_as_read() {
        for (text, seconds) in [("7d", 604_800), ("36h", 129_600), ("90s", 90)] {
            assert_eq!(age(text), Ok(seconds));
            assert_eq!(show_age(seconds), text);
        }
        assert_eq!(age("90"), Ok(90));
        assert_eq!(age(" 5 M "), Ok(300));
        for (text, bytes) in [("50GiB", 50 << 30), ("1537B", 1537), ("3KiB", 3072)] {
            assert_eq!(size(text), Ok(bytes));
            assert_eq!(show_size(bytes), text);
        }
        assert_eq!(size("1024 mib"), Ok(1 << 30));
        for wrong in ["", "d", "-1", "1.5h", "3w", "999999999999999d"] {
            assert!(age(wrong).is_err(), "{wrong}");
        }
        // A decimal gigabyte would be a guess.
        for wrong in ["", "50GB", "50G", "17179869184TiB"] {
            assert!(size(wrong).is_err(), "{wrong}");
        }
    }
}
