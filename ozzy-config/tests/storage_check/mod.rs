//! The storage check is off until a device has the table, which needs no keys.

use super::*;

fn with_check(table: &str) -> Deployment {
    let table = format!("{SINGLE}\n[brokers.laptop.devices.ssd.check]\n{table}\n");
    Deployment::parse(&table).unwrap()
}

#[test]
fn a_device_checks_what_it_stores_only_when_told_to() {
    let device = |config: &Deployment| config.brokers["laptop"].devices["ssd"].check;
    assert_eq!(device(&single()), None);
    let check = device(&with_check("")).unwrap();
    assert_eq!(check.interval_secs, 604_800);
    assert_eq!(check.bytes_per_second, 16 << 20);
    let check = device(&with_check("interval_secs = 60")).unwrap();
    assert_eq!(
        (check.interval_secs, check.bytes_per_second),
        (60, 16 << 20)
    );
}

#[test]
fn a_check_without_an_interval_or_a_rate_is_refused() {
    for (table, fine) in [
        ("", true),
        ("interval_secs = 0", false),
        ("bytes_per_second = 0", false),
    ] {
        let checked = with_check(table).validate();
        assert_eq!(checked.is_ok(), fine, "{table}");
    }
}
