//! The records on the page that is open.

use crate::{
    format,
    records::Record,
    table::{Column, Line, Value, column},
};

/// Characters of a record on its line.
const ROOM: usize = 200;

pub(super) const COLUMNS: [Column; 5] = [
    column("Offset", 12, true),
    column("Made (UTC)", 19, true),
    column("Bytes", 9, true),
    column("ID", 36, false),
    column("Record", 0, true),
];

pub(super) fn line(record: &Record) -> Line {
    let values = vec![
        Value::count(record.offset),
        Value::maybe(record.made(), |ms| Value::text(format::utc(ms))),
        Value::count(record.bytes()),
        Value::text(record.id.to_string()),
        Value::text(record.line(ROOM)),
    ];
    Line::new(record.offset.to_string(), values)
}
