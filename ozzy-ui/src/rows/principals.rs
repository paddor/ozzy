//! Who may do what.

use crate::{
    app::joined,
    table::{Column, Line, Value, column},
};
use ozzy_proto::admin::PrincipalRow;
use std::fmt::Display;

pub(super) const COLUMNS: [Column; 9] = [
    column("Principal", 12, true),
    column("Keys", 4, true),
    column("Password", 8, false),
    column("Read", 24, true),
    column("Write", 24, true),
    column("Manage", 16, false),
    column("Groups", 16, false),
    column("Observe", 7, false),
    column("Gateway", 7, false),
];

pub(super) fn line(row: &PrincipalRow) -> Line {
    let principal = &row.principal;
    let flag = |set: bool| Value::text(if set { "yes" } else { "-" });
    let values = vec![
        Value::text(principal.name.clone()),
        Value::count(principal.keys.len() as u64),
        flag(principal.password.is_some()),
        patterns(&principal.read),
        patterns(&principal.write),
        patterns(&principal.manage),
        patterns(&principal.groups),
        flag(principal.observe),
        flag(principal.gateway),
    ];
    Line::new(principal.name.clone(), values)
}

/// Patterns of topics or groups, or a dash for none.
fn patterns(patterns: &[impl Display]) -> Value {
    match patterns {
        [] => Value::text("-"),
        patterns => Value::text(joined(patterns, " ")),
    }
}
