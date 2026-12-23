//! What the Principals screen does.

use super::{Command, Form};
use ozzy_proto::admin::{PrincipalRow, Request};

/// The form that changes `row`, or why there is none.
pub(super) fn change(row: Option<&PrincipalRow>) -> Result<Form, Command> {
    let row = row.ok_or_else(|| nobody("change"))?;
    Ok(Form::principal(Some(row)))
}

/// The question before the principal in `row` is removed.
pub(super) fn ask_remove(row: Option<&PrincipalRow>) -> Command {
    let Some(row) = row else {
        return nobody("remove");
    };
    let name = row.principal.name.clone();
    let label = format!("principal {name}");
    let request = Request::RemovePrincipal {
        name,
        replaces: row.version,
    };
    Command::delete(label, request)
}

fn nobody(action: &str) -> Command {
    Command::Failed(format!("no principal to {action}"))
}
