//! The Principals screen's state: who may do what, and the selection.

use super::{Command, Form};
use ozzy_proto::admin::{PrincipalRow, Request};
use ratatui::widgets::TableState;

/// The principals as the broker last listed them.
#[derive(Debug)]
pub(crate) struct PrincipalsPane {
    /// `None` before the first list, which only an admin gets.
    pub(crate) rows: Option<Vec<PrincipalRow>>,
    pub(crate) table: TableState,
}

impl PrincipalsPane {
    pub(super) fn new() -> Self {
        Self {
            rows: None,
            table: TableState::new().with_selected(0),
        }
    }

    pub(super) fn len(&self) -> usize {
        self.rows.as_ref().map_or(0, Vec::len)
    }

    pub(crate) fn selected(&self) -> Option<&PrincipalRow> {
        let rows = self.rows.as_ref()?;
        let selected = self.table.selected().unwrap_or(0);
        rows.get(selected.min(rows.len().saturating_sub(1)))
    }

    /// The form that changes the selected principal, or why there is none.
    pub(super) fn change(&self) -> Result<Form, Command> {
        let row = self.selected().ok_or_else(|| nobody("change"))?;
        Ok(Form::principal(Some(row)))
    }

    /// The question before the selected principal is removed.
    pub(super) fn ask_remove(&self) -> Command {
        let Some(row) = self.selected() else {
            return nobody("remove");
        };
        let name = row.principal.name.clone();
        Command::Asking {
            label: format!("principal {name}"),
            request: Box::new(Request::RemovePrincipal {
                name,
                replaces: row.version,
            }),
        }
    }
}

fn nobody(action: &str) -> Command {
    Command::Failed(format!("no principal to {action}"))
}
