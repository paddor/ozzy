//! The Records screen: what one partition holds, a page at a time.

use super::{Action, Key, Screen};
use crate::{
    records::{Page, Record, Span, Start},
    table::Move,
};

/// Records on a page.
const PAGE: u64 = 100;

/// The open partition and the page of it on the screen.
#[derive(Debug)]
pub(crate) struct Records {
    /// What was asked for last.
    span: Span,
    /// Where the selection goes when it arrives, if it moves.
    land: Option<Move>,
    /// `None` until the first page arrives.
    pub(crate) page: Option<Page>,
    /// Why the page asked for last did not arrive.
    pub(crate) failed: Option<String>,
    /// The page asked for last is on its way.
    pub(crate) reading: bool,
    /// The selected record takes the whole screen.
    pub(crate) whole: bool,
    /// The screen it was opened from.
    back: Screen,
}

impl Records {
    /// `partition` as in `orders/0`, opened from the screen `back`. It has no
    /// page before [`Self::go_to`] asks for one.
    pub(super) fn new(partition: &str, back: Screen) -> Option<Self> {
        Some(Self {
            span: Span::of(partition, Start::Newest, PAGE as usize)?,
            land: None,
            page: None,
            failed: None,
            reading: false,
            whole: false,
            back,
        })
    }

    pub(crate) fn partition(&self) -> String {
        format!("{}/{}", self.span.topic, self.span.partition)
    }

    /// The records on the screen.
    pub(crate) fn records(&self) -> &[Record] {
        self.page.as_ref().map_or(&[], |page| &page.records)
    }

    /// Ask for the page at `from`, and select its first record, or the last
    /// one of the newest.
    fn read(&mut self, from: Start) -> Action {
        let last = from == Start::Newest;
        self.ask(from, Some(if last { Move::Last } else { Move::First }))
    }

    /// Read from this offset on, or the newest records.
    pub(super) fn go_to(&mut self, from: Option<u64>) -> Action {
        self.read(from.map_or(Start::Newest, Start::Offset))
    }

    fn ask(&mut self, from: Start, land: Option<Move>) -> Action {
        self.span.from = from;
        self.land = land;
        self.reading = true;
        Action::Read(self.span.clone())
    }

    /// The page before this one.
    fn older(&mut self) -> Action {
        let Some(page) = &self.page else {
            return Action::None;
        };
        let from = Start::Offset(page.start.saturating_sub(PAGE));
        self.ask(from, Some(Move::Last))
    }

    /// The page after this one, or the newest records at the end.
    fn newer(&mut self) -> Action {
        let last = self.records().last();
        let next = last.map(|record| record.offset + 1);
        let end = self.page.as_ref().map(|page| page.end);
        self.read(match next {
            Some(next) if Some(next) < end => Start::Offset(next),
            _ => Start::Newest,
        })
    }

    pub(super) fn key(&mut self, key: Key) -> Pressed {
        match key {
            Key::Left | Key::Char('h') => Pressed::Read(self.older()),
            Key::Right | Key::Char('l') => Pressed::Read(self.newer()),
            Key::Char('r') => Pressed::Read(self.ask(self.span.from, None)),
            Key::Char('o') => Pressed::Offset,
            Key::Enter => {
                self.whole = !self.whole;
                Pressed::Shown
            }
            Key::Esc if self.whole => {
                self.whole = false;
                Pressed::Shown
            }
            Key::Esc => Pressed::Closed(self.back),
            _ => Pressed::Other,
        }
    }

    /// Take the page asked for last. Returns where the selection goes.
    pub(super) fn arrived(&mut self, read: Result<Page, String>) -> Option<Move> {
        self.reading = false;
        match read {
            Ok(page) => (self.page, self.failed) = (Some(page), None),
            Err(failed) => {
                self.failed = Some(failed);
                return None;
            }
        }
        self.land.take()
    }
}

/// What a key did on the screen.
pub(super) enum Pressed {
    /// These records are to be read.
    Read(Action),
    /// It asks for an offset.
    Offset,
    /// It shows more or less of the record.
    Shown,
    /// The partition is done with. Back to this screen.
    Closed(Screen),
    /// Nothing, so it means what it does on every screen.
    Other,
}
