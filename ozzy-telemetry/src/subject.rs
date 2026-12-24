//! What a thread works on, so that what it logs says so.

use std::{borrow::Cow, cell::RefCell};

thread_local! {
    static SUBJECT: RefCell<Option<Box<str>>> = const { RefCell::new(None) };
}

/// Have this thread's [`crate::log`] put `subject` before each message, and
/// take back the subject it had. An owner of many partitions swaps the name of
/// one in before it works on it, and out again after. That moves the name, so
/// it is cheap enough for every visit.
pub fn swap_subject(subject: &mut Option<Box<str>>) {
    SUBJECT.with_borrow_mut(|current| std::mem::swap(current, subject));
}

/// `message` with the thread's subject before it.
pub(crate) fn named(message: &str) -> Cow<'_, str> {
    SUBJECT.with_borrow(|subject| match subject {
        Some(subject) => Cow::Owned(format!("{subject}: {message}")),
        None => Cow::Borrowed(message),
    })
}
