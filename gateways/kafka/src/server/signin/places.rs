//! The connections whose clients are not signed in yet. They take some of a
//! listener's connections and never all, and one address takes some of
//! these, so whoever has no password cannot keep the others out.

use super::Teller;
use std::{cell::RefCell, collections::BTreeMap};

/// How many clients sign in at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Signing {
    /// Over all addresses.
    pub clients: usize,
    /// From one address.
    pub per_address: usize,
}

/// The clients of one listener that are signing in, by address.
#[derive(Debug, Default)]
pub(in crate::server) struct Places {
    taken: RefCell<BTreeMap<String, usize>>,
    refused: Teller,
}

impl Places {
    /// A place for a client at `peer`, until it is dropped. Without one the
    /// connection closes, and clients try again after a moment.
    pub(in crate::server) fn take(&self, peer: &str, most: Signing) -> Option<Place<'_>> {
        let mut taken = self.taken.borrow_mut();
        let here = taken.get(peer).copied().unwrap_or(0);
        if here >= most.per_address || taken.values().sum::<usize>() >= most.clients {
            self.refused.tell(|count| {
                format!("closed {count} connections, the last from {peer}: too many are signing in")
            });
            return None;
        }
        taken.insert(peer.to_owned(), here + 1);
        let peer = peer.to_owned();
        Some(Place { places: self, peer })
    }
}

/// One client that is signing in.
#[derive(Debug)]
pub(in crate::server) struct Place<'p> {
    places: &'p Places,
    peer: String,
}

impl Drop for Place<'_> {
    fn drop(&mut self) {
        let mut taken = self.places.taken.borrow_mut();
        if let Some(count) = taken.get_mut(&self.peer) {
            *count -= 1;
            if *count == 0 {
                taken.remove(&self.peer);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_address_and_all_of_them_take_no_more_than_their_share() {
        let most = Signing {
            clients: 3,
            per_address: 2,
        };
        let places = Places::default();
        let first = places.take("/a", most).unwrap();
        let _second = places.take("/a", most).unwrap();
        assert!(places.take("/a", most).is_none());
        let _other = places.take("/b", most).unwrap();
        assert!(places.take("/c", most).is_none());
        drop(first);
        assert!(places.take("/c", most).is_some());
        assert!(places.take("/a", most).is_some());
    }
}
