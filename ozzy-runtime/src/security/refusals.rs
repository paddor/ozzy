//! What a broker says of connections it refuses. The other end only sees
//! that it gets no answer.

use crate::profiling::{Event, Level, event, log};
use ozzy_proto::access::PublicKey;
use std::{
    collections::BTreeMap,
    net::IpAddr,
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

/// How long the log says nothing more of a key it named. A refused peer dials
/// again every second.
const AGAIN: Duration = Duration::from_mins(10);
/// Keys the log names in that time, so that a stranger with ever new keys
/// cannot fill it.
const KEYS: usize = 32;

/// The keys named lately.
#[derive(Debug, Default)]
pub(super) struct Refusals(Mutex<BTreeMap<PublicKey, Instant>>);

impl Refusals {
    /// Count that the holder of `key` was refused because of `reason`, and
    /// log it unless the log named the key lately. An `address` that is no IP
    /// address is a socket on this host.
    pub(super) fn tell(&self, key: PublicKey, address: Option<&str>, reason: &str) {
        event(Event::ClientKeyRefusal);
        if self.is_news(key, Instant::now()) {
            let remote = address.filter(|address| address.parse::<IpAddr>().is_ok());
            let address = remote.unwrap_or("this host");
            let message = format!("refused a connection from {address} with key {key}: {reason}");
            log(Level::Warn, &message);
        }
    }

    fn is_news(&self, key: PublicKey, now: Instant) -> bool {
        let mut named = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        named.retain(|_, at| now.duration_since(*at) < AGAIN);
        let news = named.len() < KEYS && !named.contains_key(&key);
        if news {
            named.insert(key, now);
        }
        news
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_log_names_a_key_once_and_strangers_cannot_fill_it() {
        let refusals = Refusals::default();
        let key = |byte| PublicKey::from_bytes([byte; 32]).unwrap();
        let start = Instant::now();
        assert!(refusals.is_news(key(1), start));
        assert!(!refusals.is_news(key(1), start + AGAIN / 2));
        let news = (2..100).filter(|&byte| refusals.is_news(key(byte), start + AGAIN / 2));
        assert_eq!(news.count(), KEYS - 1);
        // The first one makes room when its time is over.
        assert!(refusals.is_news(key(1), start + AGAIN));
        assert!(!refusals.is_news(key(200), start + AGAIN));
    }
}
