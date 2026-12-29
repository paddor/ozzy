//! The SDK layer every language binding shares: configuration, the client
//! session, handle opens, send routing, the non-blocking probe, consumer-group
//! acknowledgment, and error kinds. A binding adds value conversion and
//! scheduling only. Log state remains in `ozzy`; see `doc/BINDINGS.md`.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
mod error;
mod group;
mod session;
mod target;
mod waker;
pub use error::Error;
pub use group::Group;
pub use ozzy::client::{Batching, Compression, Config};
pub use session::{Open, Owners, Route, Session, probe, send};
pub use target::{Broker, target};
pub use waker::unpark;
