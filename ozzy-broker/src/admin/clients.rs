//! Which clients are connected, whose they are, and where they come from.

use crate::frontend::Arrivals;
use ozzy_proto::{admin::ClientRow, handshake};
use ozzy_runtime::frontend::{Kind, Links, SharedPolicy};

/// Every client with an established session, by its ID. Without a policy no
/// client has a holder.
pub(super) fn rows(
    links: &Links,
    arrivals: &Arrivals,
    policy: Option<&SharedPolicy>,
) -> Vec<ClientRow> {
    let arrivals = arrivals.get();
    let policy = policy.map(SharedPolicy::current);
    let clients = links.peers(Kind::Client).into_iter();
    let rows = clients.map(|(node, link)| {
        let subject = policy.as_ref().and_then(|policy| policy.subject(node));
        let arrival = arrivals.get(&node);
        let connected = arrival.map(|arrival| arrival.since.elapsed().as_millis() as u64);
        let role = |role| link.remote.roles & role != 0;
        ClientRow {
            node,
            holder: subject.map(ToString::to_string),
            address: arrival.and_then(|arrival| arrival.address),
            connected_ms: connected.unwrap_or(0),
            produces: role(handshake::PRODUCER),
            consumes: role(handshake::CONSUMER),
        }
    });
    rows.collect()
}
