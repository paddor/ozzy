//! Inbound frames on one broker link: handshakes, owner traffic, and the
//! replies that complete requests.

use super::{
    Active, Body, BrokerLinkError, Bytes, EnvelopeLimits, Established, LinkSessionId, LinkSessions,
    LinkState, Local, Message, Opcode, Packet, Reply, btree_map, group_rejection, handshake, nack,
    packet, progress_rejection, reader_rejection,
};
use ozzy_proto::{EnvelopeError, nack::code};

impl LinkState {
    pub(in crate::replicated::broker_links) fn receive(
        &mut self,
        local: &mut Local,
        message: &Message,
    ) -> Result<(), BrokerLinkError> {
        let packet = match packet(message, self.remote, self.limits) {
            Ok(packet) => packet,
            Err(BrokerLinkError::Envelope(EnvelopeError::Major(version))) => {
                if self.link().is_none() {
                    self.hello.refused = Some(version);
                }
                return Ok(());
            }
            Err(_) => return Ok(()),
        };
        if matches!(packet.envelope.opcode, Opcode::Hello | Opcode::Welcome) {
            return self.negotiate(&mut local.sessions, packet);
        }
        let link = self.link();
        if self.route(local, message, packet, link.map(|link| link.session))? {
            return Ok(());
        }
        self.complete(local, message, packet, link);
        Ok(())
    }

    /// Hand watch, APPEND, and uncorrelated reader NACK traffic to its owner.
    /// Whether one of them took `packet`.
    fn route(
        &mut self,
        local: &Local,
        message: &Message,
        packet: Packet<'_>,
        session: Option<LinkSessionId>,
    ) -> Result<bool, BrokerLinkError> {
        if self.watches.receive(packet, session, self.clock.now())? {
            return Ok(true);
        }
        if session == packet.envelope.session && self.appends.receive(self.remote, message, packet)
        {
            return Ok(true);
        }
        Ok(session == packet.envelope.session
            && packet.envelope.opcode == Opcode::Nack
            && packet
                .envelope
                .request_id
                .is_none_or(|id| !self.requests.active.contains_key(&id))
            && local
                .readers
                .receive(self.remote, message, packet, self.limits)
                .is_ok())
    }

    /// Complete the active request `packet` answers on the live `link`.
    fn complete(
        &mut self,
        local: &Local,
        message: &Message,
        packet: Packet<'_>,
        link: Option<Established>,
    ) {
        let Some(id) = packet.envelope.request_id else {
            return;
        };
        let btree_map::Entry::Occupied(entry) = self.requests.active.entry(id) else {
            return;
        };
        let active = entry.get();
        if !answers(packet, active, link.map(|link| link.session)) {
            return;
        }
        // A malformed NACK fails its request alone, as a malformed reply does.
        let rejected = (packet.envelope.opcode == Opcode::Nack)
            .then(|| rejection(&active.command.body, packet, link, self.limits));
        let active = entry.remove();
        let result = match rejected {
            Some(Ok(error) | Err(error)) => Err(error),
            None => active
                .command
                .body
                .reply(packet, message, &active.command.lease, self.limits),
        };
        #[cfg(test)]
        if result.is_ok() {
            self.shared
                .delivered
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        // The broker granted the live topic before this reply; its SUB may
        // subscribe now.
        if let (Ok(Reply::Subscribed(selected)), Body::Subscribe { renew, .. }) =
            (&result, &active.command.body)
        {
            local.readers.accept(self.remote, selected, *renew);
        }
        let _ = active.command.reply.send(result);
    }

    fn negotiate(
        &mut self,
        sessions: &mut LinkSessions,
        packet: Packet<'_>,
    ) -> Result<(), BrokerLinkError> {
        let handled = sessions.receive(self.remote, packet)?;
        self.hello.handshake = handled.reply.map(|reply| {
            Message::with_prefix(
                Bytes::copy_from_slice(self.remote.as_bytes()),
                Message::multipart(reply),
            )
        });
        if let Some(link) = handled.replaced {
            self.hello.refused = None;
            if self.link().is_some() {
                self.replace(Some(link));
            } else {
                self.peer.install(Some(link));
            }
            self.shared.changed.notify_changed();
        }
        Ok(())
    }
}

/// Whether `packet` is the reply `active` awaits on the live `session`: an
/// empty NACK or the response opcode of its request.
fn answers(packet: Packet<'_>, active: &Active, session: Option<LinkSessionId>) -> bool {
    let opcode = packet.envelope.opcode;
    packet.envelope.response
        && packet.envelope.session == Some(active.session)
        && session == Some(active.session)
        && packet.payload.is_empty()
        && (opcode == Opcode::Nack || opcode == active.command.body.opcodes().1)
}

/// The typed rejection a NACK carries for `body`. Only a link that
/// negotiated owner routing gets an authority hint with it.
fn rejection(
    body: &Body,
    packet: Packet<'_>,
    link: Option<Established>,
    limits: EnvelopeLimits,
) -> Result<BrokerLinkError, BrokerLinkError> {
    let reply = nack::decode(packet, limits)?;
    let hint = if code::carries_hint(reply.code)
        && link.is_some_and(|link| link.remote.capabilities & handshake::OWNER_ROUTING != 0)
    {
        Some(nack::AuthorityHint::decode(reply.detail).map_err(|_| BrokerLinkError::Response)?)
    } else {
        None
    };
    Ok(match *body {
        Body::Progress(request) => progress_rejection(request, reply, hint),
        Body::Assign(_) | Body::Join(_) | Body::Inspect(_) | Body::Delete(_) => {
            group_rejection(reply, hint)
        }
        _ => reader_rejection(reply, matches!(body, Body::Subscribe { .. }), hint),
    })
}
