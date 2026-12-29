//! Which right each client command needs.

use ozzy_proto::{EnvelopeLimits, Opcode, Packet, access::TopicRight, group};

/// The rights that allow the client command in `packet` on the topic of its
/// partition. Any one of them is enough. Empty for whatever a client may not
/// send at all.
pub(super) fn sufficient(packet: Packet<'_>, limits: EnvelopeLimits) -> &'static [TopicRight] {
    use TopicRight::{Manage, Read, Write};
    match packet.envelope.opcode {
        Opcode::OpenProducer | Opcode::Append => &[Write],
        Opcode::Subscribe
        | Opcode::Ack
        | Opcode::Unsubscribe
        | Opcode::GroupJoin
        | Opcode::ProgressCommit => &[Read],
        // The last plan revision retires the group on its source: it is the
        // first half of deleting the group. A reset is an operator's too.
        Opcode::GroupAssign => match group::decode_assign(packet, limits) {
            Ok(assign) if assign.reset || assign.plan_revision == u64::MAX => &[Manage],
            Ok(_) => &[Read],
            Err(_) => &[],
        },
        // Deleting a group starts with looking at it.
        Opcode::GroupInspect => &[Read, Manage],
        Opcode::GroupDelete => &[Manage],
        _ => &[],
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::frontend::{Kind, test_support};
    use TopicRight::{Manage, Read, Write};
    use ozzy_proto::{ConsumerGroupId, ConsumerMemberId, append::Policy};

    /// What allows `opcode` with `metadata`.
    fn allowing(opcode: Opcode, metadata: &[u8]) -> &'static [TopicRight] {
        let packet = Packet {
            envelope: test_support::envelope(opcode, test_support::binding(Kind::Client)),
            metadata,
            payload: &[],
        };
        sufficient(packet, EnvelopeLimits::default())
    }

    fn assignment(member: Option<ConsumerMemberId>, plan_revision: u64, reset: bool) -> Vec<u8> {
        let target = test_support::placement(0, 0);
        let binding = test_support::binding(Kind::Client);
        let mut metadata = Vec::with_capacity(256);
        group::encode_assign(
            test_support::envelope(Opcode::GroupAssign, binding),
            group::AssignRequest {
                authority: test_support::authority(target),
                partition: target.partition,
                group: ConsumerGroupId::from_bytes([5; 16]),
                member,
                plan_revision,
                initial: group::Start::Earliest,
                reset,
                policy: Policy::QuorumDurable,
            },
            &mut metadata,
            EnvelopeLimits::default(),
        )
        .unwrap();
        metadata
    }

    #[test]
    fn commands_need_the_right_they_use() {
        for (opcode, rights) in [
            (Opcode::OpenProducer, &[Write][..]),
            (Opcode::Append, &[Write]),
            (Opcode::Subscribe, &[Read]),
            (Opcode::Ack, &[Read]),
            (Opcode::Unsubscribe, &[Read]),
            (Opcode::GroupJoin, &[Read]),
            (Opcode::ProgressCommit, &[Read]),
            (Opcode::GroupInspect, &[Read, Manage]),
            (Opcode::GroupDelete, &[Manage]),
            // Nothing allows a client what belongs to brokers.
            (Opcode::PrepareFlow, &[]),
            (Opcode::StartView, &[]),
            (Opcode::ReplicaState, &[]),
        ] {
            assert_eq!(allowing(opcode, &[]), rights, "{opcode:?}");
        }
    }

    /// Retiring a group on its source is half of its deletion, so a reader
    /// may not do it. It may not move the group either.
    #[test]
    fn retiring_or_resetting_a_group_is_managing_it() {
        let member = Some(ConsumerMemberId::from_bytes([6; 16]));
        let assign = |metadata: &[u8]| allowing(Opcode::GroupAssign, metadata);
        assert_eq!(assign(&assignment(member, 3, false)), [Read]);
        assert_eq!(assign(&assignment(None, 3, false)), [Read]);
        assert_eq!(assign(&assignment(None, 3, true)), [Manage]);
        assert_eq!(assign(&assignment(None, u64::MAX, false)), [Manage]);
        assert!(assign(&[]).is_empty(), "malformed");
    }
}
