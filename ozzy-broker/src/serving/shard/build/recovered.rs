//! The services a partition gets back when it rejoins after recovery.

use super::{
    Bootstrap, ClientServices, Config, ShardMemory, StartupError, client_services, failure,
    log_lane, profile,
};
use ozzy_runtime::replica_actor::{LogLane, PartitionActor, TopicTopology};
use std::sync::Arc;

pub(in super::super) fn recovered_services(
    actor: &mut PartitionActor,
    plan: &crate::PartitionJournal,
    (config, memory): (&Config, &ShardMemory),
    topology: &Arc<TopicTopology>,
) -> Result<RecoveredServices, StartupError> {
    // The services take their proposal lanes in this order.
    let bootstrap = recovered_bootstrap(actor, plan)?;
    let clients = client_services(actor, plan, config, memory, topology)?;
    Ok(RecoveredServices {
        bootstrap,
        clients,
        lane: log_lane(actor, plan)?,
    })
}

/// The bootstrap of a partition that rejoined after recovery.
fn recovered_bootstrap(
    actor: &mut PartitionActor,
    plan: &crate::PartitionJournal,
) -> Result<Bootstrap, StartupError> {
    let (_, _, group) = profile(&plan.config);
    let crate::ActorSettings::Replicated {
        actor: settings, ..
    } = &plan.actors
    else {
        return Err(failure("recovered services require replicated settings"));
    };
    let mut buffer = actor
        .lease_proposal_buffer_with_limits(settings.transfer)
        .map_err(failure)?;
    crate::actors::prepare_partition(&mut buffer, plan.cluster, &plan.placement, plan.incarnation)?;
    let submitter = actor
        .take_submitter()
        .ok_or_else(|| failure("missing recovered bootstrap lane"))?;
    Ok(Bootstrap::new(group, submitter, buffer))
}

/// What a runtime log gets back when it rejoins after recovery: its
/// bootstrap and the lane of its log service.
pub(in super::super) fn recovered_log(
    actor: &mut PartitionActor,
    plan: &crate::PartitionJournal,
) -> Result<(Bootstrap, LogLane), StartupError> {
    Ok((recovered_bootstrap(actor, plan)?, log_lane(actor, plan)?))
}

/// The services a partition gets back when it rejoins after recovery.
pub(in super::super) struct RecoveredServices {
    pub(in super::super) bootstrap: Bootstrap,
    pub(in super::super) clients: ClientServices,
    pub(in super::super) lane: LogLane,
}
