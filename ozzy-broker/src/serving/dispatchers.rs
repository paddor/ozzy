//! Starting the dispatchers: one that serves clients, and one that serves the
//! other brokers, if there are any. Every shard is attached to both.

use super::{
    Attachment, Binding, Registered, Registration, config::Config, failure, outbound, peers::Peers,
};
use crate::{CheckedConfig, Frontend, StartupError, shards::lifecycle};
use ozzy_proto::{data::DataLimits, directory::RouteState, handshake};
use ozzy_runtime::{
    dispatch::{Budget, Class},
    frontend::{
        Access, Dispatcher, DispatcherLimits, Kind, LinkIds, Placement, ReplyLimits, RoutingTable,
        Service,
    },
    replica_transport::QueueLimits,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::sync::mpsc;

/// How often an unfinished handshake with another broker is tried again. A new
/// connection starts one at once, so this is only for a lost message. It also
/// runs all the time that a broker is down or speaks another protocol version.
const HANDSHAKE_RETRY: Duration = Duration::from_millis(100);

/// What each of `shards` shards registers, in the order of their IDs.
async fn registered(
    shards: usize,
    mut registrations: mpsc::Receiver<Registration>,
) -> Result<Vec<Registration>, StartupError> {
    let mut registered = BTreeMap::new();
    for _ in 0..shards {
        let registration = registrations.recv().await;
        let registration = registration.ok_or_else(|| failure("shard registration ended"))?;
        if registered.insert(registration.id, registration).is_some() {
            return Err(failure("duplicate shard registration"));
        }
    }
    Ok(registered.into_values().collect())
}

/// Wait for every shard to register, then start the dispatchers. Their
/// services hand each shard its links and ports before serving.
pub(super) async fn start(
    checked: &CheckedConfig,
    config: &Arc<Config>,
    registrations: mpsc::Receiver<Registration>,
    startup: lifecycle::Registration,
) -> Result<(Frontend, Registered), StartupError> {
    let shards = registered(checked.plan.shards.len(), registrations).await?;
    let (peers, met) = Peers::new(checked);
    let mut handed = Registered {
        standing: Vec::with_capacity(shards.len()),
        logs: BTreeMap::new(),
        met,
        leaving: config.leaving.clone(),
    };
    let mut attached = Attached::default();
    for mut shard in shards {
        handed.standing.push(shard.standing);
        for (topic, partition, log) in std::mem::take(&mut shard.logs) {
            handed.logs.insert((topic, partition), log);
        }
        attached.add(shard.id, shard.routes, shard.clients, shard.brokers);
    }
    let mut starting = prepare(checked, config, startup)?;
    let services = Services::new(config, &attached)?;
    starting.clients({
        let services = services.clone();
        move |frontend| async move {
            let service = services.clients(attached.clients, attached.states)?;
            services.serve_clients(frontend, service).await
        }
    })?;
    if config.replicated() {
        starting.brokers(move |frontend| async move {
            let service = services.brokers(attached.brokers)?;
            services.serve_brokers(frontend, service, peers).await
        })?;
    }
    Ok((starting.started().await?, handed))
}

/// Check what the dispatchers bind.
fn prepare(
    checked: &CheckedConfig,
    config: &Config,
    startup: lifecycle::Registration,
) -> Result<crate::frontend::Starting, StartupError> {
    let admission = crate::PublicationAdmission {
        readers: config.reader_grants.clone(),
        followers: config.remote.peers.keys().copied().collect(),
    };
    let plan = crate::FrontendPlan {
        broker: &checked.plan,
        local: config.local,
        endpoints: &checked.local_broker()?.endpoints,
        limits: config.transport,
        broker_limits: config.broker_transport,
        admission: &admission,
        security: config.clients.security.as_ref(),
    };
    Frontend::prepare(plan, config.omq.clone(), startup)
}

/// What all shards registered for the dispatchers.
#[derive(Default)]
struct Attached {
    placements: Vec<Placement>,
    /// The shards' observations of their partitions, for clients.
    states: Vec<RouteState>,
    clients: Vec<Attachment>,
    /// Empty without other brokers.
    brokers: Vec<Attachment>,
}

impl Attached {
    fn add(
        &mut self,
        shard: u32,
        routes: Vec<RouteState>,
        clients: Attachment,
        brokers: Option<Attachment>,
    ) {
        self.placements.extend(routes.iter().map(|route| Placement {
            group: route.group,
            partition: route.partition,
            shard,
        }));
        self.states.extend(routes);
        self.clients.push(clients);
        self.brokers.extend(brokers);
    }
}

/// Makes the service of each dispatcher and runs it.
#[derive(Clone)]
struct Services {
    config: Arc<Config>,
    /// Every partition on its shard.
    routes: RoutingTable,
}

impl Services {
    fn new(config: &Arc<Config>, attached: &Attached) -> Result<Self, StartupError> {
        let shards = attached.clients.iter().map(|attachment| attachment.shard);
        let shards: Vec<_> = shards.collect();
        let maximum = config.directory.max_partitions;
        let routes = RoutingTable::new(&shards, &attached.placements, maximum, config.envelope);
        Ok(Self {
            config: config.clone(),
            routes: routes
                .map_err(failure)?
                .with_runtime(config.logs.routes.clone()),
        })
    }

    /// The service for clients, attached to `shards`.
    fn clients(
        &self,
        shards: Vec<Attachment>,
        states: Vec<RouteState>,
    ) -> Result<Service, StartupError> {
        let config = &*self.config;
        let clients = &config.clients;
        let brokers = config.remote.peers.keys().copied();
        self.attached(shards, clients.maximum, |dispatcher| {
            let parameters = handshake_parameters(config.limits)?;
            let mut service = Service::new(dispatcher, parameters, &[], LinkIds::random())
                .map_err(failure)?
                .with_clients(clients.maximum, clients.policy.as_ref(), brokers)
                .map_err(failure)?;
            let loading = config.logs.loading.clone();
            let directory = &config.directory;
            directory.install(&mut service, clients.maximum, states, loading)?;
            Ok(service)
        })
    }

    /// The service for the other brokers, attached to `shards`.
    fn brokers(&self, shards: Vec<Attachment>) -> Result<Service, StartupError> {
        let access = self.config.remote.peers.keys().map(|&peer| Access {
            peer,
            kind: Kind::Broker,
        });
        let access: Vec<_> = access.collect();
        // Brokers send each other whole transfers, not only native records.
        let limits = DataLimits {
            envelope: self.config.envelope,
            ..self.config.limits
        };
        self.attached(shards, access.len(), |dispatcher| {
            let parameters = handshake_parameters(limits)?;
            Service::new(dispatcher, parameters, &access, LinkIds::random()).map_err(failure)
        })
    }

    /// The service that `serve` makes of a dispatcher for up to `peers` peers,
    /// with every shard attached to it.
    fn attached(
        &self,
        shards: Vec<Attachment>,
        peers: usize,
        serve: impl FnOnce(Dispatcher) -> Result<Service, StartupError>,
    ) -> Result<Service, StartupError> {
        let mut handoffs = Vec::with_capacity(shards.len());
        let mut bulk = Vec::with_capacity(shards.len());
        let mut lanes = Vec::with_capacity(shards.len());
        for attachment in shards {
            handoffs.push((attachment.shard, attachment.handoff));
            bulk.push((attachment.shard, attachment.data));
            lanes.push((attachment.shard, attachment.control));
        }
        let bounds = DispatcherLimits {
            peers,
            replies: self.reply_limits(),
        };
        let dispatcher = Dispatcher::new(self.config.local, self.routes.clone(), lanes, bounds);
        let mut dispatcher = dispatcher.map_err(failure)?;
        for (shard, lane) in bulk {
            dispatcher.install_data_lane(shard, lane).map_err(failure)?;
        }
        let mut service = serve(dispatcher)?;
        for (shard, handoff) in handoffs {
            let binding = self.bind(&mut service, shard)?;
            handoff
                .send(binding)
                .map_err(|_| failure("shard handoff observer disappeared"))?;
        }
        Ok(service)
    }

    /// The port of `shard` to the dispatcher of `service`, and its links.
    fn bind(&self, service: &mut Service, shard: u32) -> Result<Binding, StartupError> {
        let budgets = self.config.budget(shard)?;
        // Two of the largest, or many small ones: a busy shard sends each
        // batch on its own way, and subscribers release them late.
        let messages = (budgets.data.queue_slots / 4).clamp(2, 64);
        let publications = Budget {
            queue_slots: messages,
            retained_messages: messages,
            bytes: (self.config.transport.message_bytes + 4096) * 2,
        };
        let port = service.port_with_publications(&self.config.omq, shard, budgets, publications);
        Ok(Binding {
            links: service.links(),
            port: port.map_err(failure)?,
        })
    }

    /// Queue bounds of replies in a dispatcher, by destination and class.
    /// Control has room for what every shard hands over at once, and for some
    /// of the dispatcher's own: a refused vote or commit waits before its
    /// shard offers it again and holds up those of other partitions.
    fn reply_limits(&self) -> ReplyLimits {
        let shards = self.config.budgets.len();
        let handed_over = outbound::most(Class::Control).saturating_mul(shards);
        let control = QueueLimits {
            messages: handed_over.saturating_add(8),
            bytes: 1024 * 1024,
            message_bytes: 128 * 1024,
        };
        let message_bytes = self.config.transport.message_bytes;
        let data = QueueLimits {
            messages: outbound::most(Class::Data),
            bytes: message_bytes * 4,
            message_bytes,
        };
        ReplyLimits { data, control }
    }

    async fn serve_clients(
        &self,
        mut frontend: crate::ClientFrontend,
        service: Service,
    ) -> Result<(), StartupError> {
        if let Some(admin) = &self.config.admin {
            admin.observe_clients(service.links(), self.config.clocks.trust.clone());
            frontend.record_arrivals(admin.arrivals());
        }
        #[cfg(feature = "simulation")]
        frontend.context.cut.clone_from(&self.config.cut);
        frontend.serve(service, self.config.buffers).await
    }

    /// Serve the other brokers, with what goes on between brokers themselves:
    /// beats, clock samples, and the check of their stores.
    async fn serve_brokers(
        &self,
        mut frontend: crate::BrokerFrontend,
        mut service: Service,
        peers: Peers,
    ) -> Result<(), StartupError> {
        let config = &*self.config;
        let others = config.remote.peers.keys().copied();
        frontend.sample_clock(config.clocks.install(&mut service, others));
        config.install_beats(&mut service);
        if let Some(origins) = &config.origins {
            origins.install(&mut service);
        }
        #[cfg(feature = "simulation")]
        frontend.context.cut.clone_from(&config.cut);
        let links = service.links();
        if let Some(admin) = &config.admin {
            admin.observe_brokers(links.clone());
        }
        let remote = config.remote.clone();
        let served = frontend.serve(service, remote, config.buffers, HANDSHAKE_RETRY);
        peers.reported(std::pin::pin!(served), &links).await
    }
}

fn handshake_parameters(limits: DataLimits) -> Result<handshake::Parameters, StartupError> {
    let roles = handshake::OWNER | (1 << 3);
    let mut parameters = handshake::Parameters::streaming(limits, roles).map_err(failure)?;
    parameters.capabilities |= handshake::OWNER_ROUTING
        | handshake::OWNER_READ
        | handshake::OWNER_PROGRESS
        | handshake::OWNER_GROUPS;
    // Readers and writers share this endpoint and negotiate independent
    // command families. SDK profiles require their own capabilities.
    parameters.required_capabilities = 0;
    Ok(parameters)
}
