//! Installing and withdrawing one partition through its shard's port.

use super::*;
use crate::frontend::{CatalogError, InstallError, InstallResult, Placement, TopicCatalog};
use ozzy_proto::{GroupId, PartitionIncarnation, TopicId, append::Policy};

/// Page `number` of a two-partition topic, with that partition alone.
fn page(local: NodeId, number: u32) -> directory::TopicPage {
    directory::TopicPage {
        id: TopicId::from_bytes([5; 16]),
        name: "orders".to_owned(),
        partitioner_seed: 7,
        total: 2,
        policy: Policy::LocalDurable,
        max_delay_millis: None,
        brokers: vec![directory::BrokerEndpoint {
            node: local,
            peer: "inproc://peer".to_owned(),
            reader_pub: "inproc://readers".to_owned(),
            follower_pub: None,
        }],
        first: number,
        partitions: vec![directory::TopicPartition {
            number,
            group: GroupId::from_bytes([number as u8 + 40; 16]),
            config_epoch: 1,
            incarnation: PartitionIncarnation::from_bytes([number as u8 + 50; 16]),
            members: vec![local],
        }],
    }
}

/// The first route observation of `page`'s partition.
fn route(page: &directory::TopicPage) -> RouteState {
    let partition = &page.partitions[0];
    RouteState {
        group: partition.group,
        config_epoch: partition.config_epoch,
        partition: partition.incarnation,
        members: partition.members.clone().into(),
        view: 0,
        leader: None,
    }
}

async fn complete(
    service: &mut Service,
    port: &mut Port,
    pending: Pending<InstallResult>,
) -> InstallResult {
    for _ in 0..2 {
        service.poll_command().unwrap();
    }
    observe(port, pending).await.unwrap()
}

async fn install(
    service: &mut Service,
    port: &mut Port,
    page: &directory::TopicPage,
    route: &RouteState,
) -> InstallResult {
    let pending = port.try_install(page, route).unwrap();
    complete(service, port, pending).await
}

async fn withdraw(service: &mut Service, port: &mut Port, placement: Placement) -> InstallResult {
    let pending = port
        .try_withdraw(placement.group, placement.partition)
        .unwrap();
    complete(service, port, pending).await
}

/// Each shard installs its own partitions. The topic is served once both
/// are installed, and a withdrawal hides it again. A refusal changes
/// nothing.
#[tokio::test]
async fn shards_install_and_withdraw_their_partitions_one_at_a_time() {
    let context = omq_tokio::Context::new();
    let (mut service, _lanes, configured) = setup();
    let local = service.local();
    service
        .install_catalog(TopicCatalog::empty(1, 2).unwrap())
        .unwrap();
    let limits = WatchLimits {
        partitions: 2,
        peers: 1,
        registrations: 1,
        interests_per_registration: 1,
        pending_per_registration: 1,
    };
    service
        .install_watches(WatchRegistry::new(limits, []).unwrap())
        .unwrap();
    let mut first = service.port(&context, 0, capacity()).unwrap();
    let mut second = service.port(&context, 17, capacity()).unwrap();
    let pages = [page(local, 0), page(local, 1)];
    let routes = [route(&pages[0]), route(&pages[1])];
    let request = directory::TopicRequest {
        name: "orders".to_owned(),
        first: 0,
        maximum: 8,
    };
    let lookup = |service: &Service| {
        let catalog = service.directory.catalog.as_ref().unwrap();
        catalog.page(&request, 4096).map(|page| page.partitions)
    };

    // The routing table holds its two startup placements and no more.
    assert_eq!(
        install(&mut service, &mut first, &pages[0], &routes[0]).await,
        Err(InstallError::Full)
    );
    assert_eq!(
        withdraw(&mut service, &mut first, configured[1]).await,
        Err(InstallError::Destination)
    );
    withdraw(&mut service, &mut second, configured[1])
        .await
        .unwrap();
    withdraw(&mut service, &mut first, configured[0])
        .await
        .unwrap();

    let mut foreign = routes[0].clone();
    foreign.partition = routes[1].partition;
    assert_eq!(
        install(&mut service, &mut first, &pages[0], &foreign).await,
        Err(InstallError::Conflict)
    );
    install(&mut service, &mut first, &pages[0], &routes[0])
        .await
        .unwrap();
    assert_eq!(lookup(&service), Err(CatalogError::Unknown));
    assert_eq!(
        install(&mut service, &mut second, &pages[0], &routes[0]).await,
        Err(InstallError::Conflict)
    );
    install(&mut service, &mut second, &pages[1], &routes[1])
        .await
        .unwrap();
    let served = lookup(&service).unwrap();
    assert_eq!(served.len(), 2);
    let placed = &service.dispatcher.routes.partitions;
    assert_eq!(placed[&routes[0].group].shard, 0);
    assert_eq!(placed[&routes[1].group].shard, 17);
    let watches = service.directory.watches.as_ref().unwrap();
    assert_eq!(watches.route(routes[1].group), Some(&routes[1]));

    // The installed partition publishes its leader like a configured one.
    let mut elected = routes[1].clone();
    elected.view = 1;
    elected.leader = Some(local);
    let published = second.try_route(elected).unwrap();
    for _ in 0..2 {
        service.poll_command().unwrap();
    }
    assert!(observe(&mut second, published).await.unwrap().unwrap());

    let installed = Placement {
        group: routes[1].group,
        partition: routes[1].partition,
        shard: 17,
    };
    assert_eq!(
        withdraw(&mut service, &mut first, installed).await,
        Err(InstallError::Destination)
    );
    assert_eq!(lookup(&service).map(|served| served.len()), Ok(2));
    withdraw(&mut service, &mut second, installed)
        .await
        .unwrap();
    assert_eq!(lookup(&service), Err(CatalogError::Unknown));
    let watches = service.directory.watches.as_ref().unwrap();
    assert_eq!(watches.route(routes[1].group), None);
    assert!(
        !service
            .dispatcher
            .routes
            .partitions
            .contains_key(&routes[1].group)
    );
    assert_eq!(
        withdraw(&mut service, &mut second, installed).await,
        Err(InstallError::Destination)
    );
    // One partition's topic metadata must fit a control reply.
    service.directory.page_bytes = pages[1].metadata_bytes().unwrap() - 1;
    assert_eq!(
        install(&mut service, &mut second, &pages[1], &routes[1]).await,
        Err(InstallError::Size)
    );
    service.directory.page_bytes += 1;
    install(&mut service, &mut second, &pages[1], &routes[1])
        .await
        .unwrap();
}
