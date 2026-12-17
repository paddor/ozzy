//! Three TCP broker processes also bind `ipc://` endpoints for clients on
//! their hosts. A client beside one broker links to it over those and to
//! the other two over TCP.

use super::{
    cluster::Cluster,
    topics::{expected, read_count, ready, write_labeled},
};
use ozzy_runtime::replicated::{BrokerLinks, SdkClock, WriterRuntime};

impl Cluster {
    /// Links of a client on the host of broker `index`.
    async fn links_beside(&self, runtime: &WriterRuntime, index: usize) -> BrokerLinks {
        let limits = ozzy_sim::client::DATA_LIMITS;
        let checked = self.checked(index);
        let mut config = ozzy_sim::client::links_config(&checked, 8, SdkClock::default(), limits);
        let name = &checked.plan.name;
        let node = *checked.identity.brokers[name].as_bytes();
        let endpoints = &checked.deployment.deployment().brokers[name].endpoints;
        let (peer, data, reader) = endpoints.client(true);
        let address = (config.brokers.iter_mut())
            .find(|address| address.node.as_bytes() == &node)
            .unwrap();
        address.endpoint = peer.parse().unwrap();
        address.data_endpoint = data.parse().unwrap();
        address.reader_endpoint = Some(reader.unwrap().parse().unwrap());
        assert!([peer, data].iter().all(|at| at.starts_with("ipc://")));
        BrokerLinks::connect(runtime, config).await.unwrap()
    }
}

pub(super) async fn a_local_client_links_over_ipc() {
    let cluster = Cluster::with_local_endpoints();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    for index in [0, 2] {
        let links = cluster.links_beside(&runtime, index);
        let links = processes.observe("link beside a broker", links).await;
        let topic = format!("orders-{index}");
        let written = write_labeled(&links, "orders", &topic);
        processes.observe("write beside a broker", written).await;
        links.shutdown().await.unwrap();
    }
    // A client elsewhere reads both over TCP; one beside a broker reads
    // them over its local reader endpoint.
    let mut wanted = [expected("orders-0"), expected("orders-2")].concat();
    wanted.sort();
    let beside = cluster.links_beside(&runtime, 1);
    let beside = processes.observe("link beside another", beside).await;
    let records = read_count(&beside, "orders", wanted.len());
    assert_eq!(processes.observe("read over IPC", records).await, wanted);
    beside.shutdown().await.unwrap();
    processes.shutdown().await;
}
