//! Connections whose other end is gone without closing them, as after a power
//! loss or a network cut.

use super::{
    cluster::Cluster,
    topics::{expected, read_count, ready, write_labeled},
};
use ozzy_broker::CheckedConfig;
use ozzy_proto::{
    NodeId,
    admin::{Reply, Request},
};
use ozzy_runtime::replicated::{BrokerLinks, BrokerLinksConfig, SdkClock, WriterRuntime};
use std::time::Duration;
use tokio::{
    net::{TcpListener, TcpStream},
    sync::watch,
    task::JoinHandle,
};

/// Longer than OMQ needs to give up a silent connection, and to connect again.
const NOTICED: Duration = Duration::from_secs(40);

/// Stands between clients and one TCP endpoint of a broker.
struct Relay {
    endpoint: String,
    /// The connections of before the last change stay open, and pass nothing on.
    cut: watch::Sender<()>,
    accepts: JoinHandle<()>,
}

impl Relay {
    async fn before(broker: &str) -> Self {
        let broker = broker.strip_prefix("tcp://").unwrap().to_owned();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("tcp://{}", listener.local_addr().unwrap());
        let (cut, connected) = watch::channel(());
        let accepts = tokio::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let mut connected = connected.clone();
                connected.mark_unchanged();
                tokio::spawn(relay(client, broker.clone(), connected));
            }
        });
        Self {
            endpoint,
            cut,
            accepts,
        }
    }

    /// New connections still pass.
    fn cut(&self) {
        self.cut.send_replace(());
    }

    fn cut_for_good(&self) {
        self.accepts.abort();
        self.cut();
    }
}

async fn relay(mut client: TcpStream, broker: String, mut cut: watch::Receiver<()>) {
    let Ok(mut broker) = TcpStream::connect(broker).await else {
        return;
    };
    tokio::select! {
        _ = tokio::io::copy_bidirectional(&mut client, &mut broker) => {}
        Ok(()) = cut.changed() => std::future::pending().await,
    }
}

fn config(checked: &CheckedConfig) -> BrokerLinksConfig {
    let limits = ozzy_sim::client::DATA_LIMITS;
    ozzy_sim::client::links_config(checked, 8, SdkClock::default(), limits)
}

/// Whether broker 0 lists the client `node`.
async fn lists(cluster: &Cluster, node: NodeId) -> bool {
    match cluster.admin(0, Request::Clients).await {
        Reply::Clients(rows) => rows.iter().any(|row| row.node == node),
        other => panic!("clients: {other:?}"),
    }
}

pub(super) async fn both_ends_leave_a_connection_that_went_silent() {
    let cluster = Cluster::new();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    let checked = cluster.checked(0);

    // One client loses its data connections, another one
    // those for control too.
    let (mut returning, mut lost) = (config(&checked), config(&checked));
    let (mut data, mut both) = (Vec::new(), Vec::new());
    for address in &mut returning.brokers {
        let relay = Relay::before(&address.data_endpoint.to_string()).await;
        address.data_endpoint = relay.endpoint.parse().unwrap();
        data.push(relay);
    }
    for address in &mut lost.brokers {
        for endpoint in [&mut address.endpoint, &mut address.data_endpoint] {
            let relay = Relay::before(&endpoint.to_string()).await;
            *endpoint = relay.endpoint.parse().unwrap();
            both.push(relay);
        }
    }
    let gone = lost.local;
    let links = BrokerLinks::connect(&runtime, returning).await.unwrap();
    let _lost = BrokerLinks::connect(&runtime, lost).await.unwrap();
    let first = write_labeled(&links, "orders", "before");
    processes.observe("write", first).await;
    let listed = async {
        while !lists(&cluster, gone).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    processes.observe("list the client", listed).await;

    data.iter().for_each(Relay::cut);
    both.iter().for_each(Relay::cut_for_good);
    let mut wanted = [expected("before"), expected("after")].concat();
    wanted.sort();
    let returns = async {
        write_labeled(&links, "orders", "after").await;
        read_count(&links, "orders", wanted.len()).await
    };
    let forgets = async {
        while lists(&cluster, gone).await {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    let noticed = async { tokio::join!(returns, forgets).0 };
    let read = tokio::time::timeout(NOTICED, noticed).await;
    assert_eq!(read.expect("both ends notice"), wanted);
    links.shutdown().await.unwrap();
    processes.shutdown().await;
}
