//! A broker process that hangs keeps its connections open, as a host that
//! lost its power does.

use super::{cluster::Cluster, topics::ready};
use ozzy::admin::{Admin, Reply, Request};
use std::time::Duration;
use tokio::time::Instant;

/// The admin client tells the broker that hangs from the one with nothing to
/// say, and finds it again.
pub(super) async fn a_broker_that_hangs_is_not_connected() {
    let cluster = Cluster::new();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let context = ozzy::Context::new();
    let connect = async |index| {
        let endpoint = cluster.admin_endpoint(index);
        Admin::connect(&context, endpoint.as_str()).await.unwrap()
    };
    let (idle, hangs) = (connect(0).await, connect(1).await);
    let answers = async |admin: &Admin| {
        let deadline = Instant::now() + Duration::from_secs(10);
        let reply = admin.ask(&Request::Broker, deadline).await;
        assert!(matches!(reply, Ok(Reply::Broker(_))), "{reply:?}");
    };
    answers(&idle).await;
    answers(&hangs).await;

    processes.signal(1, "STOP");
    let ended = async {
        while hangs.connected().await {
            assert!(idle.connected().await, "the other broker only idles");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    };
    processes
        .observe("notice the broker that hangs", ended)
        .await;
    processes.signal(1, "CONT");
    processes.observe("find it again", answers(&hangs)).await;
    answers(&idle).await;
    idle.close().await;
    hangs.close().await;
    processes.shutdown().await;
}
