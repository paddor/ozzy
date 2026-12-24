//! `ozzy replace` readies a broker whose files are gone, and serving it ends
//! the replacement once its copies vote again.

use super::cluster::Cluster;
use super::fixture::success;
use super::topics::{expected, read_count, ready, write_labeled};
use ozzy_proto::admin::{Reply, Request, TopicState};
use ozzy_runtime::replicated::WriterRuntime;
use std::{fs, time::Duration};

/// What `ozzy replace` says when it refuses broker `index`.
fn refused(cluster: &Cluster, index: usize) -> String {
    let output = cluster.command(index, "replace").output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    String::from_utf8(output.stderr).unwrap()
}

impl Cluster {
    /// Whether broker `index` still replaces a lost one.
    async fn replacing(&self, index: usize) -> bool {
        match self.admin(index, Request::Partitions).await {
            Reply::Partitions(partitions) => partitions.replacing,
            other => panic!("partitions reply expected: {other:?}"),
        }
    }

    async fn replaced(&self, index: usize) {
        while self.replacing(index).await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

#[test]
fn cli_replace_refuses_a_broker_with_stores_and_a_missing_device() {
    let cluster = Cluster::new();
    cluster.provision();
    let marker = cluster.root(0).join("OZZY_REPLACING");
    assert!(refused(&cluster, 0).contains("every device of this broker has its stores"));
    assert!(!marker.exists());

    // Without its identity the stores are still there.
    let identity = fs::read(cluster.local_identity(0)).unwrap();
    fs::remove_file(cluster.local_identity(0)).unwrap();
    assert!(refused(&cluster, 0).contains("restore it, or empty the device"));
    assert!(!marker.exists() && !cluster.local_identity(0).exists());
    assert!(cluster.partition(0, 0).exists());

    fs::remove_dir_all(cluster.root(0)).unwrap();
    assert!(refused(&cluster, 0).contains("mount or create it"));
    assert!(!cluster.root(0).exists());
    fs::create_dir(cluster.root(0)).unwrap();
    fs::write(cluster.root(0).join("photos"), "of somebody").unwrap();
    assert!(refused(&cluster, 0).contains("is not empty"));
    fs::remove_file(cluster.root(0).join("photos")).unwrap();

    // Emptied, it is ready, and asking again changes nothing.
    fs::create_dir(cluster.root(0).join("lost+found")).unwrap();
    success(&mut cluster.command(0, "replace"));
    let replacement = fs::read(cluster.local_identity(0)).unwrap();
    assert_ne!(replacement, identity);
    success(&mut cluster.command(0, "replace"));
    assert_eq!(fs::read(cluster.local_identity(0)).unwrap(), replacement);
    assert!(marker.exists());
}

/// A broker loses one of its two devices, then the other. Each time the
/// stores on the one that is left stay as they are.
pub(super) async fn a_broker_that_lost_one_device_keeps_the_other() {
    let cluster = Cluster::with_runtime_topics().with_second_device();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    let created = cluster.create(0, "events");
    processes.observe("create a topic", created).await;
    let links = processes
        .observe("link over TCP", cluster.links(&runtime))
        .await;
    for topic in ["orders", "events"] {
        let written = write_labeled(&links, topic, topic);
        processes.observe(&format!("write {topic}"), written).await;
    }
    let identity = fs::read(cluster.local_identity(2)).unwrap();
    let devices = [cluster.root(2).to_owned(), cluster.second_root()];
    for (round, (lost, kept)) in [(&devices[1], &devices[0]), (&devices[0], &devices[1])]
        .into_iter()
        .enumerate()
    {
        processes.stop(2, "KILL").await;
        fs::remove_dir_all(lost).unwrap();
        fs::create_dir(lost).unwrap();
        assert!(!cluster.serve(2).output().unwrap().status.success());
        let volume = fs::read(kept.join("OZZY_VOLUME")).unwrap();
        success(&mut cluster.command(2, "replace"));
        assert!(devices[0].join("OZZY_REPLACING").exists());
        assert_eq!(fs::read(kept.join("OZZY_VOLUME")).unwrap(), volume);
        processes.restart(&cluster, 2, round + 1);
        let replaced = async {
            processes.ready(2).await;
            cluster.replaced(2).await;
        };
        tokio::time::timeout(Duration::from_secs(30), replaced)
            .await
            .expect("the replacement did not end");
        assert!(!devices[0].join("OZZY_REPLACING").exists());
        assert_eq!(fs::read(cluster.local_identity(2)).unwrap(), identity);
    }

    // It carries everything with one of the others.
    processes.stop(0, "KILL").await;
    for topic in ["orders", "events"] {
        let read = read_count(&links, topic, expected(topic).len());
        let records = processes.observe("read", read).await;
        assert_eq!(records, expected(topic));
        let written = write_labeled(&links, topic, "later");
        processes.observe("write without a broker", written).await;
    }
    links.shutdown().await.unwrap();
    processes.shutdown().await;
}

pub(super) async fn a_broker_that_lost_its_files_comes_back() {
    let cluster = Cluster::with_runtime_topics();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    let runtime = WriterRuntime::new().unwrap();
    let created = cluster.create(0, "events");
    processes.observe("create a topic", created).await;
    let links = processes
        .observe("link over TCP", cluster.links(&runtime))
        .await;
    for topic in ["orders", "events"] {
        let written = write_labeled(&links, topic, topic);
        processes.observe(&format!("write {topic}"), written).await;
    }
    links.shutdown().await.unwrap();

    // Whoever reads the output of the others sees when it went away.
    let level_and_thread = "INFO  ozzy/dispatch: ";
    for index in [1, 2] {
        let up = format!("{level_and_thread}the link to broker-0 is up\n");
        processes.logged(index, &up).await;
    }
    processes.stop(0, "KILL").await;
    for index in [1, 2] {
        processes
            .logged(index, "the link to broker-0 is down\n")
            .await;
    }
    fs::remove_file(cluster.local_identity(0)).unwrap();
    fs::remove_dir_all(cluster.root(0)).unwrap();
    fs::create_dir(cluster.root(0)).unwrap();
    success(&mut cluster.command(0, "replace"));

    // With one other broker it cannot finish, and a kill changes nothing.
    processes.stop(2, "TERM").await;
    for round in 1..3 {
        processes.restart(&cluster, 0, round);
        processes.ready(0).await;
        let replacing = cluster.replacing(0);
        assert!(processes.observe("still replacing", replacing).await);
        processes.stop(0, "KILL").await;
    }
    processes.restart(&cluster, 0, 3);
    processes.restart(&cluster, 2, 1);
    let replaced = async {
        processes.ready(0).await;
        cluster.replaced(0).await;
    };
    tokio::time::timeout(Duration::from_secs(30), replaced)
        .await
        .expect("the replacement did not end");
    processes
        .logged(0, "holds everything it lost again\n")
        .await;
    assert!(!cluster.root(0).join("OZZY_REPLACING").exists());
    assert!(refused(&cluster, 0).contains("every device of this broker has its stores"));

    // It carries everything with either of the others, also after a restart.
    processes.stop(0, "TERM").await;
    processes.restart(&cluster, 0, 4);
    processes.ready(0).await;
    processes.stop(1, "KILL").await;
    let events = [("events", TopicState::Ready)];
    let listed = cluster.lists(&[0], &events);
    processes.observe("the topic is there", listed).await;
    let links = cluster.links(&runtime);
    let links = processes.observe("link again", links).await;
    for topic in ["orders", "events"] {
        let read = read_count(&links, topic, expected(topic).len());
        let records = processes.observe("read", read).await;
        assert_eq!(records, expected(topic));
        let written = write_labeled(&links, topic, "later");
        processes.observe("write without a broker", written).await;
    }
    links.shutdown().await.unwrap();
    processes.shutdown().await;
}
