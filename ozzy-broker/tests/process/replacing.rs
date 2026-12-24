//! `ozzy replace` readies a broker whose files are gone, and serving it ends
//! the replacement once its copies vote again.

use super::cluster::Cluster;
use super::fixture::success;
use super::topics::{expected, read_count, ready, write_labeled};
use ozzy_broker::load_broker_identity;
use ozzy_proto::admin::{Reply, Request, TopicState};
use ozzy_runtime::replicated::WriterRuntime;
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};
use uuid::Uuid;

/// What `command` says when it refuses.
fn refused(mut command: Command) -> String {
    let output = command.output().unwrap();
    assert!(!output.status.success(), "{output:?}");
    String::from_utf8(output.stderr).unwrap()
}

impl Cluster {
    /// `ozzy replace` for broker `index` whose devices `lost` are lost.
    fn replace(&self, index: usize, lost: &[&str]) -> Command {
        let mut command = self.command(index, "replace");
        for device in lost {
            command.args(["--device", device]);
        }
        command
    }

    /// The volume of each device of broker `index`.
    fn volumes(&self, index: usize) -> BTreeMap<String, Uuid> {
        let checked = self.checked(index);
        let local = load_broker_identity(&checked, self.local_identity(index)).unwrap();
        local.volumes
    }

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
    let replace = |lost: &[&str]| refused(cluster.replace(0, lost));
    assert!(replace(&[]).contains("every device of this broker has its stores"));
    assert!(replace(&["ssd"]).contains("device ssd has its stores"));
    assert!(replace(&["tape"]).contains("no device tape"));
    assert!(!marker.exists());

    // Without its identity the stores are still there.
    let identity = fs::read(cluster.local_identity(0)).unwrap();
    fs::remove_file(cluster.local_identity(0)).unwrap();
    assert!(replace(&["ssd"]).contains("restore it, or empty the device"));
    assert!(!marker.exists() && !cluster.local_identity(0).exists());
    assert!(cluster.partition(0, 0).exists());

    fs::remove_dir_all(cluster.root(0)).unwrap();
    assert!(replace(&["ssd"]).contains("mount or create it"));
    assert!(!cluster.root(0).exists());
    fs::create_dir(cluster.root(0)).unwrap();
    fs::write(cluster.root(0).join("photos"), "of somebody").unwrap();
    assert!(replace(&["ssd"]).contains("is not empty"));
    fs::remove_file(cluster.root(0).join("photos")).unwrap();

    // Emptied, it is ready, and asking again changes nothing.
    fs::create_dir(cluster.root(0).join("lost+found")).unwrap();
    // Its disk may only not be mounted.
    assert!(replace(&[]).contains("say so with `--device ssd`"));
    assert!(!marker.exists());
    success(&mut cluster.replace(0, &["ssd"]));
    let replacement = fs::read(cluster.local_identity(0)).unwrap();
    assert_ne!(replacement, identity);
    // Also as a crash between the last two steps leaves it.
    let mut staged = cluster.local_identity(0).as_os_str().to_owned();
    staged.push(".provisioning");
    let staged = PathBuf::from(staged);
    fs::write(&staged, &replacement).unwrap();
    let output = cluster.replace(0, &["ssd"]).output().unwrap();
    let told = String::from_utf8(output.stdout).unwrap();
    assert!(told.contains("Device ssd has its volume already"), "{told}");
    assert!(!staged.exists());
    success(&mut cluster.replace(0, &[]));
    assert_eq!(fs::read(cluster.local_identity(0)).unwrap(), replacement);
    assert!(marker.exists());
    // Copies made by formatting would vote.
    assert!(refused(cluster.command(0, "format")).contains("replaces a lost one"));
    assert!(!cluster.partition(0, 0).exists());
}

/// Disks that are no longer the broker's come back, in place of new ones.
#[test]
fn cli_a_replaced_disk_is_refused_when_it_comes_back() {
    let cluster = Cluster::new().with_second_device();
    cluster.provision();
    let [first, second] = [cluster.root(2).to_owned(), cluster.second_root()];
    let away = [&first, &second].map(|root| root.with_extension("away"));
    let before = cluster.volumes(2);
    let unmount = |root: &Path, away: &Path| {
        fs::rename(root, away).unwrap();
        fs::create_dir(root).unwrap();
    };
    unmount(&first, &away[0]);
    unmount(&second, &away[1]);
    // Only one of the two was to be replaced: nothing happened yet.
    let error = refused(cluster.replace(2, &["ssd2"]));
    assert!(error.contains("say so with `--device ssd`"), "{error}");
    assert_eq!(cluster.volumes(2), before);
    assert_eq!(fs::read_dir(&second).unwrap().count(), 0);

    // With another disk in its place neither.
    fs::write(first.join("OZZY_VOLUME"), "of somebody").unwrap();
    refused(cluster.replace(2, &["ssd2"]));
    assert_eq!(cluster.volumes(2), before);
    assert_eq!(fs::read_dir(&second).unwrap().count(), 0);

    fs::remove_dir_all(&first).unwrap();
    fs::rename(&away[0], &first).unwrap();
    success(&mut cluster.replace(2, &["ssd2"]));
    let after = cluster.volumes(2);
    assert_eq!(after["ssd"], before["ssd"]);
    assert_ne!(after["ssd2"], before["ssd2"]);
    fs::remove_dir_all(&second).unwrap();
    fs::rename(&away[1], &second).unwrap();
    for command in [cluster.serve(2), cluster.replace(2, &["ssd2"])] {
        let error = refused(command);
        assert!(error.contains("volume identity mismatch"), "{error}");
    }

    // Nor do its peers know volumes that somebody provisions anew.
    for root in [&first, &second] {
        fs::remove_dir_all(root).unwrap();
        fs::create_dir(root).unwrap();
    }
    success(&mut cluster.command(2, "init-volumes"));
    let anew = cluster.volumes(2);
    assert!(anew.iter().all(|(device, volume)| after[device] != *volume));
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
    let devices = [cluster.root(2).to_owned(), cluster.second_root()];
    let names = ["ssd", "ssd2"];
    for (round, lost) in [1, 0].into_iter().enumerate() {
        let (name, lost, kept) = (names[lost], &devices[lost], &devices[1 - lost]);
        let volumes = cluster.volumes(2);
        processes.stop(2, "KILL").await;
        fs::remove_dir_all(lost).unwrap();
        fs::create_dir(lost).unwrap();
        assert!(!cluster.serve(2).output().unwrap().status.success());
        let volume = fs::read(kept.join("OZZY_VOLUME")).unwrap();
        success(&mut cluster.replace(2, &[name]));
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
        for (device, volume) in cluster.volumes(2) {
            assert_eq!(volume != volumes[&device], device == name);
        }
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

fn empty(root: &Path) {
    fs::remove_dir_all(root).unwrap();
    fs::create_dir(root).unwrap();
}

/// A broker lost both of its devices and was provisioned like a new one, so
/// its peers refuse it. Replacing one of the devices does not change that:
/// the copies on the other one know nothing of the votes of the lost ones.
pub(super) async fn a_refused_broker_comes_back_once_every_device_is_replaced() {
    let cluster = Cluster::new().with_second_device();
    cluster.provision();
    let mut processes = cluster.start();
    ready(&mut processes).await;
    for index in [0, 1] {
        processes
            .logged(index, "the link to broker-2 is up\n")
            .await;
    }
    processes.stop(2, "KILL").await;
    let devices = [cluster.root(2).to_owned(), cluster.second_root()];
    for root in &devices {
        empty(root);
    }
    success(&mut cluster.command(2, "init-volumes"));
    success(&mut cluster.command(2, "format"));
    processes.restart(&cluster, 2, 1);
    let refusal = "refused the link to broker-2: it";
    for index in [0, 1] {
        let told = format!("{refusal} serves other stores than before");
        processes.logged(index, &told).await;
    }

    processes.stop(2, "KILL").await;
    empty(&devices[0]);
    success(&mut cluster.replace(2, &["ssd"]));
    processes.restart(&cluster, 2, 2);
    for index in [0, 1] {
        let told = format!("{refusal} lost some stores and kept others");
        processes.logged(index, &told).await;
    }

    processes.stop(2, "KILL").await;
    for root in &devices {
        empty(root);
    }
    success(&mut cluster.replace(2, &["ssd", "ssd2"]));
    processes.restart(&cluster, 2, 3);
    let replaced = async {
        processes.ready(2).await;
        cluster.replaced(2).await;
    };
    tokio::time::timeout(Duration::from_secs(30), replaced)
        .await
        .expect("the replacement did not end");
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
    success(&mut cluster.replace(0, &["ssd"]));

    // With one other broker it cannot finish, and a kill changes nothing.
    processes.stop(2, "TERM").await;
    for round in 1..3 {
        processes.restart(&cluster, 0, round);
        processes.ready(0).await;
        let replacing = cluster.replacing(0);
        assert!(processes.observe("still replacing", replacing).await);
        processes.stop(0, "KILL").await;
        // As if the kill had come while it made these two.
        fs::remove_file(cluster.partition(0, 0).join("CURRENT")).unwrap();
        fs::remove_dir_all(cluster.partition(0, 1)).unwrap();
        fs::create_dir(cluster.partition(0, 1)).unwrap();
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
    let error = refused(cluster.replace(0, &[]));
    assert!(error.contains("every device of this broker has its stores"));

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
