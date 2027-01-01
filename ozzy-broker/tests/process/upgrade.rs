//! Three brokers of the release before get the program of this tree.

use super::{Client, cluster::Cluster};
use std::{path::PathBuf, process::Command};

/// Names the `ozzy` program of the release before.
const PREVIOUS: &str = "OZZY_TEST_PREVIOUS";

/// The protocol version that `program` prints. Releases before 0.19.0 print
/// none, and have the first one.
fn protocol(program: &std::path::Path) -> u8 {
    let output = Command::new(program).arg("--version").output().unwrap();
    let text = String::from_utf8(output.stdout).unwrap();
    let Some((_, version)) = text.split_once("(protocol ") else {
        assert!(!output.status.success(), "{text}");
        return 1;
    };
    version.trim_end().trim_end_matches(')').parse().unwrap()
}

/// With the same protocol version one broker at a time, while a client writes.
/// Otherwise all of them while nothing runs. No record is lost.
pub(super) async fn upgrades_from_the_release_before() {
    let previous = PathBuf::from(std::env::var_os(PREVIOUS).expect(PREVIOUS));
    let rolling = protocol(&previous) == ozzy_proto::VERSION;
    let mut cluster = Cluster::new();
    cluster.program = Some(previous);
    cluster.provision();
    let checked = cluster.checked(0);
    let mut processes = cluster.start();
    if rolling {
        let mut client = processes
            .observe("open the client", Client::open(&checked))
            .await;
        for index in 0..3 {
            write(&mut processes, &mut client, 3 * index).await;
            cluster.program = None;
            processes.stop(index, "TERM").await;
            write(&mut processes, &mut client, 3 * index + 1).await;
            processes.restart(&cluster, index, 1);
            processes.ready(index).await;
            write(&mut processes, &mut client, 3 * index + 2).await;
            let agreed = cluster.agreed_leaders(&[0, 1, 2]);
            processes.observe("agree on leaders", agreed).await;
        }
        let replayed = client.replay();
        processes.observe("replay every record", replayed).await;
        client.close().await;
    } else {
        for index in 0..3 {
            processes.ready(index).await;
        }
        processes.shutdown().await;
        cluster.program = None;
        for index in 0..3 {
            processes.restart(&cluster, index, 1);
        }
        let opened = Client::open(&checked);
        let mut client = processes.observe("open the client", opened).await;
        write(&mut processes, &mut client, 0).await;
        let replayed = client.replay();
        processes.observe("replay every record", replayed).await;
        client.close().await;
    }
    processes.shutdown().await;
}

async fn write(processes: &mut super::cluster::Processes, client: &mut Client, wave: usize) {
    let pending = client.queue(wave).await;
    let confirmed = client.confirm(pending);
    processes.observe("confirm a wave", confirmed).await;
}
