//! `replace_broker` on a broker with two devices: what its marker says of the
//! stores it kept, also after a stop between two of its steps.

use super::{SINGLE, check_config, host, initialize_identity};
use ozzy_broker::{
    CheckedConfig, check_mounted, check_volumes, initialize_broker_identity,
    initialize_new_volumes, load_broker_identity, replace_broker,
};
use ozzy_config::{Affinity, Deployment, DeploymentMode, QueueBudget, Shard};
use std::{
    fs,
    path::{Path, PathBuf},
};
use uuid::Uuid;

const DEVICES: [&str; 2] = ["ssd", "ssd2"];

/// One of three brokers, with volumes on two devices.
struct Fixture {
    directory: tempfile::TempDir,
    checked: CheckedConfig,
}

impl Fixture {
    fn new() -> Self {
        let directory = tempfile::tempdir().unwrap();
        let mut config = Deployment::parse(SINGLE).unwrap();
        config.cluster.mode = DeploymentMode::Three;
        let mut template = config.brokers.remove("laptop").unwrap();
        let device = template.devices["ssd"].clone();
        for name in DEVICES {
            let mut device = device.clone();
            device.root = directory.path().join(name);
            fs::create_dir(&device.root).unwrap();
            template.devices.insert(name.into(), device);
            template.topology.shards.push(Shard {
                id: template.topology.shards.len() as u32,
                device: name.into(),
                affinity: Affinity::default(),
                budget: QueueBudget::default(),
            });
        }
        for index in 0..3 {
            let mut broker = template.clone();
            let endpoint = |offset| format!("tcp://127.0.0.1:{}", 7100 + index * 5 + offset);
            broker.endpoints.peer = endpoint(0);
            broker.endpoints.reader_pub = endpoint(1);
            broker.endpoints.data_peer = endpoint(2);
            broker.endpoints.broker_peer = Some(endpoint(3));
            broker.endpoints.follower_pub = Some(endpoint(4));
            config.brokers.insert(format!("broker-{index}"), broker);
        }
        let deployment = config.validate().unwrap();
        let shared = directory.path().join("shared.identity");
        initialize_identity(&deployment, &shared, Uuid::now_v7).unwrap();
        let checked = check_config(deployment, &shared, "broker-0", &host()).unwrap();
        let fixture = Self { directory, checked };
        fs::create_dir(fixture.local().parent().unwrap()).unwrap();
        initialize_broker_identity(&fixture.checked, &fixture.local(), Uuid::now_v7).unwrap();
        initialize_new_volumes(&fixture.checked, &fixture.local()).unwrap();
        fixture
    }

    /// The local identity, in a directory of its own.
    fn local(&self) -> PathBuf {
        self.directory.path().join("local/identity")
    }

    fn root(&self, device: &str) -> PathBuf {
        self.directory.path().join(device)
    }

    /// Take the disk of `device` away. Its mount point is empty then.
    fn unmount(&self, device: &str) -> PathBuf {
        let away = self.root(device).with_extension(Uuid::now_v7().to_string());
        fs::rename(self.root(device), &away).unwrap();
        fs::create_dir(self.root(device)).unwrap();
        away
    }

    fn mount(&self, device: &str, disk: &Path) {
        fs::remove_dir_all(self.root(device)).unwrap();
        fs::rename(disk, self.root(device)).unwrap();
    }

    fn origin(&self) -> Uuid {
        let local = load_broker_identity(&self.checked, &self.local()).unwrap();
        local.origin()
    }

    async fn replace(&self, lost: &[&str]) -> Result<(), String> {
        let lost: Vec<_> = lost.iter().map(|&name| name.to_owned()).collect();
        let local = self.local();
        let replaced = replace_broker(self.checked.clone(), &local, &lost).await;
        replaced.map(drop).map_err(|error| error.to_string())
    }

    /// The marker: each origin with the stores it kept, or that it kept none.
    fn marker(&self) -> Vec<String> {
        let text = fs::read_to_string(self.root("ssd").join("OZZY_REPLACING")).unwrap();
        text.lines().map(str::to_owned).collect()
    }

    fn mounted(&self) {
        let local = load_broker_identity(&self.checked, &self.local()).unwrap();
        check_volumes(&self.checked, &local).unwrap();
    }
}

const EVERY: [&str; 1] = ["replacing"];

#[tokio::test(flavor = "current_thread")]
async fn a_replacement_names_every_origin_the_broker_had_with_the_stores_it_kept() {
    let fixture = Fixture::new();
    let mut origins = Vec::new();
    // Each device, before the replacement of the one before ended. A stop
    // before the new volume is bound looks the same.
    for device in ["ssd", "ssd2", "ssd2"] {
        origins.push(fixture.origin().to_string());
        let marker = fixture.root("ssd").join("OZZY_REPLACING");
        let held = fs::read(&marker);
        fixture.unmount(device);
        fixture.replace(&[device]).await.unwrap();
        fixture.mounted();
        assert_eq!(fixture.marker(), origins);
        assert_eq!(held.is_err(), origins.len() == 1);
    }
    // Asked again, there is nothing to do.
    fixture.replace(&["ssd2"]).await.unwrap();
    assert_eq!(fixture.marker(), origins);

    // The first device holds the marker. Without it, the stores on the other
    // one are only known to be those of the last origin.
    let last = fixture.origin().to_string();
    fixture.unmount("ssd");
    fixture.replace(&["ssd"]).await.unwrap();
    assert_eq!(fixture.marker(), [last]);

    // With no store kept, no origin matters. That stays until the end.
    for device in DEVICES {
        fixture.unmount(device);
    }
    fixture.replace(&DEVICES).await.unwrap();
    fixture.mounted();
    assert_eq!(fixture.marker(), EVERY);
    fixture.unmount("ssd2");
    fixture.replace(&["ssd2"]).await.unwrap();
    assert_eq!(fixture.marker(), EVERY);
}

#[tokio::test(flavor = "current_thread")]
async fn a_replacement_that_never_ends_has_to_replace_every_device() {
    let fixture = Fixture::new();
    for _ in 0..7 {
        fixture.unmount("ssd2");
        fixture.replace(&["ssd2"]).await.unwrap();
    }
    let (origin, marker) = (fixture.origin(), fixture.marker());
    assert_eq!(marker.len(), 7);
    fixture.unmount("ssd2");
    let error = fixture.replace(&["ssd2"]).await.unwrap_err();
    assert!(error.contains("empty every device"), "{error}");
    assert_eq!((fixture.origin(), fixture.marker()), (origin, marker));
    assert_eq!(fs::read_dir(fixture.root("ssd2")).unwrap().count(), 0);

    fixture.unmount("ssd");
    fixture.replace(&DEVICES).await.unwrap();
    fixture.mounted();
    assert_eq!(fixture.marker(), EVERY);
}

/// The marker is there, and the local identity still names the old volumes.
#[cfg(unix)]
#[tokio::test(flavor = "current_thread")]
async fn an_old_disk_that_comes_back_in_the_middle_of_a_replacement_is_not_passed_over() {
    use std::os::unix::fs::PermissionsExt;
    let fixture = Fixture::new();
    let origin = fixture.origin();
    let disks = DEVICES.map(|device| fixture.unmount(device));
    let local = fixture.local();
    let directory = local.parent().unwrap();
    let allow = |mode| fs::set_permissions(directory, fs::Permissions::from_mode(mode)).unwrap();
    allow(0o500);
    if fs::write(directory.join("probe"), "").is_ok() {
        return; // Root may write anywhere.
    }
    fixture.replace(&DEVICES).await.unwrap_err();
    allow(0o700);
    assert_eq!(fixture.origin(), origin);
    // It has every disk again after all: its peers know these stores.
    fixture.mount("ssd2", &disks[1]);
    assert_eq!(fixture.marker(), [origin.to_string()]);

    // Only one came back, with stores that vote.
    fixture.replace(&["ssd"]).await.unwrap();
    fixture.mounted();
    assert_eq!(fixture.marker(), [origin.to_string()]);
}

#[tokio::test(flavor = "current_thread")]
async fn a_damaged_marker_fails_the_replacement() {
    let fixture = Fixture::new();
    fixture.unmount("ssd2");
    let marker = fixture.root("ssd").join("OZZY_REPLACING");
    for text in [
        "",
        "every stor",
        "ozzy\n",
        "00000000-0000-0000-0000-000000000000\n",
    ] {
        fs::write(&marker, text).unwrap();
        let error = fixture.replace(&["ssd2"]).await.unwrap_err();
        assert!(error.contains("damaged marker"), "{text:?}: {error}");
        assert_eq!(fs::read_to_string(&marker).unwrap(), text);
    }
}

/// The disks are not mounted, and somebody binds the empty mount points.
#[tokio::test(flavor = "current_thread")]
async fn a_disk_that_was_not_mounted_names_the_identity_that_takes_it_back() {
    let fixture = Fixture::new();
    let local = fixture.local();
    let former = fs::read(&local).unwrap();
    let disks = DEVICES.map(|device| fixture.unmount(device));
    let bind = || initialize_new_volumes(&fixture.checked, &local).unwrap();
    bind();
    // A script does so at every boot.
    for device in DEVICES {
        fixture.unmount(device);
    }
    bind();
    for (device, disk) in DEVICES.iter().zip(&disks) {
        fixture.mount(device, disk);
    }
    let foreign = || {
        let bound = load_broker_identity(&fixture.checked, &local).unwrap();
        let error = check_mounted(&fixture.checked, &bound, &local).unwrap_err();
        let refused = check_volumes(&fixture.checked, &bound).unwrap_err();
        assert!(refused.to_string().contains("volume identity mismatch"));
        error.to_string()
    };
    let error = foreign();
    let named = fs::read_dir(local.parent().unwrap()).unwrap();
    let named = named.map(|entry| entry.unwrap().path());
    let named = named.filter(|path| error.contains(&format!("put {} in", path.display())));
    let named: Vec<_> = named.collect();
    assert_eq!(named.len(), 1, "{error}");
    assert!(error.contains("`ozzy init-volumes`"), "{error}");
    assert_eq!(fs::read(&named[0]).unwrap(), former);
    let bound = fs::read(&local).unwrap();
    fs::copy(&named[0], &local).unwrap();
    fixture.mounted();

    // Not once it takes the records of these disks from the other brokers.
    fs::write(&local, bound).unwrap();
    for (device, disk) in DEVICES.iter().zip(&disks) {
        fs::rename(fixture.unmount(device), disk).unwrap();
    }
    fixture.replace(&DEVICES).await.unwrap();
    fixture.mount("ssd2", &disks[1]);
    let error = foreign();
    assert!(
        error.contains("`ozzy replace` gave up its stores"),
        "{error}"
    );
}
