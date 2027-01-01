//! The messages of each release, as bytes. A release that reads and writes other
//! ones needs another protocol version. See "Versions" in `doc/PROTOCOL.md`.

use super::{WRITE, samples};
use ozzy_proto::{
    EnvelopeError, EnvelopeLimits, LinkSessionId, NodeId, RequestId, VERSION, decode_packet,
};
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Write,
    path::Path,
};

mod admin;
mod brokers;
mod clients;

/// Beside the samples of a release: its protocol version, then its examples.
const FILE: &str = "messages.txt";

/// What a release may add without another protocol version: programs of an older
/// release are never sent it, or refuse it in a way the newer ones expect.
/// Remove a name once a sample has it.
const ADDED: [&str; 2] = ["admin Version", "admin reply Version"];

/// One encoded example of every message and every part that programs read from
/// each other, by name.
#[derive(Default)]
struct Examples(BTreeMap<String, Vec<u8>>);

impl Examples {
    fn add(&mut self, name: impl Into<String>, bytes: impl Into<Vec<u8>>) {
        let name = name.into();
        assert!(!name.contains(':'), "{name}");
        let other = self.0.insert(name.clone(), bytes.into());
        assert!(other.is_none(), "two examples of {name}");
    }

    /// A message of three frames, by its opcode and `what` is special about it.
    fn message(&mut self, what: &str, header: [u8; 64], metadata: &[u8], payload: &[u8]) {
        let frames = [&header, metadata, payload];
        let packet = decode_packet(&frames, EnvelopeLimits::default()).unwrap();
        let name = format!("{:?} {what}", packet.envelope.opcode);
        self.add(name.trim_end(), frames.concat());
    }

    fn all() -> Self {
        let mut all = Self::default();
        clients::add(&mut all);
        brokers::add(&mut all);
        admin::add(&mut all);
        all.have_every_opcode();
        all
    }

    fn have_every_opcode(&self) {
        let magic = b"OZY\0";
        let messages = self.0.values().filter(|bytes| bytes.starts_with(magic));
        let opcodes: BTreeSet<_> = messages.map(|bytes| bytes[5]).collect();
        for opcode in 0..=u8::MAX {
            let mut header = [0; 64];
            header[..4].copy_from_slice(magic);
            (header[4], header[5]) = (VERSION, opcode);
            let decoded = decode_packet(&[&header, &[], &[]], EnvelopeLimits::default());
            if decoded != Err(EnvelopeError::Opcode(opcode)) {
                let has = opcodes.contains(&opcode);
                assert!(has, "add an example of opcode {opcode:#x}");
            }
        }
    }

    fn encode(&self) -> String {
        let mut text = format!("protocol version {VERSION}\n");
        for (name, bytes) in &self.0 {
            write!(text, "{name}: ").unwrap();
            for byte in bytes {
                write!(text, "{byte:02x}").unwrap();
            }
            text.push('\n');
        }
        text
    }
}

/// The examples in the file of a release, if it has the protocol version of this
/// one.
fn of_this_version(text: &str) -> Option<BTreeMap<&str, &str>> {
    let (first, examples) = text.split_once('\n').unwrap();
    let version: u8 = (first.strip_prefix("protocol version ").unwrap())
        .parse()
        .unwrap();
    assert!(version <= VERSION, "the protocol version went back");
    let examples = examples.lines().map(|line| line.split_once(": ").unwrap());
    (version == VERSION).then(|| examples.collect())
}

/// The releases that have a file, oldest first.
fn releases() -> Vec<(Vec<u32>, String)> {
    let kept = |directory: &Path| {
        let text = std::fs::read_to_string(directory.join(FILE)).ok()?;
        let name = directory.file_name().unwrap().to_str().unwrap();
        Some((name.split('.').map(|n| n.parse().unwrap()).collect(), text))
    };
    let directories = std::fs::read_dir(samples()).unwrap();
    let mut releases: Vec<_> = directories
        .filter_map(|entry| kept(&entry.unwrap().path()))
        .collect();
    releases.sort();
    releases
}

/// This tree writes what the releases of its protocol version write, and nothing
/// that they do not know. With `OZZY_WRITE_SAMPLE` it keeps what it writes.
#[test]
fn messages_changed_only_with_the_protocol_version() {
    let now = Examples::all().encode();
    let mine = of_this_version(&now).unwrap();
    let mut wrong = Vec::new();
    for (release, text) in releases() {
        let Some(before) = of_this_version(&text) else {
            continue;
        };
        for (name, bytes) in &before {
            if mine.get(name) != Some(bytes) {
                wrong.push(format!("{name}: differs from release {release:?}"));
            }
        }
        for name in mine.keys() {
            if !before.contains_key(name) && !ADDED.contains(name) {
                wrong.push(format!("{name}: unknown to release {release:?}"));
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "Releases of protocol version {VERSION} cannot read all that this tree writes. Raise\n\
         ozzy_proto::VERSION once per release, as \"Versions\" in doc/PROTOCOL.md says.\n{}",
        wrong.join("\n")
    );
    if let Ok(release) = std::env::var(WRITE) {
        let release = samples().join(release);
        std::fs::create_dir_all(&release).unwrap();
        std::fs::write(release.join(FILE), now).unwrap();
    }
}

fn node(byte: u8) -> NodeId {
    NodeId::from_bytes([byte; 16])
}

fn request_id() -> RequestId {
    RequestId::from_bytes([0xa1; 16])
}

fn session() -> LinkSessionId {
    LinkSessionId::from_bytes([0xa2; 16])
}
