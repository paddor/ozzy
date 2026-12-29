//! What a stopped cluster leaves behind, as one file: the stores and identities
//! a later release has to open.

use ozzy_broker::CheckedConfig;
use ozzy_config::{BrokerIdentity, DeploymentIdentity, DeploymentMode};
use ozzy_io::simulation::{Image, ImageLimits};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};

/// The devices and identities of a stopped cluster. Its file is compressed with
/// gzip: one line of JSON, then the bytes of every file in the order of that
/// line, without the zeros at the end of a file. It depends on nothing the broker or the simulated device may change.
#[derive(Debug, PartialEq, Eq)]
pub struct Sample {
    header: Header,
    contents: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Header {
    /// The shared identity, as `ozzy init` writes it.
    identity: String,
    brokers: Vec<Device>,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Device {
    /// The broker's own identity, as `ozzy init` writes it.
    identity: String,
    /// Every path below the device root, each directory before what it holds.
    paths: Vec<(PathBuf, Option<File>)>,
}

/// A file, where a directory has none.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct File {
    length: usize,
    /// The bytes up to its last that is not zero. Brokers allocate a log's
    /// segments whole.
    kept: usize,
}

/// The device root of a broker, which its configuration names anew each time.
fn root(checked: &CheckedConfig) -> &Path {
    &checked.local_broker().unwrap().devices["ssd"].root
}

impl Sample {
    /// What the stopped brokers of `configs` left in `images`, synced or not: the
    /// host goes on.
    pub(super) fn take(configs: &[(CheckedConfig, BrokerIdentity)], images: &[Image]) -> Self {
        let mut contents = Vec::new();
        let brokers = configs.iter().zip(images);
        let brokers = brokers.map(|((checked, local), image)| {
            let mut paths = Vec::new();
            for (path, bytes) in image.tree(false).unwrap() {
                let Ok(path) = path.strip_prefix(root(checked)) else {
                    continue;
                };
                let file = bytes.map(|bytes| {
                    let last = bytes.iter().rposition(|&byte| byte != 0);
                    let kept = last.map_or(0, |last| last + 1);
                    contents.extend_from_slice(&bytes[..kept]);
                    let length = bytes.len();
                    File { length, kept }
                });
                paths.push((path.to_path_buf(), file));
            }
            Device {
                identity: local.encode().unwrap(),
                paths,
            }
        });
        Self {
            header: Header {
                identity: configs[0].0.identity.encode().unwrap(),
                brokers: brokers.collect(),
            },
            contents,
        }
    }

    /// Whether one broker or three left this.
    pub fn mode(&self) -> DeploymentMode {
        match self.header.brokers.len() {
            1 => DeploymentMode::Single,
            _ => DeploymentMode::Three,
        }
    }

    /// Give the brokers of `configs` the identities of this sample, and each its
    /// device.
    pub(super) fn open(
        &self,
        mut configs: Vec<(CheckedConfig, BrokerIdentity)>,
        limits: ImageLimits,
    ) -> (Vec<(CheckedConfig, BrokerIdentity)>, Vec<Image>) {
        assert_eq!(configs.len(), self.header.brokers.len());
        let mut contents = self.contents.as_slice();
        let brokers = configs.iter_mut().zip(&self.header.brokers);
        let images = brokers.map(|((checked, local), device)| {
            checked.identity = DeploymentIdentity::decode(&self.header.identity).unwrap();
            *local = BrokerIdentity::decode(&device.identity).unwrap();
            let above = root(checked).parent().unwrap().ancestors();
            let mut tree: Vec<_> = above.map(|path| (path.to_path_buf(), None)).collect();
            tree.reverse();
            tree.remove(0);
            for (path, file) in &device.paths {
                let bytes = file.as_ref().map(|file| {
                    let mut bytes = contents.split_off(..file.kept).unwrap().to_vec();
                    bytes.resize(file.length, 0);
                    bytes
                });
                // The root itself is the empty path.
                tree.push((root(checked).join(path).components().collect(), bytes));
            }
            Image::from_tree(tree, limits).unwrap()
        });
        let images = images.collect();
        assert!(contents.is_empty(), "bytes of no file");
        (configs, images)
    }

    /// The file of this sample.
    pub fn encode(&self) -> Vec<u8> {
        let level = flate2::Compression::best();
        let mut file = flate2::write::GzEncoder::new(Vec::new(), level);
        serde_json::to_writer(&mut file, &self.header).unwrap();
        file.write_all(b"\n").unwrap();
        file.write_all(&self.contents).unwrap();
        file.finish().unwrap()
    }

    /// Read the file of a sample.
    pub fn decode(file: &[u8]) -> Self {
        let mut bytes = Vec::new();
        let mut file = flate2::read::GzDecoder::new(file);
        file.read_to_end(&mut bytes).unwrap();
        let end = bytes.iter().position(|&byte| byte == b'\n').unwrap();
        Self {
            header: serde_json::from_slice(&bytes[..end]).unwrap(),
            contents: bytes.split_off(end + 1),
        }
    }
}
