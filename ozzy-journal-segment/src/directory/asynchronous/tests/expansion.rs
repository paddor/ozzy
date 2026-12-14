//! Converting a locally durable store for an expansion, cut at every
//! storage job.

use super::*;
use crate::directory::asynchronous::{ExpandedStore, StoreExpansion, expand_store};

const SINGLE: &[u8] = b"test deployment";
const REPLICATED: &[u8] = b"replicated test deployment";
const VIEW: u64 = 2;

/// A locally durable store with two synchronized operations, and its end.
fn single_store() -> (Image, LogPosition) {
    let (mut controller, io) = setup(Image::default());
    let format = Journal::format(
        "/group".into(),
        io,
        spec(CommitMode::LocalDurable),
        JournalGeneration(1),
        limits(),
    );
    let mut journal = drive(&mut controller, format).unwrap();
    for _ in 0..2 {
        let operation = operation(&journal);
        let written = drive(
            &mut controller,
            journal.append(&[operation], BodyEncoding::Raw),
        );
        drive(&mut controller, journal.sync_through(written.unwrap())).unwrap();
    }
    drive(&mut controller, journal.publish_durable_progress()).unwrap();
    let accepted = journal.accepted_position().unwrap();
    drive(&mut controller, journal.close()).unwrap();
    (controller.crash(true).unwrap().0, accepted)
}

async fn expand(io: Local, generation: u128) -> Result<StoreExpansion, DirectoryError> {
    let store = ExpandedStore {
        identity: identity(),
        single: SINGLE,
        replicated: REPLICATED,
        view: VIEW,
    };
    let generation = JournalGeneration(generation);
    expand_store("/group".into(), io, store, generation, limits()).await
}

/// The selected manifest, configuration and accepted end, in either mode.
fn selected(controller: &mut Controller, io: Local) -> (Manifest, Vec<u8>, LogPosition) {
    let expected = ExpectedStore {
        identity: identity(),
        configuration: None,
    };
    let open = Journal::open(
        "/group".into(),
        io,
        expected,
        JournalGeneration(50),
        limits(),
    );
    let journal = drive(controller, open).unwrap();
    let configuration = journal.configuration().unwrap().to_vec();
    let state = (
        journal.manifest().clone(),
        configuration,
        journal.accepted_position().unwrap(),
    );
    drive(controller, journal.close()).unwrap();
    state
}

/// A cut leaves the single store, the replicated one, or the new manifest
/// beside the single configuration. Each mode's open refuses that last one:
/// the single needs its commit mode, the replicated its configuration. The
/// next call finishes the conversion from any of them.
#[test]
fn every_crash_cut_of_an_expansion_leaves_a_store_the_next_call_finishes() {
    let (image, accepted) = single_store();
    for immediate in [false, true] {
        let mut completed = false;
        let mut halves = 0;
        for cut in 0..2000 {
            let (mut controller, io) = setup(image.clone());
            let done = super::recovery::run_cut(&mut controller, expand(io, 2), cut, immediate);
            let (mut controller, io) = setup(controller.crash(true).unwrap().0);
            let (manifest, configuration, position) = selected(&mut controller, io.clone());
            assert_eq!(position, accepted, "cut {cut} lost history");
            let external = manifest.commit_mode == CommitMode::External;
            let expected = match (external, configuration.as_slice()) {
                (false, SINGLE) => StoreExpansion::Converted,
                (true, SINGLE) => StoreExpansion::Finished,
                (true, REPLICATED) => StoreExpansion::Done,
                _ => panic!("cut {cut} left {manifest:?} with {configuration:?}"),
            };
            assert!(!done || expected == StoreExpansion::Done);
            halves += usize::from(expected == StoreExpansion::Finished);
            assert_eq!(
                drive(&mut controller, expand(io.clone(), 3)).unwrap(),
                expected
            );
            let (manifest, configuration, position) = selected(&mut controller, io);
            assert_eq!(manifest.commit_mode, CommitMode::External);
            assert_eq!(configuration, REPLICATED);
            assert_eq!(
                (manifest.promised_view, manifest.last_normal_view),
                (VIEW, VIEW)
            );
            assert_eq!((manifest.committed, position), (accepted, accepted));
            if done {
                completed = true;
                break;
            }
        }
        assert!(completed, "the expansion never completed within the cuts");
        assert!(
            halves > 0,
            "no cut fell between the manifest and the configuration"
        );
    }
}
