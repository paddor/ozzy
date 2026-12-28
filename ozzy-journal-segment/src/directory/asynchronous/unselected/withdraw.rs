//! Publications that their own attempt gives up.

use super::{Bounds, Reclaim};
use crate::async_files::Access;
use crate::directory::asynchronous::{DirectoryError, Limits};
use crate::retention::PinRegistry;
use crate::{CurrentReference, Manifest};
use std::path::Path;

/// Remove what the owner of the store at `root` published after `current`,
/// which selects `manifest`, and gave up without selecting it.
pub(in super::super) async fn withdraw_metadata(
    access: &Access,
    root: &Path,
    limits: Limits,
    (current, manifest): (CurrentReference, &Manifest),
) -> Result<(), DirectoryError> {
    let mut reclaim = Reclaim {
        access,
        root,
        limits,
        pins: &PinRegistry::default(),
        manifest,
        current,
        bounds: Bounds::Newer,
        discard: true,
        interrupted: &mut false,
    };
    reclaim.all_metadata(None).await
}
