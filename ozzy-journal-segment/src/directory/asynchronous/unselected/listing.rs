//! Reading a directory of any size in bounded pages.

use crate::async_files::Access;
use crate::directory::asynchronous::{DirectoryError, Limits};
use crate::directory::parse_segment_name;
use ozzy_io::Entry;
use std::{
    ffi::OsString,
    io,
    path::{Path, PathBuf},
};

/// A longer name fits no supported filesystem.
const MAX_NAME_BYTES: usize = 255;

/// The entries of one directory in name order. An interrupted attempt leaves
/// any number of files, so no limit applies to the whole directory. Removing
/// an entry already returned skips none.
#[derive(Debug)]
pub(super) struct Listing {
    directory: PathBuf,
    /// The next page starts after this name.
    after: Option<OsString>,
    page: std::vec::IntoIter<Entry>,
    /// The page is the directory's last one.
    ended: bool,
}

impl Listing {
    pub(super) fn new(directory: PathBuf) -> Self {
        Self {
            directory,
            after: None,
            page: Vec::new().into_iter(),
            ended: false,
        }
    }

    /// Only the entries whose names sort after `name`.
    pub(super) fn after(directory: PathBuf, name: &str) -> Self {
        Self {
            after: Some(name.into()),
            ..Self::new(directory)
        }
    }

    pub(super) async fn next(
        &mut self,
        access: &Access,
        limits: &Limits,
    ) -> io::Result<Option<Entry>> {
        if self.page.as_slice().is_empty() && !self.ended {
            let bounds = (limits.directory_entries, limits.directory_name_bytes);
            let page = access
                .list_page(self.directory.clone(), self.after.take(), bounds)
                .await?;
            let names: usize = page.iter().map(|entry| entry.name.len()).sum();
            // A page that had room for one more entry ends the directory.
            self.ended =
                page.is_empty() || page.len() < bounds.0 && names + MAX_NAME_BYTES <= bounds.1;
            self.after = page.last().map(|entry| entry.name.clone());
            self.page = page.into_iter();
        }
        Ok(self.page.next())
    }
}

/// The highest segment id that any file of the store has.
pub(in super::super) async fn newest_segment(
    access: &Access,
    root: &Path,
    limits: &Limits,
) -> Result<Option<u64>, DirectoryError> {
    let mut entries = Listing::new(root.join("segments"));
    let mut newest = None;
    while let Some(entry) = entries.next(access, limits).await? {
        newest = newest.max(parse_segment_name(&entry.name));
    }
    Ok(newest)
}
