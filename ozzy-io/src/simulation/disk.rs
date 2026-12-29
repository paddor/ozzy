use crate::{Entry, FileKind};
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::io;
use std::ops::Range;
use std::path::{Component, Path, PathBuf};

type Inode = u64;

/// Bounds the simulated media image separately from admitted I/O buffers.
/// Totals include both dirty and durable copies. Temporary copies are bounded
/// by one file/directory operation; no unbounded trace or orphan list is kept.
#[derive(Clone, Copy, Debug)]
pub struct ImageLimits {
    /// Maximum file and directory inodes in the simulated image.
    pub nodes: usize,
    /// Maximum aggregate dirty and durable directory entries.
    pub directory_entries: usize,
    /// Maximum logical bytes in any one file image.
    pub file_bytes: usize,
    /// Maximum aggregate dirty and durable file storage.
    pub total_bytes: usize,
}

impl ImageLimits {
    pub(super) fn validate(self) -> io::Result<()> {
        if self.nodes == 0
            || self.directory_entries == 0
            || self.file_bytes == 0
            || self.total_bytes < self.file_bytes
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }
}

#[derive(Debug, serde::Serialize, serde::Deserialize)]
enum Contents {
    File(Vec<u8>),
    Directory(#[serde(with = "directory_entries")] BTreeMap<OsString, Inode>),
}

mod directory_entries {
    use super::{BTreeMap, Inode, OsString};
    use serde::{Deserialize, Serialize};

    pub(super) fn serialize<S: serde::Serializer>(
        entries: &BTreeMap<OsString, Inode>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        entries.iter().collect::<Vec<_>>().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<BTreeMap<OsString, Inode>, D::Error> {
        Vec::<(OsString, Inode)>::deserialize(deserializer)
            .map(|entries| entries.into_iter().collect())
    }
}

impl Clone for Contents {
    fn clone(&self) -> Self {
        match self {
            Self::File(bytes) => Self::File(bytes.clone()),
            Self::Directory(entries) => Self::Directory(entries.clone()),
        }
    }

    // Reuse the target buffer, so a sync keeps a preallocated durable copy.
    fn clone_from(&mut self, source: &Self) {
        match (self, source) {
            (Self::File(target), Self::File(bytes)) => target.clone_from(bytes),
            (target, source) => *target = source.clone(),
        }
    }
}

impl Contents {
    fn kind(&self) -> FileKind {
        match self {
            Self::File(_) => FileKind::File,
            Self::Directory(_) => FileKind::Directory,
        }
    }
    fn bytes(&self) -> usize {
        match self {
            Self::File(bytes) => bytes.len(),
            Self::Directory(_) => 0,
        }
    }
    fn entries(&self) -> usize {
        match self {
            Self::Directory(entries) => entries.len(),
            Self::File(_) => 0,
        }
    }
}

#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
struct Node {
    dirty: Contents,
    durable: Contents,
    /// End of the preallocated range; preallocation keeps the length.
    #[serde(default)]
    allocated: usize,
}

impl Node {
    fn footprint(&self) -> usize {
        self.dirty
            .bytes()
            .max(self.durable.bytes())
            .max(self.allocated)
    }
}

/// Byte and namespace state shared across simulated process incarnations.
/// Directory entries reference inodes, so open handles survive rename/unlink
/// and hard links share bytes. All model paths are absolute and reject `..`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Image {
    nodes: BTreeMap<Inode, Node>,
    next_inode: Inode,
    pub(super) next_boot: u64,
}

impl Default for Image {
    fn default() -> Self {
        let root = Contents::Directory(BTreeMap::new());
        Self {
            nodes: BTreeMap::from([(
                0,
                Node {
                    dirty: root.clone(),
                    durable: root,
                    allocated: 0,
                },
            )]),
            next_inode: 1,
            next_boot: 0,
        }
    }
}

impl Image {
    /// Every path in the dirty image or on durable media: a file with its bytes,
    /// a directory without.
    pub fn tree(&self, durable: bool) -> io::Result<BTreeMap<PathBuf, Option<&[u8]>>> {
        let mut tree = BTreeMap::new();
        let mut pending = vec![(PathBuf::from("/"), 0)];
        while let Some((path, inode)) = pending.pop() {
            let bytes = match self.contents(inode, durable)? {
                Contents::File(bytes) => Some(bytes.as_slice()),
                Contents::Directory(entries) => {
                    let children = entries.iter();
                    pending.extend(children.map(|(name, inode)| (path.join(name), *inode)));
                    None
                }
            };
            if inode != 0 {
                tree.insert(path, bytes);
            }
        }
        Ok(tree)
    }

    /// An image that holds `tree` on durable media: a file with its bytes, a
    /// directory without, each directory before what it holds.
    pub fn from_tree(
        tree: impl IntoIterator<Item = (PathBuf, Option<Vec<u8>>)>,
        limits: ImageLimits,
    ) -> io::Result<Self> {
        let mut image = Self::default();
        for (path, bytes) in tree {
            let inode = image.create(&path, bytes.is_none(), limits)?;
            if let (Some(bytes), Some(node)) = (bytes, image.nodes.get_mut(&inode)) {
                node.allocated = bytes.len();
                node.dirty = Contents::File(bytes);
            }
        }
        for node in image.nodes.values_mut() {
            node.durable.clone_from(&node.dirty);
        }
        image.validate(limits)?;
        Ok(image)
    }

    /// Borrow file bytes from either the dirty image or durable media.
    pub fn bytes(&self, path: &Path, durable: bool) -> io::Result<&[u8]> {
        self.file(self.resolve(path, durable)?, durable)
    }

    /// Test namespace reachability in the selected dirty or durable image.
    pub fn exists(&self, path: &Path, durable: bool) -> bool {
        self.resolve(path, durable).is_ok()
    }

    /// Device bytes files occupy: each file's longer copy or its
    /// preallocation, including removed files that open handles still keep.
    pub fn used_space(&self) -> usize {
        self.nodes.values().map(Node::footprint).sum()
    }

    /// Device bytes a file would gain by extending to `end`.
    pub(super) fn space_growth(&self, inode: Inode, end: usize) -> io::Result<usize> {
        let node = self.nodes.get(&inode).ok_or(io::ErrorKind::NotFound)?;
        Ok(end.saturating_sub(node.footprint()))
    }

    /// Dirty and durable file bytes the image charges, including removed
    /// files that open handles still keep.
    pub fn stored_bytes(&self) -> usize {
        self.nodes
            .values()
            .map(|node| node.dirty.bytes() + node.durable.bytes())
            .sum()
    }

    /// Maximal runs of `block`-aligned file blocks whose cached bytes differ
    /// from media, clamped to the cached length. Each file reachable in the
    /// cached namespace is listed once, under its first path in name order.
    pub fn unsynced_runs(&self, block: usize) -> Vec<(PathBuf, Range<usize>)> {
        let block = block.max(1);
        let mut runs = Vec::new();
        let mut seen = BTreeSet::new();
        let mut pending = vec![(PathBuf::from("/"), 0)];
        while let Some((path, inode)) = pending.pop() {
            let Some(node) = self.nodes.get(&inode).filter(|_| seen.insert(inode)) else {
                continue;
            };
            let (Contents::File(dirty), Contents::File(durable)) = (&node.dirty, &node.durable)
            else {
                if let Contents::Directory(entries) = &node.dirty {
                    let children = entries.iter().rev();
                    pending.extend(children.map(|(name, child)| (path.join(name), *child)));
                }
                continue;
            };
            let mut start = None;
            for offset in (0..dirty.len()).step_by(block) {
                let end = dirty.len().min(offset + block);
                let differs = durable.get(offset..end) != Some(&dirty[offset..end]);
                match (differs, start) {
                    (true, None) => start = Some(offset),
                    (false, Some(from)) => {
                        runs.push((path.clone(), from..offset));
                        start = None;
                    }
                    _ => {}
                }
            }
            if let Some(from) = start {
                runs.push((path, from..dirty.len()));
            }
        }
        runs
    }

    pub(super) fn validate(&self, limits: ImageLimits) -> io::Result<()> {
        let mut bytes = 0_usize;
        let mut entries = 0_usize;
        for node in self.nodes.values() {
            for value in [&node.dirty, &node.durable] {
                if value.bytes() > limits.file_bytes {
                    return Err(io::ErrorKind::StorageFull.into());
                }
                bytes = bytes
                    .checked_add(value.bytes())
                    .ok_or(io::ErrorKind::StorageFull)?;
                entries = entries
                    .checked_add(value.entries())
                    .ok_or(io::ErrorKind::StorageFull)?;
            }
        }
        if self.nodes.len() > limits.nodes
            || bytes > limits.total_bytes
            || entries > limits.directory_entries
        {
            return Err(io::ErrorKind::StorageFull.into());
        }
        Ok(())
    }

    fn byte_capacity(&self, removed: usize, added: usize, limits: ImageLimits) -> io::Result<()> {
        let total = self.stored_bytes();
        if added > limits.file_bytes {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!("simulation file bytes {added} exceed {}", limits.file_bytes),
            ));
        }
        if total
            .checked_sub(removed)
            .and_then(|n| n.checked_add(added))
            .is_none_or(|n| n > limits.total_bytes)
        {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "simulation total bytes {total} - {removed} + {added} exceed {}",
                    limits.total_bytes
                ),
            ));
        }
        Ok(())
    }

    fn entry_capacity(&self, removed: usize, added: usize, limits: ImageLimits) -> io::Result<()> {
        let total: usize = self
            .nodes
            .values()
            .map(|n| n.dirty.entries() + n.durable.entries())
            .sum();
        if total
            .checked_sub(removed)
            .and_then(|n| n.checked_add(added))
            .is_none_or(|n| n > limits.directory_entries)
        {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "simulation directory entries {total} - {removed} + {added} exceed {}",
                    limits.directory_entries
                ),
            ));
        }
        Ok(())
    }

    fn contents(&self, inode: Inode, durable: bool) -> io::Result<&Contents> {
        let node = self.nodes.get(&inode).ok_or(io::ErrorKind::NotFound)?;
        Ok(if durable { &node.durable } else { &node.dirty })
    }

    pub(super) fn kind(&self, inode: Inode) -> io::Result<FileKind> {
        Ok(self.contents(inode, false)?.kind())
    }

    pub(super) fn file(&self, inode: Inode, durable: bool) -> io::Result<&[u8]> {
        match self.contents(inode, durable)? {
            Contents::File(bytes) => Ok(bytes),
            Contents::Directory(_) => Err(io::ErrorKind::IsADirectory.into()),
        }
    }

    fn directory(&self, inode: Inode, durable: bool) -> io::Result<&BTreeMap<OsString, Inode>> {
        match self.contents(inode, durable)? {
            Contents::Directory(entries) => Ok(entries),
            Contents::File(_) => Err(io::ErrorKind::NotADirectory.into()),
        }
    }

    fn directory_mut(&mut self, inode: Inode) -> &mut BTreeMap<OsString, Inode> {
        let Contents::Directory(entries) = &mut self
            .nodes
            .get_mut(&inode)
            .expect("resolved directory")
            .dirty
        else {
            unreachable!()
        };
        entries
    }

    pub(super) fn resolve(&self, path: &Path, durable: bool) -> io::Result<Inode> {
        Ok(*self.walk(path, durable)?.last().expect("root inode"))
    }

    fn walk(&self, path: &Path, durable: bool) -> io::Result<Vec<Inode>> {
        if !path.is_absolute() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let mut result = vec![0];
        let mut inode = 0;
        for component in path.components() {
            match component {
                Component::RootDir | Component::CurDir => {}
                Component::Normal(name) if name.len() <= 255 => {
                    inode = *self
                        .directory(inode, durable)?
                        .get(name)
                        .ok_or(io::ErrorKind::NotFound)?;
                    result.push(inode);
                }
                _ => return Err(io::ErrorKind::InvalidInput.into()),
            }
        }
        Ok(result)
    }

    fn parent<'a>(&self, path: &'a Path) -> io::Result<(Inode, &'a OsStr)> {
        let name = path
            .file_name()
            .filter(|name| name.len() <= 255)
            .ok_or(io::ErrorKind::InvalidInput)?;
        let parent = self.resolve(path.parent().ok_or(io::ErrorKind::InvalidInput)?, false)?;
        self.directory(parent, false)?;
        Ok((parent, name))
    }

    pub(super) fn create(
        &mut self,
        path: &Path,
        directory: bool,
        limits: ImageLimits,
    ) -> io::Result<Inode> {
        let (parent, name) = self.parent(path)?;
        if self.directory(parent, false)?.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        if self.nodes.len() == limits.nodes {
            return Err(io::Error::new(
                io::ErrorKind::StorageFull,
                format!(
                    "simulation inode count reached {} creating {}",
                    limits.nodes,
                    path.display()
                ),
            ));
        }
        self.entry_capacity(0, 1, limits)?;
        let inode = self.next_inode;
        self.next_inode = inode.checked_add(1).ok_or(io::ErrorKind::StorageFull)?;
        let empty = if directory {
            Contents::Directory(BTreeMap::new())
        } else {
            Contents::File(Vec::new())
        };
        self.nodes.insert(
            inode,
            Node {
                dirty: empty.clone(),
                durable: empty,
                allocated: 0,
            },
        );
        self.directory_mut(parent).insert(name.into(), inode);
        Ok(inode)
    }

    pub(super) fn set_length(
        &mut self,
        inode: Inode,
        length: usize,
        durable: bool,
        limits: ImageLimits,
    ) -> io::Result<()> {
        let old = self.file(inode, durable)?;
        self.byte_capacity(old.len(), length, limits)?;
        let shrinks = length < old.len();
        let node = self.nodes.get_mut(&inode).expect("existing file");
        // Truncation frees preallocated blocks past the new end.
        if shrinks && !durable {
            node.allocated = node.allocated.min(length);
        }
        // Appends grow in place with amortized capacity, not one copy per write.
        let Contents::File(file) = (if durable {
            &mut node.durable
        } else {
            &mut node.dirty
        }) else {
            unreachable!()
        };
        file.resize(length, 0);
        Ok(())
    }

    /// Preallocate up to `end` without changing either length, as
    /// `FALLOC_FL_KEEP_SIZE` does, and reserve memory for both copies.
    pub(super) fn reserve(&mut self, inode: Inode, end: usize) -> io::Result<()> {
        let node = self.nodes.get_mut(&inode).ok_or(io::ErrorKind::NotFound)?;
        node.allocated = node.allocated.max(end);
        for contents in [&mut node.dirty, &mut node.durable] {
            if let Contents::File(file) = contents {
                file.reserve_exact(end.saturating_sub(file.len()));
            }
        }
        Ok(())
    }

    pub(super) fn write(
        &mut self,
        inode: Inode,
        offset: usize,
        bytes: &[u8],
        limits: ImageLimits,
    ) -> io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let end = offset
            .checked_add(bytes.len())
            .ok_or(io::ErrorKind::InvalidInput)?;
        let old = self.file(inode, false)?.len();
        if end > old {
            self.set_length(inode, end, false, limits)?;
        }
        let Contents::File(file) = &mut self.nodes.get_mut(&inode).expect("existing file").dirty
        else {
            unreachable!()
        };
        file[offset..end].copy_from_slice(bytes);
        Ok(())
    }

    pub(super) fn sync(&mut self, inode: Inode, limits: ImageLimits) -> io::Result<()> {
        let node = self.nodes.get(&inode).ok_or(io::ErrorKind::NotFound)?;
        match &node.dirty {
            Contents::File(bytes) => {
                self.byte_capacity(node.durable.bytes(), bytes.len(), limits)?;
            }
            Contents::Directory(entries) => {
                self.entry_capacity(node.durable.entries(), entries.len(), limits)?;
            }
        }
        let node = self.nodes.get_mut(&inode).expect("existing node");
        node.durable.clone_from(&node.dirty);
        Ok(())
    }

    pub(super) fn list(
        &self,
        path: &Path,
        max_entries: usize,
        max_bytes: usize,
    ) -> io::Result<Vec<Entry>> {
        let entries = self.directory(self.resolve(path, false)?, false)?;
        if entries.len() > max_entries
            || entries.keys().map(|name| name.len()).sum::<usize>() > max_bytes
        {
            return Err(io::ErrorKind::InvalidData.into());
        }
        entries
            .iter()
            .map(|(name, inode)| {
                Ok(Entry {
                    name: name.clone(),
                    kind: self.kind(*inode)?,
                })
            })
            .collect()
    }

    /// The entries right after `after` by name that fit `(entries, bytes)`.
    pub(super) fn page(
        &self,
        path: &Path,
        after: Option<&std::ffi::OsStr>,
        (max_entries, max_bytes): (usize, usize),
    ) -> io::Result<Vec<Entry>> {
        use std::ops::Bound;
        if max_entries == 0 {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let entries = self.directory(self.resolve(path, false)?, false)?;
        let first = after.map_or(Bound::Unbounded, Bound::Excluded);
        let mut page = Vec::new();
        let mut bytes = 0_usize;
        for (name, inode) in entries.range::<std::ffi::OsStr, _>((first, Bound::Unbounded)) {
            bytes = bytes.saturating_add(name.len());
            if page.len() == max_entries || bytes > max_bytes {
                break;
            }
            page.push(Entry {
                name: name.clone(),
                kind: self.kind(*inode)?,
            });
        }
        if page.is_empty() && bytes > max_bytes {
            return Err(io::ErrorKind::InvalidData.into());
        }
        Ok(page)
    }

    pub(super) fn link(
        &mut self,
        source: &Path,
        destination: &Path,
        limits: ImageLimits,
    ) -> io::Result<()> {
        let inode = self.resolve(source, false)?;
        if self.kind(inode)? != FileKind::File {
            return Err(io::ErrorKind::PermissionDenied.into());
        }
        let (parent, name) = self.parent(destination)?;
        if self.directory(parent, false)?.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        self.entry_capacity(0, 1, limits)?;
        self.directory_mut(parent).insert(name.into(), inode);
        Ok(())
    }

    pub(super) fn remove(&mut self, path: &Path, directory: bool) -> io::Result<()> {
        let inode = self.resolve(path, false)?;
        if directory {
            if !self.directory(inode, false)?.is_empty() {
                return Err(io::ErrorKind::DirectoryNotEmpty.into());
            }
        } else {
            self.file(inode, false)?;
        }
        let (parent, name) = self.parent(path)?;
        self.directory_mut(parent).remove(name);
        Ok(())
    }

    pub(super) fn rename(&mut self, source: &Path, destination: &Path) -> io::Result<()> {
        let inode = self.resolve(source, false)?;
        let (old_parent, old_name) = self.parent(source)?;
        let (new_parent, new_name) = self.parent(destination)?;
        if let Some(&target) = self.directory(new_parent, false)?.get(new_name) {
            if target == inode {
                return Ok(());
            }
            if self.kind(target)? != self.kind(inode)? {
                return Err(io::ErrorKind::InvalidInput.into());
            }
            if self.kind(target)? == FileKind::Directory
                && !self.directory(target, false)?.is_empty()
            {
                return Err(io::ErrorKind::DirectoryNotEmpty.into());
            }
        }
        if self
            .walk(
                destination.parent().ok_or(io::ErrorKind::InvalidInput)?,
                false,
            )?
            .contains(&inode)
        {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.directory_mut(old_parent).remove(old_name);
        self.directory_mut(new_parent)
            .insert(new_name.into(), inode);
        Ok(())
    }

    pub(super) fn check_range(
        &self,
        path: &Path,
        range: &Range<usize>,
        limits: ImageLimits,
    ) -> io::Result<()> {
        let inode = self.resolve(path, false)?;
        let old = self.file(inode, true)?.len();
        if range.start > range.end || range.end > self.file(inode, false)?.len() {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        self.byte_capacity(old, old.max(range.end), limits)
    }

    /// Invert the byte at `offset`, both as read and as stored.
    pub(super) fn damage(&mut self, path: &Path, offset: usize) -> io::Result<()> {
        let inode = self.resolve(path, false)?;
        let node = self.nodes.get_mut(&inode);
        let node = node.ok_or(io::ErrorKind::NotFound)?;
        for contents in [&mut node.dirty, &mut node.durable] {
            let Contents::File(bytes) = contents else {
                return Err(io::ErrorKind::IsADirectory.into());
            };
            let byte = bytes.get_mut(offset);
            let byte = byte.ok_or(io::ErrorKind::UnexpectedEof)?;
            *byte = !*byte;
        }
        Ok(())
    }

    pub(super) fn persist_range(
        &mut self,
        path: &Path,
        range: Range<usize>,
        limits: ImageLimits,
    ) -> io::Result<()> {
        self.check_range(path, &range, limits)?;
        self.persist_inode_range(self.resolve(path, false)?, range, limits)
    }

    pub(super) fn persist_inode_range(
        &mut self,
        inode: Inode,
        range: Range<usize>,
        limits: ImageLimits,
    ) -> io::Result<()> {
        if range.is_empty() {
            return Ok(());
        }
        let old = self.file(inode, true)?.len();
        if range.end > old {
            self.set_length(inode, range.end, true, limits)?;
        }
        let Node {
            dirty: Contents::File(dirty),
            durable: Contents::File(durable),
            ..
        } = self.nodes.get_mut(&inode).expect("existing file")
        else {
            unreachable!()
        };
        durable[range.clone()].copy_from_slice(&dirty[range]);
        Ok(())
    }

    pub(super) fn check_length(&self, path: &Path, limits: ImageLimits) -> io::Result<()> {
        let inode = self.resolve(path, false)?;
        self.byte_capacity(
            self.file(inode, true)?.len(),
            self.file(inode, false)?.len(),
            limits,
        )
    }

    pub(super) fn persist_length(&mut self, path: &Path, limits: ImageLimits) -> io::Result<()> {
        let inode = self.resolve(path, false)?;
        self.set_length(inode, self.file(inode, false)?.len(), true, limits)
    }

    pub(super) fn power_loss(&mut self) {
        for node in self.nodes.values_mut() {
            node.dirty.clone_from(&node.durable);
        }
        self.reclaim(std::iter::empty());
    }

    pub(super) fn directory_changed(&self, inode: Inode) -> bool {
        self.nodes.get(&inode).is_some_and(|node| {
            matches!((&node.dirty, &node.durable),
            (Contents::Directory(dirty), Contents::Directory(durable)) if dirty != durable)
        })
    }

    /// Retained inodes that need an open handle to remain reachable.
    pub(super) fn reclaim(&mut self, handles: impl Iterator<Item = Inode>) -> BTreeSet<Inode> {
        let mut reachable = BTreeSet::new();
        let mut orphans = BTreeSet::new();
        for (round, mut pending) in [vec![0], handles.collect()].into_iter().enumerate() {
            while let Some(inode) = pending.pop() {
                if !reachable.insert(inode) {
                    continue;
                }
                if let Some(node) = self.nodes.get(&inode) {
                    if round == 1 {
                        orphans.insert(inode);
                    }
                    for contents in [&node.dirty, &node.durable] {
                        if let Contents::Directory(entries) = contents {
                            pending.extend(entries.values().copied());
                        }
                    }
                }
            }
        }
        self.nodes.retain(|inode, _| reachable.contains(inode));
        orphans
    }
}
