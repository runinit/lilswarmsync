//! `FolderState`: the authoritative on-disk and in-memory sync state for one
//! watched folder — entry index, Merkle trees, Lamport clock, and GC
//! watermark. Also re-exports all public entry and tree types so that callers
//! only need to import from this module.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};

use crate::entries::{same_observed_state, tombstone_entry, validate_symlink_target};
use crate::identity::NodeId;
use crate::ignore::{
    IGNORE_FILE_NAME, STATE_DIR, load_ignore_patterns, should_ignore, valid_sync_path,
};
use crate::scan::{normalize_event_path, relative_path, scan_event, scan_folder, scannable_path};
use crate::tree::{
    TreeSnapshot, derive_live_tree, derive_tree, normalize_prefix, update_tree_snapshot,
};

pub use crate::entries::{Change, Entry, EntryKind, GcWatermark, Version, hex};
pub use crate::tree::{TreeNode, entry_hash, tree_node_hash};

static NEXT_RECV_ID: AtomicU64 = AtomicU64::new(1);

/// Prefix of the current `entries.bin` format. Older files have no prefix
/// and are migrated on load (bincode cannot detect added fields itself).
const INDEX_MAGIC: &[u8] = b"LILIDX2\0";
const WRITER_FILE: &str = "writer-id";

/// `Entry` as stored by lilswarmsync 0.5 (before `meta`).
#[derive(Debug, Clone, serde::Deserialize)]
struct EntryV5 {
    path: String,
    kind: EntryKind,
    content_hash: Option<[u8; 32]>,
    symlink_target: Option<String>,
    size: u64,
    mode: Option<u32>,
    version: Version,
}

impl EntryV5 {
    fn into_entry(self) -> Entry {
        Entry {
            path: self.path,
            kind: self.kind,
            content_hash: self.content_hash,
            symlink_target: self.symlink_target,
            size: self.size,
            mode: self.mode,
            version: self.version,
            meta: crate::entries::FileMeta::default(),
        }
    }
}

#[derive(Debug, Clone, serde::Deserialize)]
struct LegacyEntry {
    path: String,
    kind: EntryKind,
    content_hash: Option<[u8; 32]>,
    size: u64,
    mode: Option<u32>,
    version: Version,
}

impl LegacyEntry {
    fn into_entry(self) -> Entry {
        Entry {
            path: self.path,
            kind: self.kind,
            content_hash: self.content_hash,
            symlink_target: None,
            size: self.size,
            mode: self.mode,
            meta: crate::entries::FileMeta::default(),
            version: self.version,
        }
    }
}

use std::collections::{BTreeMap, BTreeSet, HashMap};

#[derive(Debug, PartialEq)]
enum ScanStatus {
    NeedsFull,
    Scanning,
    Refreshing,
    Ready,
}

/// Keep required writes across errors. Roots stay private until the
/// entire batch has reached disk, even if the next scan finds no edits.
#[derive(Debug, Default)]
struct PendingWrites {
    dirs: BTreeSet<PathBuf>,
    index: bool,
    watermark: bool,
}

// Keep the path evidence and the watermark in one atomic write. Older
// watermark-only files migrate on the next GC. Never infer deleted paths
// from an origin's maximum clock.
const GC_MAGIC: &[u8] = b"LILGC2\0";

#[derive(Debug, Default, serde::Serialize, serde::Deserialize)]
struct GcState {
    watermark: GcWatermark,
    deleted: BTreeMap<String, Version>,
}

impl GcState {
    fn covers_live(&self, entry: &Entry) -> bool {
        if entry.kind == EntryKind::Tombstone || self.deleted.is_empty() {
            return false;
        }
        let mut path = entry.path.as_str();
        loop {
            if self.deleted.get(path).is_some_and(|v| &entry.version <= v) {
                return true;
            }
            let Some((parent, _)) = path.rsplit_once('/') else {
                return false;
            };
            path = parent;
        }
    }
}

#[derive(Debug)]
pub struct FolderState {
    scan_status: ScanStatus,
    pending: PendingWrites,
    root: PathBuf,
    origin: String,
    writer: Option<NodeId>,
    lamport: u64,
    persisted_lamport: u64,
    gc: GcState,
    ignore_patterns: Vec<crate::ignore::IgnorePattern>,
    entries: BTreeMap<String, Entry>,
    /// Content hash -> paths of live file entries with that content, so
    /// `GetObject` does not scan the whole index per request.
    objects: HashMap<[u8; 32], BTreeSet<String>>,
    tree: TreeSnapshot,
    live_tree: TreeSnapshot,
    scan_cache: crate::scan::ScanCache,
}

/// The filesystem-reading half of a scan, detached from `FolderState` so it
/// can run (hashing files, waiting for them to stop changing) without
/// holding the state lock. Obtain one with `FolderState::take_scan_job`,
/// run `observe_full` or `observe_paths`, then hand both back to
/// `FolderState::finish_scan`.
pub(crate) struct ScanJob {
    needs_full: bool,
    ignore_patterns: Vec<crate::ignore::IgnorePattern>,
    root: PathBuf,
    cache: crate::scan::ScanCache,
}

/// What a `ScanJob` saw on disk; applied to the index by `finish_scan`.
pub(crate) enum ScanObservation {
    Full(crate::scan::ScanResult),
    Paths {
        roots: BTreeSet<String>,
        entries: BTreeMap<String, Entry>,
    },
}

/// Whether a remote entry's parent directories are usable on disk.
enum ParentState {
    /// Every ancestor exists and is a real directory.
    Ready,
    /// Some ancestor does not exist yet (and nothing below it can).
    Missing,
    /// Some ancestor is a file, symlink or other non-directory.
    Blocked,
}

impl FolderState {
    /// Load the persisted index as a baseline. Its roots are ineligible
    /// for reconciliation until a full scan verifies the folder on disk.
    pub fn load_index(root: PathBuf, origin: String) -> io::Result<Self> {
        let root = fs::canonicalize(root)?;
        let state_dir = root.join(STATE_DIR);
        fs::create_dir_all(&state_dir)?;
        let writer_path = state_dir.join(WRITER_FILE);
        let writer = match fs::symlink_metadata(&writer_path) {
            Ok(meta) if meta.is_file() => Some(fs::read_to_string(writer_path)?.parse()?),
            Ok(_) => return Err(io::Error::other("expected a regular .lil/writer-id file")),
            Err(err) if err.kind() == io::ErrorKind::NotFound => None,
            Err(err) => return Err(err),
        };
        cleanup_recv_files(&state_dir);
        let saved_lamport = load_saved_lamport(&state_dir)?;
        let gc = load_gc_state(&state_dir)?;
        let saved_entries = load_saved_entries(&state_dir)?;
        if let Some(entry) = saved_entries.values().find(|e| gc.covers_live(e)) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "stale index for {:?} predates recorded deletion, isolate and reseed this replica",
                    entry.path
                ),
            ));
        }
        // Even when the separate clock lags, a legitimate local re-creation
        // must advance beyond all observed deletion versions.
        let max_entry_lamport = saved_entries
            .values()
            .map(|entry| entry.version.lamport)
            .max()
            .unwrap_or(0);
        let watermark = gc.watermark.values().copied().max().unwrap_or(0);
        let scan_cache = crate::scan::ScanCache::load(&state_dir);
        let mut state = Self {
            scan_status: ScanStatus::NeedsFull,
            pending: PendingWrites::default(),
            root,
            origin,
            writer,
            lamport: saved_lamport.max(max_entry_lamport).max(watermark),
            persisted_lamport: saved_lamport,
            gc,
            ignore_patterns: Vec::new(),
            objects: HashMap::new(),
            entries: saved_entries,
            tree: TreeSnapshot::empty(),
            live_tree: TreeSnapshot::empty(),
            scan_cache,
        };
        state.rebuild_objects();
        if state.prune_tombstones_covered_by_watermark() > 0 {
            state.pending.index = true;
            state.persist_pending()?;
        }
        state.tree = derive_tree(&state.entries);
        state.live_tree = derive_live_tree(&state.entries);
        Ok(state)
    }

    /// Load the persisted index and scan the folder before returning.
    /// Test-only since the daemon moved to `load_index` + gated scan.
    #[cfg(test)]
    pub fn new(root: PathBuf, origin: String) -> io::Result<Self> {
        let mut state = Self::load_index(root, origin)?;
        tracing::info!("scan started");
        let scan_start = std::time::Instant::now();
        let changes = state.rescan()?;
        tracing::info!(
            "scan done elapsed_ms={} changes={}",
            scan_start.elapsed().as_millis(),
            changes.len()
        );
        Ok(state)
    }

    pub fn is_ready(&self) -> bool {
        self.scan_status == ScanStatus::Ready && !self.pending.index && !self.pending.watermark
    }

    /// A normal refresh leaves the last verified snapshot intact under
    /// the read lock. Existing transfers can keep reading that snapshot.
    /// The receiver still checks the content hash of each object. Only
    /// is_ready() permits root acknowledgements or garbage collection.
    pub fn can_serve_data(&self) -> bool {
        self.is_ready() || self.scan_status == ScanStatus::Refreshing
    }

    pub fn require_full_scan(&mut self) {
        self.scan_status = ScanStatus::NeedsFull;
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn writer(&self) -> Option<NodeId> {
        self.writer
    }

    /// Local policy, never supplied by a peer or inferred from entry versions.
    pub fn set_writer(&mut self, writer: NodeId, checkpoint: [u8; 32]) -> io::Result<()> {
        if !self.is_ready() || self.live_root_hash() != checkpoint {
            return Err(io::Error::other(
                "local tree does not match the approved checkpoint",
            ));
        }
        write_atomic(
            &self.root.join(STATE_DIR).join(WRITER_FILE),
            writer.to_string().as_bytes(),
        )?;
        self.writer = Some(writer);
        Ok(())
    }

    pub fn accepts_source(&self, peer: NodeId) -> bool {
        self.writer.is_none_or(|id| id == peer)
    }

    pub fn root_hash(&self) -> [u8; 32] {
        self.tree.root_hash
    }

    pub fn live_root_hash(&self) -> [u8; 32] {
        self.live_tree.root_hash
    }

    pub fn tree(&self) -> &TreeSnapshot {
        &self.tree
    }

    pub fn live_tree(&self) -> &TreeSnapshot {
        &self.live_tree
    }

    pub fn lamport(&self) -> u64 {
        self.lamport
    }

    pub fn gc_watermark(&self) -> &GcWatermark {
        &self.gc.watermark
    }

    pub fn node(&self, prefix: &str) -> Option<TreeNode> {
        self.tree.nodes.get(&normalize_prefix(prefix)).cloned()
    }

    pub fn entry(&self, path: &str) -> Option<Entry> {
        self.entries.get(path.trim_matches('/')).cloned()
    }

    pub fn object_file(&self, content_hash: [u8; 32]) -> Option<(PathBuf, u64)> {
        let path = self.objects.get(&content_hash)?.iter().next()?;
        let entry = self.entries.get(path)?;
        Some((self.root.join(&entry.path), entry.size))
    }

    /// Insert or replace an index entry, keeping the object index in step.
    /// Every mutation of `entries` must go through this or `remove_entry`.
    fn set_entry(&mut self, path: String, entry: Entry) -> Option<Entry> {
        if let Some(hash) = file_content_hash(&entry) {
            self.objects.entry(hash).or_default().insert(path.clone());
        }
        let old = self.entries.insert(path.clone(), entry);
        if let Some(old) = &old {
            self.forget_object(&path, old);
        }
        old
    }

    fn remove_entry(&mut self, path: &str) -> Option<Entry> {
        let old = self.entries.remove(path)?;
        self.forget_object(path, &old);
        Some(old)
    }

    fn forget_object(&mut self, path: &str, old: &Entry) {
        let Some(hash) = file_content_hash(old) else {
            return;
        };
        // The replacement may carry the same content; keep it in that case.
        if self.entries.get(path).and_then(file_content_hash) == Some(hash) {
            return;
        }
        if let Some(paths) = self.objects.get_mut(&hash) {
            paths.remove(path);
            if paths.is_empty() {
                self.objects.remove(&hash);
            }
        }
    }

    fn rebuild_objects(&mut self) {
        self.objects.clear();
        for (path, entry) in &self.entries {
            if let Some(hash) = file_content_hash(entry) {
                self.objects.entry(hash).or_default().insert(path.clone());
            }
        }
    }

    pub(crate) fn is_stale_restore(&self, remote: &Entry) -> bool {
        !self.entries.contains_key(&remote.path) && self.gc.covers_live(remote)
    }

    pub fn should_accept_remote(&self, remote: &Entry) -> bool {
        if !valid_sync_path(&remote.path) {
            tracing::warn!("skipping invalid remote path {:?}", remote.path);
            return false;
        }
        if should_ignore(
            &remote.path,
            remote.kind == EntryKind::Dir,
            &self.ignore_patterns,
        ) {
            return false;
        }
        if self.gc.covers_live(remote)
            || (remote.kind == EntryKind::Tombstone && self.is_version_gced(&remote.version))
        {
            return false;
        }
        // Require a winning directory before restoring any children below
        // a deleted or replaced parent, regardless of which side pulls first.
        if remote.kind != EntryKind::Tombstone && self.has_blocking_ancestor(remote) {
            return false;
        }
        self.entries
            .get(&remote.path)
            .map(|local| remote.version > local.version)
            .unwrap_or(true)
    }

    pub(crate) fn has_blocking_ancestor(&self, entry: &Entry) -> bool {
        let mut path = entry.path.as_str();
        while let Some((parent, _)) = path.rsplit_once('/') {
            path = parent;
            let Some(ancestor) = self.entries.get(parent) else {
                continue;
            };
            if ancestor.kind == EntryKind::Dir {
                continue;
            }
            // A negated rule can include a child whose parent directory
            // has no transferable entry. Only a newer live exception can
            // recreate such a parent, and never through a file or symlink.
            if ancestor.kind == EntryKind::Tombstone
                && entry.kind != EntryKind::Tombstone
                && entry.version > ancestor.version
                && should_ignore(parent, true, &self.ignore_patterns)
            {
                continue;
            }
            return true;
        }
        false
    }

    /// The local file to use as the basis for a delta transfer of `path`:
    /// whatever regular, non-empty file is there now. Its content is never
    /// trusted, only reused where its chunk hashes match the sender's.
    pub fn delta_basis(&self, path: &str) -> Option<PathBuf> {
        let abs = self.root.join(path);
        let meta = fs::symlink_metadata(&abs).ok()?;
        (meta.is_file() && meta.len() > 0).then_some(abs)
    }

    pub fn tmp_recv_path(&self, entry: &Entry) -> PathBuf {
        let id = NEXT_RECV_ID.fetch_add(1, AtomicOrdering::Relaxed);
        // Hash the entry path instead of embedding it verbatim: a long
        // remote path (or many nested components) would otherwise produce a
        // temp filename exceeding the filesystem's per-component length
        // limit (ENAMETOOLONG).
        let path_hash = blake3::hash(entry.path.as_bytes()).to_hex();
        self.root.join(STATE_DIR).join(format!(
            "recv-{}-{}-{}-{}",
            std::process::id(),
            id,
            entry.version.lamport,
            &path_hash[..16]
        ))
    }

    /// Apply a remote entry, returning every change it produced: the entry
    /// itself plus any descendant tombstones created when a file or symlink
    /// replaces a directory. Returns an empty vec if the entry was not accepted.
    /// Production callers batch via `apply_remote_entries`; this single-entry
    /// form is kept for tests.
    #[cfg(test)]
    pub fn apply_remote_entry(
        &mut self,
        remote: Entry,
        object_tmp_path: Option<&Path>,
    ) -> io::Result<Vec<Change>> {
        self.apply_remote_entries(vec![(remote, object_tmp_path.map(Path::to_path_buf))])
    }

    /// Apply a batch of remote entries in order, then update the trees and
    /// persist the index once. Equivalent to sequential `apply_remote_entry`
    /// calls but with one tree update and one save for the whole batch.
    /// On failure, finalize earlier successful entries before returning the
    /// error; later entries are not applied and their receive files are removed.
    pub fn apply_remote_entries(
        &mut self,
        batch: Vec<(Entry, Option<PathBuf>)>,
    ) -> io::Result<Vec<Change>> {
        let mut all_changes = Vec::new();
        let mut changed_paths = Vec::new();
        let mut failure = None;
        for (remote, tmp) in batch {
            if failure.is_none() {
                match self.apply_remote_entry_core(remote, tmp.as_deref(), &mut changed_paths) {
                    Ok(changes) => {
                        all_changes.extend(changes);
                        continue;
                    }
                    Err(err) => failure = Some(err),
                }
            }
            if let Some(tmp) = tmp {
                let _ = fs::remove_file(tmp);
            }
        }
        if !changed_paths.is_empty() {
            update_tree_snapshot(&mut self.tree, &self.entries, &changed_paths, |_| true);
            update_tree_snapshot(&mut self.live_tree, &self.entries, &changed_paths, |e| {
                e.kind != EntryKind::Tombstone
            });
            // The installs, deletes and renames above must reach disk
            // before the index records them; otherwise a crash can roll
            // the disk back while the index keeps the new version, and
            // the restart rescan would mint that stale content as a
            // newer local version that then wins everywhere.
            self.pending.index = true;
            self.pending
                .dirs
                .extend(dirty_dirs(&self.root, &changed_paths));
            // Also flush the inode holding a directory's own mode and owner.
            for change in &all_changes {
                if change.new.kind == EntryKind::Dir {
                    self.pending.dirs.insert(self.root.join(&change.path));
                }
            }
            self.persist_pending()?;
        }
        match failure {
            Some(err) => Err(err),
            None => Ok(all_changes),
        }
    }

    fn apply_remote_entry_core(
        &mut self,
        remote: Entry,
        object_tmp_path: Option<&Path>,
        changed_paths: &mut Vec<String>,
    ) -> io::Result<Vec<Change>> {
        if !valid_sync_path(&remote.path) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("invalid remote path {:?}", remote.path),
            ));
        }
        if !self.should_accept_remote(&remote) {
            if let Some(tmp) = object_tmp_path {
                let _ = fs::remove_file(tmp);
            }
            return Ok(Vec::new());
        }

        if remote.kind == EntryKind::File && object_tmp_path.is_none() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("missing tmp path for file {}", remote.path),
            ));
        }

        let parent = self.parent_state(&remote.path)?;
        if remote.kind == EntryKind::Tombstone {
            // With a missing or non-directory parent there is nothing of
            // ours at this path to delete; record the tombstone regardless.
            if matches!(parent, ParentState::Ready) {
                self.remove_for_tombstone(&remote)?;
            }
        } else {
            if matches!(parent, ParentState::Blocked) {
                // Never create or write through a symlink or file on disk.
                // The blocking path is unindexed or unscanned; the next scan
                // records it and the versions settle normally.
                tracing::warn!(
                    "skipping remote {} {}: a parent path is not a directory",
                    remote.kind.as_str(),
                    remote.path
                );
                if let Some(tmp) = object_tmp_path {
                    let _ = fs::remove_file(tmp);
                }
                return Ok(Vec::new());
            }
            self.create_parent_dirs(&remote.path)?;
            match remote.kind {
                EntryKind::File => {
                    self.install_remote_file(&remote, object_tmp_path.expect("checked above"))?;
                    // The installed file may carry the origin's mtime; never
                    // let a cached hash for the old file vouch for it.
                    self.scan_cache.forget(&remote.path);
                }
                EntryKind::Dir => self.install_remote_dir(&remote)?,
                EntryKind::Symlink => self.install_remote_symlink(&remote)?,
                EntryKind::Tombstone => unreachable!("handled above"),
            }
        }

        let path = remote.path.clone();
        self.lamport = self.lamport.max(remote.version.lamport);
        let old = self.set_entry(path.clone(), remote.clone());

        let mut extra_changes = Vec::new();
        if remote.kind != EntryKind::Dir {
            self.tombstone_child_descendants(&path, Some(&remote), &mut extra_changes);
        }

        changed_paths.push(path.clone());
        changed_paths.extend(extra_changes.iter().map(|c| c.path.clone()));

        let mut all_changes = vec![Change {
            path,
            old,
            new: remote,
        }];
        all_changes.extend(extra_changes);
        Ok(all_changes)
    }

    fn install_remote_file(&self, remote: &Entry, tmp_path: &Path) -> io::Result<()> {
        let dest = self.root.join(&remote.path);
        // Retain a handle before chown or a restrictive mode can prevent
        // reopening the file. Leave the old destination intact on failure.
        let staged = fs::File::options().write(true).open(tmp_path)?;
        // Set times, owner and mode on the private temp file, before it
        // becomes visible; rename preserves all three. Mode goes last: the
        // mtime needs a writable file and a chown clears setuid bits.
        if let Some(ms) = remote.meta.mtime_ms {
            staged.set_modified(crate::entries::ms_system_time(ms))?;
        }
        apply_owner(tmp_path, remote.meta.owner);
        set_mode(tmp_path, sanitize_remote_mode(remote.mode))?;
        staged.sync_all()?;
        self.clear_for_install(remote, true)?;
        fs::rename(tmp_path, &dest)?;
        Ok(())
    }

    fn install_remote_dir(&self, remote: &Entry) -> io::Result<()> {
        let dest = self.root.join(&remote.path);
        match fs::symlink_metadata(&dest) {
            Ok(metadata) if metadata.is_dir() => {}
            Ok(_) => {
                self.clear_for_install(remote, false)?;
                fs::create_dir(&dest)?;
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => fs::create_dir(&dest)?,
            Err(err) => return Err(err),
        }
        apply_owner(&dest, remote.meta.owner);
        set_mode(&dest, sanitize_remote_mode(remote.mode))
    }

    fn install_remote_symlink(&self, remote: &Entry) -> io::Result<()> {
        let dest = self.root.join(&remote.path);
        let target = remote.symlink_target.as_deref().ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("missing symlink target for {}", remote.path),
            )
        })?;
        validate_symlink_target(target)?;
        self.clear_for_install(remote, false)?;
        create_symlink(target, &dest)
    }

    /// Check each ancestor of `relative` on disk, without following links.
    fn parent_state(&self, relative: &str) -> io::Result<ParentState> {
        let mut current = self.root.clone();
        let mut components: Vec<&str> = relative.split('/').collect();
        components.pop();
        for component in components {
            current.push(component);
            match fs::symlink_metadata(&current) {
                Ok(metadata) if metadata.is_dir() => {}
                Ok(_) => return Ok(ParentState::Blocked),
                Err(err) if err.kind() == io::ErrorKind::NotFound => {
                    return Ok(ParentState::Missing);
                }
                Err(err) => return Err(err),
            }
        }
        Ok(ParentState::Ready)
    }

    /// `create_dir_all` for `relative`'s parents that refuses to traverse
    /// anything but real directories.
    fn create_parent_dirs(&self, relative: &str) -> io::Result<()> {
        let mut current = self.root.clone();
        let mut components: Vec<&str> = relative.split('/').collect();
        components.pop();
        for component in components {
            current.push(component);
            match fs::symlink_metadata(&current) {
                Ok(metadata) if metadata.is_dir() => continue,
                Ok(_) => {
                    return Err(io::Error::other(format!(
                        "{} is not a directory",
                        current.display()
                    )));
                }
                Err(err) if err.kind() == io::ErrorKind::NotFound => {}
                Err(err) => return Err(err),
            }
            match fs::create_dir(&current) {
                Ok(()) => {}
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    if !fs::symlink_metadata(&current)?.is_dir() {
                        return Err(io::Error::other(format!(
                            "{} is not a directory",
                            current.display()
                        )));
                    }
                }
                Err(err) => return Err(err),
            }
        }
        Ok(())
    }

    /// Whether what is on disk at `relative` is exactly what the index
    /// records, i.e. deleting or replacing it loses nothing that has not
    /// been synced. Untracked, ignored, or locally modified paths are not.
    fn disk_matches_index(
        &self,
        relative: &str,
        abs: &Path,
        metadata: &fs::Metadata,
    ) -> io::Result<bool> {
        let Some(indexed) = self.entries.get(relative) else {
            return Ok(false);
        };
        let file_type = metadata.file_type();
        if file_type.is_symlink() {
            let target = fs::read_link(abs)?;
            return Ok(indexed.kind == EntryKind::Symlink
                && indexed.symlink_target.as_deref().map(Path::new) == Some(target.as_path()));
        }
        if file_type.is_dir() {
            return Ok(indexed.kind == EntryKind::Dir);
        }
        if !file_type.is_file() || indexed.kind != EntryKind::File || indexed.size != metadata.len()
        {
            return Ok(false);
        }
        let hash = match self.scan_cache.lookup(relative, metadata) {
            Some(hash) => hash,
            None => crate::scan::hash_file(abs)?,
        };
        Ok(indexed.content_hash == Some(hash))
    }

    /// Make `relative` free for a remote entry to be installed, without
    /// losing local data: synced content is deleted, anything else (local
    /// edits not yet scanned, untracked or ignored files) is renamed aside
    /// to a conflict copy, which the next scan picks up and syncs. With
    /// `keep_synced_file`, a synced regular file is left for the caller to
    /// replace atomically by rename.
    fn clear_for_install(&self, remote: &Entry, keep_synced_file: bool) -> io::Result<()> {
        let relative = &remote.path;
        let abs = self.root.join(relative);
        let metadata = match fs::symlink_metadata(&abs) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err),
        };
        if metadata.is_dir() {
            return self.clear_directory(remote, &abs);
        }
        if self.disk_matches_index(relative, &abs, &metadata)? {
            if keep_synced_file && metadata.is_file() {
                return Ok(());
            }
            return fs::remove_file(&abs);
        }
        move_aside_as_conflict(&abs).map(|_| ())
    }

    /// Apply a remote deletion of `relative`, deleting only what the index
    /// proves is synced. A locally modified file is kept in place (the edit
    /// wins over the delete: the next scan records it as a new version);
    /// a directory keeps any untracked or ignored contents.
    fn remove_for_tombstone(&self, remote: &Entry) -> io::Result<()> {
        let relative = &remote.path;
        let abs = self.root.join(relative);
        let metadata = match fs::symlink_metadata(&abs) {
            Ok(metadata) => metadata,
            Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(err) => return Err(err),
        };
        if metadata.is_dir() {
            // Preserve newer indexed children in place. The post-pull
            // scan publishes any surviving parent directories.
            self.prune_indexed_tree(relative, &abs, &remote.version)?;
        } else if self.disk_matches_index(relative, &abs, &metadata)? {
            fs::remove_file(&abs)?;
        } else {
            tracing::warn!("remote deleted {relative}, keeping unsynced local changes");
        }
        Ok(())
    }

    /// The parent arrives before the peer's individual child tombstones.
    /// Resolve the subtree before removing a single file. Preserve the
    /// directory as a unit, including the context of a newer child edit.
    fn clear_directory(&self, remote: &Entry, abs: &Path) -> io::Result<()> {
        if self
            .live_descendants(&remote.path)
            .any(|child| child.version > remote.version)
        {
            return move_aside_as_conflict(abs).map(|_| ());
        }
        if !self.prune_indexed_tree(&remote.path, abs, &remote.version)? {
            move_aside_as_conflict(abs)?;
        }
        Ok(())
    }

    /// Delete the synced contents of directory `abs`, bottom-up, and the
    /// directory itself once empty. Returns whether the directory is gone.
    fn prune_indexed_tree(&self, relative: &str, abs: &Path, cutoff: &Version) -> io::Result<bool> {
        let newer = |path: &str| {
            self.entries
                .get(path)
                .is_some_and(|entry| entry.kind != EntryKind::Tombstone && &entry.version > cutoff)
        };
        let original =
            crate::scan::mode(&fs::symlink_metadata(abs)?).filter(|mode| mode & 0o700 != 0o700);
        if let Some(mode) = original {
            set_mode(abs, Some(mode | 0o700))?;
        }
        // Unindexed directories (including ignored parents of exceptions)
        // and locally replaced files are local data even when empty.
        let mut empty = self
            .entries
            .get(relative)
            .is_some_and(|entry| entry.kind == EntryKind::Dir && &entry.version <= cutoff);
        for child in fs::read_dir(abs)? {
            let child = child?;
            let child_abs = child.path();
            let Some(name) = child.file_name().to_str().map(str::to_string) else {
                empty = false;
                continue;
            };
            let child_relative = format!("{relative}/{name}");
            let metadata = fs::symlink_metadata(&child_abs)?;
            if metadata.is_dir() {
                if !self.prune_indexed_tree(&child_relative, &child_abs, cutoff)? {
                    empty = false;
                }
            } else if newer(&child_relative) {
                empty = false;
            } else if self.disk_matches_index(&child_relative, &child_abs, &metadata)? {
                fs::remove_file(&child_abs)?;
            } else {
                tracing::warn!("keeping unsynced {child_relative} in remotely deleted directory");
                empty = false;
            }
        }
        if empty {
            fs::remove_dir(abs)?;
        } else if original.is_some() {
            set_mode(abs, original)?;
        }
        Ok(empty)
    }

    #[cfg(test)]
    pub fn rescan(&mut self) -> io::Result<Vec<Change>> {
        let mut job = self.take_scan_job();
        match job.observe_full() {
            Ok(observation) => self.finish_scan(job, observation),
            Err(err) => {
                self.abort_scan(job);
                Err(err)
            }
        }
    }

    #[cfg(test)]
    pub fn apply_paths(&mut self, abs_paths: Vec<PathBuf>) -> io::Result<Vec<Change>> {
        let mut job = self.take_scan_job();
        match job.observe_paths(abs_paths) {
            Ok(observation) => self.finish_scan(job, observation),
            Err(err) => {
                self.abort_scan(job);
                Err(err)
            }
        }
    }

    /// Detach the scanner so the filesystem can be read without holding
    /// the state lock. Callers must not apply remote entries until the job
    /// is handed back (the daemon serializes both behind its reconcile
    /// gate), or a stale observation could overwrite a remote change.
    pub fn take_scan_job(&mut self) -> ScanJob {
        // A failed or cancelled job leaves the state unverified. Only a
        // complete observation can bring it back into service.
        let needs_full = !self.is_ready();
        self.scan_status = if needs_full {
            ScanStatus::Scanning
        } else {
            ScanStatus::Refreshing
        };
        ScanJob {
            needs_full,
            ignore_patterns: self.ignore_patterns.clone(),
            root: self.root.clone(),
            cache: std::mem::take(&mut self.scan_cache),
        }
    }

    pub fn abort_scan(&mut self, job: ScanJob) {
        self.scan_cache = job.cache;
        self.require_full_scan();
    }

    /// Apply an observation to the index, update the trees, and persist.
    pub fn finish_scan(
        &mut self,
        job: ScanJob,
        observation: ScanObservation,
    ) -> io::Result<Vec<Change>> {
        self.scan_cache = job.cache;
        let superseded = self.scan_status == ScanStatus::NeedsFull;
        // Any error below must also invalidate the prior snapshot.
        self.require_full_scan();
        let mut changes = Vec::new();
        match observation {
            ScanObservation::Full(live) => {
                // A vanished directory could hide an entire subtree. Never
                // turn missing observations into deletions or confirm them.
                if let Some(path) = live.unstable.first() {
                    return Err(unstable_path(path));
                }
                self.ignore_patterns = live.ignore_patterns;
                let missing: Vec<_> = self
                    .entries
                    .keys()
                    .filter(|path| !live.entries.contains_key(*path))
                    .cloned()
                    .collect();
                for (path, entry) in live.entries {
                    self.update_entry(&path, entry, &mut changes);
                }
                for path in missing {
                    let Some(old) = self.entries.get(&path) else {
                        continue;
                    };
                    if !valid_sync_path(&path)
                        || should_ignore(&path, old.kind == EntryKind::Dir, &self.ignore_patterns)
                    {
                        // Withdraw exclusions and legacy invalid names from
                        // the index without deleting their bytes anywhere.
                        self.remove_entry(&path);
                        self.pending.index = true;
                    } else if old.kind != EntryKind::Tombstone {
                        self.record_deletion(old.clone(), None, &mut changes);
                    }
                }
                self.tree = derive_tree(&self.entries);
                self.live_tree = derive_live_tree(&self.entries);
            }
            ScanObservation::Paths { roots, entries } => {
                // A directory event is a complete observation of that
                // subtree, including absent children of ignored parents.
                let mut missing = BTreeSet::new();
                for root in roots {
                    if !entries.contains_key(&root)
                        && self
                            .entries
                            .get(&root)
                            .is_some_and(|e| e.kind != EntryKind::Tombstone)
                    {
                        missing.insert(root.clone());
                    }
                    missing.extend(
                        self.live_descendants(&root)
                            .filter(|old| !entries.contains_key(&old.path))
                            .map(|old| old.path.clone()),
                    );
                }
                for (path, entry) in entries {
                    self.update_entry(&path, entry, &mut changes);
                }
                for path in missing {
                    if let Some(old) = self
                        .entries
                        .get(&path)
                        .filter(|e| e.kind != EntryKind::Tombstone)
                        .cloned()
                    {
                        self.record_deletion(old, None, &mut changes);
                    }
                }
                if !changes.is_empty() {
                    let changed_paths: Vec<String> =
                        changes.iter().map(|c| c.path.clone()).collect();
                    update_tree_snapshot(&mut self.tree, &self.entries, &changed_paths, |_| true);
                    update_tree_snapshot(&mut self.live_tree, &self.entries, &changed_paths, |e| {
                        e.kind != EntryKind::Tombstone
                    });
                }
            }
        }
        // Persist every scan's changes: an unsaved local version could be
        // re-issued after a crash with the same (lamport, origin) but
        // different content, which peers would then never accept.
        self.pending.index |= !changes.is_empty();
        self.persist_pending()?;
        // A later deferred event can invalidate an in-flight scan.
        if !superseded {
            self.scan_status = ScanStatus::Ready;
        }
        Ok(changes)
    }

    fn update_entry(&mut self, path: &str, live: Entry, changes: &mut Vec<Change>) {
        let existing = self.entries.get(path).cloned();
        if existing
            .as_ref()
            .is_some_and(|o| same_observed_state(o, &live))
        {
            return;
        }
        let replaces_dir_with_non_dir = existing
            .as_ref()
            .is_some_and(|old| old.kind == EntryKind::Dir)
            && live.kind != EntryKind::Dir;
        let mut new = live;
        new.version = self.next_version();
        self.set_entry(path.to_string(), new.clone());
        changes.push(Change {
            path: path.to_string(),
            old: existing,
            new,
        });
        if replaces_dir_with_non_dir {
            self.tombstone_child_descendants(path, None, changes);
        }
    }

    #[cfg(test)]
    pub(crate) fn seed_test_index(&mut self, entries: impl Iterator<Item = Entry>) {
        self.entries = entries.map(|e| (e.path.clone(), e)).collect();
        self.rebuild_objects();
        self.tree = derive_tree(&self.entries);
        self.live_tree = derive_live_tree(&self.entries);
    }

    pub(crate) fn live_descendants(&self, relative: &str) -> impl Iterator<Item = &Entry> {
        // In UTF-8 byte order '0' immediately follows '/'. These bounds
        // exclude the parent and adjacent names even in a large flat index.
        self.entries
            .range(format!("{relative}/")..format!("{relative}0"))
            .map(|(_, e)| e)
            .filter(|e| e.kind != EntryKind::Tombstone)
    }

    fn tombstone_child_descendants(
        &mut self,
        relative: &str,
        remote: Option<&Entry>,
        changes: &mut Vec<Change>,
    ) {
        let children: Vec<_> = self
            .live_descendants(relative)
            .filter(|child| {
                !remote.is_some_and(|parent| {
                    parent.kind == EntryKind::Tombstone && child.version > parent.version
                })
            })
            .cloned()
            .collect();
        for old in children {
            self.record_deletion(old, remote.map(|e| &e.version), changes);
        }
    }

    fn record_deletion(&mut self, old: Entry, parent: Option<&Version>, changes: &mut Vec<Change>) {
        // Inherit a remote removal's version. A new local Lamport tick
        // here could defeat the peer's explicit per-child versions.
        let version = parent.cloned().unwrap_or_else(|| self.next_version());
        let path = old.path.clone();
        let mut new = tombstone_entry(&path, &old, version);
        if parent.is_some() {
            // Do not depend on the receiver's previous mode for the same
            // inherited version on different replicas.
            new.mode = None;
        }
        self.set_entry(path.clone(), new.clone());
        changes.push(Change {
            path,
            old: Some(old),
            new,
        });
    }

    fn next_version(&mut self) -> Version {
        self.lamport += 1;
        Version {
            lamport: self.lamport,
            origin: self.origin.clone(),
        }
    }

    fn persist_pending(&mut self) -> io::Result<()> {
        if !self.pending.index && !self.pending.watermark {
            return Ok(());
        }

        sync_dirty_dirs(&self.root, &self.pending.dirs)?;
        let dir = self.root.join(STATE_DIR);
        let save = |name: &str, bytes: &[u8]| {
            write_atomic(&dir.join(name), bytes)
                .map_err(|err| io::Error::new(err.kind(), format!("cannot persist {name}: {err}")))
        };
        // Write the watermark before removing its tombstones from the
        // stored index. Startup can finish pruning after an interruption.
        if self.pending.watermark {
            let body = bincode::serialize(&self.gc).map_err(io::Error::other)?;
            save("gc-watermark.bin", &[GC_MAGIC, &body[..]].concat())?;
        }
        // A lower-clock incoming batch still needs its index save. Advance
        // this marker only after the clock and parent directory are synced.
        if self.lamport != self.persisted_lamport {
            save("lamport", &self.lamport.to_le_bytes())?;
            self.persisted_lamport = self.lamport;
        }
        if self.pending.index {
            let body = bincode::serialize(&self.entries).map_err(io::Error::other)?;
            save("entries.bin", &[INDEX_MAGIC, &body[..]].concat())?;
        }
        self.pending = PendingWrites::default();
        Ok(())
    }

    pub fn merge_gc_watermark(&mut self, incoming: &GcWatermark) -> io::Result<(bool, usize)> {
        let mut changed = false;
        for (origin, lamport) in incoming {
            let local = self.gc.watermark.entry(origin.clone()).or_insert(0);
            if *lamport > *local {
                *local = *lamport;
                changed = true;
            }
        }
        if changed {
            self.pending.watermark = true;
            self.lamport = self
                .lamport
                .max(incoming.values().copied().max().unwrap_or(0));
        }
        let pruned = self.prune_tombstones_covered_by_watermark();
        if pruned > 0 {
            self.lamport += 1;
            self.pending.index = true;
        }
        self.persist_pending()?;
        Ok((changed, pruned))
    }

    pub fn gc_tombstones_for_converged_root(&mut self) -> io::Result<usize> {
        // Replicas must acknowledge the deletion before pruning it. Only
        // the writer originates a watermark, then followers adopt it.
        if self.writer.is_some_and(|id| id.to_string() != self.origin) {
            return Ok(0);
        }
        let mut watermark = GcWatermark::new();
        for entry in self.entries.values() {
            if entry.kind != EntryKind::Tombstone {
                continue;
            }
            let lamport = watermark.entry(entry.version.origin.clone()).or_insert(0);
            *lamport = (*lamport).max(entry.version.lamport);
        }
        if watermark.is_empty() {
            return Ok(0);
        }
        Ok(self.merge_gc_watermark(&watermark)?.1)
    }

    fn is_version_gced(&self, version: &Version) -> bool {
        self.gc
            .watermark
            .get(&version.origin)
            .is_some_and(|lamport| version.lamport <= *lamport)
    }

    fn prune_tombstones_covered_by_watermark(&mut self) -> usize {
        let to_remove: Vec<String> = self
            .entries
            .iter()
            .filter(|(_, e)| e.kind == EntryKind::Tombstone && self.is_version_gced(&e.version))
            .map(|(k, _)| k.clone())
            .collect();
        let count = to_remove.len();
        if count > 0 {
            self.pending.watermark = true;
            for key in &to_remove {
                let entry = self.remove_entry(key).expect("selected indexed tombstone");
                if self.gc.deleted.get(key).is_none_or(|v| v < &entry.version) {
                    self.gc.deleted.insert(entry.path, entry.version);
                }
            }
            self.tree = derive_tree(&self.entries);
            self.live_tree = derive_live_tree(&self.entries);
        }
        count
    }
}

fn unstable_path(path: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::WouldBlock,
        format!("unstable path during scan: {path}"),
    )
}

impl ScanJob {
    pub fn observe_full(&mut self) -> io::Result<ScanObservation> {
        let live = scan_folder(&self.root, &mut self.cache)?;
        let mut seen = live.unstable.clone();
        seen.extend(live.entries.keys().cloned());
        self.cache.retain_paths(&seen);
        self.cache.save(&self.root.join(STATE_DIR));
        Ok(ScanObservation::Full(live))
    }

    pub fn observe_paths(&mut self, abs_paths: Vec<PathBuf>) -> io::Result<ScanObservation> {
        if self.needs_full {
            return self.observe_full();
        }
        let canonical_paths: Vec<PathBuf> = abs_paths
            .into_iter()
            .filter_map(|p| normalize_event_path(&p))
            .collect();

        if canonical_paths
            .iter()
            .any(|p| p == &self.root.join(IGNORE_FILE_NAME))
        {
            return self.observe_full();
        }

        let ignore_patterns = load_ignore_patterns(&self.root)?;
        if ignore_patterns != self.ignore_patterns {
            // A rule-file event may have been coalesced or lost.
            return self.observe_full();
        }
        let mut entries = BTreeMap::new();
        let mut roots = BTreeSet::new();
        let mut unstable = BTreeSet::new();
        let mut walk = crate::scan::ScanWalk {
            entries: &mut entries,
            unstable: &mut unstable,
            cache: &mut self.cache,
            skipped_non_utf8: 0,
        };
        for abs_path in canonical_paths {
            let relative = match relative_path(&self.root, &abs_path) {
                Ok(Some(r)) if !r.is_empty() && scannable_path(&r) => r,
                Ok(None) => {
                    walk.skipped_non_utf8 += 1;
                    continue;
                }
                _ => continue,
            };
            scan_event(
                &self.root,
                &abs_path,
                &relative,
                &ignore_patterns,
                &mut walk,
            )?;
            roots.insert(relative);
        }
        crate::scan::warn_skipped_non_utf8(walk.skipped_non_utf8);
        if let Some(path) = unstable.first() {
            return Err(unstable_path(path));
        }
        self.cache.save(&self.root.join(STATE_DIR));
        Ok(ScanObservation::Paths { roots, entries })
    }
}

fn file_content_hash(entry: &Entry) -> Option<[u8; 32]> {
    (entry.kind == EntryKind::File)
        .then_some(entry.content_hash)
        .flatten()
}

/// Rename `abs` to an unused sibling such as `notes.conflict-20261110-142501.txt`
/// and return the new path.
fn move_aside_as_conflict(abs: &Path) -> io::Result<PathBuf> {
    let name = abs
        .file_name()
        .map(|n| n.to_string_lossy().into_owned())
        .unwrap_or_default();
    // Keep the extension last so the copy still opens with the same app;
    // a leading dot (".bashrc") is part of the stem, not an extension.
    let (stem, ext) = match name.rfind('.') {
        Some(index) if index > 0 => (&name[..index], &name[index..]),
        _ => (name.as_str(), ""),
    };
    let stamp = conflict_timestamp();
    for attempt in 0..1000 {
        let suffix = if attempt == 0 {
            String::new()
        } else {
            format!("-{attempt}")
        };
        let candidate = abs.with_file_name(format!("{stem}.conflict-{stamp}{suffix}{ext}"));
        match fs::symlink_metadata(&candidate) {
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                fs::rename(abs, &candidate)?;
                tracing::warn!(
                    "kept unsynced local {} as {}",
                    abs.display(),
                    candidate.display()
                );
                return Ok(candidate);
            }
            Err(err) => return Err(err),
            Ok(_) => continue,
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        format!("no free conflict name for {}", abs.display()),
    ))
}

/// UTC `YYYYMMDD-HHMMSS` for conflict copy names.
fn conflict_timestamp() -> String {
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    let (days, rem) = (secs / 86_400, secs % 86_400);
    // Civil-from-days (Howard Hinnant), valid for all post-1970 dates.
    let z = days as i64 + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    format!(
        "{year:04}{month:02}{day:02}-{:02}{:02}{:02}",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Write `bytes` to `path` atomically and durably: write a uniquely named
/// sibling temp file, fsync it, rename it over the destination, then fsync
/// the directory. Readers never observe a truncated file, concurrent writers
/// (the daemon and a CLI command) never share a temp file, and a power loss
/// cannot leave an empty file behind the rename.
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    static NEXT_TMP_ID: AtomicU64 = AtomicU64::new(1);

    let file_name = path
        .file_name()
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "path has no file name"))?
        .to_string_lossy();
    let tmp = path.with_file_name(format!(
        ".{file_name}.{}-{}.tmp",
        std::process::id(),
        NEXT_TMP_ID.fetch_add(1, AtomicOrdering::Relaxed)
    ));
    let result = (|| {
        let mut file = fs::File::create(&tmp)?;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        fs::rename(&tmp, path)
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
        return result;
    }
    sync_parent_dir(path)
}

pub(crate) fn sync_parent_dir(path: &Path) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        sync_dir(if parent.as_os_str().is_empty() {
            Path::new(".")
        } else {
            parent
        })?;
    }
    Ok(())
}

#[cfg(unix)]
fn sync_dir(dir: &Path) -> io::Result<()> {
    use std::os::unix::fs::OpenOptionsExt;
    fs::File::options()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(dir)?
        .sync_all()
}

#[cfg(not(unix))]
fn sync_dir(_dir: &Path) -> io::Result<()> {
    Ok(())
}

fn sync_dirty_dirs(root: &Path, dirs: &BTreeSet<PathBuf>) -> io::Result<()> {
    // Parents precede descendants. A deletion or type change can remove a
    // whole subtree. Its surviving parent must still be synced, and we must
    // never walk down through a replacement symlink.
    let mut removed: Option<&Path> = None;
    for dir in dirs {
        if removed.is_some_and(|parent| dir.starts_with(parent)) {
            continue;
        }
        if dir != root {
            let gone = match fs::symlink_metadata(dir) {
                Ok(meta) => !meta.is_dir(),
                Err(err) if err.kind() == io::ErrorKind::NotFound => true,
                Err(err) => return Err(err),
            };
            if gone {
                removed = Some(dir);
                continue;
            }
        }
        sync_dir(dir).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("cannot sync directory {}: {err}", dir.display()),
            )
        })?;
    }
    Ok(())
}

/// Every directory under `root` whose contents a batch touching
/// `changed_paths` may have altered: each changed path's parent and all
/// ancestors up to `root` (installs and deletes dirty the parent, created
/// or removed subdirectories dirty theirs, and a conflict rename stays in
/// the same directory as its path). Fsyncing this set before the index is
/// saved means a crash cannot leave the index recording a version the
/// disk has rolled back.
fn dirty_dirs(root: &Path, changed_paths: &[String]) -> std::collections::BTreeSet<PathBuf> {
    let mut dirs = std::collections::BTreeSet::new();
    for path in changed_paths {
        let mut dir = root.to_path_buf();
        dirs.insert(dir.clone());
        let mut components: Vec<&str> = path.split('/').collect();
        components.pop();
        for component in components {
            if component.is_empty() {
                continue;
            }
            dir.push(component);
            dirs.insert(dir.clone());
        }
    }
    dirs
}

fn load_saved_entries(state_dir: &Path) -> io::Result<BTreeMap<String, Entry>> {
    let path = state_dir.join("entries.bin");
    let bytes = match fs::read(&path) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(BTreeMap::new()),
        Err(err) => return Err(err),
    };
    if let Some(body) = bytes.strip_prefix(INDEX_MAGIC) {
        return bincode::deserialize(body).map_err(|err| {
            io::Error::other(format!(
                "corrupt state index {}: {err} (deleting the file rebuilds it from disk, \
                 losing deletion history)",
                path.display()
            ))
        });
    }
    if let Ok(entries) = bincode::deserialize::<BTreeMap<String, EntryV5>>(&bytes) {
        return Ok(entries
            .into_iter()
            .map(|(path, entry)| (path, entry.into_entry()))
            .collect());
    }
    bincode::deserialize::<BTreeMap<String, LegacyEntry>>(&bytes)
        .map(|entries| {
            entries
                .into_iter()
                .map(|(path, entry)| (path, entry.into_entry()))
                .collect()
        })
        .map_err(|_| {
            io::Error::other(format!(
                "corrupt state index {}: refusing to start with an empty index \
                 (deleting the file rebuilds it from disk, losing deletion history)",
                path.display()
            ))
        })
}

pub fn load_stored_entries(root: &Path) -> io::Result<BTreeMap<String, Entry>> {
    load_saved_entries(&root.join(STATE_DIR))
}

fn cleanup_recv_files(state_dir: &Path) {
    let Ok(entries) = fs::read_dir(state_dir) else {
        return;
    };

    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        // `recv-*` are partial downloads; `.*.tmp` are `write_atomic`
        // temp files orphaned by a crash between write and rename.
        let stale_atomic_tmp = name.starts_with('.') && name.ends_with(".tmp");
        if !name.starts_with("recv-") && !stale_atomic_tmp {
            continue;
        }
        if let Err(err) = remove_path_if_exists(&entry.path()) {
            tracing::debug!(
                "failed to remove stale receive file {:?}: {}",
                entry.path(),
                err
            );
        }
    }
}

fn load_saved_lamport(state_dir: &Path) -> io::Result<u64> {
    match fs::read(state_dir.join("lamport")) {
        Ok(bytes) => bytes
            .try_into()
            .map(u64::from_le_bytes)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "corrupt lamport clock")),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(0),
        Err(err) => Err(err),
    }
}

fn load_gc_state(state_dir: &Path) -> io::Result<GcState> {
    let bytes = match fs::read(state_dir.join("gc-watermark.bin")) {
        Ok(bytes) => bytes,
        Err(err) if err.kind() == io::ErrorKind::NotFound => return Ok(GcState::default()),
        Err(err) => return Err(err),
    };
    if let Some(body) = bytes.strip_prefix(GC_MAGIC) {
        bincode::deserialize(body)
    } else {
        bincode::deserialize(&bytes).map(|watermark| GcState {
            watermark,
            ..GcState::default()
        })
    }
    .map_err(|err| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("corrupt GC watermark: {err}"),
        )
    })
}

fn remove_path_if_exists(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_dir() => remove_dir_all_writable(path),
        Ok(_) => fs::remove_file(path),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(err) => Err(err),
    }
}

#[cfg(unix)]
fn remove_dir_all_writable(path: &Path) -> io::Result<()> {
    make_dir_tree_writable(path)?;
    fs::remove_dir_all(path)
}

#[cfg(not(unix))]
fn remove_dir_all_writable(path: &Path) -> io::Result<()> {
    fs::remove_dir_all(path)
}

#[cfg(unix)]
fn make_dir_tree_writable(path: &Path) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;

    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_dir() {
        return Ok(());
    }
    set_mode(path, Some(metadata.permissions().mode() | 0o700))?;
    for child in fs::read_dir(path)? {
        let child = child?;
        let child_path = child.path();
        let child_metadata = fs::symlink_metadata(&child_path)?;
        if child_metadata.is_dir() {
            make_dir_tree_writable(&child_path)?;
        }
    }
    Ok(())
}

#[cfg(unix)]
fn set_mode(path: &Path, mode: Option<u32>) -> io::Result<()> {
    let Some(mode) = mode else {
        return Ok(());
    };
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(path, fs::Permissions::from_mode(mode))
}

#[cfg(not(unix))]
fn set_mode(_path: &Path, _mode: Option<u32>) -> io::Result<()> {
    Ok(())
}

/// `chown` without following symlinks. A refusal disables ownership
/// tracking for this process instead of failing the install: an owner we
/// cannot apply must not be observed back as a local change.
#[cfg(unix)]
fn apply_owner(path: &Path, owner: Option<(u32, u32)>) {
    let Some((uid, gid)) = owner else { return };
    if !crate::entries::owner_tracking() {
        return;
    }
    if let Err(err) = std::os::unix::fs::lchown(path, Some(uid), Some(gid)) {
        crate::entries::disable_owner_tracking(&format!(
            "chown {} to {uid}:{gid} failed: {err}",
            path.display()
        ));
    }
}

#[cfg(not(unix))]
fn apply_owner(_path: &Path, _owner: Option<(u32, u32)>) {}

#[cfg(unix)]
fn create_symlink(target: &str, dest: &Path) -> io::Result<()> {
    std::os::unix::fs::symlink(target, dest)
}

#[cfg(not(unix))]
fn create_symlink(_target: &str, _dest: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "symlink replication is not supported on this platform",
    ))
}

/// Strip the setuid/setgid bits from a mode received from a peer before it is
/// applied locally. Even within the trusted-member model, replicating these
/// bits would let a member's data plant setuid/setgid files on every peer; the
/// ordinary permission bits are preserved.
fn sanitize_remote_mode(mode: Option<u32>) -> Option<u32> {
    mode.map(|m| m & !0o6000)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn records_create_update_delete_as_versions() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a.txt");
        fs::write(&file, "one").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let initial_hash = state.root_hash();
        let initial_live_hash = state.live_root_hash();

        fs::write(&file, "two").unwrap();
        let changes = state.rescan().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].verb(), "file update");
        assert_eq!(changes[0].new.version.lamport, 2);
        assert_ne!(state.root_hash(), initial_hash);
        assert_ne!(state.live_root_hash(), initial_live_hash);

        fs::remove_file(&file).unwrap();
        let changes = state.rescan().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].verb(), "delete");
        assert_eq!(changes[0].new.kind, EntryKind::Tombstone);
        assert_eq!(changes[0].new.version.lamport, 3);
        assert_ne!(state.root_hash(), initial_hash);
    }

    #[test]
    fn corrupt_entries_file_is_a_hard_error() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "one").unwrap();
        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        drop(state);

        let entries_path = tmp.path().join(".lil").join("entries.bin");
        fs::write(&entries_path, b"\xff\xff\xff").unwrap();

        let err = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string());
        assert!(err.is_err());
        assert!(err.unwrap_err().to_string().contains("corrupt state index"));
    }

    #[test]
    fn corrupt_clock_watermark_and_writer_are_not_silently_reset() {
        for name in ["lamport", "gc-watermark.bin", WRITER_FILE] {
            let tmp = tempfile::tempdir().unwrap();
            let root = tmp.path();
            fs::create_dir(root.join(STATE_DIR)).unwrap();
            fs::write(root.join(STATE_DIR).join(name), [0xff]).unwrap();
            let err = FolderState::load_index(root.to_owned(), "a".into()).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn writer_pin_needs_a_verified_checkpoint_and_a_durable_file() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_owned();
        let writer = NodeId::from_bytes([7; 32]);
        let mut state = FolderState::load_index(root.clone(), "replica".into()).unwrap();
        let checkpoint = state.live_root_hash();
        assert!(state.set_writer(writer, checkpoint).is_err());
        state.rescan().unwrap();
        let pin = root.join(STATE_DIR).join(WRITER_FILE);
        fs::create_dir(&pin).unwrap();
        assert!(state.set_writer(writer, checkpoint).is_err());
        assert!(state.writer().is_none());
        assert!(FolderState::load_index(root.clone(), "replica".into()).is_err());
        fs::remove_dir(&pin).unwrap();
        fs::write(pin, "invalid").unwrap();
        assert!(FolderState::load_index(root, "replica".into()).is_err());
    }

    #[test]
    fn failed_clock_save_blocks_index_and_retries_on_unchanged_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        let mut state = FolderState::new(root.to_owned(), "a".into()).unwrap();
        let dir = root.join(STATE_DIR);
        let clock = dir.join("lamport");
        fs::create_dir(&clock).unwrap();
        fs::write(root.join("file"), b"edit").unwrap();
        let err = state.rescan().unwrap_err();
        assert!(err.to_string().contains("lamport"));
        assert!(!state.is_ready());
        assert!(!dir.join("entries.bin").exists());
        let version = state.entry("file").unwrap().version;
        fs::remove_dir(&clock).unwrap();
        assert!(state.rescan().unwrap().is_empty());
        assert!(state.is_ready());
        assert_eq!(load_saved_lamport(&dir).unwrap(), version.lamport);
        let restarted = FolderState::new(root.to_owned(), "a".into()).unwrap();
        assert_eq!(restarted.entry("file").unwrap().version, version);
    }

    #[test]
    fn failed_watermark_keeps_stored_tombstone_until_retry() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(root.join("file"), b"v1").unwrap();
        let mut state = FolderState::new(root.to_owned(), "a".into()).unwrap();
        fs::remove_file(root.join("file")).unwrap();
        state.rescan().unwrap();
        let deletion = state.entry("file").unwrap();
        let watermark = root.join(STATE_DIR).join("gc-watermark.bin");
        fs::create_dir(&watermark).unwrap();
        let err = state.gc_tombstones_for_converged_root().unwrap_err();
        assert!(err.to_string().contains("gc-watermark.bin"));
        assert!(!state.is_ready());
        assert_eq!(load_stored_entries(root).unwrap()["file"], deletion);
        fs::remove_dir(&watermark).unwrap();
        assert!(state.rescan().unwrap().is_empty());
        assert!(state.is_ready());
        assert!(load_stored_entries(root).unwrap().is_empty());
        let restarted = FolderState::new(root.to_owned(), "a".into()).unwrap();
        assert_eq!(restarted.gc_watermark()["a"], deletion.version.lamport);
        assert!(!restarted.should_accept_remote(&deletion));
    }

    #[cfg(unix)]
    #[test]
    fn missing_sync_root_is_an_error_but_removed_children_are_skipped() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("volume");
        let dirs = dirty_dirs(&root, &["removed/nested/file".to_string()]);
        assert_eq!(
            sync_dirty_dirs(&root, &dirs).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        fs::create_dir(&root).unwrap();
        sync_dirty_dirs(&root, &dirs).unwrap();
        std::os::unix::fs::symlink("removed", root.join("removed")).unwrap();
        sync_dirty_dirs(&root, &dirs).unwrap();
        assert!(sync_parent_dir(&root.join("removed/child")).is_err());
    }

    #[test]
    fn lamport_clock_never_falls_below_loaded_entry_versions() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a.txt");
        fs::write(&file, "one").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let max_before = state
            .entries
            .values()
            .map(|e| e.version.lamport)
            .max()
            .unwrap();
        drop(state);

        fs::remove_file(tmp.path().join(".lil").join("lamport")).unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(&file, "two").unwrap();
        let changes = state.rescan().unwrap();
        assert_eq!(changes.len(), 1);
        assert!(changes[0].new.version.lamport > max_before);
    }

    #[test]
    fn tombstones_survive_a_gc_watermark_at_or_above_the_clock() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("a.txt");
        fs::write(&file, "one").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        // Poison the watermark: a peer claims node-a's tombstones are GC'd
        // up to a lamport far above node-a's current clock.
        let mut incoming = GcWatermark::new();
        incoming.insert("node-a".to_string(), state.lamport() + 50);
        let poisoned_watermark = state.lamport() + 50;
        state.merge_gc_watermark(&incoming).unwrap();

        // A deletion must still produce a tombstone that outranks the
        // watermark; otherwise it is pruned locally, rejected by peers,
        // and the deletion silently never propagates.
        fs::remove_file(&file).unwrap();
        let changes = state.rescan().unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].new.kind, EntryKind::Tombstone);
        assert!(changes[0].new.version.lamport > poisoned_watermark);
        assert!(
            state
                .entries
                .get("a.txt")
                .is_some_and(|e| e.kind == EntryKind::Tombstone),
            "tombstone must not be instantly pruned by the watermark"
        );

        // The same invariant must hold across a restart with the poisoned
        // watermark already on disk.
        drop(state);
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("b.txt"), "two").unwrap();
        let changes = state.rescan().unwrap();
        let created = changes.iter().find(|c| c.path == "b.txt").unwrap();
        assert!(created.new.version.lamport > poisoned_watermark);
    }

    #[test]
    fn derives_child_nodes_for_directories() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("src")).unwrap();
        let mut file = fs::File::create(tmp.path().join("src/main.rs")).unwrap();
        writeln!(file, "fn main() {{}}").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        let root = state.tree().nodes.get("").unwrap();
        assert!(root.entries.contains_key("src"));
        assert!(root.children.contains_key("src"));
        assert!(state.tree().nodes.contains_key("src"));
        assert_ne!(state.root_hash(), [0; 32]);
    }

    #[test]
    fn incremental_trees_retain_empty_directories() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let directory = tmp.path().join("empty");
        fs::create_dir(&directory).unwrap();
        state.apply_paths(vec![directory.clone()]).unwrap();
        assert_eq!(state.root_hash(), derive_tree(&state.entries).root_hash);
        assert_eq!(
            state.live_root_hash(),
            derive_live_tree(&state.entries).root_hash
        );
        assert!(state.tree.nodes.contains_key("empty"));
        assert!(state.live_tree.nodes.contains_key("empty"));

        let child = directory.join("child.txt");
        fs::write(&child, "content").unwrap();
        state.apply_paths(vec![child.clone()]).unwrap();
        fs::remove_file(&child).unwrap();
        state.apply_paths(vec![child]).unwrap();
        assert_eq!(state.root_hash(), derive_tree(&state.entries).root_hash);
        assert_eq!(
            state.live_root_hash(),
            derive_live_tree(&state.entries).root_hash
        );
        assert!(state.live_tree.nodes.contains_key("empty"));
    }

    #[test]
    fn remote_empty_directory_root_survives_full_rescan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "empty".to_string(),
            kind: EntryKind::Dir,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: crate::scan::mode(&fs::metadata(tmp.path()).unwrap()),
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };
        state.apply_remote_entry(remote, None).unwrap();
        let before = (state.root_hash(), state.live_root_hash());
        assert!(state.rescan().unwrap().is_empty());
        assert_eq!(before, (state.root_hash(), state.live_root_hash()));
    }

    #[test]
    fn scan_ignores_state_and_os_metadata_paths() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join(".lil")).unwrap();
        fs::write(tmp.path().join(".lil/private.key"), "secret").unwrap();
        fs::write(tmp.path().join(".DS_Store"), "metadata").unwrap();
        fs::write(tmp.path().join("Thumbs.db"), "metadata").unwrap();
        fs::write(tmp.path().join("Desktop.ini"), "metadata").unwrap();
        fs::write(tmp.path().join("._file.txt"), "metadata").unwrap();
        fs::create_dir(tmp.path().join("lost+found")).unwrap();
        fs::write(tmp.path().join("lost+found/orphan"), "metadata").unwrap();
        fs::create_dir(tmp.path().join(".Spotlight-V100")).unwrap();
        fs::write(tmp.path().join(".Spotlight-V100/store"), "metadata").unwrap();
        fs::write(tmp.path().join("keep.txt"), "keep").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        assert!(state.entries.contains_key("keep.txt"));
        assert!(!state.entries.contains_key(".lil"));
        assert!(!state.entries.contains_key(".DS_Store"));
        assert!(!state.entries.contains_key("Thumbs.db"));
        assert!(!state.entries.contains_key("Desktop.ini"));
        assert!(!state.entries.contains_key("._file.txt"));
        assert!(
            !state
                .entries
                .keys()
                .any(|path| path.starts_with("lost+found"))
        );
        assert!(
            !state
                .entries
                .keys()
                .any(|path| path.starts_with(".Spotlight-V100"))
        );
    }

    #[cfg(unix)]
    #[test]
    fn full_and_incremental_manifests_agree_on_exceptions_and_invalid_names() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(
            root.join(".nolil"),
            "build/\n!build/keep.txt\n/root-only\n!/.lil/private.key\n",
        )
        .unwrap();
        let mut state = FolderState::new(root.to_owned(), "a".into()).unwrap();
        for path in ["build", "root-only", "nested/root-only", r"bad\dir"] {
            fs::create_dir_all(root.join(path)).unwrap();
        }
        for path in [
            "build/keep.txt",
            "build/drop.txt",
            "root-only/child",
            "nested/root-only/child",
            "nested/build",
            r"bad\dir/item",
            r"bad\name",
            ".lil/private.key",
        ] {
            fs::write(root.join(path), path).unwrap();
        }
        let events = [
            "build",
            "root-only/child",
            "nested/root-only/child",
            "nested/build",
            r"bad\name",
            r"bad\dir/item",
            ".lil/private.key",
        ];
        state
            .apply_paths(events.map(|path| root.join(path)).to_vec())
            .unwrap();
        let expected = [
            ".nolil",
            "build/keep.txt",
            "nested",
            "nested/build",
            "nested/root-only",
            "nested/root-only/child",
        ];
        let stored = load_stored_entries(root).unwrap();
        assert_eq!(
            stored.keys().map(String::as_str).collect::<Vec<_>>(),
            expected
        );
        assert!(stored.values().all(|e| e.kind != EntryKind::Tombstone));
        let hashes = (state.root_hash(), state.live_root_hash());
        assert!(state.rescan().unwrap().is_empty());
        assert_eq!(state.entries, stored);
        assert_eq!(hashes, (state.root_hash(), state.live_root_hash()));
        assert!(!state.should_accept_remote(&remote_entry(r"bad\name", EntryKind::File, 99)));
        assert!(!state.should_accept_remote(&remote_entry("build/drop.txt", EntryKind::File, 99)));
        assert!(!state.should_accept_remote(&remote_entry("other/build", EntryKind::Dir, 99)));
        assert!(state.should_accept_remote(&remote_entry("other/build", EntryKind::File, 99)));
        fs::remove_file(root.join("build/keep.txt")).unwrap();
        state.apply_paths(vec![root.join("build")]).unwrap();
        assert_eq!(
            state.entry("build/keep.txt").unwrap().kind,
            EntryKind::Tombstone
        );
        assert!(state.rescan().unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn startup_withdraws_a_legacy_invalid_name_without_sending_a_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let path = r"legacy\name";
        let root = tmp.path().to_owned();
        fs::write(root.join(path), "local").unwrap();
        let mut state = FolderState::new(root.clone(), "node-a".into()).unwrap();
        state.set_entry(path.into(), remote_entry(path, EntryKind::File, 7));
        state.pending.index = true;
        state.persist_pending().unwrap();
        assert!(load_stored_entries(&root).unwrap().contains_key(path));
        let mut restarted = FolderState::load_index(root.clone(), "node-a".into()).unwrap();
        assert!(restarted.rescan().unwrap().is_empty());
        assert!(load_stored_entries(&root).unwrap().is_empty());
        assert_eq!(fs::read(root.join(path)).unwrap(), b"local");
    }

    #[test]
    fn missed_ignore_file_event_invalidates_the_incremental_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::write(root.join("old"), "excluded").unwrap();
        let mut state = FolderState::new(root.to_owned(), "node-a".into()).unwrap();
        fs::write(root.join(".nolil"), "old\n").unwrap();
        fs::write(root.join("other"), "included").unwrap();
        state.apply_paths(vec![root.join("other")]).unwrap();
        assert!(state.entry("old").is_none());
        assert!(!state.should_accept_remote(&remote_entry("old", EntryKind::File, 100)));
        assert_eq!(state.entry("other").unwrap().kind, EntryKind::File);
        assert!(state.rescan().unwrap().is_empty());
    }

    #[test]
    fn scan_respects_nolil_patterns() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(
            tmp.path().join(".nolil"),
            "ignored.txt\nlogs/\n*.tmp\n/sub/exact.txt\n",
        )
        .unwrap();
        fs::write(tmp.path().join("ignored.txt"), "ignored").unwrap();
        fs::write(tmp.path().join("keep.txt"), "keep").unwrap();
        fs::write(tmp.path().join("note.tmp"), "tmp").unwrap();
        fs::create_dir(tmp.path().join("logs")).unwrap();
        fs::write(tmp.path().join("logs/a.txt"), "log").unwrap();
        fs::create_dir(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub/exact.txt"), "exact").unwrap();
        fs::write(tmp.path().join("sub/keep.txt"), "keep").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        assert!(state.entries.contains_key(".nolil"));
        assert!(state.entries.contains_key("keep.txt"));
        assert!(state.entries.contains_key("sub"));
        assert!(state.entries.contains_key("sub/keep.txt"));
        assert!(!state.entries.contains_key("ignored.txt"));
        assert!(!state.entries.contains_key("note.tmp"));
        assert!(!state.entries.contains_key("logs"));
        assert!(!state.entries.contains_key("logs/a.txt"));
        assert!(!state.entries.contains_key("sub/exact.txt"));
    }

    #[cfg(unix)]
    #[test]
    fn scans_symlinks_without_following_them() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("target.txt"), "target").unwrap();
        std::os::unix::fs::symlink("target.txt", tmp.path().join("link.txt")).unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let link = state.entry("link.txt").unwrap();

        assert_eq!(link.kind, EntryKind::Symlink);
        assert_eq!(link.symlink_target.as_deref(), Some("target.txt"));
        assert_eq!(link.content_hash, None);
        assert_eq!(link.size, 0);
    }

    #[test]
    fn v5_index_is_migrated_and_rewritten_with_magic() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join(".lil");
        fs::create_dir_all(&state_dir).unwrap();
        #[derive(serde::Serialize)]
        struct V5 {
            path: String,
            kind: EntryKind,
            content_hash: Option<[u8; 32]>,
            symlink_target: Option<String>,
            size: u64,
            mode: Option<u32>,
            version: Version,
        }
        let mut old = BTreeMap::new();
        old.insert(
            "a.txt".to_string(),
            V5 {
                path: "a.txt".into(),
                kind: EntryKind::Tombstone,
                content_hash: None,
                symlink_target: None,
                size: 0,
                mode: None,
                version: Version {
                    lamport: 7,
                    origin: "node-z".into(),
                },
            },
        );
        fs::write(
            state_dir.join("entries.bin"),
            bincode::serialize(&old).unwrap(),
        )
        .unwrap();
        let loaded = load_saved_entries(&state_dir).unwrap();
        assert_eq!(loaded["a.txt"].version.lamport, 7);
        assert_eq!(loaded["a.txt"].meta, crate::entries::FileMeta::default());

        let mut current = BTreeMap::new();
        current.insert("a.txt".to_string(), loaded["a.txt"].clone());
        let body = bincode::serialize(&current).unwrap();
        fs::write(
            state_dir.join("entries.bin"),
            [INDEX_MAGIC, &body[..]].concat(),
        )
        .unwrap();
        assert_eq!(load_saved_entries(&state_dir).unwrap(), current);
    }

    #[test]
    fn owners_only_differ_when_both_are_known() {
        use crate::entries::FileMeta;
        let a = FileMeta {
            owner: Some((999, 999)),
            mtime_ms: Some(1),
        };
        let b = FileMeta {
            owner: Some((0, 0)),
            mtime_ms: Some(2),
        };
        let unknown = FileMeta {
            owner: None,
            mtime_ms: None,
        };
        assert!(!a.same_owner(&b));
        assert!(a.same_owner(&unknown) && unknown.same_owner(&b));
        assert!(a.same_owner(&FileMeta {
            owner: Some((999, 999)),
            mtime_ms: None
        }));
    }

    #[test]
    fn batch_apply_matches_sequential_applies() {
        let remote_entries = || {
            vec![
                Entry {
                    path: "docs".to_string(),
                    kind: EntryKind::Dir,
                    content_hash: None,
                    symlink_target: None,
                    size: 0,
                    mode: None,
                    meta: crate::entries::FileMeta::default(),
                    version: Version {
                        lamport: 10,
                        origin: "node-b".to_string(),
                    },
                },
                Entry {
                    path: "sub/a.txt".to_string(),
                    kind: EntryKind::Tombstone,
                    content_hash: None,
                    symlink_target: None,
                    size: 0,
                    mode: None,
                    meta: crate::entries::FileMeta::default(),
                    version: Version {
                        lamport: 11,
                        origin: "node-b".to_string(),
                    },
                },
            ]
        };

        let make_folder = || {
            let tmp = tempfile::tempdir().unwrap();
            fs::create_dir(tmp.path().join("sub")).unwrap();
            fs::write(tmp.path().join("sub/a.txt"), "local").unwrap();
            // mtime is part of the entry hash; pin it so both folders match.
            fs::File::options()
                .write(true)
                .open(tmp.path().join("sub/a.txt"))
                .unwrap()
                .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000))
                .unwrap();
            let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
            (tmp, state)
        };

        let (_tmp_a, mut sequential) = make_folder();
        let (_tmp_b, mut batched) = make_folder();
        assert_eq!(sequential.root_hash(), batched.root_hash());

        for entry in remote_entries() {
            sequential.apply_remote_entry(entry, None).unwrap();
        }
        let batch = remote_entries().into_iter().map(|e| (e, None)).collect();
        batched.apply_remote_entries(batch).unwrap();

        assert_eq!(sequential.entries, batched.entries);
        assert_eq!(sequential.root_hash(), batched.root_hash());
        assert_eq!(sequential.live_root_hash(), batched.live_root_hash());
    }

    #[test]
    fn batch_failure_persists_successful_entries_and_updates_trees() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "local").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let mut deleted = state.entry("a.txt").unwrap();
        deleted.kind = EntryKind::Tombstone;
        deleted.content_hash = None;
        deleted.version = Version {
            lamport: 10,
            origin: "node-b".to_string(),
        };
        let remote_file = |path: &str, lamport| Entry {
            path: path.to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(b"remote").as_bytes()),
            symlink_target: None,
            size: 6,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport,
                origin: "node-b".to_string(),
            },
        };
        // A file entry whose download is missing fails; the entry after it
        // must not be applied and its receive file must be cleaned up.
        let failed = remote_file("failed.txt", 11);
        let later = remote_file("later.txt", 12);
        let received = state.tmp_recv_path(&later);
        fs::write(&received, "remote").unwrap();
        assert!(
            state
                .apply_remote_entries(vec![
                    (deleted.clone(), None),
                    (failed, None),
                    (later, Some(received.clone())),
                ])
                .is_err()
        );

        assert!(!tmp.path().join("later.txt").exists());
        assert!(state.entry("later.txt").is_none());
        assert!(!tmp.path().join("a.txt").exists());
        assert!(!received.exists());
        assert_eq!(state.entry("a.txt"), Some(deleted.clone()));
        assert_eq!(state.root_hash(), derive_tree(&state.entries).root_hash);
        assert_eq!(
            state.live_root_hash(),
            derive_live_tree(&state.entries).root_hash
        );
        assert_eq!(
            load_saved_entries(&tmp.path().join(STATE_DIR)).unwrap(),
            state.entries
        );
        assert_eq!(
            load_saved_lamport(&tmp.path().join(STATE_DIR)).unwrap(),
            state.lamport
        );
        assert!(state.apply_remote_entry(deleted, None).unwrap().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn applies_higher_version_remote_symlink() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "link.txt".to_string(),
            kind: EntryKind::Symlink,
            content_hash: None,
            symlink_target: Some("target.txt".to_string()),
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let change = state.apply_remote_entry(remote, None).unwrap().remove(0);

        assert_eq!(change.verb(), "symlink new");
        assert_eq!(
            fs::read_link(tmp.path().join("link.txt")).unwrap(),
            PathBuf::from("target.txt")
        );
        assert_eq!(state.entry("link.txt").unwrap().version.lamport, 10);
    }

    #[cfg(unix)]
    #[test]
    fn strips_setuid_setgid_from_remote_file_mode() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let bytes = b"payload\n";
        let remote = Entry {
            path: "tool".to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(bytes).as_bytes()),
            symlink_target: None,
            size: bytes.len() as u64,
            mode: Some(0o6755),
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let tmp_path = state.tmp_recv_path(&remote);
        fs::write(&tmp_path, bytes).unwrap();
        state.apply_remote_entry(remote, Some(&tmp_path)).unwrap();

        let mode = fs::symlink_metadata(tmp.path().join("tool"))
            .unwrap()
            .permissions()
            .mode();
        assert_eq!(mode & 0o6000, 0, "setuid/setgid bits must be stripped");
        assert_eq!(mode & 0o777, 0o755, "permission bits must be preserved");
    }

    #[cfg(unix)]
    #[test]
    fn installs_read_only_remote_file_with_mode_and_mtime() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let bytes = b"secret\n";
        let mtime_ms = 1_600_000_000_123;
        let remote = Entry {
            path: "secret.txt".to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(bytes).as_bytes()),
            symlink_target: None,
            size: bytes.len() as u64,
            mode: Some(0o400),
            meta: crate::entries::FileMeta {
                owner: None,
                mtime_ms: Some(mtime_ms),
            },
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let tmp_path = state.tmp_recv_path(&remote);
        fs::write(&tmp_path, bytes).unwrap();
        state.apply_remote_entry(remote, Some(&tmp_path)).unwrap();

        let meta = fs::symlink_metadata(tmp.path().join("secret.txt")).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o400);
        assert_eq!(
            crate::entries::system_time_ms(meta.modified().unwrap()),
            Some(mtime_ms)
        );
    }

    #[cfg(unix)]
    #[test]
    fn applies_remote_directory_mode() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("remote-dir")).unwrap();
        fs::set_permissions(
            tmp.path().join("remote-dir"),
            fs::Permissions::from_mode(0o775),
        )
        .unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "remote-dir".to_string(),
            kind: EntryKind::Dir,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: Some(0o40755),
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        state.apply_remote_entry(remote, None).unwrap();

        let metadata = fs::symlink_metadata(tmp.path().join("remote-dir")).unwrap();
        assert_eq!(metadata.permissions().mode() & 0o777, 0o755);
        assert!(state.rescan().unwrap().is_empty());
        assert_eq!(state.entry("remote-dir").unwrap().version.lamport, 10);
    }

    #[cfg(unix)]
    #[test]
    fn applies_remote_tombstone_to_read_only_directory_tree() {
        use std::os::unix::fs::PermissionsExt;

        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join("remote-dir");
        let child = dir.join("child");
        fs::create_dir_all(&child).unwrap();
        fs::write(child.join("file.txt"), "content").unwrap();
        fs::set_permissions(&child, fs::Permissions::from_mode(0o555)).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o555)).unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "remote-dir".to_string(),
            kind: EntryKind::Tombstone,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let change = state.apply_remote_entry(remote, None).unwrap().remove(0);

        assert_eq!(change.verb(), "delete");
        assert!(!dir.exists());
        assert_eq!(
            state.entry("remote-dir").unwrap().kind,
            EntryKind::Tombstone
        );
        assert_eq!(
            state.entry("remote-dir/child").unwrap().kind,
            EntryKind::Tombstone
        );
        assert_eq!(
            state.entry("remote-dir/child/file.txt").unwrap().kind,
            EntryKind::Tombstone
        );
    }

    #[cfg(unix)]
    #[test]
    fn rejects_remote_symlink_targets_that_escape() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "link.txt".to_string(),
            kind: EntryKind::Symlink,
            content_hash: None,
            symlink_target: Some("../outside.txt".to_string()),
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let err = state.apply_remote_entry(remote, None).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!tmp.path().join("link.txt").exists());
    }

    #[test]
    fn nolil_negation_reincludes_path() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(".nolil"), "*.tmp\n!keep.tmp\n").unwrap();
        fs::write(tmp.path().join("drop.tmp"), "drop").unwrap();
        fs::write(tmp.path().join("keep.tmp"), "keep").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        assert!(!state.entries.contains_key("drop.tmp"));
        assert!(state.entries.contains_key("keep.tmp"));
    }

    #[test]
    fn newly_ignored_path_leaves_the_index_but_remains_on_disk() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("keep.txt"), "keep").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert!(state.entries.contains_key("keep.txt"));

        fs::write(tmp.path().join(".nolil"), "keep.txt\n").unwrap();
        let changes = state.rescan().unwrap();

        assert!(changes.iter().any(|c| c.path == ".nolil"));
        assert!(!changes.iter().any(|c| c.path == "keep.txt"));
        assert!(
            !load_stored_entries(tmp.path())
                .unwrap()
                .contains_key("keep.txt")
        );
        assert!(
            state
                .object_file(*blake3::hash(b"keep").as_bytes())
                .is_none()
        );
        assert_eq!(fs::read(tmp.path().join("keep.txt")).unwrap(), b"keep");
        assert!(!state.should_accept_remote(&remote_entry("keep.txt", EntryKind::Tombstone, 100)));
    }

    #[test]
    fn applies_higher_version_remote_file() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let bytes = b"remote\n";
        let remote = Entry {
            path: "remote.txt".to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(bytes).as_bytes()),
            symlink_target: None,
            size: bytes.len() as u64,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let tmp_path = state.tmp_recv_path(&remote);
        fs::write(&tmp_path, bytes).unwrap();
        let change = state
            .apply_remote_entry(remote, Some(&tmp_path))
            .unwrap()
            .remove(0);

        assert_eq!(change.verb(), "file new");
        assert_eq!(fs::read(tmp.path().join("remote.txt")).unwrap(), bytes);
        assert_eq!(state.entry("remote.txt").unwrap().version.lamport, 10);
        assert_eq!(state.lamport(), 10);
    }

    #[test]
    fn receive_temp_paths_are_unique_per_attempt() {
        let tmp = tempfile::tempdir().unwrap();
        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let entry = Entry {
            path: "large.zip".to_string(),
            kind: EntryKind::File,
            content_hash: Some([1; 32]),
            symlink_target: None,
            size: 100,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        assert_ne!(state.tmp_recv_path(&entry), state.tmp_recv_path(&entry));
    }

    #[test]
    fn object_file_uses_indexed_size_when_live_file_changes() {
        let tmp = tempfile::tempdir().unwrap();
        let file = tmp.path().join("large.zip");
        fs::write(&file, "old").unwrap();
        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let entry = state.entry("large.zip").unwrap();
        let hash = entry.content_hash.unwrap();

        fs::write(&file, "old plus more bytes").unwrap();

        let (path, size) = state.object_file(hash).unwrap();
        assert_eq!(path, fs::canonicalize(&file).unwrap());
        assert_eq!(size, entry.size);
        assert_ne!(fs::metadata(path).unwrap().len(), size);
    }

    #[test]
    fn remote_file_replaces_local_directory_and_tombstones_children() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub/a.txt"), "local").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let bytes = b"remote file\n";
        let remote = Entry {
            path: "sub".to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(bytes).as_bytes()),
            symlink_target: None,
            size: bytes.len() as u64,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let tmp_path = state.tmp_recv_path(&remote);
        fs::write(&tmp_path, bytes).unwrap();
        let changes = state.apply_remote_entry(remote, Some(&tmp_path)).unwrap();

        // The descendant tombstone must be reported alongside the file entry,
        // not silently dropped.
        assert!(
            changes
                .iter()
                .any(|c| c.path == "sub" && c.new.kind == EntryKind::File)
        );
        assert!(
            changes
                .iter()
                .any(|c| c.path == "sub/a.txt" && c.new.kind == EntryKind::Tombstone)
        );
        assert_eq!(fs::read(tmp.path().join("sub")).unwrap(), bytes);
        assert_eq!(state.entry("sub").unwrap().kind, EntryKind::File);
        assert_eq!(state.entry("sub/a.txt").unwrap().kind, EntryKind::Tombstone);
    }

    #[test]
    fn remote_directory_replaces_local_file() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("sub"), "local").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "sub".to_string(),
            kind: EntryKind::Dir,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        state.apply_remote_entry(remote, None).unwrap();

        assert!(tmp.path().join("sub").is_dir());
        assert_eq!(state.entry("sub").unwrap().kind, EntryKind::Dir);
    }

    #[test]
    fn rejects_remote_paths_outside_sync_root() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let bytes = b"remote\n";
        let remote = Entry {
            path: "../outside.txt".to_string(),
            kind: EntryKind::File,
            content_hash: Some(*blake3::hash(bytes).as_bytes()),
            symlink_target: None,
            size: bytes.len() as u64,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };
        let tmp_path = tmp.path().join(".lil").join("recv-path-test");
        fs::write(&tmp_path, bytes).unwrap();

        assert!(!state.should_accept_remote(&remote));
        let err = state
            .apply_remote_entry(remote, Some(&tmp_path))
            .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
        assert!(!tmp.path().join("..").join("outside.txt").exists());
    }

    #[test]
    fn rejects_remote_paths_inside_state_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: ".lil/private.key".to_string(),
            kind: EntryKind::Tombstone,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        assert!(!state.should_accept_remote(&remote));
        let err = state.apply_remote_entry(remote, None).unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::InvalidInput);
    }

    #[test]
    fn rejects_absolute_and_malformed_remote_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        for path in [
            "/tmp/outside.txt",
            "sub//file.txt",
            "sub/./file.txt",
            r"sub\file.txt",
        ] {
            let remote = Entry {
                path: path.to_string(),
                kind: EntryKind::Tombstone,
                content_hash: None,
                symlink_target: None,
                size: 0,
                mode: None,
                meta: crate::entries::FileMeta::default(),
                version: Version {
                    lamport: 10,
                    origin: "node-b".to_string(),
                },
            };

            assert!(!state.should_accept_remote(&remote));
        }
    }

    #[test]
    fn applies_higher_version_remote_tombstone() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("gone.txt"), "local").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let remote = Entry {
            path: "gone.txt".to_string(),
            kind: EntryKind::Tombstone,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport: 10,
                origin: "node-b".to_string(),
            },
        };

        let change = state.apply_remote_entry(remote, None).unwrap().remove(0);

        assert_eq!(change.verb(), "delete");
        assert!(!tmp.path().join("gone.txt").exists());
        assert_eq!(state.entry("gone.txt").unwrap().kind, EntryKind::Tombstone);
    }

    #[test]
    fn apply_paths_handles_create_modify_delete() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let empty_hash = state.root_hash();

        let file = tmp.path().join("a.txt");
        fs::write(&file, "hello").unwrap();
        let changes = state.apply_paths(vec![file.clone()]).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].verb(), "file new");
        assert_ne!(state.root_hash(), empty_hash);

        fs::write(&file, "world").unwrap();
        let changes = state.apply_paths(vec![file.clone()]).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].verb(), "file update");

        fs::remove_file(&file).unwrap();
        let changes = state.apply_paths(vec![file]).unwrap();
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0].verb(), "delete");
        assert_eq!(changes[0].new.kind, EntryKind::Tombstone);
    }

    #[test]
    fn apply_paths_tombstones_dir_descendants_on_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let sub = tmp.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("a.txt"), "a").unwrap();
        fs::write(sub.join("b.txt"), "b").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(
            state.entries.get("sub/a.txt").unwrap().kind,
            EntryKind::File
        );

        fs::remove_dir_all(&sub).unwrap();
        let changes = state.apply_paths(vec![sub]).unwrap();
        assert!(changes.len() >= 3); // sub, sub/a.txt, sub/b.txt
        for c in &changes {
            assert_eq!(c.new.kind, EntryKind::Tombstone);
        }
    }

    #[test]
    fn apply_paths_scans_new_directory_contents() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        let sub = tmp.path().join("sub");
        fs::create_dir(&sub).unwrap();
        fs::write(sub.join("c.txt"), "c").unwrap();

        let changes = state.apply_paths(vec![sub]).unwrap();
        let paths: Vec<&str> = changes.iter().map(|c| c.path.as_str()).collect();
        assert!(paths.contains(&"sub"));
        assert!(paths.contains(&"sub/c.txt"));
    }

    #[test]
    fn apply_paths_tombstones_children_when_file_replaces_directory() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub/a.txt"), "local").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        fs::remove_dir_all(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub"), "replacement").unwrap();
        let changes = state.apply_paths(vec![tmp.path().join("sub")]).unwrap();

        assert!(
            changes
                .iter()
                .any(|c| c.path == "sub" && c.new.kind == EntryKind::File)
        );
        assert!(
            changes
                .iter()
                .any(|c| c.path == "sub/a.txt" && c.new.kind == EntryKind::Tombstone)
        );
        assert_eq!(state.entry("sub/a.txt").unwrap().kind, EntryKind::Tombstone);
    }

    #[test]
    fn apply_paths_falls_back_to_rescan_when_nolil_changes() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("keep.txt"), "keep").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        let nolil = tmp.path().join(".nolil");
        fs::write(&nolil, "keep.txt\n").unwrap();
        let changes = state.apply_paths(vec![nolil]).unwrap();

        assert!(changes.iter().any(|c| c.path == ".nolil"));
        assert!(!state.entries.contains_key("keep.txt"));
        assert_eq!(fs::read(tmp.path().join("keep.txt")).unwrap(), b"keep");
    }

    #[test]
    fn incremental_tree_matches_full_rebuild() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub/a.txt"), "initial").unwrap();
        fs::write(tmp.path().join("b.txt"), "b").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        fs::write(tmp.path().join("sub/a.txt"), "modified").unwrap();
        state
            .apply_paths(vec![tmp.path().join("sub/a.txt")])
            .unwrap();
        let incremental_root = state.root_hash();
        let incremental_live = state.live_root_hash();

        let further_changes = state.rescan().unwrap();
        assert!(
            further_changes.is_empty(),
            "rescan found unexpected changes after apply_paths"
        );
        assert_eq!(state.root_hash(), incremental_root);
        assert_eq!(state.live_root_hash(), incremental_live);

        fs::remove_file(tmp.path().join("b.txt")).unwrap();
        state.apply_paths(vec![tmp.path().join("b.txt")]).unwrap();
        let after_delete_root = state.root_hash();
        let after_delete_live = state.live_root_hash();

        let further_changes = state.rescan().unwrap();
        assert!(
            further_changes.is_empty(),
            "rescan found unexpected changes after delete"
        );
        assert_eq!(state.root_hash(), after_delete_root);
        assert_eq!(state.live_root_hash(), after_delete_live);
    }

    #[test]
    fn tombstone_survives_restart_and_converged_gc_clears_it() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "hello").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(state.entry("a.txt").unwrap().kind, EntryKind::File);

        fs::remove_file(tmp.path().join("a.txt")).unwrap();
        state.apply_paths(vec![tmp.path().join("a.txt")]).unwrap();
        assert_eq!(state.entry("a.txt").unwrap().kind, EntryKind::Tombstone);

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(state.entry("a.txt").unwrap().kind, EntryKind::Tombstone);

        assert_eq!(state.gc_tombstones_for_converged_root().unwrap(), 1);
        assert!(state.entry("a.txt").is_none());
    }

    #[test]
    fn startup_rescan_persists_offline_changes() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "one").unwrap();

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(state.entry("a.txt").unwrap().version.lamport, 1);
        drop(state);

        fs::write(tmp.path().join("a.txt"), "two").unwrap();
        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let offline_version = state.entry("a.txt").unwrap().version;
        assert_eq!(offline_version.lamport, 2);
        drop(state);

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(state.entry("a.txt").unwrap().version, offline_version);
    }

    #[test]
    fn gc_watermark_survives_restart_and_rejects_stale_versions() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "hello").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::remove_file(tmp.path().join("a.txt")).unwrap();
        state.apply_paths(vec![tmp.path().join("a.txt")]).unwrap();
        let tombstone = state.entry("a.txt").unwrap();
        let tombstone_version = tombstone.version.clone();

        assert_eq!(state.gc_tombstones_for_converged_root().unwrap(), 1);
        assert!(state.entry("a.txt").is_none());
        assert_eq!(
            state.gc_watermark().get("node-a").copied(),
            Some(tombstone_version.lamport)
        );

        let state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert!(state.entry("a.txt").is_none());
        assert!(!state.should_accept_remote(&tombstone));
    }

    #[test]
    fn gc_history_is_path_specific_and_survives_watermark_merge_and_restart() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_owned();
        let mut state = FolderState::new(root.clone(), "node-a".into()).unwrap();
        let deleted = remote_entry("gone", EntryKind::Tombstone, 10);
        state.apply_remote_entry(deleted.clone(), None).unwrap();
        let watermark = GcWatermark::from([("node-b".into(), 10)]);
        assert_eq!(state.merge_gc_watermark(&watermark).unwrap(), (true, 1));
        drop(state);
        let mut state = FolderState::new(root.clone(), "node-a".into()).unwrap();
        for path in ["gone", "gone/sub/old"] {
            for v in [1, 10] {
                let (entry, tmp_file) = remote_file(&state, path, b"stale", v);
                assert!(
                    state
                        .apply_remote_entry(entry, Some(&tmp_file))
                        .unwrap()
                        .is_empty()
                );
                assert!(!tmp_file.exists());
                assert!(!root.join(path).exists());
            }
        }
        for (path, version) in [("gone-other", 1), ("gone", 11)] {
            let (entry, tmp_file) = remote_file(&state, path, b"live", version);
            state
                .apply_remote_entry(entry.clone(), Some(&tmp_file))
                .unwrap();
            assert_eq!(fs::read(root.join(path)).unwrap(), b"live");
            assert_eq!(load_stored_entries(&root).unwrap()[path], entry);
        }
    }

    #[test]
    fn legacy_gc_migrates_without_fabricating_history_and_corruption_fails_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_owned();
        fs::create_dir(root.join(STATE_DIR)).unwrap();
        let path = root.join(STATE_DIR).join("gc-watermark.bin");
        let watermark = GcWatermark::from([("node-b".into(), 10)]);
        fs::write(&path, bincode::serialize(&watermark).unwrap()).unwrap();
        let mut state = FolderState::new(root.clone(), "a".into()).unwrap();
        assert_eq!(state.gc_watermark(), &watermark);
        assert!(state.should_accept_remote(&remote_entry("old", EntryKind::Dir, 1)));
        state
            .apply_remote_entry(remote_entry("gone", EntryKind::Tombstone, 11), None)
            .unwrap();
        state.gc_tombstones_for_converged_root().unwrap();
        assert!(fs::read(&path).unwrap().starts_with(GC_MAGIC));
        fs::write(path, GC_MAGIC).unwrap();
        assert_eq!(
            FolderState::load_index(root, "a".into())
                .unwrap_err()
                .kind(),
            io::ErrorKind::InvalidData
        );
    }

    #[test]
    fn descendants_exclude_neighbors_and_existing_tombstones() {
        let dir = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(dir.path().to_owned(), "here".into()).unwrap();
        let names = ["a", "a.", "a/1", "a/gone", "a/é/🥝", "a0", "a0/1", "ab/1"];
        state.seed_test_index(names.into_iter().map(|path| {
            remote_entry(
                path,
                if path == "a/gone" {
                    EntryKind::Tombstone
                } else {
                    EntryKind::File
                },
                1,
            )
        }));
        let under = |path| {
            state
                .live_descendants(path)
                .map(|e| e.path.clone())
                .collect::<Vec<_>>()
        };
        assert_eq!(under("a"), ["a/1", "a/é/🥝"]);
        assert_eq!(under("a/é"), ["a/é/🥝"]);
        assert!(under("a/1").is_empty());
        let mut changes = vec![];
        state.tombstone_child_descendants("a", None, &mut changes);
        assert_eq!(changes.len(), 2);
        assert_eq!(state.entry("a/gone").unwrap().version.lamport, 1);
        for untouched in ["a", "a.", "a0", "a0/1", "ab/1"] {
            assert_eq!(state.entry(untouched).unwrap().kind, EntryKind::File);
        }
    }

    #[test]
    fn incremental_maps_match_full_derivation_after_mixed_batches() {
        let mut entries = BTreeMap::new();
        let mut tree = derive_tree(&entries);
        let mut live = derive_live_tree(&entries);
        let paths = [
            "a",
            "a/child",
            "a/child/deep",
            "a/child/peer",
            "a0",
            "a0/x",
            "implicit/一/ü",
            "empty",
        ];
        let mut seed = 71u32;
        for round in 0..160 {
            let mut changed = Vec::new();
            for _ in 0..1 + round % 5 {
                seed = seed.wrapping_mul(1664525).wrapping_add(1013904223);
                let path = paths[(seed >> 29) as usize];
                let kind = match seed % 5 {
                    0 => None,
                    1 => Some(EntryKind::Tombstone),
                    2 => Some(EntryKind::Dir),
                    3 => Some(EntryKind::File),
                    _ => Some(EntryKind::Symlink),
                };
                if let Some(kind) = kind {
                    entries.insert(path.to_owned(), remote_entry(path, kind, round + 1));
                } else {
                    entries.remove(path);
                }
                changed.push(path.to_owned());
            }
            update_tree_snapshot(&mut tree, &entries, &changed, |_| true);
            update_tree_snapshot(&mut live, &entries, &changed, |e| {
                e.kind != EntryKind::Tombstone
            });
            for (actual, expected) in [
                (&tree, derive_tree(&entries)),
                (&live, derive_live_tree(&entries)),
            ] {
                assert_eq!(actual.root_hash, expected.root_hash, "round {round}");
                assert_eq!(actual.nodes, expected.nodes, "round {round}");
            }
        }
    }

    #[test]
    #[ignore = "run with scripts/profile-edits.py on Linux"]
    fn profile_incremental_persistence() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let aged = std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_700_000_000);
        for i in 0u32..1024 {
            let path = root.join(format!("d{:02}/f{i:04}", i / 32));
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(&path, i.to_le_bytes()).unwrap();
            fs::File::open(path).unwrap().set_modified(aged).unwrap();
        }
        let mut state = FolderState::new(root.to_owned(), "profile".into()).unwrap();
        let file = root.join("d00/f0000");
        for i in 1u32..=20 {
            fs::write(&file, i.to_le_bytes()).unwrap();
            fs::File::open(&file).unwrap().set_modified(aged).unwrap();
            eprintln!("PROFILE_EDIT");
            let start = std::time::Instant::now();
            assert_eq!(state.apply_paths(vec![file.clone()]).unwrap().len(), 1);
            let elapsed = start.elapsed();
            eprintln!("PROFILE_NOOP");
            assert!(state.apply_paths(vec![file.clone()]).unwrap().is_empty());
            eprintln!("PROFILE_REMOTE");
            let entry = remote_entry(&format!("received-{i:02}"), EntryKind::Dir, u64::from(i));
            assert_eq!(state.apply_remote_entry(entry, None).unwrap().len(), 1);
            eprintln!("PROFILE_END");
            eprintln!("edit_us={}", elapsed.as_micros());
        }
        let persisted = FolderState::load_index(root.to_owned(), "profile".into()).unwrap();
        assert_eq!(persisted.root_hash(), state.root_hash());
        assert_eq!(persisted.live_root_hash(), state.live_root_hash());
        assert_eq!(fs::read(file).unwrap(), 20u32.to_le_bytes());
    }

    fn remote_entry(path: &str, kind: EntryKind, lamport: u64) -> Entry {
        Entry {
            path: path.to_string(),
            kind,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: Version {
                lamport,
                origin: "node-b".to_string(),
            },
        }
    }

    /// A remote file entry plus its downloaded receive file.
    fn remote_file(
        state: &FolderState,
        path: &str,
        bytes: &[u8],
        lamport: u64,
    ) -> (Entry, PathBuf) {
        let mut entry = remote_entry(path, EntryKind::File, lamport);
        entry.content_hash = Some(*blake3::hash(bytes).as_bytes());
        entry.size = bytes.len() as u64;
        let received = state.tmp_recv_path(&entry);
        fs::write(&received, bytes).unwrap();
        (entry, received)
    }

    fn conflict_copies(dir: &Path, stem: &str) -> Vec<PathBuf> {
        let mut found: Vec<PathBuf> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().path())
            .filter(|p| {
                p.file_name()
                    .unwrap()
                    .to_string_lossy()
                    .starts_with(&format!("{stem}.conflict-"))
            })
            .collect();
        found.sort();
        found
    }

    #[test]
    fn remote_update_preserves_unscanned_local_edit_as_conflict_copy() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("notes.txt"), "synced").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        // Edited locally, but the watcher has not delivered the event yet.
        fs::write(tmp.path().join("notes.txt"), "local edit").unwrap();

        let (entry, received) = remote_file(&state, "notes.txt", b"remote", 10);
        state.apply_remote_entry(entry, Some(&received)).unwrap();

        assert_eq!(fs::read(tmp.path().join("notes.txt")).unwrap(), b"remote");
        let copies = conflict_copies(tmp.path(), "notes");
        assert_eq!(copies.len(), 1);
        assert!(copies[0].to_string_lossy().ends_with(".txt"));
        assert_eq!(fs::read(&copies[0]).unwrap(), b"local edit");

        // The conflict copy is ordinary content: the next scan syncs it.
        let changes = state.rescan().unwrap();
        assert!(
            changes
                .iter()
                .any(|c| c.path.starts_with("notes.conflict-"))
        );
    }

    #[test]
    fn remote_update_of_synced_file_makes_no_conflict_copy() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("notes.txt"), "synced").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        let (entry, received) = remote_file(&state, "notes.txt", b"remote", 10);
        state.apply_remote_entry(entry, Some(&received)).unwrap();

        assert_eq!(fs::read(tmp.path().join("notes.txt")).unwrap(), b"remote");
        assert!(conflict_copies(tmp.path(), "notes").is_empty());
    }

    #[test]
    fn remote_file_over_untracked_local_file_keeps_it_as_conflict_copy() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("new.txt"), "created locally").unwrap();

        let (entry, received) = remote_file(&state, "new.txt", b"remote", 10);
        state.apply_remote_entry(entry, Some(&received)).unwrap();

        assert_eq!(fs::read(tmp.path().join("new.txt")).unwrap(), b"remote");
        let copies = conflict_copies(tmp.path(), "new");
        assert_eq!(fs::read(&copies[0]).unwrap(), b"created locally");
    }

    #[test]
    fn remote_directory_delete_keeps_ignored_and_unscanned_files() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join(".nolil"), "*.log\n").unwrap();
        fs::create_dir_all(tmp.path().join("dir/sub")).unwrap();
        fs::write(tmp.path().join("dir/synced.txt"), "synced").unwrap();
        fs::write(tmp.path().join("dir/sub/synced.txt"), "synced").unwrap();
        fs::write(tmp.path().join("dir/sub/build.log"), "ignored").unwrap();
        fs::create_dir(tmp.path().join("dir/sub/empty.log")).unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("dir/unscanned.txt"), "new").unwrap();

        state
            .apply_remote_entry(remote_entry("dir", EntryKind::Tombstone, 10), None)
            .unwrap();

        assert!(!tmp.path().join("dir/synced.txt").exists());
        assert!(!tmp.path().join("dir/sub/synced.txt").exists());
        assert!(tmp.path().join("dir/sub/empty.log").is_dir());
        assert_eq!(
            fs::read(tmp.path().join("dir/sub/build.log")).unwrap(),
            b"ignored"
        );
        assert_eq!(
            fs::read(tmp.path().join("dir/unscanned.txt")).unwrap(),
            b"new"
        );
        assert_eq!(state.entry("dir").unwrap().kind, EntryKind::Tombstone);
        assert_eq!(
            state.entry("dir/synced.txt").unwrap().kind,
            EntryKind::Tombstone
        );
    }

    #[test]
    fn remote_delete_of_locally_modified_file_keeps_the_edit() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "synced").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("a.txt"), "local edit").unwrap();

        state
            .apply_remote_entry(remote_entry("a.txt", EntryKind::Tombstone, 10), None)
            .unwrap();
        assert_eq!(fs::read(tmp.path().join("a.txt")).unwrap(), b"local edit");

        // The edit wins over the delete as a newer version.
        let changes = state.rescan().unwrap();
        let revived = changes.iter().find(|c| c.path == "a.txt").unwrap();
        assert_eq!(revived.new.kind, EntryKind::File);
        assert!(revived.new.version.lamport > 10);
    }

    #[test]
    fn remote_file_over_directory_with_unsynced_content_moves_directory_aside() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("sub")).unwrap();
        fs::write(tmp.path().join("sub/a.txt"), "synced").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("sub/b.txt"), "unscanned").unwrap();

        let (entry, received) = remote_file(&state, "sub", b"remote", 10);
        state.apply_remote_entry(entry, Some(&received)).unwrap();

        assert_eq!(fs::read(tmp.path().join("sub")).unwrap(), b"remote");
        let copies = conflict_copies(tmp.path(), "sub");
        assert_eq!(copies.len(), 1);
        assert_eq!(fs::read(copies[0].join("b.txt")).unwrap(), b"unscanned");
        assert!(!copies[0].join("a.txt").exists());
    }

    #[cfg(unix)]
    #[test]
    fn remote_entries_never_write_through_symlinked_parents() {
        let tmp = tempfile::tempdir().unwrap();
        fs::create_dir(tmp.path().join("real")).unwrap();
        std::os::unix::fs::symlink("real", tmp.path().join("link")).unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        assert_eq!(state.entry("link").unwrap().kind, EntryKind::Symlink);

        // Indexed symlink parent: rejected outright.
        let (entry, received) = remote_file(&state, "link/f.txt", b"remote", 10);
        assert!(!state.should_accept_remote(&entry));
        assert!(
            state
                .apply_remote_entry(entry, Some(&received))
                .unwrap()
                .is_empty()
        );
        assert!(!tmp.path().join("real/f.txt").exists());
        assert!(!received.exists());

        // Unindexed symlink parent on disk: skipped, not followed.
        std::os::unix::fs::symlink("real", tmp.path().join("fresh")).unwrap();
        let (entry, received) = remote_file(&state, "fresh/f.txt", b"remote", 11);
        assert!(
            state
                .apply_remote_entry(entry, Some(&received))
                .unwrap()
                .is_empty()
        );
        assert!(!tmp.path().join("real/f.txt").exists());

        // Tombstones under a symlink are recorded but delete nothing.
        fs::write(tmp.path().join("real/keep.txt"), "keep").unwrap();
        state
            .apply_remote_entry(
                remote_entry("fresh/keep.txt", EntryKind::Tombstone, 12),
                None,
            )
            .unwrap();
        assert!(tmp.path().join("real/keep.txt").exists());
    }

    #[cfg(unix)]
    #[test]
    fn rejects_remote_symlink_into_state_dir() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        for target in [".lil", ".lil/private.key", "sub/.lil"] {
            let mut entry = remote_entry("state", EntryKind::Symlink, 10);
            entry.symlink_target = Some(target.to_string());
            let err = state.apply_remote_entry(entry, None).unwrap_err();
            assert_eq!(err.kind(), io::ErrorKind::InvalidInput, "{target}");
        }
        assert!(fs::symlink_metadata(tmp.path().join("state")).is_err());
    }

    #[test]
    fn object_index_tracks_entry_changes() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("a.txt"), "same").unwrap();
        fs::write(tmp.path().join("b.txt"), "same").unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let hash = *blake3::hash(b"same").as_bytes();
        assert!(state.object_file(hash).is_some());

        fs::remove_file(tmp.path().join("a.txt")).unwrap();
        state.rescan().unwrap();
        let (path, _) = state.object_file(hash).unwrap();
        assert!(path.ends_with("b.txt"));

        fs::write(tmp.path().join("b.txt"), "different").unwrap();
        state.rescan().unwrap();
        assert!(state.object_file(hash).is_none());
        assert!(
            state
                .object_file(*blake3::hash(b"different").as_bytes())
                .is_some()
        );
    }

    #[test]
    fn incomplete_full_scan_does_not_delete_unobserved_descendants() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path();
        fs::create_dir(root.join("dir")).unwrap();
        fs::write(root.join("dir/child"), "keep").unwrap();
        let mut state = FolderState::new(root.to_owned(), "node-a".to_string()).unwrap();
        let original = state.entries.clone();
        let job = state.take_scan_job();
        let partial = ScanObservation::Full(crate::scan::ScanResult {
            ignore_patterns: Vec::new(),
            entries: BTreeMap::new(),
            unstable: BTreeSet::from(["dir".to_string()]),
        });
        let err = state.finish_scan(job, partial).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::WouldBlock);
        assert_eq!(state.entries, original);
        assert_eq!(load_stored_entries(root).unwrap(), original);
        assert!(state.rescan().unwrap().is_empty());
    }

    #[test]
    fn scan_with_detached_job_matches_inline_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        fs::write(tmp.path().join("a.txt"), "a").unwrap();

        let mut job = state.take_scan_job();
        let observation = job.observe_full().unwrap();
        let changes = state.finish_scan(job, observation).unwrap();
        assert_eq!(changes.len(), 1);
        // Persisted immediately, so a crash cannot re-issue the version.
        assert_eq!(
            load_saved_entries(&tmp.path().join(STATE_DIR)).unwrap(),
            state.entries
        );
        assert_eq!(
            load_saved_lamport(&tmp.path().join(STATE_DIR)).unwrap(),
            state.lamport
        );
        assert!(state.rescan().unwrap().is_empty());
    }

    #[test]
    fn loaded_roots_are_ineligible_until_a_complete_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().to_path_buf();
        fs::write(root.join("a.txt"), "original").unwrap();
        let state = FolderState::new(root.clone(), "node-a".to_string()).unwrap();
        let saved_root = state.root_hash();
        assert_ne!(saved_root, [0; 32]);
        drop(state);

        // The loaded state is only a baseline for the initial scan.
        fs::write(root.join("a.txt"), "changed while down").unwrap();
        fs::write(root.join("b.txt"), "new while down").unwrap();
        let mut state = FolderState::load_index(root.clone(), "node-a".to_string()).unwrap();
        assert!(!state.is_ready());
        assert_eq!(state.root_hash(), saved_root);
        assert!(state.entries.contains_key("a.txt"));
        assert!(!state.entries.contains_key("b.txt"));

        // The scan then picks both changes up.
        let changes = state.rescan().unwrap();
        assert_eq!(changes.len(), 2);
        assert_ne!(state.root_hash(), saved_root);
        assert!(state.entries.contains_key("b.txt"));
        assert!(state.is_ready());
    }

    #[test]
    fn only_a_healthy_refresh_may_serve_the_previous_snapshot() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::load_index(tmp.path().to_owned(), "a".into()).unwrap();
        let mut startup = state.take_scan_job();
        assert!(!state.can_serve_data());
        let full = startup.observe_full().unwrap();
        state.finish_scan(startup, full).unwrap();
        assert!(state.is_ready());
        let refresh = state.take_scan_job();
        assert!(state.can_serve_data());
        assert!(!state.is_ready());
        state.abort_scan(refresh);
        assert!(!state.can_serve_data());
        let mut recovery = state.take_scan_job();
        assert!(!state.can_serve_data());
        let full = recovery.observe_full().unwrap();
        state.finish_scan(recovery, full).unwrap();
        assert!(state.is_ready());
    }

    #[test]
    fn a_deferred_event_requires_a_new_full_scan() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_owned(), "a".into()).unwrap();
        let mut job = state.take_scan_job();
        assert!(!state.is_ready());
        let before = job.observe_full().unwrap();
        fs::write(tmp.path().join("missed"), "edit").unwrap();
        state.require_full_scan();
        state.finish_scan(job, before).unwrap();
        assert!(!state.is_ready());
        state
            .apply_paths(vec![tmp.path().join("unrelated")])
            .unwrap();
        assert!(state.is_ready());
        assert!(state.entries.contains_key("missed"));
    }

    #[test]
    fn dirty_dirs_covers_each_parent_once() {
        let root = Path::new("/data");
        let changed = vec![
            "a/b/one.txt".to_string(),
            "a/b/two.txt".to_string(),
            "a/other.txt".to_string(),
            "top.txt".to_string(),
        ];
        let dirs: Vec<PathBuf> = dirty_dirs(root, &changed).into_iter().collect();
        assert_eq!(
            dirs,
            vec![
                PathBuf::from("/data"),
                PathBuf::from("/data/a"),
                PathBuf::from("/data/a/b"),
            ]
        );
        assert!(dirty_dirs(root, &[]).is_empty());
    }

    #[test]
    fn write_atomic_leaves_no_temp_files() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data.json");
        write_atomic(&path, b"one").unwrap();
        write_atomic(&path, b"two").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"two");
        assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 1);
    }

    #[test]
    fn live_root_returns_to_initial_after_transient_path_is_removed() {
        let tmp = tempfile::tempdir().unwrap();
        fs::write(tmp.path().join("kept.txt"), "kept").unwrap();

        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();
        let initial_state_hash = state.root_hash();
        let initial_live_hash = state.live_root_hash();

        fs::create_dir(tmp.path().join("new")).unwrap();
        fs::write(tmp.path().join("new/a"), "temp").unwrap();
        state.rescan().unwrap();

        fs::remove_file(tmp.path().join("new/a")).unwrap();
        fs::remove_dir(tmp.path().join("new")).unwrap();
        state.rescan().unwrap();

        assert_ne!(state.root_hash(), initial_state_hash);
        assert_eq!(state.live_root_hash(), initial_live_hash);
    }
}
