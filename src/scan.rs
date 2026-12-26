//! Filesystem scanning: recursive directory traversal, file stability
//! detection (hash-after-stable-mtime), symlink reading, and event-path
//! canonicalisation for incremental updates.
//!
//! A local, best-effort stat cache (`.lil/scan-cache-v3.bin`) lets
//! rescans skip re-hashing files whose stat data is unchanged. The key
//! includes ctime, inode and device (Unix) alongside size and mtime, so
//! an edit that preserves size and restores mtime (tar, `rsync -t`)
//! still misses the cache: ctime cannot be set from userspace.

use crate::entries::{Entry, EntryKind, placeholder_version, validate_symlink_target};
use crate::ignore::{
    IgnorePattern, load_ignore_patterns, may_reinclude_children, should_ignore, valid_sync_path,
};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

const FILE_STABLE_AGE: Duration = Duration::from_secs(1);
pub(crate) const FILE_STABILITY_PAUSE: Duration = Duration::from_millis(250);
pub(crate) const FILE_STABILITY_ATTEMPTS: usize = 8;

const SCAN_CACHE_FILE: &str = "scan-cache-v3.bin";
// v1 used size+mtime alone. v2 could bind a hash to a different inode
// when a file was replaced mid-scan. Both require a one-time rehash.
const OLD_CACHES: [&str; 2] = ["scan-cache.bin", "scan-cache-v2.bin"];

pub(crate) struct ScanResult {
    pub(crate) ignore_patterns: Vec<IgnorePattern>,
    pub(crate) entries: BTreeMap<String, Entry>,
    pub(crate) unstable: BTreeSet<String>,
}

pub(crate) struct ObservedFile {
    pub(crate) content_hash: [u8; 32],
    pub(crate) size: u64,
    pub(crate) mode: Option<u32>,
    pub(crate) meta: crate::entries::FileMeta,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct CachedFile {
    size: u64,
    mtime: SystemTime,
    /// `(ctime_secs, ctime_nanos, inode, device)` on Unix; zeros elsewhere,
    /// where the key falls back to size+mtime.
    stat_key: (i64, i64, u64, u64),
    content_hash: [u8; 32],
}

#[cfg(unix)]
fn stat_key(metadata: &fs::Metadata) -> (i64, i64, u64, u64) {
    use std::os::unix::fs::MetadataExt;
    (
        metadata.ctime(),
        metadata.ctime_nsec(),
        metadata.ino(),
        metadata.dev(),
    )
}

#[cfg(not(unix))]
fn stat_key(_metadata: &fs::Metadata) -> (i64, i64, u64, u64) {
    (0, 0, 0, 0)
}

/// Local cache of content hashes keyed by relative path and validated by
/// size, mtime, ctime, inode and device, so unchanged files are not
/// re-read on every rescan. Purely
/// an optimisation: it never crosses the wire, and losing or corrupting it
/// only costs re-hashing. Files modified within the last `FILE_STABLE_AGE`
/// are never served from the cache (mtime granularity could hide a write in
/// progress).
#[derive(Debug, Default, Serialize, Deserialize)]
pub(crate) struct ScanCache {
    files: BTreeMap<String, CachedFile>,
    #[serde(skip)]
    dirty: bool,
}

impl ScanCache {
    pub(crate) fn load(state_dir: &Path) -> Self {
        for name in OLD_CACHES {
            let _ = fs::remove_file(state_dir.join(name));
        }
        fs::read(state_dir.join(SCAN_CACHE_FILE))
            .ok()
            .and_then(|bytes| bincode::deserialize(&bytes).ok())
            .unwrap_or_default()
    }

    /// Best-effort save; skipped when nothing changed since the last save.
    pub(crate) fn save(&mut self, state_dir: &Path) {
        if !self.dirty {
            return;
        }
        if let Ok(bytes) = bincode::serialize(self) {
            match crate::state::write_atomic(&state_dir.join(SCAN_CACHE_FILE), &bytes) {
                Ok(()) => self.dirty = false,
                Err(err) => tracing::debug!("failed to save scan cache: {err}"),
            }
        }
    }

    /// Drop one path, e.g. after a remote version was installed there.
    pub(crate) fn forget(&mut self, relative: &str) {
        if self.files.remove(relative).is_some() {
            self.dirty = true;
        }
    }

    /// Drop cached paths that no longer exist on disk.
    pub(crate) fn retain_paths(&mut self, seen: &BTreeSet<String>) {
        let before = self.files.len();
        self.files.retain(|path, _| seen.contains(path));
        if self.files.len() != before {
            self.dirty = true;
        }
    }

    pub(crate) fn lookup(&self, relative: &str, metadata: &fs::Metadata) -> Option<[u8; 32]> {
        if is_recently_modified(metadata) {
            return None;
        }
        let cached = self.files.get(relative)?;
        let mtime = metadata.modified().ok()?;
        (cached.size == metadata.len()
            && cached.mtime == mtime
            && cached.stat_key == stat_key(metadata))
        .then_some(cached.content_hash)
    }

    fn record(&mut self, relative: &str, metadata: &fs::Metadata, hash: [u8; 32]) {
        let Ok(mtime) = metadata.modified() else {
            return;
        };
        let observed = CachedFile {
            size: metadata.len(),
            mtime,
            stat_key: stat_key(metadata),
            content_hash: hash,
        };
        // Recent files must still be hashed, but identical observations
        // need not rewrite the complete cache.
        if self.files.get(relative) == Some(&observed) {
            return;
        }
        self.files.insert(relative.to_string(), observed);
        self.dirty = true;
    }
}

/// Observe a file, serving the content hash from the scan cache when its
/// stat key is unchanged, and recording fresh observations back into
/// the cache.
pub(crate) fn observe_file_cached(
    path: &Path,
    relative: &str,
    metadata: fs::Metadata,
    wait_for_recent: bool,
    cache: &mut ScanCache,
) -> io::Result<Option<ObservedFile>> {
    if let Some(content_hash) = cache.lookup(relative, &metadata) {
        return Ok(Some(ObservedFile {
            content_hash,
            size: metadata.len(),
            mode: mode(&metadata),
            meta: crate::entries::FileMeta::of_file(&metadata),
        }));
    }
    observe_cache_miss(
        path,
        relative,
        metadata,
        wait_for_recent,
        cache,
        hash_open_file,
    )
}

pub(crate) fn scan_folder(root: &Path, cache: &mut ScanCache) -> io::Result<ScanResult> {
    let mut entries = BTreeMap::new();
    let mut unstable = BTreeSet::new();
    let ignore_patterns = load_ignore_patterns(root)?;
    let mut walk = ScanWalk {
        entries: &mut entries,
        unstable: &mut unstable,
        cache,
        skipped_non_utf8: 0,
    };
    scan_dir(root, root, &ignore_patterns, &mut walk)?;
    warn_skipped_non_utf8(walk.skipped_non_utf8);
    Ok(ScanResult {
        ignore_patterns,
        entries,
        unstable,
    })
}

/// Mutable state threaded through one directory walk.
pub(crate) struct ScanWalk<'a> {
    pub(crate) entries: &'a mut BTreeMap<String, Entry>,
    pub(crate) unstable: &'a mut BTreeSet<String>,
    pub(crate) cache: &'a mut ScanCache,
    pub(crate) skipped_non_utf8: usize,
}

pub(crate) fn warn_skipped_non_utf8(skipped: usize) {
    if skipped > 0 {
        tracing::warn!(
            "skipped {skipped} non-UTF-8 paths: lilswarmsync only syncs UTF-8 filenames"
        );
    }
}

pub(crate) fn scannable_path(relative: &str) -> bool {
    if valid_sync_path(relative) {
        return true;
    }
    if !relative
        .split('/')
        .any(crate::ignore::should_ignore_component)
    {
        tracing::warn!(
            "skipping unsupported path {relative:?}, sync requires UTF-8 names without backslashes"
        );
    }
    false
}

fn scan_dir(
    root: &Path,
    dir: &Path,
    ignore_patterns: &[IgnorePattern],
    walk: &mut ScanWalk,
) -> io::Result<()> {
    let mut children = Vec::new();
    for child in fs::read_dir(dir)? {
        let child = child?;
        children.push(child.path());
    }
    children.sort();

    for path in children {
        let Some(relative) = relative_path(root, &path)? else {
            walk.skipped_non_utf8 += 1;
            continue;
        };
        if !scannable_path(&relative) {
            continue;
        }
        let result = scan_child(root, &path, relative.clone(), ignore_patterns, walk, false);
        match result {
            Ok(()) => {}
            // The path vanished between listing and reading it (editor temp
            // files, atomic saves). Treat it as in flux rather than failing
            // the whole scan: it is neither recorded nor tombstoned now, and
            // the filesystem event that follows settles it.
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                tracing::debug!("path vanished during scan; skipping {relative}");
                walk.unstable.insert(relative);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(())
}

fn directory_entry(path: String, metadata: &fs::Metadata) -> Entry {
    Entry {
        path,
        kind: EntryKind::Dir,
        content_hash: None,
        symlink_target: None,
        size: 0,
        mode: mode(metadata),
        meta: crate::entries::FileMeta::of_dir(metadata),
        version: placeholder_version(),
    }
}

/// An event may name only a leaf in a newly created subtree. Record
/// visible parent directories without walking their unrelated siblings.
pub(crate) fn scan_event(
    root: &Path,
    path: &Path,
    relative: &str,
    patterns: &[IgnorePattern],
    walk: &mut ScanWalk<'_>,
) -> io::Result<()> {
    let mut current = relative;
    while let Some((parent, _)) = current.rsplit_once('/') {
        if !walk.entries.contains_key(parent) && !should_ignore(parent, true, patterns) {
            let metadata = fs::symlink_metadata(root.join(parent))?;
            if !metadata.is_dir() {
                return Err(io::Error::other(format!(
                    "event parent changed: {parent:?}"
                )));
            }
            walk.entries.insert(
                parent.to_owned(),
                directory_entry(parent.to_owned(), &metadata),
            );
        }
        current = parent;
    }
    match scan_child(root, path, relative.to_owned(), patterns, walk, true) {
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(()),
        other => other,
    }
}

fn scan_child(
    root: &Path,
    path: &Path,
    relative: String,
    ignore_patterns: &[IgnorePattern],
    walk: &mut ScanWalk,
    wait_for_recent: bool,
) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if should_ignore(&relative, metadata.is_dir(), ignore_patterns) {
        // An excluded directory can still contain an explicit exception.
        // Its own metadata stays local, and receivers create parents on demand.
        if metadata.is_dir() && may_reinclude_children(ignore_patterns) {
            scan_dir(root, path, ignore_patterns, walk)?;
        }
        return Ok(());
    }
    if metadata.file_type().is_symlink() {
        if let Some(target) = read_supported_symlink(path)? {
            walk.entries.insert(
                relative.clone(),
                Entry {
                    path: relative,
                    kind: EntryKind::Symlink,
                    content_hash: None,
                    symlink_target: Some(target),
                    size: 0,
                    mode: None,
                    meta: crate::entries::FileMeta::default(),
                    version: placeholder_version(),
                },
            );
        }
        return Ok(());
    }

    if metadata.is_dir() {
        walk.entries
            .insert(relative.clone(), directory_entry(relative, &metadata));
        scan_dir(root, path, ignore_patterns, walk)?;
    } else if metadata.is_file() {
        let Some(observed) =
            observe_file_cached(path, &relative, metadata, wait_for_recent, walk.cache)?
        else {
            tracing::debug!("file still changing; skipping {relative}");
            walk.unstable.insert(relative);
            return Ok(());
        };
        walk.entries.insert(
            relative.clone(),
            Entry {
                path: relative,
                kind: EntryKind::File,
                content_hash: Some(observed.content_hash),
                symlink_target: None,
                size: observed.size,
                mode: observed.mode,
                meta: observed.meta,
                version: placeholder_version(),
            },
        );
    }

    Ok(())
}

pub(crate) fn read_supported_symlink(path: &Path) -> io::Result<Option<String>> {
    let target = fs::read_link(path)?;
    let Some(target) = target.to_str().map(|s| s.to_string()) else {
        return Ok(None);
    };
    if validate_symlink_target(&target).is_err() {
        return Ok(None);
    }
    Ok(Some(target))
}

fn observe_cache_miss(
    path: &Path,
    relative: &str,
    mut before: fs::Metadata,
    wait_for_recent: bool,
    cache: &mut ScanCache,
    mut hash: impl FnMut(&mut fs::File) -> io::Result<[u8; 32]>,
) -> io::Result<Option<ObservedFile>> {
    for attempt in 0..FILE_STABILITY_ATTEMPTS {
        if wait_for_recent && is_recently_modified(&before) {
            std::thread::sleep(FILE_STABILITY_PAUSE);
            let after_pause = fs::symlink_metadata(path)?;
            if !after_pause.is_file() {
                return Ok(None);
            }
            before = after_pause;
            continue;
        }

        let mut options = fs::File::options();
        options.read(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // A symlink or FIFO may have replaced the regular file.
            options.custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK);
        }
        let mut file = options.open(path)?;
        let opened = file.metadata()?;
        if !opened.is_file() {
            return Ok(None);
        }
        if same_file_observation(&before, &opened) {
            let content_hash = hash(&mut file)?;
            let after = file.metadata()?;
            let current = fs::symlink_metadata(path)?;
            if same_file_observation(&opened, &after) && same_file_observation(&after, &current) {
                // Never re-stat the pathname for the cache key. It may now
                // name yet another file, unrelated to the bytes we read.
                cache.record(relative, &after, content_hash);
                return Ok(Some(ObservedFile {
                    content_hash,
                    size: after.len(),
                    mode: mode(&after),
                    meta: crate::entries::FileMeta::of_file(&after),
                }));
            }
            before = current;
        } else {
            before = fs::symlink_metadata(path)?;
        }
        if !before.is_file() {
            return Ok(None);
        }
        if attempt + 1 < FILE_STABILITY_ATTEMPTS {
            std::thread::sleep(FILE_STABILITY_PAUSE);
        }
    }
    Ok(None)
}

pub(crate) fn hash_file(path: &Path) -> io::Result<[u8; 32]> {
    hash_open_file(&mut fs::File::open(path)?)
}

fn hash_open_file(file: &mut fs::File) -> io::Result<[u8; 32]> {
    let mut hasher = blake3::Hasher::new();
    let mut buffer = [0_u8; 64 * 1024];
    loop {
        let read = file.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(*hasher.finalize().as_bytes())
}

fn same_file_observation(left: &fs::Metadata, right: &fs::Metadata) -> bool {
    left.is_file()
        && right.is_file()
        && stat_key(left) == stat_key(right)
        && left.len() == right.len()
        && left.modified().ok() == right.modified().ok()
        && mode(left) == mode(right)
}

fn is_recently_modified(metadata: &fs::Metadata) -> bool {
    let Ok(modified) = metadata.modified() else {
        return false;
    };
    SystemTime::now()
        .duration_since(modified)
        .map(|age| age < FILE_STABLE_AGE)
        .unwrap_or(false)
}

#[cfg(unix)]
pub(crate) fn mode(metadata: &fs::Metadata) -> Option<u32> {
    use std::os::unix::fs::PermissionsExt;
    Some(metadata.permissions().mode())
}

#[cfg(not(unix))]
pub(crate) fn mode(_metadata: &fs::Metadata) -> Option<u32> {
    None
}

/// The `/`-joined relative path, or `None` when any component is not
/// valid UTF-8. Paths are `String` across the index, tree and wire
/// protocol, so a non-UTF-8 name cannot be represented; it must be
/// skipped, never lossy-mangled (two distinct names could mangle to
/// the same string and collide).
pub(crate) fn relative_path(root: &Path, path: &Path) -> io::Result<Option<String>> {
    let relative = path
        .strip_prefix(root)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    let mut parts = Vec::new();
    for component in relative.components() {
        let Some(part) = component.as_os_str().to_str() else {
            return Ok(None);
        };
        parts.push(part);
    }
    Ok(Some(parts.join("/")))
}

pub(crate) fn normalize_event_path(path: &Path) -> Option<PathBuf> {
    if path.parent().is_none() {
        return fs::canonicalize(path).ok();
    }
    path.parent()
        .and_then(|parent| fs::canonicalize(parent).ok())
        .map(|parent| parent.join(path.file_name().unwrap_or_default()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rehashing_identical_metadata_and_content_keeps_saved_cache_clean() {
        let tmp = tempfile::tempdir().unwrap();
        let metadata = write_aged_file(&tmp.path().join("file"), "sample");
        let mut cache = ScanCache::default();
        cache.record("file", &metadata, [1; 32]);
        cache.save(tmp.path());
        assert!(!cache.dirty);
        cache.record("file", &metadata, [1; 32]);
        assert!(!cache.dirty);
        cache.record("file", &metadata, [2; 32]);
        assert!(cache.dirty);
    }

    fn write_aged_file(path: &Path, contents: &str) -> fs::Metadata {
        fs::write(path, contents).unwrap();
        let aged = SystemTime::now() - Duration::from_secs(10);
        fs::File::options()
            .write(true)
            .open(path)
            .unwrap()
            .set_modified(aged)
            .unwrap();
        fs::symlink_metadata(path).unwrap()
    }

    #[test]
    fn cache_serves_hash_for_unchanged_file() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("a.txt");
        let metadata = write_aged_file(&path, "hello");

        let poisoned = [7u8; 32];
        let mut cache = ScanCache::default();
        cache.record("a.txt", &metadata, poisoned);

        let observed = observe_file_cached(&path, "a.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        // The poisoned hash coming back proves the file was not re-read.
        assert_eq!(observed.content_hash, poisoned);
    }

    #[test]
    fn cache_miss_rehashes_and_records() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("a.txt");
        let metadata = write_aged_file(&path, "hello");
        let real = *blake3::hash(b"hello").as_bytes();

        let mut cache = ScanCache::default();
        let observed = observe_file_cached(&path, "a.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        assert_eq!(observed.content_hash, real);

        // The fresh observation was recorded: a second call is a cache hit.
        let metadata = fs::symlink_metadata(&path).unwrap();
        assert_eq!(cache.lookup("a.txt", &metadata), Some(real));
    }

    #[test]
    fn recently_modified_files_bypass_cache() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("a.txt");
        fs::write(&path, "hello").unwrap();
        let metadata = fs::symlink_metadata(&path).unwrap();

        let mut cache = ScanCache::default();
        cache.record("a.txt", &metadata, [7u8; 32]);

        // mtime is current, so the poisoned cache entry must be ignored and
        // the file re-hashed.
        let observed = observe_file_cached(&path, "a.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        assert_eq!(observed.content_hash, *blake3::hash(b"hello").as_bytes());
    }

    #[cfg(unix)]
    #[test]
    fn same_size_rewrite_with_restored_mtime_misses_cache() {
        // Audit probe 1: rewrite in place at the same size, then restore
        // the mtime (what tar / `rsync -t` do). The v1 size+mtime key
        // served the stale hash; ctime must force a re-hash.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data.txt");
        let metadata = write_aged_file(&path, &"A".repeat(100));
        let aged_mtime = metadata.modified().unwrap();

        let mut cache = ScanCache::default();
        let observed = observe_file_cached(&path, "data.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        assert_eq!(
            observed.content_hash,
            *blake3::hash(&[b'A'; 100]).as_bytes()
        );

        fs::write(&path, "B".repeat(100)).unwrap();
        fs::File::options()
            .write(true)
            .open(&path)
            .unwrap()
            .set_modified(aged_mtime)
            .unwrap();
        let metadata = fs::symlink_metadata(&path).unwrap();
        assert_eq!(cache.lookup("data.txt", &metadata), None);

        let observed = observe_file_cached(&path, "data.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        assert_eq!(
            observed.content_hash,
            *blake3::hash(&[b'B'; 100]).as_bytes()
        );
    }

    #[cfg(unix)]
    #[test]
    fn inode_replacement_with_restored_mtime_misses_cache() {
        // Write-temp-then-rename with the mtime restored: same size and
        // mtime, different inode and ctime.
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data.txt");
        let metadata = write_aged_file(&path, &"A".repeat(100));
        let aged_mtime = metadata.modified().unwrap();

        let mut cache = ScanCache::default();
        observe_file_cached(&path, "data.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();

        let staging = tmp.path().join(".staging");
        fs::write(&staging, "B".repeat(100)).unwrap();
        fs::File::options()
            .write(true)
            .open(&staging)
            .unwrap()
            .set_modified(aged_mtime)
            .unwrap();
        fs::rename(&staging, &path).unwrap();

        let metadata = fs::symlink_metadata(&path).unwrap();
        assert_eq!(cache.lookup("data.txt", &metadata), None);
        let observed = observe_file_cached(&path, "data.txt", metadata, false, &mut cache)
            .unwrap()
            .unwrap();
        assert_eq!(
            observed.content_hash,
            *blake3::hash(&[b'B'; 100]).as_bytes()
        );
    }

    #[cfg(unix)]
    #[test]
    fn non_utf8_filenames_are_skipped_not_mangled() {
        use std::ffi::OsStr;
        use std::os::unix::ffi::OsStrExt;

        let tmp = tempfile::tempdir().unwrap();
        write_aged_file(&tmp.path().join("good.txt"), "good");
        let bad_name = OsStr::from_bytes(b"bad-\xff.txt");
        write_aged_file(&tmp.path().join(bad_name), "bad");

        let mut cache = ScanCache::default();
        let result = scan_folder(tmp.path(), &mut cache).unwrap();
        assert!(result.entries.contains_key("good.txt"));
        // No lossy stand-in ("bad-\u{fffd}.txt") was indexed.
        assert_eq!(result.entries.len(), 1);
        assert!(result.entries.keys().all(|k| !k.contains('\u{fffd}')));
    }

    #[cfg(unix)]
    #[test]
    fn replacement_during_hash_retries_and_caches_only_verified_bytes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("data");
        let staging = tmp.path().join("replacement");
        let before = write_aged_file(&path, "old");
        fs::write(&staging, "new").unwrap();
        fs::File::open(&staging)
            .unwrap()
            .set_modified(before.modified().unwrap())
            .unwrap();
        let mut cache = ScanCache::default();
        let mut reads = 0;
        let observed = observe_cache_miss(&path, "data", before, false, &mut cache, |file| {
            reads += 1;
            if reads == 1 {
                fs::rename(&staging, &path)?;
            }
            hash_open_file(file)
        })
        .unwrap()
        .unwrap();
        let expected = *blake3::hash(b"new").as_bytes();
        assert_eq!(reads, 2);
        assert_eq!(observed.content_hash, expected);
        cache.save(tmp.path());
        let mut loaded = ScanCache::load(tmp.path());
        assert_eq!(
            loaded.lookup("data", &fs::metadata(&path).unwrap()),
            Some(expected)
        );
        let scan = scan_folder(tmp.path(), &mut loaded).unwrap();
        assert_eq!(scan.entries["data"].content_hash, Some(expected));
    }

    #[test]
    fn never_trust_a_v2_hash_even_if_the_stat_key_matches() {
        let tmp = tempfile::tempdir().unwrap();
        let metadata = write_aged_file(&tmp.path().join("data"), "new");
        let mut cache = ScanCache::default();
        cache.record("data", &metadata, [7; 32]);
        let v2 = tmp.path().join("scan-cache-v2.bin");
        fs::write(&v2, bincode::serialize(&cache).unwrap()).unwrap();
        let mut loaded = ScanCache::load(tmp.path());
        assert!(!v2.exists());
        assert_eq!(loaded.lookup("data", &metadata), None);
        let scan = scan_folder(tmp.path(), &mut loaded).unwrap();
        assert_eq!(
            scan.entries["data"].content_hash,
            Some(*blake3::hash(b"new").as_bytes())
        );
    }

    #[test]
    fn cache_roundtrips_through_disk_and_prunes_missing_paths() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("a.txt");
        let metadata = write_aged_file(&path, "hello");
        let hash = [9u8; 32];

        let mut cache = ScanCache::default();
        cache.record("a.txt", &metadata, hash);
        cache.record("gone.txt", &metadata, [1u8; 32]);
        cache.save(tmp.path());

        let mut loaded = ScanCache::load(tmp.path());
        assert_eq!(loaded.lookup("a.txt", &metadata), Some(hash));

        let seen: BTreeSet<String> = [String::from("a.txt")].into();
        loaded.retain_paths(&seen);
        assert!(loaded.files.contains_key("a.txt"));
        assert!(!loaded.files.contains_key("gone.txt"));
    }
}
