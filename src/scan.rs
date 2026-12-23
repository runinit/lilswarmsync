//! Filesystem scanning: recursive directory traversal, file stability
//! detection (hash-after-stable-mtime), symlink reading, and event-path
//! canonicalisation for incremental updates.
//!
//! A local, best-effort stat cache (`.lil/scan-cache-v2.bin`) lets
//! rescans skip re-hashing files whose stat data is unchanged. The key
//! includes ctime, inode and device (Unix) alongside size and mtime, so
//! an edit that preserves size and restores mtime (tar, `rsync -t`)
//! still misses the cache: ctime cannot be set from userspace.

use crate::entries::{Entry, EntryKind, placeholder_version, validate_symlink_target};
use crate::ignore::{IgnorePattern, load_ignore_patterns, should_ignore};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

const FILE_STABLE_AGE: Duration = Duration::from_secs(1);
pub(crate) const FILE_STABILITY_PAUSE: Duration = Duration::from_millis(250);
pub(crate) const FILE_STABILITY_ATTEMPTS: usize = 8;

const SCAN_CACHE_FILE: &str = "scan-cache-v2.bin";
/// Pre-v2 cache (size+mtime only); deleted on load, never read.
const SCAN_CACHE_FILE_V1: &str = "scan-cache.bin";

pub(crate) struct ScanResult {
    pub(crate) entries: BTreeMap<String, Entry>,
    pub(crate) unstable: BTreeSet<String>,
}

pub(crate) struct ObservedFile {
    pub(crate) content_hash: [u8; 32],
    pub(crate) size: u64,
    pub(crate) mode: Option<u32>,
    pub(crate) meta: crate::entries::FileMeta,
}

#[derive(Debug, Serialize, Deserialize)]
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
        // The v1 key (size+mtime) could vouch for changed content; make
        // sure no older binary sharing this state dir resurrects it.
        let _ = fs::remove_file(state_dir.join(SCAN_CACHE_FILE_V1));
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
        self.files.insert(
            relative.to_string(),
            CachedFile {
                size: metadata.len(),
                mtime,
                stat_key: stat_key(metadata),
                content_hash: hash,
            },
        );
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
    let observed = observe_file_when_stable(path, metadata, wait_for_recent)?;
    if let Some(observed) = &observed
        && let Ok(metadata) = fs::symlink_metadata(path)
    {
        cache.record(relative, &metadata, observed.content_hash);
    }
    Ok(observed)
}

pub(crate) fn scan_folder(root: &Path, cache: &mut ScanCache) -> io::Result<ScanResult> {
    let mut entries = BTreeMap::new();
    let mut unstable = BTreeSet::new();
    let ignore_patterns = load_ignore_patterns(root)?;
    scan_dir(
        root,
        root,
        &ignore_patterns,
        &mut entries,
        &mut unstable,
        cache,
    )?;
    Ok(ScanResult { entries, unstable })
}

pub(crate) fn scan_dir(
    root: &Path,
    dir: &Path,
    ignore_patterns: &[IgnorePattern],
    entries: &mut BTreeMap<String, Entry>,
    unstable: &mut BTreeSet<String>,
    cache: &mut ScanCache,
) -> io::Result<()> {
    let mut children = Vec::new();
    for child in fs::read_dir(dir)? {
        let child = child?;
        children.push(child.path());
    }
    children.sort();

    for path in children {
        let relative = relative_path(root, &path)?;
        if should_ignore(&relative, ignore_patterns) {
            continue;
        }
        let result = scan_child(
            root,
            &path,
            relative.clone(),
            ignore_patterns,
            entries,
            unstable,
            cache,
        );
        match result {
            Ok(()) => {}
            // The path vanished between listing and reading it (editor temp
            // files, atomic saves). Treat it as in flux rather than failing
            // the whole scan: it is neither recorded nor tombstoned now, and
            // the filesystem event that follows settles it.
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                tracing::debug!("path vanished during scan; skipping {relative}");
                unstable.insert(relative);
            }
            Err(err) => return Err(err),
        }
    }

    Ok(())
}

fn scan_child(
    root: &Path,
    path: &Path,
    relative: String,
    ignore_patterns: &[IgnorePattern],
    entries: &mut BTreeMap<String, Entry>,
    unstable: &mut BTreeSet<String>,
    cache: &mut ScanCache,
) -> io::Result<()> {
    let metadata = fs::symlink_metadata(path)?;
    if metadata.file_type().is_symlink() {
        if let Some(target) = read_supported_symlink(path)? {
            entries.insert(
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

    let file_mode = mode(&metadata);
    if metadata.is_dir() {
        entries.insert(
            relative.clone(),
            Entry {
                path: relative,
                kind: EntryKind::Dir,
                content_hash: None,
                symlink_target: None,
                size: 0,
                mode: file_mode,
                meta: crate::entries::FileMeta::of_dir(&metadata),
                version: placeholder_version(),
            },
        );
        scan_dir(root, path, ignore_patterns, entries, unstable, cache)?;
    } else if metadata.is_file() {
        let Some(observed) = observe_file_cached(path, &relative, metadata, false, cache)? else {
            tracing::debug!("file still changing; skipping {relative}");
            unstable.insert(relative);
            return Ok(());
        };
        entries.insert(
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

pub(crate) fn observe_file_when_stable(
    path: &Path,
    mut before: fs::Metadata,
    wait_for_recent: bool,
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

        let content_hash = hash_file(path)?;
        let after_hash = fs::symlink_metadata(path)?;
        if !after_hash.is_file() {
            return Ok(None);
        }
        if same_file_observation(&before, &after_hash) {
            return Ok(Some(ObservedFile {
                content_hash,
                size: after_hash.len(),
                mode: mode(&after_hash),
                meta: crate::entries::FileMeta::of_file(&after_hash),
            }));
        }

        before = after_hash;
        if attempt + 1 < FILE_STABILITY_ATTEMPTS {
            std::thread::sleep(FILE_STABILITY_PAUSE);
        }
    }
    Ok(None)
}

pub(crate) fn hash_file(path: &Path) -> io::Result<[u8; 32]> {
    let mut file = fs::File::open(path)?;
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
    left.len() == right.len()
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

pub(crate) fn relative_path(root: &Path, path: &Path) -> io::Result<String> {
    let relative = path
        .strip_prefix(root)
        .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
    Ok(relative
        .components()
        .map(|component| component.as_os_str().to_string_lossy())
        .collect::<Vec<_>>()
        .join("/"))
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
