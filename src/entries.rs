//! Core data types: `Entry`, `EntryKind`, `Version`, `Change`, `GcWatermark`.
//! Also contains helpers for constructing tombstones and validating remote
//! paths and symlink targets.

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::io;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering as AtomicOrdering};

pub type GcWatermark = BTreeMap<String, u64>;

#[derive(Debug, Clone, Copy, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum EntryKind {
    File,
    Dir,
    Tombstone,
    Symlink,
}

impl EntryKind {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::File => "file",
            Self::Dir => "dir",
            Self::Tombstone => "tombstone",
            Self::Symlink => "symlink",
        }
    }
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Version {
    pub lamport: u64,
    pub origin: String,
}

impl Ord for Version {
    fn cmp(&self, other: &Self) -> Ordering {
        self.lamport
            .cmp(&other.lamport)
            .then_with(|| self.origin.cmp(&other.origin))
    }
}

impl PartialOrd for Version {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

#[derive(Debug, Clone, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct Entry {
    pub path: String,
    pub kind: EntryKind,
    pub content_hash: Option<[u8; 32]>,
    pub symlink_target: Option<String>,
    pub size: u64,
    pub mode: Option<u32>,
    pub version: Version,
    /// Ownership and modification time. Must stay the last field: the
    /// on-disk index is bincode, which encodes fields positionally.
    #[serde(default)]
    pub meta: FileMeta,
}

/// Metadata carried with a version but not part of what makes a new one,
/// except ownership (a `chown` is a change worth syncing).
#[derive(Debug, Clone, Copy, Default, Eq, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct FileMeta {
    /// Numeric `(uid, gid)`; `None` when the observing node does not track
    /// ownership (not root, or `--no-preserve-owner`).
    #[serde(default)]
    pub owner: Option<(u32, u32)>,
    /// Modification time in milliseconds since the Unix epoch (files only).
    #[serde(default)]
    pub mtime_ms: Option<i64>,
}

static OWNER_TRACKING: AtomicBool = AtomicBool::new(false);

/// Decide once at startup whether this node observes and applies file
/// ownership. Only root can `chown` to arbitrary owners; a node that cannot
/// apply ownership must not report it either, or it would keep "changing"
/// files back to its own uid.
pub fn init_owner_tracking(wanted: bool) -> bool {
    #[cfg(unix)]
    let enabled = wanted && unsafe { libc::geteuid() } == 0;
    #[cfg(not(unix))]
    let enabled = {
        let _ = wanted;
        false
    };
    OWNER_TRACKING.store(enabled, AtomicOrdering::Relaxed);
    enabled
}

pub fn owner_tracking() -> bool {
    OWNER_TRACKING.load(AtomicOrdering::Relaxed)
}

/// Stop tracking ownership for the rest of this process, e.g. after a
/// `chown` was refused (rootless container, root-squashed mount).
pub fn disable_owner_tracking(reason: &str) {
    if OWNER_TRACKING.swap(false, AtomicOrdering::Relaxed) {
        tracing::warn!("file ownership will not be synced from this node: {reason}");
    }
}

impl FileMeta {
    /// Observe metadata of a regular file.
    pub fn of_file(metadata: &std::fs::Metadata) -> Self {
        Self {
            owner: observe_owner(metadata),
            mtime_ms: metadata.modified().ok().and_then(system_time_ms),
        }
    }

    /// Observe metadata of a directory: ownership only, since a directory's
    /// mtime changes whenever its contents do.
    pub fn of_dir(metadata: &std::fs::Metadata) -> Self {
        Self {
            owner: observe_owner(metadata),
            mtime_ms: None,
        }
    }

    /// Owners only differ when both sides recorded one.
    pub fn same_owner(&self, other: &Self) -> bool {
        match (self.owner, other.owner) {
            (Some(a), Some(b)) => a == b,
            _ => true,
        }
    }
}

#[cfg(unix)]
fn observe_owner(metadata: &std::fs::Metadata) -> Option<(u32, u32)> {
    use std::os::unix::fs::MetadataExt;
    owner_tracking().then(|| (metadata.uid(), metadata.gid()))
}

#[cfg(not(unix))]
fn observe_owner(_metadata: &std::fs::Metadata) -> Option<(u32, u32)> {
    None
}

pub fn system_time_ms(time: std::time::SystemTime) -> Option<i64> {
    match time.duration_since(std::time::UNIX_EPOCH) {
        Ok(d) => i64::try_from(d.as_millis()).ok(),
        Err(e) => i64::try_from(e.duration().as_millis()).ok().map(|ms| -ms),
    }
}

pub fn ms_system_time(ms: i64) -> std::time::SystemTime {
    let magnitude = std::time::Duration::from_millis(ms.unsigned_abs());
    if ms >= 0 {
        std::time::UNIX_EPOCH + magnitude
    } else {
        std::time::UNIX_EPOCH - magnitude
    }
}

#[derive(Debug, Clone)]
pub struct Change {
    pub path: String,
    pub old: Option<Entry>,
    pub new: Entry,
}

impl Change {
    pub fn verb(&self) -> &'static str {
        match (&self.old, self.new.kind) {
            (None, EntryKind::File) => "file new",
            (None, EntryKind::Dir) => "dir new",
            (None, EntryKind::Tombstone) => "tombstone new",
            (Some(_), EntryKind::Tombstone) => "delete",
            (Some(old), EntryKind::File) if old.kind == EntryKind::File => "file update",
            (Some(old), EntryKind::Dir) if old.kind == EntryKind::Dir => "dir update",
            (Some(old), EntryKind::Symlink) if old.kind == EntryKind::Symlink => "symlink update",
            (Some(_), EntryKind::File) => "file replace",
            (Some(_), EntryKind::Dir) => "dir replace",
            (None, EntryKind::Symlink) => "symlink new",
            (Some(_), EntryKind::Symlink) => "symlink replace",
        }
    }
}

pub fn tombstone_entry(path: &str, old: &Entry, version: Version) -> Entry {
    Entry {
        path: path.to_string(),
        kind: EntryKind::Tombstone,
        content_hash: None,
        symlink_target: None,
        size: 0,
        mode: old.mode,
        version,
        meta: FileMeta::default(),
    }
}

pub fn placeholder_version() -> Version {
    Version {
        lamport: 0,
        origin: String::new(),
    }
}

pub fn same_observed_state(left: &Entry, right: &Entry) -> bool {
    left.path == right.path
        && left.kind == right.kind
        && left.content_hash == right.content_hash
        && left.symlink_target == right.symlink_target
        && left.size == right.size
        && left.mode == right.mode
        && left.meta.same_owner(&right.meta)
}

pub fn hex(hash: [u8; 32]) -> String {
    hash.iter().map(|byte| format!("{byte:02x}")).collect()
}

pub fn validate_symlink_target(target: &str) -> io::Result<()> {
    if target.is_empty() || target.contains('\0') || target.contains('\\') {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid symlink target {target:?}"),
        ));
    }
    let path = Path::new(target);
    // A target naming an excluded component (notably `.lil`) would let
    // writes or deletes of paths under the link reach the state directory.
    if path.is_absolute()
        || path.components().any(|component| match component {
            std::path::Component::Normal(name) => {
                crate::ignore::should_ignore_component(&name.to_string_lossy())
            }
            _ => true,
        })
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("invalid symlink target {target:?}"),
        ));
    }
    Ok(())
}
