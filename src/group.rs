//! Group membership ledger: tracks active/removed members, generates and
//! validates one-time invite tokens, and merges peer lists received over RPC.

use crate::identity::NodeId;
use crate::state::hex;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum MemberStatus {
    Active,
    Removed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct MemberEntry {
    pub id: String,
    pub status: MemberStatus,
    pub lamport: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct PeersFile {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    topic_id: Option<String>,
    #[serde(default)]
    members: Vec<MemberEntry>,
}

#[derive(Debug)]
pub struct GroupState {
    path: PathBuf,
    local_id: String,
    members: BTreeMap<String, MemberEntry>,
    /// Identity of `peers.json` as last read or written by us, so
    /// `reload_if_changed` can cheaply skip unchanged files.
    disk_stamp: Option<FileStamp>,
}

#[derive(Debug)]
pub struct MemberMerge {
    pub changed: bool,
    pub removed_self: bool,
    pub active_peers: Vec<NodeId>,
}

impl GroupState {
    pub fn load_or_init(path: PathBuf, local_id: NodeId) -> io::Result<Self> {
        let _lock = lock_sibling(&path)?;
        let mut state = Self::read(path, local_id)?;
        state.write_locked()?;
        Ok(state)
    }

    /// Read the ledger without writing anything, for read-only commands.
    /// The local node is listed as active if the file does not have it yet.
    pub fn load(path: PathBuf, local_id: NodeId) -> io::Result<Self> {
        Self::read(path, local_id)
    }

    fn read(path: PathBuf, local_id: NodeId) -> io::Result<Self> {
        let local_id = local_id.to_string();
        let mut members: BTreeMap<String, MemberEntry> = load_peers_file(&path)?
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect();

        if !members.contains_key(&local_id) {
            let lamport = next_lamport(&members);
            members.insert(
                local_id.clone(),
                MemberEntry {
                    id: local_id.clone(),
                    status: MemberStatus::Active,
                    lamport,
                },
            );
        }

        Ok(Self {
            path,
            local_id,
            members,
            disk_stamp: None,
        })
    }

    /// Merge a ledger received when joining into `path` (newest entry per
    /// member wins), creating the file if needed.
    pub fn replace(path: &Path, members: Vec<MemberEntry>) -> io::Result<()> {
        let _lock = lock_sibling(path)?;
        let mut merged: BTreeMap<String, MemberEntry> = load_peers_file(path)?
            .into_iter()
            .map(|entry| (entry.id.clone(), entry))
            .collect();
        merge_into(&mut merged, members, "");
        save_peers_file(path, merged.into_values().collect())
    }

    pub fn members(&self) -> Vec<MemberEntry> {
        self.members.values().cloned().collect()
    }

    pub fn active_peers(&self) -> Vec<NodeId> {
        active_peers_from_members(&self.local_id, self.members.values())
    }

    pub fn active_peer_ids(&self) -> Vec<String> {
        self.members
            .values()
            .filter(|entry| entry.id != self.local_id)
            .filter(|entry| entry.status == MemberStatus::Active)
            .map(|entry| entry.id.clone())
            .collect()
    }

    pub fn is_active_member(&self, peer: &NodeId) -> bool {
        self.members
            .get(&peer.to_string())
            .is_some_and(|entry| entry.status == MemberStatus::Active)
    }

    /// Whether `peer` is in the ledger as removed.
    pub fn is_removed_member(&self, peer: &NodeId) -> bool {
        self.members
            .get(&peer.to_string())
            .is_some_and(|entry| entry.status == MemberStatus::Removed)
    }

    pub fn is_known_member(&self, peer: &NodeId) -> bool {
        self.members.contains_key(&peer.to_string())
    }

    pub fn add_active_peer(&mut self, peer: NodeId) -> io::Result<bool> {
        let id = peer.to_string();
        let lamport = next_lamport(&self.members);
        let changed = match self.members.get_mut(&id) {
            Some(entry) if entry.status == MemberStatus::Active => false,
            Some(entry) => {
                entry.status = MemberStatus::Active;
                entry.lamport = lamport;
                true
            }
            None => {
                self.members.insert(
                    id.clone(),
                    MemberEntry {
                        id,
                        status: MemberStatus::Active,
                        lamport,
                    },
                );
                true
            }
        };
        if changed {
            self.persist()?;
        }
        Ok(changed)
    }

    pub fn remove_peer(&mut self, target: &str) -> io::Result<Option<String>> {
        let id = self
            .members
            .values()
            .find(|e| e.id == target)
            .map(|e| e.id.clone());

        let Some(id) = id else {
            return Ok(None);
        };
        if id == self.local_id {
            return Err(io::Error::other("cannot remove self from the group"));
        }

        let lamport = next_lamport(&self.members);
        let entry = self.members.get_mut(&id).unwrap();
        entry.status = MemberStatus::Removed;
        entry.lamport = lamport;
        self.persist()?;
        Ok(Some(id))
    }

    pub fn merge_members(&mut self, incoming: Vec<MemberEntry>) -> io::Result<MemberMerge> {
        let (changed, removed_self) = merge_into(&mut self.members, incoming, &self.local_id);
        if changed {
            self.persist()?;
        }

        Ok(MemberMerge {
            changed,
            removed_self,
            active_peers: self.active_peers(),
        })
    }

    /// Pick up changes another process (the `remove` or `invite` CLI)
    /// wrote to `peers.json`. Cheap when the file is unchanged.
    pub fn reload_if_changed(&mut self) -> io::Result<MemberMerge> {
        if file_stamp(&self.path) == self.disk_stamp {
            return Ok(MemberMerge {
                changed: false,
                removed_self: false,
                active_peers: self.active_peers(),
            });
        }
        let _lock = lock_sibling(&self.path)?;
        let on_disk = load_peers_file(&self.path)?;
        let (changed, removed_self) = merge_into(&mut self.members, on_disk, &self.local_id);
        // Write back too: the disk copy may lack entries only we hold.
        self.write_locked()?;
        Ok(MemberMerge {
            changed,
            removed_self,
            active_peers: self.active_peers(),
        })
    }

    /// Save the ledger without losing entries another process saved since
    /// we last read it: merge the file in under the lock, then write.
    fn persist(&mut self) -> io::Result<()> {
        let _lock = lock_sibling(&self.path)?;
        let on_disk = load_peers_file(&self.path)?;
        merge_into(&mut self.members, on_disk, &self.local_id);
        self.write_locked()
    }

    /// Write the ledger; the caller holds the `peers.lock` lock.
    fn write_locked(&mut self) -> io::Result<()> {
        save_peers_file(&self.path, self.members())?;
        self.disk_stamp = file_stamp(&self.path);
        Ok(())
    }
}

/// Whether `incoming` replaces `local` for the same member. The newer
/// Lamport value wins; on a tie, removal wins, so two nodes that changed
/// the same member concurrently still converge on one status.
fn supersedes(incoming: &MemberEntry, local: &MemberEntry) -> bool {
    incoming.lamport > local.lamport
        || (incoming.lamport == local.lamport
            && incoming.status == MemberStatus::Removed
            && local.status == MemberStatus::Active)
}

/// Merge `incoming` into `members`, returning (changed, removed_self).
fn merge_into(
    members: &mut BTreeMap<String, MemberEntry>,
    incoming: Vec<MemberEntry>,
    local_id: &str,
) -> (bool, bool) {
    let mut changed = false;
    let mut removed_self = false;
    for entry in incoming {
        if entry.id.parse::<NodeId>().is_err() {
            tracing::warn!("ignoring member entry with invalid id");
            continue;
        }
        if !members
            .get(&entry.id)
            .is_none_or(|local| supersedes(&entry, local))
        {
            continue;
        }
        if entry.id == local_id && entry.status == MemberStatus::Removed {
            removed_self = true;
        }
        members.insert(entry.id.clone(), entry);
        changed = true;
    }
    (changed, removed_self)
}

fn load_peers_file(path: &Path) -> io::Result<Vec<MemberEntry>> {
    match fs::read_to_string(path) {
        Ok(contents) => serde_json::from_str::<PeersFile>(&contents)
            .map(|file| file.members)
            .map_err(|err| {
                io::Error::other(format!("invalid peers file {}: {err}", path.display()))
            }),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

/// (inode, size, mtime). Every atomic save creates a new inode, so a
/// rewrite is detected even within one mtime tick.
type FileStamp = (u64, u64, SystemTime);

fn file_stamp(path: &Path) -> Option<FileStamp> {
    let metadata = fs::metadata(path).ok()?;
    #[cfg(unix)]
    let inode = std::os::unix::fs::MetadataExt::ino(&metadata);
    #[cfg(not(unix))]
    let inode = 0;
    Some((inode, metadata.len(), metadata.modified().ok()?))
}

#[derive(Debug, Serialize, Deserialize)]
struct PendingInvite {
    secret_hash: String,
    expires_at_ms: u64,
}

pub fn add_invite(path: &Path, secret: &str, expires_at_ms: u64) -> io::Result<()> {
    let _lock = lock_sibling(path)?;
    let mut invites = load_invites(path)?;
    let now = now_ms()?;
    invites.retain(|invite| invite.expires_at_ms > now);
    invites.push(PendingInvite {
        secret_hash: hash_secret(secret),
        expires_at_ms,
    });
    save_invites(path, &invites)
}

pub fn consume_invite(path: &Path, secret: &str) -> io::Result<bool> {
    let _lock = lock_sibling(path)?;
    let mut invites = load_invites(path)?;
    let original_len = invites.len();
    let now = now_ms()?;
    let secret_hash = hash_secret(secret);
    let mut found = false;

    invites.retain(|invite| {
        if invite.expires_at_ms <= now {
            return false;
        }
        if invite.secret_hash == secret_hash {
            found = true;
            return false;
        }
        true
    });

    // Only rewrite the file if something actually changed: a consumed token or
    // pruned expired tokens. A failed attempt against a valid set of invites
    // must not trigger a disk write, so spamming Join cannot amplify into I/O.
    if invites.len() != original_len {
        save_invites(path, &invites)?;
    }
    Ok(found)
}

/// Take the interprocess lock guarding read-modify-write cycles on `path`
/// (`invites.json` -> `invites.lock`, `peers.json` -> `peers.lock`).
fn lock_sibling(path: &Path) -> io::Result<fs::File> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    // Lock a stable sibling, not the file itself: atomic saves replace
    // that file's inode. Both the daemon and the CLI use this lock.
    let lock = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .read(true)
        .write(true)
        .open(path.with_extension("lock"))?;
    lock.lock()?;
    Ok(lock)
}

pub fn generate_secret() -> io::Result<[u8; 32]> {
    let mut bytes = [0u8; 32];
    getrandom::getrandom(&mut bytes).map_err(io::Error::other)?;
    Ok(bytes)
}

pub fn now_ms() -> io::Result<u64> {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_millis() as u64)
        .map_err(io::Error::other)
}

fn active_peers_from_members<'a>(
    local_id: &str,
    members: impl IntoIterator<Item = &'a MemberEntry>,
) -> Vec<NodeId> {
    members
        .into_iter()
        .filter(|entry| entry.id != local_id)
        .filter(|entry| entry.status == MemberStatus::Active)
        .filter_map(|entry| entry.id.parse().ok())
        .collect()
}

fn save_peers_file(path: &Path, mut members: Vec<MemberEntry>) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    members.sort_by(|left, right| left.id.cmp(&right.id));
    let file = PeersFile {
        topic_id: None,
        members,
    };
    let json = serde_json::to_string_pretty(&file).map_err(io::Error::other)?;
    crate::state::write_atomic(path, json.as_bytes())
}

fn next_lamport(members: &BTreeMap<String, MemberEntry>) -> u64 {
    members
        .values()
        .map(|entry| entry.lamport)
        .max()
        .unwrap_or(0)
        + 1
}

fn load_invites(path: &Path) -> io::Result<Vec<PendingInvite>> {
    match fs::read_to_string(path) {
        Ok(contents) => serde_json::from_str(&contents).map_err(io::Error::other),
        Err(err) if err.kind() == io::ErrorKind::NotFound => Ok(Vec::new()),
        Err(err) => Err(err),
    }
}

fn save_invites(path: &Path, invites: &[PendingInvite]) -> io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let json = serde_json::to_string_pretty(invites).map_err(io::Error::other)?;
    crate::state::write_atomic(path, json.as_bytes())
}

fn hash_secret(secret: &str) -> String {
    hex(*blake3::hash(secret.as_bytes()).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(byte: u8) -> NodeId {
        NodeId::from_bytes([byte; 32])
    }

    #[test]
    fn removed_members_are_reported_as_removed() {
        let tmp = tempfile::tempdir().unwrap();
        let mut group = GroupState::load_or_init(tmp.path().join("peers.json"), node(1)).unwrap();
        group.add_active_peer(node(2)).unwrap();
        assert!(!group.is_removed_member(&node(2)));
        assert!(!group.is_removed_member(&node(3)), "unknown is not removed");
        group.remove_peer(&node(2).to_string()).unwrap();
        assert!(group.is_removed_member(&node(2)));
    }

    #[test]
    fn invite_is_one_time() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("invites.json");

        add_invite(&path, "secret", now_ms().unwrap() + 10_000).unwrap();

        assert!(consume_invite(&path, "secret").unwrap());
        assert!(!consume_invite(&path, "secret").unwrap());
    }

    #[test]
    fn concurrent_invite_updates_preserve_unrelated_tokens() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("invites.json");
        let expires = now_ms().unwrap() + 60_000;
        let barrier = std::sync::Barrier::new(16);
        for i in 0..8 {
            add_invite(&path, &format!("old-{i}"), expires).unwrap();
        }
        std::thread::scope(|scope| {
            for i in 0..8 {
                let path = &path;
                let barrier = &barrier;
                scope.spawn(move || {
                    barrier.wait();
                    assert!(consume_invite(path, &format!("old-{i}")).unwrap());
                });
                scope.spawn(move || {
                    barrier.wait();
                    add_invite(path, &format!("new-{i}"), expires).unwrap();
                });
            }
        });
        for i in 0..8 {
            assert!(!consume_invite(&path, &format!("old-{i}")).unwrap());
            assert!(consume_invite(&path, &format!("new-{i}")).unwrap());
        }
    }

    #[test]
    fn invite_is_single_use_across_processes() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("invites.json");
        add_invite(&path, "test-ticket", now_ms().unwrap() + 60_000).unwrap();
        let mut children = Vec::new();
        for i in 0..8 {
            children.push(
                std::process::Command::new(std::env::current_exe().unwrap())
                    .args(["--exact", "group::tests::consume_invite_process_worker"])
                    .env("LILSWARMSYNC_INVITE_TEST_DIR", tmp.path())
                    .env("LILSWARMSYNC_INVITE_TEST_WORKER", i.to_string())
                    .stdout(std::process::Stdio::null())
                    .spawn()
                    .unwrap(),
            );
        }
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !(0..8).all(|i| tmp.path().join(format!("ready-{i}")).exists()) {
            assert!(
                std::time::Instant::now() < deadline,
                "invite workers did not start"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        fs::write(tmp.path().join("go"), []).unwrap();
        for child in &mut children {
            assert!(child.wait().unwrap().success());
        }
        let consumed = (0..8)
            .filter(|i| {
                fs::read_to_string(tmp.path().join(format!("result-{i}"))).unwrap() == "true"
            })
            .count();
        assert_eq!(consumed, 1);
        assert!(!consume_invite(&path, "test-ticket").unwrap());
    }

    // Invoked by invite_is_single_use_across_processes in separate processes.
    #[test]
    fn consume_invite_process_worker() {
        let Some(directory) = std::env::var_os("LILSWARMSYNC_INVITE_TEST_DIR") else {
            return;
        };
        let directory = PathBuf::from(directory);
        let worker = std::env::var("LILSWARMSYNC_INVITE_TEST_WORKER").unwrap();
        fs::write(directory.join(format!("ready-{worker}")), []).unwrap();
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
        while !directory.join("go").exists() {
            assert!(
                std::time::Instant::now() < deadline,
                "parent did not release workers"
            );
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
        let consumed = consume_invite(&directory.join("invites.json"), "test-ticket").unwrap();
        fs::write(
            directory.join(format!("result-{worker}")),
            consumed.to_string(),
        )
        .unwrap();
    }

    #[test]
    fn member_merge_keeps_newest_lamport() {
        let tmp = tempfile::tempdir().unwrap();
        let local = node(1);
        let peer = node(2);
        let mut state = GroupState::load_or_init(tmp.path().join("peers.json"), local).unwrap();

        let peer_id = peer.to_string();
        let update = state
            .merge_members(vec![MemberEntry {
                id: peer_id.clone(),
                status: MemberStatus::Active,
                lamport: 2,
            }])
            .unwrap();
        assert!(update.changed);
        assert_eq!(update.active_peers, vec![peer]);

        let update = state
            .merge_members(vec![MemberEntry {
                id: peer_id,
                status: MemberStatus::Removed,
                lamport: 1,
            }])
            .unwrap();
        assert!(!update.changed);
        assert_eq!(update.active_peers, vec![peer]);
    }

    #[test]
    fn equal_lamport_conflict_converges_on_removal() {
        let tmp = tempfile::tempdir().unwrap();
        let peer = node(2).to_string();
        let entry = |status| MemberEntry {
            id: peer.clone(),
            status,
            lamport: 7,
        };
        let mut a = GroupState::load_or_init(tmp.path().join("a.json"), node(1)).unwrap();
        let mut b = GroupState::load_or_init(tmp.path().join("b.json"), node(3)).unwrap();
        a.merge_members(vec![entry(MemberStatus::Active)]).unwrap();
        b.merge_members(vec![entry(MemberStatus::Removed)]).unwrap();

        // Exchange ledgers both ways: both must settle on the same status.
        a.merge_members(b.members()).unwrap();
        b.merge_members(a.members()).unwrap();
        assert!(!a.is_active_member(&node(2)));
        assert!(!b.is_active_member(&node(2)));
    }

    #[test]
    fn cli_removal_survives_daemon_write_and_is_reloaded() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("peers.json");
        let mut daemon = GroupState::load_or_init(path.clone(), node(1)).unwrap();
        daemon.add_active_peer(node(2)).unwrap();
        daemon.add_active_peer(node(3)).unwrap();

        // `lilswarmsync remove` runs in another process while the daemon is up.
        let mut cli = GroupState::load_or_init(path.clone(), node(1)).unwrap();
        cli.remove_peer(&node(2).to_string()).unwrap();

        // The daemon then saves an unrelated change from its stale copy.
        daemon.add_active_peer(node(4)).unwrap();
        let on_disk = GroupState::load_or_init(path.clone(), node(1)).unwrap();
        assert!(
            !on_disk.is_active_member(&node(2)),
            "removal was overwritten"
        );
        assert!(on_disk.is_active_member(&node(4)));

        // And the daemon itself has picked the removal up.
        assert!(!daemon.is_active_member(&node(2)));

        // A later CLI edit is found by the periodic reload.
        let mut cli = GroupState::load_or_init(path, node(1)).unwrap();
        cli.remove_peer(&node(3).to_string()).unwrap();
        let update = daemon.reload_if_changed().unwrap();
        assert!(update.changed);
        assert!(!daemon.is_active_member(&node(3)));
        assert!(!daemon.reload_if_changed().unwrap().changed);
    }

    #[test]
    fn merge_members_rejects_invalid_ids() {
        let tmp = tempfile::tempdir().unwrap();
        let local = node(1);
        let mut state = GroupState::load_or_init(tmp.path().join("peers.json"), local).unwrap();

        let update = state
            .merge_members(vec![
                MemberEntry {
                    id: "short".to_string(),
                    status: MemberStatus::Active,
                    lamport: 5,
                },
                MemberEntry {
                    id: node(2).to_string(),
                    status: MemberStatus::Active,
                    lamport: 6,
                },
            ])
            .unwrap();

        assert!(update.changed);
        assert_eq!(update.active_peers, vec![node(2)]);
        assert!(state.members().iter().all(|m| m.id != "short"));
    }

    #[test]
    fn remove_peer_by_id() {
        let tmp = tempfile::tempdir().unwrap();
        let local = node(1);
        let peer = node(2);
        let path = tmp.path().join("peers.json");
        let mut state = GroupState::load_or_init(path, local).unwrap();

        state.add_active_peer(peer).unwrap();
        assert!(state.is_active_member(&peer));

        let removed = state.remove_peer(&peer.to_string()).unwrap();
        assert_eq!(removed.as_deref(), Some(peer.to_string().as_str()));
        assert!(!state.is_active_member(&peer));

        state.add_active_peer(peer).unwrap();
        let removed = state.remove_peer(&peer.to_string()).unwrap();
        assert!(removed.is_some());
    }

    #[test]
    fn remove_self_is_rejected() {
        let tmp = tempfile::tempdir().unwrap();
        let local = node(1);
        let path = tmp.path().join("peers.json");
        let mut state = GroupState::load_or_init(path, local).unwrap();
        assert!(state.remove_peer(&local.to_string()).is_err());
    }
}
