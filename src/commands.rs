//! One-shot CLI subcommand implementations: `invite`, `peers`, `remove`,
//! `join`, `dump-state`, and the per-folder daemon lock.

use crate::cli::{encode_ticket, parse_join_ticket};
use crate::endpoints::{self, AddressBook, PeerInfo};
use crate::group::{GroupState, MemberStatus, add_invite, generate_secret, now_ms};
use crate::identity::{Identity, NodeId};
use crate::live;
use crate::rpc::RpcClient;
use crate::state::{Entry, EntryKind, hex, load_stored_entries};
use crate::tree::derive_tree;
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

pub const KEY_FILE: &str = "private.key";
pub const PEERS_FILE: &str = "peers.json";
pub const INVITES_FILE: &str = "invites.json";
pub const PID_FILE: &str = "daemon.pid";

pub struct DaemonGuard {
    lock: fs::File,
    pid_path: Option<std::path::PathBuf>,
    pid: String,
}

impl DaemonGuard {
    pub fn acquire(state_dir: &Path, record_pid: bool) -> io::Result<Self> {
        fs::create_dir_all(state_dir)?;
        let lock = acquire_daemon_lock(state_dir)?;
        let pid = std::process::id().to_string();
        let pid_path = if record_pid {
            let path = state_dir.join(PID_FILE);
            crate::state::write_atomic(&path, pid.as_bytes())?;
            Some(path)
        } else {
            None
        };
        Ok(Self {
            lock,
            pid_path,
            pid,
        })
    }
}

impl Drop for DaemonGuard {
    fn drop(&mut self) {
        if let Some(path) = &self.pid_path
            && fs::read_to_string(path).is_ok_and(|contents| contents.trim() == self.pid)
        {
            // Remove our PID while still holding the lock, before a replacement
            // daemon can acquire it and publish its own PID.
            let _ = fs::remove_file(path);
        }
        // Closing this descriptor alone leaves the lock held if a concurrent
        // process spawn inherited a duplicate and has not reached exec yet.
        #[cfg(unix)]
        if let Err(err) = self.lock.unlock() {
            tracing::warn!("failed to release daemon lock: {err}");
        }
    }
}

pub fn create_invite(
    state_dir: &Path,
    expire_secs: u64,
    endpoint_override: &[String],
) -> io::Result<()> {
    let identity = Identity::load_or_create(&state_dir.join(KEY_FILE))?;
    let node_id = identity.node_id();
    let peers_path = state_dir.join(PEERS_FILE);
    let _group = GroupState::load_or_init(peers_path, node_id)?;
    let ticket_endpoints = if endpoint_override.is_empty() {
        let Some(port) = endpoints::load_port(state_dir) else {
            return Err(io::Error::other(
                "no listen port recorded for this folder; start the daemon once \
                 (or pass --endpoint <host:port>) so the ticket can tell the \
                 joining node where to connect",
            ));
        };
        let detected = endpoints::local_endpoints(port);
        if detected.is_empty() {
            return Err(io::Error::other(
                "could not detect any local addresses; pass --endpoint <host:port>",
            ));
        }
        detected
    } else {
        endpoint_override.to_vec()
    };
    let secret_bytes = generate_secret()?;
    let secret_hex = hex(secret_bytes);
    let expires_at = now_ms()? + expire_secs.saturating_mul(1000);
    add_invite(&state_dir.join(INVITES_FILE), &secret_hex, expires_at)?;
    println!(
        "{}",
        encode_ticket(node_id, &secret_bytes, &ticket_endpoints)?
    );
    tracing::info!(
        "invite expires in {}s, endpoints {}",
        expire_secs,
        ticket_endpoints.join(",")
    );
    Ok(())
}

pub fn peers_cmd(folder: &Path) -> io::Result<()> {
    let state_dir = existing_state_dir(folder)?;
    let identity = Identity::load(&state_dir.join(KEY_FILE))?;
    let node_id = identity.node_id();
    let group = GroupState::load(state_dir.join(PEERS_FILE), node_id)?;
    let addresses = endpoints::load_address_book(&state_dir);
    for member in group.members() {
        let marker = if member.id == node_id.to_string() {
            " [self]"
        } else {
            ""
        };
        println!(
            "{:?} {}{}{}",
            member.status,
            member.id,
            marker,
            peer_name_suffix(&addresses, &member.id)
        );
    }
    Ok(())
}

/// Return `folder/.lil` if it holds a node key, without creating anything.
/// Read-only commands use this so a mistyped path reports an error instead
/// of silently becoming a new, empty node.
fn existing_state_dir(folder: &Path) -> io::Result<PathBuf> {
    let state_dir = folder.join(".lil");
    if state_dir.join(KEY_FILE).is_file() {
        return Ok(state_dir);
    }
    Err(io::Error::new(
        io::ErrorKind::NotFound,
        format!(
            "{} is not a lilswarmsync folder (no .lil/{KEY_FILE}); \
             run `lilswarmsync start` or `lilswarmsync join` first",
            folder.display()
        ),
    ))
}

pub fn status_cmd(folder: &Path) -> io::Result<()> {
    let state_dir = existing_state_dir(folder)?;
    let identity = Identity::load(&state_dir.join(KEY_FILE))?;
    let node_id = identity.node_id().to_string();
    let group = GroupState::load(state_dir.join(PEERS_FILE), identity.node_id())?;
    let addresses = endpoints::load_address_book(&state_dir);
    let entries = load_stored_entries(folder)?;
    let daemon = find_running_daemon(&state_dir);
    let live = daemon.and_then(|(pid, _)| live::read_status(&state_dir, pid));
    let now = live::unix_ms();

    match (daemon, &live) {
        (None, _) => println!("daemon    stopped"),
        (Some((pid, recorded)), live) => {
            // "running" only when the pid is provably lilswarmsync.
            // When identity cannot be checked (e.g. host-side status
            // reading a container's snapshot, whose pid belongs to
            // another namespace), say unverified instead of guessing.
            let verified = process_is_lilswarmsync(pid) == Some(true);
            let mut line = if verified {
                format!("daemon    running   pid {pid}")
            } else {
                format!("daemon    unverified pid {pid} (identity not confirmed)")
            };
            if !recorded {
                line.push_str(" (foreground)");
            }
            if let Some(live) = live {
                line.push_str(&format!(
                    ", up {}, port {}, {}",
                    live::format_uptime(now.saturating_sub(live.started_at_ms)),
                    live.port,
                    live.mode
                ));
            }
            println!("{line}");
        }
    }

    let self_name = live.as_ref().and_then(|live| live.name.as_deref());
    println!(
        "node      {}{}",
        short(&node_id),
        self_name.map(|n| format!("  {n}")).unwrap_or_default()
    );
    let live_entries = entries
        .values()
        .filter(|e| e.kind != EntryKind::Tombstone)
        .count();
    let tombstones = entries.len() - live_entries;
    let lamport = live
        .as_ref()
        .map(|live| live.lamport)
        .unwrap_or_else(|| read_stored_lamport(&state_dir));
    let root = derive_tree(&entries).root_hash;
    let tombstone_note = if tombstones > 0 {
        format!(", {tombstones} deleted")
    } else {
        String::new()
    };
    println!(
        "root      {}  ({live_entries} entries{tombstone_note}, lamport {lamport})",
        &hex(root)[..16]
    );
    if let Some(live) = &live {
        let activity = match &live.syncing {
            _ if !live.ready => "waiting for verified local state".to_string(),
            Some(syncing) => format!(
                "syncing with {} for {}",
                display_name(&addresses, &syncing.peer),
                live::format_age(now.saturating_sub(syncing.since_ms))
            ),
            None => "idle".to_string(),
        };
        println!("activity  {activity}");
    }
    println!();

    let mut rows = Vec::new();
    for member in group.members() {
        let name = peer_name(&addresses, &member.id).unwrap_or("-").to_string();
        let mut row = StatusRow {
            id: short(&member.id).to_string(),
            name,
            state: String::new(),
            lamport: "-".to_string(),
            seen: "-".to_string(),
            last_sync: "-".to_string(),
            error: None,
        };
        let peer_live = live
            .as_ref()
            .and_then(|live| live.peers.iter().find(|p| p.id == member.id));
        if member.id == node_id {
            if let Some(self_name) = self_name {
                row.name = self_name.to_string();
            }
            row.state = "self".to_string();
            row.lamport = lamport.to_string();
        } else if member.status == MemberStatus::Removed {
            row.state = "removed".to_string();
        } else if let (Some(live), Some(peer)) = (&live, peer_live) {
            row.state = live::peer_state(live, peer).to_string();
            if let Some(report) = &peer.report {
                row.lamport = report.lamport.to_string();
            }
            if let Some(seen) = peer.last_seen_ms {
                row.seen = format!("{} ago", live::format_age(now.saturating_sub(seen)));
            }
            if let Some(outcome) = &peer.last_sync {
                let age = live::format_age(now.saturating_sub(outcome.at_ms));
                row.last_sync = match (&outcome.error, outcome.applied) {
                    (Some(_), _) => format!("{age} ago, failed"),
                    (None, 1) => format!("{age} ago, 1 change"),
                    (None, n) => format!("{age} ago, {n} changes"),
                };
                row.error = outcome.error.clone();
            }
        } else {
            row.state = "active".to_string();
        }
        rows.push(row);
    }
    // Self first, then active peers, then removed ones.
    rows.sort_by_key(|row| match row.state.as_str() {
        "self" => 0,
        "removed" => 2,
        _ => 1,
    });
    print_status_rows(&rows);
    if rows.len() <= 1 {
        println!("  (no peers)");
    }
    if live.is_none() {
        println!();
        println!("live sync details are shown while the daemon is running");
    }

    Ok(())
}

struct StatusRow {
    id: String,
    name: String,
    state: String,
    lamport: String,
    seen: String,
    last_sync: String,
    error: Option<String>,
}

fn print_status_rows(rows: &[StatusRow]) {
    let width = |header: &str, f: fn(&StatusRow) -> &str| {
        rows.iter()
            .map(|row| f(row).chars().count())
            .chain([header.len()])
            .max()
            .unwrap_or(0)
    };
    let id_w = width("PEER", |r| &r.id);
    let name_w = width("NAME", |r| &r.name).min(24);
    let state_w = width("STATE", |r| &r.state);
    let lamport_w = width("LAMPORT", |r| &r.lamport);
    let seen_w = width("SEEN", |r| &r.seen);
    println!(
        "  {:id_w$}  {:name_w$}  {:state_w$}  {:>lamport_w$}  {:seen_w$}  LAST SYNC",
        "PEER", "NAME", "STATE", "LAMPORT", "SEEN"
    );
    for row in rows {
        let name: String = row.name.chars().take(name_w).collect();
        println!(
            "  {:id_w$}  {:name_w$}  {:state_w$}  {:>lamport_w$}  {:seen_w$}  {}",
            row.id, name, row.state, row.lamport, row.seen, row.last_sync
        );
        if let Some(error) = &row.error {
            let error: String = error.chars().take(160).collect();
            println!("  {:id_w$}  error: {error}", "");
        }
    }
}

fn short(id: &str) -> &str {
    id.get(..16).unwrap_or(id)
}

fn peer_name<'a>(addresses: &'a HashMap<NodeId, PeerInfo>, id: &str) -> Option<&'a str> {
    id.parse::<NodeId>()
        .ok()
        .and_then(|id| addresses.get(&id))
        .and_then(|info| info.name.as_deref())
        .filter(|name| !name.is_empty())
}

fn display_name(addresses: &HashMap<NodeId, PeerInfo>, id: &str) -> String {
    peer_name(addresses, id)
        .map(str::to_string)
        .unwrap_or_else(|| short(id).to_string())
}

fn peer_name_suffix(addresses: &HashMap<NodeId, PeerInfo>, id: &str) -> String {
    peer_name(addresses, id)
        .map(|name| format!("  {name}"))
        .unwrap_or_default()
}

/// Whether `pid` is a lilswarmsync process, when that can be checked:
/// `Some(true/false)` from the executable or command name, `None` when
/// neither source answers (other PID namespaces, non-Linux, races).
fn process_is_lilswarmsync(pid: i32) -> Option<bool> {
    let name_is_ours = |name: &str| name == "lilswarmsync" || name.starts_with("lilswarmsync-");
    #[cfg(target_os = "linux")]
    {
        if let Ok(exe) = fs::read_link(format!("/proc/{pid}/exe"))
            && let Some(name) = exe.file_name().and_then(|n| n.to_str())
        {
            return Some(name_is_ours(name.trim_end_matches(" (deleted)")));
        }
        if let Ok(comm) = fs::read_to_string(format!("/proc/{pid}/comm")) {
            return Some(name_is_ours(comm.trim()));
        }
    }
    let output = std::process::Command::new("ps")
        .args(["-p", &pid.to_string(), "-o", "comm="])
        .output()
        .ok()?;
    if !output.status.success() {
        return None;
    }
    let comm = String::from_utf8_lossy(&output.stdout);
    let base = comm.trim().rsplit('/').next().unwrap_or("");
    (!base.is_empty()).then(|| name_is_ours(base))
}

/// The running daemon's pid and whether it came from `daemon.pid`.
/// Foreground daemons (`watch`, `join`) do not write `daemon.pid`, so the
/// pid in their status snapshot is checked as well. A pid that is alive
/// but provably some other program (a recycled pid, or a container's
/// pid 1 seen from the host) does not count as the daemon.
fn find_running_daemon(state_dir: &Path) -> Option<(i32, bool)> {
    let alive = |pid: i32| pid > 0 && unsafe { libc::kill(pid, 0) } == 0;
    let daemon_alive = |pid: i32| alive(pid) && process_is_lilswarmsync(pid) != Some(false);
    let recorded = fs::read_to_string(state_dir.join(PID_FILE))
        .ok()
        .and_then(|s| s.trim().parse::<i32>().ok());
    if let Some(pid) = recorded.filter(|pid| daemon_alive(*pid)) {
        return Some((pid, true));
    }
    let snapshot: live::LiveStatus =
        serde_json::from_slice(&fs::read(state_dir.join(live::STATUS_FILE)).ok()?).ok()?;
    let pid = i32::try_from(snapshot.pid).ok()?;
    daemon_alive(pid).then_some((pid, false))
}

fn read_stored_lamport(state_dir: &Path) -> u64 {
    fs::read(state_dir.join("lamport"))
        .ok()
        .and_then(|b| b.try_into().ok())
        .map(u64::from_le_bytes)
        .unwrap_or(0)
}

pub fn dump_state_cmd(folder: &Path, prefix: Option<&str>) -> io::Result<()> {
    let entries = load_stored_entries(folder)?;
    let prefix = prefix
        .map(|p| p.trim_matches('/'))
        .filter(|p| !p.is_empty());
    for entry in entries
        .values()
        .filter(|entry| entry_matches_prefix(entry, prefix))
    {
        println!("{}", entry_dump_json(entry)?);
    }
    Ok(())
}

fn entry_matches_prefix(entry: &Entry, prefix: Option<&str>) -> bool {
    let Some(prefix) = prefix else {
        return true;
    };
    entry.path == prefix
        || entry
            .path
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn entry_dump_json(entry: &Entry) -> io::Result<String> {
    let hash = entry.content_hash.map(hex);
    serde_json::to_string(&serde_json::json!({
        "path": entry.path,
        "kind": entry_kind_name(entry.kind),
        "hash": hash,
        "target": entry.symlink_target,
        "size": entry.size,
        "mode": entry.mode,
        "owner": entry.meta.owner.map(|(uid, gid)| serde_json::json!({ "uid": uid, "gid": gid })),
        "mtime_ms": entry.meta.mtime_ms,
        "lamport": entry.version.lamport,
        "origin": entry.version.origin,
    }))
    .map_err(io::Error::other)
}

fn entry_kind_name(kind: EntryKind) -> &'static str {
    match kind {
        EntryKind::File => "file",
        EntryKind::Dir => "dir",
        EntryKind::Tombstone => "tombstone",
        EntryKind::Symlink => "symlink",
    }
}

pub fn remove_peer_cmd(state_dir: &Path, target: &str) -> io::Result<()> {
    let identity = Identity::load_or_create(&state_dir.join(KEY_FILE))?;
    let node_id = identity.node_id();
    let peers_path = state_dir.join(PEERS_FILE);
    let mut group = GroupState::load_or_init(peers_path, node_id)?;
    match group.remove_peer(target)? {
        Some(id) => {
            println!("removed {id}");
            println!("a running daemon applies and broadcasts the removal within a few seconds");
        }
        None => {
            eprintln!("no peer found matching {target:?}");
            std::process::exit(1);
        }
    }
    Ok(())
}

pub async fn join_group(
    identity: Arc<Identity>,
    address_book: AddressBook,
    state_dir: &Path,
    ticket: &str,
) -> io::Result<()> {
    let ticket = parse_join_ticket(ticket)?;
    if ticket.endpoints.is_empty() {
        return Err(io::Error::other(
            "ticket contains no endpoints; ask the inviter for a fresh one",
        ));
    }
    address_book.write().await.insert(
        ticket.issuer,
        PeerInfo {
            endpoints: ticket.endpoints.clone(),
            name: None,
        },
    );
    let rpc_client = RpcClient::new(Arc::clone(&identity), Arc::clone(&address_book));
    let members = rpc_client
        .join_group(ticket.issuer, ticket.secret, identity.node_id())
        .await?;
    GroupState::replace(&state_dir.join(PEERS_FILE), members)?;
    // Persist the issuer's endpoints so the daemon can reach it on the next
    // start without a fresh ticket.
    let book = address_book.read().await.clone();
    endpoints::save_address_book(state_dir, &book)?;
    tracing::info!("joined group via {}", ticket.issuer);
    Ok(())
}

/// Fork into the background (double-fork), redirect stdin/stdout/stderr to
/// /dev/null, and return in the surviving grandchild. The two parent processes
/// exit immediately so the calling shell gets its prompt back.
#[cfg(unix)]
pub fn daemonize() -> io::Result<()> {
    unsafe {
        match libc::fork() {
            -1 => return Err(io::Error::last_os_error()),
            0 => {}
            _ => std::process::exit(0),
        }
        if libc::setsid() == -1 {
            return Err(io::Error::last_os_error());
        }
        match libc::fork() {
            -1 => return Err(io::Error::last_os_error()),
            0 => {}
            _ => std::process::exit(0),
        }
        let devnull = libc::open(c"/dev/null".as_ptr(), libc::O_RDWR);
        if devnull >= 0 {
            libc::dup2(devnull, libc::STDIN_FILENO);
            libc::dup2(devnull, libc::STDOUT_FILENO);
            libc::dup2(devnull, libc::STDERR_FILENO);
            libc::close(devnull);
        }
    }
    Ok(())
}

#[cfg(not(unix))]
pub fn daemonize() -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "--daemon is not supported on this platform",
    ))
}

#[cfg(unix)]
pub fn stop_cmd(state_dir: &Path) -> io::Result<()> {
    let pid_path = state_dir.join(PID_FILE);
    let contents = fs::read_to_string(&pid_path)
        .map_err(|_| io::Error::other("daemon is not running (no PID file found)"))?;
    let pid: libc::pid_t = contents
        .trim()
        .parse()
        .map_err(|_| io::Error::other("invalid PID file"))?;

    // Never signal a pid that is not provably the daemon: pids get
    // recycled, and a stale file must not become a way to kill an
    // unrelated process.
    match process_is_lilswarmsync(pid) {
        Some(true) => {}
        Some(false) => {
            return Err(io::Error::other(format!(
                "PID file names process {pid}, which is not lilswarmsync; not signalling it \
                 (remove {} if it is stale)",
                pid_path.display()
            )));
        }
        None => {
            return Err(io::Error::other(format!(
                "cannot verify that process {pid} is lilswarmsync; not signalling it \
                 (stop it by hand if it is the daemon)"
            )));
        }
    }

    let rc = unsafe { libc::kill(pid, libc::SIGTERM) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::ESRCH) {
            let _ = fs::remove_file(&pid_path);
            return Err(io::Error::other(
                "daemon is not running (stale PID file removed)",
            ));
        }
        return Err(err);
    }
    let _ = fs::remove_file(&pid_path);
    println!("stopped {pid}");
    Ok(())
}

#[cfg(not(unix))]
pub fn stop_cmd(_state_dir: &Path) -> io::Result<()> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "lilswarmsync stop is not supported on this platform",
    ))
}

#[cfg(unix)]
pub fn acquire_daemon_lock(state_dir: &Path) -> io::Result<fs::File> {
    let lock_path = state_dir.join("daemon.lock");
    let file = fs::OpenOptions::new()
        .create(true)
        .truncate(false)
        .write(true)
        .open(&lock_path)?;
    file.try_lock().map_err(|err| match err {
        fs::TryLockError::WouldBlock => {
            io::Error::other("another lilswarmsync instance is already running on this folder")
        }
        fs::TryLockError::Error(err) => err,
    })?;
    Ok(file)
}

#[cfg(not(unix))]
pub fn acquire_daemon_lock(state_dir: &Path) -> io::Result<fs::File> {
    let lock_path = state_dir.join("daemon.lock");
    fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(lock_path)
        .map_err(|err| {
            if err.kind() == io::ErrorKind::AlreadyExists {
                io::Error::other("another lilswarmsync instance is already running on this folder")
            } else {
                err
            }
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dump_state_shows_owner_and_mtime() {
        let mut entry = Entry {
            path: "a.txt".to_string(),
            kind: EntryKind::File,
            content_hash: None,
            symlink_target: None,
            size: 0,
            mode: None,
            meta: crate::entries::FileMeta {
                owner: Some((1000, 100)),
                mtime_ms: Some(42),
            },
            version: crate::entries::Version {
                lamport: 1,
                origin: "n".to_string(),
            },
        };
        let json: serde_json::Value =
            serde_json::from_str(&entry_dump_json(&entry).unwrap()).unwrap();
        assert_eq!(
            json["owner"],
            serde_json::json!({ "uid": 1000, "gid": 100 })
        );
        assert_eq!(json["mtime_ms"], 42);

        entry.meta = crate::entries::FileMeta::default();
        let json: serde_json::Value =
            serde_json::from_str(&entry_dump_json(&entry).unwrap()).unwrap();
        assert!(json["owner"].is_null() && json["mtime_ms"].is_null());
    }

    fn list_tree(root: &Path) -> Vec<(PathBuf, u64, Option<std::time::SystemTime>)> {
        let mut out = Vec::new();
        let mut stack = vec![root.to_path_buf()];
        while let Some(dir) = stack.pop() {
            for entry in fs::read_dir(&dir).unwrap().flatten() {
                let meta = entry.metadata().unwrap();
                if meta.is_dir() {
                    stack.push(entry.path());
                }
                out.push((entry.path(), meta.len(), meta.modified().ok()));
            }
        }
        out.sort();
        out
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn stop_refuses_to_signal_a_non_daemon_pid() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join(".lil");
        fs::create_dir(&state_dir).unwrap();
        // The parent (cargo) is a live process that is not lilswarmsync.
        // (Spawning a child here would inherit this process's fds and
        // hold other tests' flock fds open.)
        let ppid = unsafe { libc::getppid() };
        assert!(ppid > 1);
        assert_eq!(process_is_lilswarmsync(ppid), Some(false));
        fs::write(state_dir.join(PID_FILE), ppid.to_string()).unwrap();

        let err = stop_cmd(&state_dir).unwrap_err();
        assert!(err.to_string().contains("not lilswarmsync"), "{err}");
    }

    #[test]
    fn read_only_commands_do_not_initialise_a_plain_folder() {
        let tmp = tempfile::tempdir().unwrap();
        let folder = tmp.path().join("plain");
        fs::create_dir(&folder).unwrap();

        let err = status_cmd(&folder).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
        assert!(
            err.to_string().contains("not a lilswarmsync folder"),
            "{err}"
        );
        assert_eq!(
            peers_cmd(&folder).unwrap_err().kind(),
            io::ErrorKind::NotFound
        );
        assert!(!folder.join(".lil").exists());

        let missing = tmp.path().join("typo");
        assert!(status_cmd(&missing).is_err());
        assert!(peers_cmd(&missing).is_err());
        assert!(!missing.exists());
    }

    #[test]
    fn read_only_commands_leave_state_files_untouched() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join(".lil");
        let identity = Identity::load_or_create(&state_dir.join(KEY_FILE)).unwrap();
        // A key without a peers file: the read-only path must not create it.
        let before = list_tree(tmp.path());

        status_cmd(tmp.path()).unwrap();
        peers_cmd(tmp.path()).unwrap();
        assert_eq!(list_tree(tmp.path()), before);
        assert!(!state_dir.join(PEERS_FILE).exists());

        let group = GroupState::load(state_dir.join(PEERS_FILE), identity.node_id()).unwrap();
        assert_eq!(group.members().len(), 1);
        assert_eq!(group.members()[0].id, identity.node_id().to_string());
    }

    #[test]
    fn secret_key_is_reused_from_disk() {
        let tmp = tempfile::tempdir().unwrap();
        let key_path = tmp.path().join(KEY_FILE);

        let first = Identity::load_or_create(&key_path).unwrap();
        let second = Identity::load_or_create(&key_path).unwrap();

        assert_eq!(first.node_id(), second.node_id());
        assert_eq!(fs::read(key_path).unwrap().len(), 32);
    }

    #[test]
    fn daemon_lock_rejects_second_holder() {
        let tmp = tempfile::tempdir().unwrap();

        let first = acquire_daemon_lock(tmp.path()).unwrap();
        let second = acquire_daemon_lock(tmp.path()).unwrap_err();

        assert_eq!(
            second.to_string(),
            "another lilswarmsync instance is already running on this folder"
        );
        drop(first);
        let _third = acquire_daemon_lock(tmp.path()).unwrap();
    }

    #[cfg(unix)]
    #[test]
    fn daemon_pid_is_created_on_first_start_and_removed_before_unlock() {
        let tmp = tempfile::tempdir().unwrap();
        let state_dir = tmp.path().join("new-folder/.lil");
        let pid_path = state_dir.join(PID_FILE);
        let first = DaemonGuard::acquire(&state_dir, true).unwrap();
        let pid = std::process::id().to_string();
        assert_eq!(fs::read_to_string(&pid_path).unwrap(), pid);
        assert!(DaemonGuard::acquire(&state_dir, true).is_err());
        assert_eq!(fs::read_to_string(&pid_path).unwrap(), pid);

        // A concurrent process spawn can temporarily inherit this file
        // description. Model that lifetime without relying on fork timing.
        let _inherited = first.lock.try_clone().unwrap();
        drop(first);
        assert!(!pid_path.exists());
        let replacement = DaemonGuard::acquire(&state_dir, true).unwrap();
        assert_eq!(fs::read_to_string(&pid_path).unwrap(), pid);
        drop(replacement);
        assert!(!pid_path.exists());
    }

    #[cfg(unix)]
    #[test]
    fn failed_start_preserves_existing_daemon_pid() {
        let tmp = tempfile::tempdir().unwrap();
        let _lock = acquire_daemon_lock(tmp.path()).unwrap();
        let pid_path = tmp.path().join(PID_FILE);
        fs::write(&pid_path, "12345").unwrap();
        assert!(DaemonGuard::acquire(tmp.path(), true).is_err());
        assert_eq!(fs::read_to_string(pid_path).unwrap(), "12345");
    }

    #[cfg(unix)]
    #[test]
    fn foreground_daemon_does_not_record_pid() {
        let tmp = tempfile::tempdir().unwrap();
        let _daemon = DaemonGuard::acquire(tmp.path(), false).unwrap();
        assert!(!tmp.path().join(PID_FILE).exists());
    }
}
