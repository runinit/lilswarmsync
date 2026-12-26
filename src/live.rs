//! Live daemon status for `lilswarmsync status`.
//!
//! The daemon's sync activity and peer reports live only in its memory, and
//! `status` is a separate, read-only process. The daemon therefore writes a
//! small snapshot to `.lil/status.json` whenever it changes (checked once per
//! second) and removes it on shutdown. `status` trusts the snapshot only
//! while the daemon that wrote it is still running.

use crate::group::MemberStatus;
use crate::identity::NodeId;
use crate::state::hex;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs;
use std::io;
use std::path::Path;
use std::sync::Mutex as StdMutex;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

pub const STATUS_FILE: &str = "status.json";

/// How often the daemon refreshes `status.json` (only written on change).
const WRITE_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveStatus {
    #[serde(default)]
    pub ready: bool,
    pub pid: u32,
    pub started_at_ms: u64,
    pub port: u16,
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub lamport: u64,
    pub state_root: String,
    pub live_root: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub syncing: Option<SyncingNow>,
    #[serde(default)]
    pub peers: Vec<PeerLive>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyncingNow {
    pub peer: String,
    pub since_ms: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerLive {
    pub id: String,
    /// Latest root the peer announced.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<PeerReport>,
    /// When the daemon last received any announcement from the peer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_seen_ms: Option<u64>,
    /// Outcome of the last sync this daemon ran against the peer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_sync: Option<SyncOutcome>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct PeerReport {
    pub lamport: u64,
    pub state_root: String,
    pub live_root: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SyncOutcome {
    pub at_ms: u64,
    pub applied: usize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// In-memory activity the daemon records for status reporting.
#[derive(Default)]
pub struct StatusState {
    inner: StdMutex<StatusInner>,
}

#[derive(Default, Clone)]
struct StatusInner {
    current_sync: Option<(NodeId, u64)>,
    last_seen: HashMap<NodeId, u64>,
    last_sync: HashMap<NodeId, SyncOutcome>,
}

impl StatusState {
    fn lock(&self) -> std::sync::MutexGuard<'_, StatusInner> {
        self.inner.lock().unwrap_or_else(|err| err.into_inner())
    }

    pub fn begin_sync(&self, peer: NodeId) {
        self.lock().current_sync = Some((peer, unix_ms()));
    }

    pub fn end_sync(&self, peer: NodeId) {
        let mut inner = self.lock();
        if inner.current_sync.is_some_and(|(active, _)| active == peer) {
            inner.current_sync = None;
        }
    }

    pub fn current_sync(&self) -> Option<NodeId> {
        self.lock().current_sync.map(|(peer, _)| peer)
    }

    pub fn note_seen(&self, peer: NodeId) {
        self.lock().last_seen.insert(peer, unix_ms());
    }

    pub fn record_sync(&self, peer: NodeId, applied: usize, error: Option<String>) {
        let outcome = SyncOutcome {
            at_ms: unix_ms(),
            applied,
            error,
        };
        self.lock().last_sync.insert(peer, outcome);
    }
}

/// Fixed facts about the running daemon.
#[derive(Clone)]
pub struct DaemonInfo {
    pub started_at_ms: u64,
    pub port: u16,
    pub mode: String,
    pub name: Option<String>,
}

pub async fn writer_loop(shared: crate::daemon::DaemonShared, info: DaemonInfo) {
    let path = shared.state_dir.join(STATUS_FILE);
    let mut last_written: Option<LiveStatus> = None;
    let mut interval = tokio::time::interval(WRITE_INTERVAL);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        interval.tick().await;
        let status = collect(&shared, &info).await;
        if last_written.as_ref() == Some(&status) {
            continue;
        }
        match write_status(&path, &status) {
            Ok(()) => last_written = Some(status),
            Err(err) => tracing::debug!("could not write {}: {err}", path.display()),
        }
    }
}

pub(crate) async fn collect(shared: &crate::daemon::DaemonShared, info: &DaemonInfo) -> LiveStatus {
    let (ready, lamport, state_root, live_root) = {
        let state = shared.state.read().await;
        (
            state.is_ready(),
            state.lamport(),
            state.root_hash(),
            state.live_root_hash(),
        )
    };
    let members = shared.group.read().await.members();
    let reports = shared.root_reports.read().await;
    let addresses = shared.address_book.read().await;
    let activity = shared.status.lock().clone();

    let peers = members
        .iter()
        .filter(|member| member.id != shared.local_origin)
        .filter(|member| member.status == MemberStatus::Active)
        .map(|member| {
            let id = member.id.parse::<NodeId>().ok();
            PeerLive {
                id: member.id.clone(),
                report: reports.get(&member.id).map(|report| PeerReport {
                    lamport: report.lamport,
                    state_root: hex(report.state_root),
                    live_root: hex(report.live_root),
                }),
                last_seen_ms: id.and_then(|id| activity.last_seen.get(&id).copied()),
                last_sync: id.and_then(|id| activity.last_sync.get(&id).cloned()),
                endpoint: id
                    .and_then(|id| addresses.get(&id))
                    .and_then(|info| info.endpoints.first().cloned()),
            }
        })
        .collect();

    LiveStatus {
        ready,
        pid: std::process::id(),
        started_at_ms: info.started_at_ms,
        port: info.port,
        mode: info.mode.clone(),
        name: info.name.clone(),
        lamport,
        state_root: hex(state_root),
        live_root: hex(live_root),
        syncing: activity.current_sync.map(|(peer, since_ms)| SyncingNow {
            peer: peer.to_string(),
            since_ms,
        }),
        peers,
    }
}

/// Write without fsync: the file is rewritten often and is worthless after
/// a crash, but readers must never see a partial file, hence the rename.
fn write_status(path: &Path, status: &LiveStatus) -> io::Result<()> {
    let bytes = serde_json::to_vec_pretty(status).map_err(io::Error::other)?;
    let tmp = path.with_file_name(format!(".{STATUS_FILE}.{}.tmp", std::process::id()));
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path).inspect_err(|_| {
        let _ = fs::remove_file(&tmp);
    })
}

pub fn remove_status_file(state_dir: &Path) {
    let _ = fs::remove_file(state_dir.join(STATUS_FILE));
}

/// Read the snapshot written by the daemon with process id `pid`. A file
/// left behind by another (dead or replaced) process is ignored.
pub fn read_status(state_dir: &Path, pid: i32) -> Option<LiveStatus> {
    let bytes = fs::read(state_dir.join(STATUS_FILE)).ok()?;
    let status: LiveStatus = serde_json::from_slice(&bytes).ok()?;
    (i64::from(status.pid) == i64::from(pid)).then_some(status)
}

pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

/// Peer state as shown by `status`.
pub fn peer_state(status: &LiveStatus, peer: &PeerLive) -> &'static str {
    if !status.ready {
        return "waiting";
    }
    if status
        .syncing
        .as_ref()
        .is_some_and(|syncing| syncing.peer == peer.id)
    {
        return "syncing";
    }
    match &peer.report {
        None => "waiting",
        Some(report)
            if report.state_root == status.state_root && report.live_root == status.live_root =>
        {
            "synced"
        }
        Some(_) => "out of sync",
    }
}

/// Compact age such as `4s`, `12m`, `3h` or `2d`.
pub fn format_age(ms: u64) -> String {
    let secs = ms / 1000;
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m", secs / 60),
        3600..86_400 => format!("{}h", secs / 3600),
        _ => format!("{}d", secs / 86_400),
    }
}

/// Longer uptime such as `45s`, `5m12s`, `3h04m` or `2d03h`.
pub fn format_uptime(ms: u64) -> String {
    let secs = ms / 1000;
    match secs {
        0..60 => format!("{secs}s"),
        60..3600 => format!("{}m{:02}s", secs / 60, secs % 60),
        3600..86_400 => format!("{}h{:02}m", secs / 3600, (secs % 3600) / 60),
        _ => format!("{}d{:02}h", secs / 86_400, (secs % 86_400) / 3600),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> LiveStatus {
        LiveStatus {
            ready: true,
            pid: 42,
            started_at_ms: 1,
            port: 4000,
            mode: "fs-events".into(),
            name: Some("alpha".into()),
            lamport: 7,
            state_root: "aa".into(),
            live_root: "bb".into(),
            syncing: None,
            peers: vec![PeerLive {
                id: "p1".into(),
                report: None,
                last_seen_ms: None,
                last_sync: None,
                endpoint: None,
            }],
        }
    }

    #[test]
    fn status_file_roundtrips_only_for_its_writer() {
        let tmp = tempfile::tempdir().unwrap();
        let status = sample();
        write_status(&tmp.path().join(STATUS_FILE), &status).unwrap();
        assert_eq!(read_status(tmp.path(), 42), Some(status));
        assert_eq!(read_status(tmp.path(), 43), None);
        remove_status_file(tmp.path());
        assert_eq!(read_status(tmp.path(), 42), None);
        assert_eq!(fs::read_dir(tmp.path()).unwrap().count(), 0);
    }

    #[test]
    fn peer_state_reflects_roots_and_activity() {
        let mut status = sample();
        let mut peer = status.peers[0].clone();
        assert_eq!(peer_state(&status, &peer), "waiting");

        peer.report = Some(PeerReport {
            lamport: 7,
            state_root: "aa".into(),
            live_root: "bb".into(),
        });
        assert_eq!(peer_state(&status, &peer), "synced");

        peer.report.as_mut().unwrap().live_root = "cc".into();
        assert_eq!(peer_state(&status, &peer), "out of sync");

        status.syncing = Some(SyncingNow {
            peer: "p1".into(),
            since_ms: 0,
        });
        assert_eq!(peer_state(&status, &peer), "syncing");
    }

    #[test]
    fn ages_are_compact() {
        assert_eq!(format_age(4_000), "4s");
        assert_eq!(format_age(125_000), "2m");
        assert_eq!(format_age(7_200_000), "2h");
        assert_eq!(format_age(200_000_000), "2d");
        assert_eq!(format_uptime(312_000), "5m12s");
        assert_eq!(format_uptime(11_040_000), "3h04m");
    }
}
