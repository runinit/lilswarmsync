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
/// Allow two missed 60-second heartbeats plus scheduling jitter.
pub(crate) const FRESH_FOR: Duration = Duration::from_secs(150);

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct LiveStatus {
    #[serde(default)]
    pub ready: bool,
    #[serde(default)]
    pub degraded: bool,
    pub pid: u32,
    pub started_at_ms: u64,
    pub port: u16,
    pub mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub writer_id: Option<String>,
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
    #[serde(default)]
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub probe_failed_ms: Option<u64>,
    /// Latest authenticated root received by announcement or direct probe.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub report: Option<PeerReport>,
    /// Last authenticated contact, including non-root announcements.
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
    #[serde(default)]
    pub received_at_ms: u64,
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
    reports: HashMap<NodeId, PeerReport>,
    failed_probes: HashMap<NodeId, u64>,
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

    /// Status is observational. Direct probes must not supply the
    /// announcement evidence used to collect tombstones.
    pub fn note_root(
        &self,
        peer: NodeId,
        state: [u8; 32],
        live: [u8; 32],
        lamport: u64,
        direct: bool,
    ) {
        let mut inner = self.lock();
        let now = unix_ms();
        inner.last_seen.insert(peer, now);
        if direct {
            inner.failed_probes.remove(&peer);
        } else if inner
            .reports
            .get(&peer)
            .is_some_and(|r| lamport < r.lamport)
        {
            // An out-of-order announcement proves contact, but says
            // nothing about the freshness of the newer root.
            return;
        }
        inner.reports.insert(
            peer,
            PeerReport {
                received_at_ms: now,
                state_root: hex(state),
                live_root: hex(live),
                lamport,
            },
        );
    }

    pub fn probe_failed(&self, peer: NodeId) {
        self.lock().failed_probes.insert(peer, unix_ms());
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
    let (ready, lamport, state_root, live_root, writer_id) = {
        let state = shared.state.read().await;
        (
            state.is_ready(),
            state.lamport(),
            state.root_hash(),
            state.live_root_hash(),
            state.writer().map(|id| id.to_string()),
        )
    };
    let members = shared.group.read().await.members();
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
                state: String::new(),
                name: id
                    .and_then(|id| addresses.get(&id))
                    .and_then(|info| info.name.clone()),
                report: id.and_then(|id| activity.reports.get(&id).cloned()),
                probe_failed_ms: id.and_then(|id| activity.failed_probes.get(&id).copied()),
                last_seen_ms: id.and_then(|id| activity.last_seen.get(&id).copied()),
                last_sync: id.and_then(|id| activity.last_sync.get(&id).cloned()),
                endpoint: id
                    .and_then(|id| addresses.get(&id))
                    .and_then(|info| info.endpoints.first().cloned()),
            }
        })
        .collect();

    let mut status = LiveStatus {
        ready,
        degraded: !ready,
        pid: std::process::id(),
        started_at_ms: info.started_at_ms,
        port: info.port,
        mode: info.mode.clone(),
        name: info.name.clone(),
        writer_id,
        lamport,
        state_root: hex(state_root),
        live_root: hex(live_root),
        syncing: activity.current_sync.map(|(peer, since_ms)| SyncingNow {
            peer: peer.to_string(),
            since_ms,
        }),
        peers,
    };
    status.refresh_health(unix_ms());
    status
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
    let mut status: LiveStatus = serde_json::from_slice(&bytes).ok()?;
    status.refresh_health(unix_ms());
    (i64::from(status.pid) == i64::from(pid)).then_some(status)
}

pub fn unix_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis() as u64)
        .unwrap_or(0)
}

impl LiveStatus {
    /// Re-evaluate on read, too. An old snapshot must age even if the
    /// status writer is stuck or has not yet published its next tick.
    fn refresh_health(&mut self, now: u64) {
        self.degraded = !self.ready;
        for peer in &mut self.peers {
            let syncing = self.syncing.as_ref().is_some_and(|s| s.peer == peer.id);
            let state = peer_state(
                peer,
                self.ready,
                syncing,
                &self.state_root,
                &self.live_root,
                now,
            );
            self.degraded |= state != "synced";
            peer.state = state.into();
        }
    }
}

fn peer_state(
    peer: &PeerLive,
    ready: bool,
    syncing: bool,
    state: &str,
    live: &str,
    now: u64,
) -> &'static str {
    let fresh = |at| {
        now.checked_sub(at)
            .is_some_and(|age| Duration::from_millis(age) < FRESH_FOR)
    };
    if peer.endpoint.is_none() {
        return "no route";
    }
    if peer.probe_failed_ms.is_some() {
        return "probe failed";
    }
    let Some(seen) = peer.last_seen_ms else {
        return "unconfirmed";
    };
    if !fresh(seen) {
        return "stale contact";
    }
    if !ready {
        return "waiting";
    }
    if syncing {
        return "syncing";
    }
    match &peer.report {
        None => "waiting",
        Some(report) if !fresh(report.received_at_ms) => "stale root",
        Some(report) if report.state_root == state && report.live_root == live => "synced",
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
            degraded: true,
            pid: 42,
            started_at_ms: 1,
            port: 4000,
            mode: "fs-events".into(),
            name: Some("alpha".into()),
            writer_id: None,
            lamport: 7,
            state_root: "aa".into(),
            live_root: "bb".into(),
            syncing: None,
            peers: vec![PeerLive {
                id: "p1".into(),
                name: None,
                state: "no route".into(),
                probe_failed_ms: None,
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
    fn stale_snapshot_cannot_keep_a_peer_synced() {
        let tmp = tempfile::tempdir().unwrap();
        let mut status = sample();
        let peer = &mut status.peers[0];
        peer.endpoint = Some("127.0.0.1:1".into());
        peer.last_seen_ms = Some(1);
        peer.report = Some(PeerReport {
            received_at_ms: 1,
            lamport: 7,
            state_root: status.state_root.clone(),
            live_root: status.live_root.clone(),
        });
        status.refresh_health(1);
        assert!(!status.degraded);
        write_status(&tmp.path().join(STATUS_FILE), &status).unwrap();
        let aged = read_status(tmp.path(), 42).unwrap();
        assert!(aged.degraded);
        assert_eq!(aged.peers[0].state, "stale contact");
    }

    #[test]
    fn old_announcements_only_refresh_contact() {
        let status = StatusState::default();
        let peer = NodeId::from_bytes([1; 32]);
        status.note_root(peer, [2; 32], [3; 32], 7, true);
        status.probe_failed(peer);
        let previous = {
            let mut inner = status.lock();
            inner.last_seen.insert(peer, 1);
            let report = inner.reports.get_mut(&peer).unwrap();
            report.received_at_ms = 1;
            report.clone()
        };
        status.note_root(peer, [4; 32], [5; 32], 6, false);
        {
            let inner = status.lock();
            assert!(inner.last_seen[&peer] > 1);
            assert_eq!(inner.reports[&peer], previous);
            assert!(inner.failed_probes.contains_key(&peer));
        }
        // A heartbeat can confirm the same version, but only a direct
        // response confirms that outbound probes work again.
        status.note_root(peer, [2; 32], [3; 32], 7, false);
        assert!(status.lock().reports[&peer].received_at_ms > 1);
        assert!(status.lock().failed_probes.contains_key(&peer));
        status.note_root(peer, [2; 32], [3; 32], 7, true);
        assert!(!status.lock().failed_probes.contains_key(&peer));
    }

    #[test]
    fn contact_route_and_report_age_are_independent() {
        let mut status = sample();
        let now = 1_000_000;
        let check = |s: &mut LiveStatus, when, expected: &str| {
            s.refresh_health(when);
            assert_eq!(s.peers[0].state, expected);
            assert_eq!(s.degraded, expected != "synced");
        };
        check(&mut status, now, "no route");
        status.peers[0].endpoint = Some("127.0.0.1:1".into());
        check(&mut status, now, "unconfirmed");
        status.peers[0].last_seen_ms = Some(now);
        check(&mut status, now, "waiting");
        status.peers[0].report = Some(PeerReport {
            received_at_ms: now,
            lamport: 7,
            state_root: "aa".into(),
            live_root: "bb".into(),
        });
        check(&mut status, now, "synced");
        check(&mut status, now - 1, "stale contact");
        let later = now + FRESH_FOR.as_millis() as u64;
        check(&mut status, later, "stale contact");
        status.peers[0].last_seen_ms = Some(later);
        check(&mut status, later, "stale root");
        let report = status.peers[0].report.as_mut().unwrap();
        report.received_at_ms = later;
        report.live_root = "cc".into();
        check(&mut status, later, "out of sync");
        status.syncing = Some(SyncingNow {
            peer: "p1".into(),
            since_ms: later,
        });
        check(&mut status, later, "syncing");
        status.peers[0].probe_failed_ms = Some(later);
        check(&mut status, later, "probe failed");
        status.peers[0].endpoint = None;
        check(&mut status, later, "no route");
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
