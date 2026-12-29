//! The sync daemon: main event loop, filesystem-change handling, peer
//! announcement fanout, remote reconciliation dispatch, and GC triggering.

use crate::commands::{DaemonGuard, INVITES_FILE, KEY_FILE, PEERS_FILE};
use crate::endpoints::{self, AddressBook};
use crate::fanout::{Fanout, WIDTH};
use crate::group::{GroupState, MemberEntry, MemberStatus};
use crate::identity::{Identity, NodeId};
use crate::live;
use crate::message::{GossipMessage, TreeHint};
use crate::rpc::{self, RpcClient};
use crate::state::{Change, FolderState, GcWatermark};
use crate::sync;
use crate::ui::{
    StateSnapshot, StatusState, print_changes, print_remote_message, print_start, status_view_loop,
    summarize_message,
};
use crate::watcher;
use std::collections::BTreeSet;
use std::fs;
use std::io;
use std::path::PathBuf;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering as AtomicOrdering},
};
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, RwLock, mpsc};

const MAX_FILESYSTEM_CHANGED_BYTES: usize = 3_000;
const SYNC_STATE_HEARTBEAT_SECS: u64 = 60;
const PEERS_HEARTBEAT_SECS: u64 = 300;
/// How often to pick up `peers.json` edits made by CLI commands (e.g. a
/// `remove`) while the daemon runs.
const MEMBERSHIP_RELOAD_SECS: u64 = 2;
/// Safety-net full rescan in watcher mode, catching changes whose events
/// the OS dropped without reporting an overflow.
const PERIODIC_RESCAN_SECS: u64 = 600;

#[derive(Default)]
pub struct SyncActivity {
    pending_rescan: AtomicBool,
    drain_scheduled: AtomicBool,
}

impl SyncActivity {
    pub fn defer_rescan(&self) {
        self.pending_rescan.store(true, AtomicOrdering::SeqCst);
    }

    pub fn take_pending_rescan(&self) -> bool {
        self.pending_rescan.swap(false, AtomicOrdering::SeqCst)
    }

    /// Returns true if the caller should spawn the (single) task that runs
    /// deferred rescans once the reconcile gate frees up.
    fn schedule_drain(&self) -> bool {
        !self.drain_scheduled.swap(true, AtomicOrdering::SeqCst)
    }

    fn drain_started(&self) {
        self.drain_scheduled.store(false, AtomicOrdering::SeqCst);
    }
}

/// One peer's latest advertised roots awaiting (or undergoing) a
/// reconcile.
#[derive(Clone)]
pub struct ProbeRequest {
    state_root: [u8; 32],
    live_root: [u8; 32],
    lamport: u64,
    hint: Option<TreeHint>,
    use_advertised_root: bool,
}

#[derive(Clone)]
pub struct DaemonShared {
    pub state: Arc<RwLock<FolderState>>,
    pub group: Arc<RwLock<GroupState>>,
    pub root_reports: Arc<RwLock<RootReports>>,
    pub downloads: sync::DownloadCoordinator,
    pub sync_activity: Arc<SyncActivity>,
    pub reconcile_gate: Arc<Mutex<()>>,
    pub status: Arc<StatusState>,
    pub publisher: RpcClient,
    pub local_origin: String,
    pub address_book: AddressBook,
    pub state_dir: PathBuf,
    /// Only a background daemon holding the folder lock accepts stop.
    pub stop_folder: Option<[u64; 2]>,
    pub stop_requested: Arc<tokio::sync::Notify>,
    probe_coalescer: Arc<Fanout<ProbeRequest>>,
}

#[derive(Clone, Eq, PartialEq)]
struct SyncPublishMarker {
    state_root: [u8; 32],
    live_root: [u8; 32],
    lamport: u64,
    gc_watermark: GcWatermark,
}

impl SyncPublishMarker {
    fn from_snapshot(snapshot: &StateSnapshot) -> Self {
        Self {
            state_root: snapshot.state_root,
            live_root: snapshot.live_root,
            lamport: snapshot.lamport,
            gc_watermark: snapshot.gc_watermark.clone(),
        }
    }
}

#[derive(Default)]
struct PublishTracker {
    last_sync: Option<SyncPublishMarker>,
    last_sync_at: Option<Instant>,
    last_peers: Option<Vec<PeerPublishMarker>>,
    last_peers_at: Option<Instant>,
}

#[derive(Clone, Eq, PartialEq)]
struct PeerPublishMarker {
    id: String,
    status: MemberStatus,
    lamport: u64,
}

impl PublishTracker {
    fn should_publish_sync(&self, snapshot: &StateSnapshot) -> bool {
        let marker = SyncPublishMarker::from_snapshot(snapshot);
        self.last_sync.as_ref() != Some(&marker)
            || self
                .last_sync_at
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(SYNC_STATE_HEARTBEAT_SECS))
    }

    fn mark_sync(&mut self, snapshot: &StateSnapshot) {
        self.last_sync = Some(SyncPublishMarker::from_snapshot(snapshot));
        self.last_sync_at = Some(Instant::now());
    }

    fn should_publish_peers(&self, members: &[MemberEntry]) -> bool {
        let marker = peer_publish_marker(members);
        self.last_peers.as_ref() != Some(&marker)
            || self
                .last_peers_at
                .is_none_or(|at| at.elapsed() >= Duration::from_secs(PEERS_HEARTBEAT_SECS))
    }

    fn mark_peers(&mut self, members: &[MemberEntry]) {
        self.last_peers = Some(peer_publish_marker(members));
        self.last_peers_at = Some(Instant::now());
    }
}

fn peer_publish_marker(members: &[MemberEntry]) -> Vec<PeerPublishMarker> {
    members
        .iter()
        .map(|member| PeerPublishMarker {
            id: member.id.clone(),
            status: member.status.clone(),
            lamport: member.lamport,
        })
        .collect()
}

#[derive(Clone, Copy)]
pub struct RootReport {
    received: Instant,
    pub state_root: [u8; 32],
    pub live_root: [u8; 32],
    pub lamport: u64,
}

#[derive(Default)]
pub struct RootReports {
    reports: std::collections::BTreeMap<String, RootReport>,
}

impl RootReports {
    pub fn update(&mut self, origin: String, report: RootReport) {
        let apply = self
            .reports
            .get(&origin)
            .is_none_or(|old| report.lamport >= old.lamport);
        if apply {
            self.reports.insert(origin, report);
        }
    }

    pub fn all_active_match(&self, local_root: [u8; 32], active_peer_ids: &[String]) -> bool {
        active_peer_ids.iter().all(|id| {
            self.reports.get(id).is_some_and(|report| {
                report.received.elapsed() < live::FRESH_FOR && report.state_root == local_root
            })
        })
    }
}

pub enum RunMode {
    Background,
    Foreground { status: bool },
}

#[allow(clippy::too_many_arguments)]
pub async fn run_sync(
    folder: PathBuf,
    name: Option<String>,
    poll: bool,
    interval_ms: u64,
    announce_interval_secs: u64,
    run_mode: RunMode,
    port: Option<u16>,
    opts: crate::cli::SyncOptions,
) -> io::Result<()> {
    let (status, record_pid) = match run_mode {
        RunMode::Background => (false, true),
        RunMode::Foreground { status } => (status, false),
    };
    fs::create_dir_all(&folder)?;

    let state_dir = folder.join(".lil");
    fs::create_dir_all(&state_dir)?;

    let _daemon = DaemonGuard::acquire(&state_dir, record_pid)?;
    let stop_folder = record_pid
        .then(|| crate::control::folder_id(&folder))
        .transpose()?;
    if crate::entries::init_owner_tracking(!opts.no_preserve_owner) {
        tracing::info!("syncing file ownership (running as root)");
    }
    let group_key = match &opts.group_key_file {
        Some(path) => Some(Arc::new(crate::groupkey::GroupKey::load(path)?)),
        None => None,
    };
    if group_key.is_none() && !opts.seed.is_empty() {
        return Err(io::Error::other("--seed requires --group-key-file"));
    }
    let started_at_ms = live::unix_ms();
    // A snapshot left by a crashed daemon is ignored by its pid anyway.
    live::remove_status_file(&state_dir);

    let identity = Arc::new(Identity::load_or_create(&state_dir.join(KEY_FILE))?);
    let local_id = identity.node_id();
    let local_origin = local_id.to_string();
    let peers_path = state_dir.join(PEERS_FILE);
    let invites_path = state_dir.join(INVITES_FILE);
    let group = Arc::new(RwLock::new(GroupState::load_or_init(peers_path, local_id)?));
    let bootstrap = group.read().await.active_peers();
    let state = {
        // Start control and discovery quickly. The loaded roots remain
        // private until the initial gated scan verifies the volume.
        let folder = folder.clone();
        let origin = local_origin.clone();
        let s = tokio::task::spawn_blocking(move || FolderState::load_index(folder, origin))
            .await
            .map_err(io::Error::other)??;
        Arc::new(RwLock::new(s))
    };
    let root_reports = Arc::new(RwLock::new(RootReports::default()));
    let downloads = sync::DownloadCoordinator::default();
    let sync_activity = Arc::new(SyncActivity::default());
    let reconcile_gate = Arc::new(Mutex::new(()));
    let status_state = Arc::new(StatusState::default());

    // Bounded queues: overload collapses into a full rescan (fs) or a
    // dropped announcement the heartbeat repeats (rpc), instead of
    // unbounded memory growth behind a slow reconcile.
    let (fs_tx, mut fs_rx) = mpsc::channel::<Vec<PathBuf>>(64);
    let (rpc_event_tx, mut rpc_event_rx) = mpsc::channel(256);
    let watch_root = state.read().await.root().to_path_buf();
    let _watcher = watcher::spawn(watch_root, interval_ms, poll, fs_tx)?;

    let address_book = endpoints::new_address_book();
    {
        let stored = endpoints::load_address_book(&state_dir);
        if !stored.is_empty() {
            tracing::info!("loaded {} peer endpoints", stored.len());
            *address_book.write().await = stored;
        }
    }
    // Reuse the last listen port so gossiped endpoints stay valid across
    // restarts; --port overrides and becomes the new persisted port.
    let requested_port = port
        .or_else(|| endpoints::load_port(&state_dir))
        .unwrap_or(0);
    let (rpc_port, _rpc_server) = rpc::spawn_server(
        Arc::clone(&identity),
        Arc::clone(&state),
        Arc::clone(&group),
        invites_path,
        rpc_event_tx.clone(),
        requested_port,
        group_key.clone(),
    )
    .await?;
    endpoints::save_port(&state_dir, rpc_port)?;
    let rpc_client = RpcClient::new(Arc::clone(&identity), Arc::clone(&address_book))
        .with_status(Arc::clone(&status_state));
    if let Some(key) = &group_key {
        tracing::info!("group key loaded; {} seed(s)", opts.seed.len());
        if !opts.seed.is_empty() {
            tokio::spawn(key_join_loop(
                rpc_client.clone(),
                Arc::clone(key),
                opts.seed.clone(),
                Arc::clone(&group),
                Arc::clone(&address_book),
                state_dir.clone(),
                rpc_event_tx,
            ));
        }
    }
    let shared = DaemonShared {
        stop_folder,
        stop_requested: Arc::default(),
        state: Arc::clone(&state),
        group: Arc::clone(&group),
        root_reports: Arc::clone(&root_reports),
        downloads: downloads.clone(),
        sync_activity: Arc::clone(&sync_activity),
        reconcile_gate: Arc::clone(&reconcile_gate),
        status: Arc::clone(&status_state),
        publisher: rpc_client.clone(),
        local_origin: local_origin.clone(),
        address_book: Arc::clone(&address_book),
        state_dir: state_dir.clone(),
        probe_coalescer: Arc::default(),
    };

    {
        let state = state.read().await;
        print_start(&state, local_id, rpc_port, &bootstrap, poll, interval_ms);
    }

    publish_peers(&rpc_client, Arc::clone(&group), &local_origin).await;
    publish_endpoints(
        &rpc_client,
        Arc::clone(&group),
        &local_origin,
        rpc_port,
        name.as_deref(),
    )
    .await;
    request_peer_lists(
        rpc_client.clone(),
        Arc::clone(&group),
        bootstrap.clone(),
        rpc_client.clone(),
        local_origin.clone(),
    );
    let mut publish_tracker = PublishTracker::default();
    {
        let group = group.read().await;
        publish_tracker.mark_peers(&group.members());
    }
    let daemon_info = live::DaemonInfo {
        started_at_ms,
        port: rpc_port,
        mode: if poll {
            format!("poll {}ms", interval_ms.max(50))
        } else {
            "fs-events".to_string()
        },
        name: name.clone(),
    };
    tokio::spawn(live::writer_loop(shared.clone(), daemon_info.clone()));
    // Take the gate before accepting requests or running the event loop.
    let initial_gate = Arc::clone(&shared.reconcile_gate).lock_owned().await;
    crate::control::spawn(shared.clone(), Arc::new(daemon_info.clone()));
    if status {
        tokio::spawn(status_view_loop(shared.clone(), daemon_info));
    }
    {
        let shared = shared.clone();
        tokio::spawn(async move {
            let _gate = initial_gate;
            tracing::info!("initial scan started");
            let started = Instant::now();
            match apply_filesystem_paths(&shared, Vec::new()).await {
                Ok(snapshot) if snapshot.ready => tracing::info!(
                    "initial scan done elapsed_ms={}",
                    started.elapsed().as_millis()
                ),
                Ok(_) => tracing::info!("initial scan superseded by deferred rescan"),
                Err(err) => tracing::warn!("initial scan failed: {err}"),
            }
        });
    }

    let mut announce_interval =
        tokio::time::interval(Duration::from_secs(announce_interval_secs.max(1)));
    announce_interval.tick().await;
    let mut membership_interval =
        tokio::time::interval(Duration::from_secs(MEMBERSHIP_RELOAD_SECS));
    membership_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut rescan_interval = tokio::time::interval(Duration::from_secs(PERIODIC_RESCAN_SECS));
    rescan_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    rescan_interval.tick().await;
    let shutdown = shutdown_signal(&shared.stop_requested);
    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => {
                tracing::info!("shutdown signal received");
                live::remove_status_file(&state_dir);
                crate::control::remove_socket(&state_dir);
                return Ok(());
            }
            Some(paths) = fs_rx.recv() => {
                handle_filesystem_event(&shared, paths).await;
            }
            _ = rescan_interval.tick(), if !poll => {
                tracing::debug!("periodic full rescan");
                handle_filesystem_event(&shared, Vec::new()).await;
            }
            _ = membership_interval.tick() => {
                let reloaded = group.write().await.reload_if_changed();
                match reloaded {
                    Ok(update) if update.changed => {
                        tracing::info!(
                            "peers.json changed on disk active={}",
                            update.active_peers.len()
                        );
                        if update.removed_self {
                            tracing::warn!("this node is marked removed from the group");
                        }
                        publish_peers(&rpc_client, Arc::clone(&group), &local_origin).await;
                    }
                    Ok(_) => {}
                    Err(err) => tracing::warn!("could not reload peers.json: {err}"),
                }
            }
            Some(event) = rpc_event_rx.recv() => {
                match event {
                    rpc::RpcEvent::PeerJoined { peer } => {
                        shared.status.note_seen(peer);
                        tracing::info!("peer joined {peer}");
                        publish_peers(&rpc_client, Arc::clone(&group), &local_origin).await;
                        publish_endpoints(
                            &rpc_client,
                            Arc::clone(&group),
                            &local_origin,
                            rpc_port,
                            name.as_deref(),
                        )
                        .await;
                    }
                    rpc::RpcEvent::Announcement { peer, message, source_ip } => {
                        tracing::debug!("announcement from {peer}");
                        if let Err(err) =
                            handle_announcement(peer, message, source_ip, shared.clone()).await
                        {
                            tracing::warn!("announcement handling failed for peer {peer}: {err}");
                        }
                    }
                }
            }
            _ = announce_interval.tick() => {
                let snapshot = {
                    let state = state.read().await;
                    StateSnapshot::from_state(&state)
                };
                if snapshot.ready && publish_tracker.should_publish_sync(&snapshot) {
                    publish_sync_state(&rpc_client, Arc::clone(&group), &snapshot, &local_origin).await;
                    publish_tracker.mark_sync(&snapshot);
                }
                let members = {
                    let group = group.read().await;
                    group.members()
                };
                if publish_tracker.should_publish_peers(&members) {
                    publish_peers(&rpc_client, Arc::clone(&group), &local_origin).await;
                    publish_endpoints(
                        &rpc_client,
                        Arc::clone(&group),
                        &local_origin,
                        rpc_port,
                        name.as_deref(),
                    )
                    .await;
                    publish_tracker.mark_peers(&members);
                }
            }
        }
    }
}

/// How often seeds are re-resolved and unknown addresses tried.
const KEY_JOIN_INTERVAL: Duration = Duration::from_secs(30);
const KEY_JOIN_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(10);
/// A failing seed is reported at `warn` at most this often, then at `debug`.
const KEY_JOIN_WARN_INTERVAL: Duration = Duration::from_secs(600);

/// Rate-limits seed-loop warnings per seed or address, so a misconfigured
/// seed is visible at `info` without repeating every round.
#[derive(Default)]
struct SeedWarnings {
    last: std::collections::HashMap<String, std::time::Instant>,
}

impl SeedWarnings {
    fn report(&mut self, key: String, message: std::fmt::Arguments<'_>) {
        if self.due(key, std::time::Instant::now()) {
            tracing::warn!("{message}");
        } else {
            tracing::debug!("{message}");
        }
    }

    /// Whether `key` should warn now; records the warning if so.
    fn due(&mut self, key: String, now: std::time::Instant) -> bool {
        let due = self
            .last
            .get(&key)
            .is_none_or(|at| now.duration_since(*at) >= KEY_JOIN_WARN_INTERVAL);
        if due {
            self.last.insert(key, now);
        }
        due
    }

    fn clear(&mut self, key: &str) {
        self.last.remove(key);
    }
}

/// Keep joining through the seed list with the group key: resolve every
/// seed, skip addresses that already belong to an active member (or to this
/// node), and key-join the rest. Joins are idempotent and ledgers merge by
/// Lamport clock, so nodes that start at the same time converge.
async fn key_join_loop(
    rpc: RpcClient,
    key: Arc<crate::groupkey::GroupKey>,
    seeds: Vec<String>,
    group: Arc<RwLock<GroupState>>,
    address_book: AddressBook,
    state_dir: PathBuf,
    events: mpsc::Sender<rpc::RpcEvent>,
) {
    let mut own_addrs = std::collections::HashSet::new();
    let mut warnings = SeedWarnings::default();
    loop {
        for seed in &seeds {
            let addrs: Vec<std::net::SocketAddr> =
                match tokio::net::lookup_host(seed.as_str()).await {
                    Ok(addrs) => {
                        warnings.clear(seed);
                        addrs.collect()
                    }
                    Err(err) => {
                        warnings.report(
                            seed.clone(),
                            format_args!("seed {seed} did not resolve: {err}"),
                        );
                        continue;
                    }
                };
            for addr in addrs {
                if own_addrs.contains(&addr) || known_member_addr(&group, &address_book, addr).await
                {
                    continue;
                }
                match tokio::time::timeout(
                    KEY_JOIN_ATTEMPT_TIMEOUT,
                    rpc.key_join_endpoint(addr, &key),
                )
                .await
                {
                    Ok(Ok(None)) => {
                        own_addrs.insert(addr);
                    }
                    Ok(Ok(Some((peer, _)))) if group.read().await.is_removed_member(&peer) => {
                        tracing::debug!(
                            "seed {seed} ({addr}) is removed peer {peer}; not re-adding"
                        );
                    }
                    Ok(Ok(Some((peer, members)))) => {
                        warnings.clear(&addr.to_string());
                        let endpoint = endpoints::format_endpoint(addr.ip(), addr.port());
                        endpoints::merge_peer_endpoints(
                            &address_book,
                            peer,
                            Some(endpoint),
                            &[],
                            None,
                        )
                        .await;
                        let book = address_book.read().await.clone();
                        if let Err(err) = endpoints::save_address_book(&state_dir, &book) {
                            tracing::warn!("could not save endpoints: {err}");
                        }
                        let merged = {
                            let mut group = group.write().await;
                            let merge = group.merge_members(members);
                            let added = group.add_active_peer(peer);
                            match (merge, added) {
                                (Ok(merge), Ok(added)) => Ok(merge.changed || added),
                                (Err(err), _) | (_, Err(err)) => Err(err),
                            }
                        };
                        match merged {
                            Ok(true) => {
                                tracing::info!("joined group via seed {seed} ({addr}) peer={peer}");
                                rpc::emit_event(&events, rpc::RpcEvent::PeerJoined { peer });
                            }
                            Ok(false) => {}
                            Err(err) => {
                                tracing::warn!("could not record members from {peer}: {err}")
                            }
                        }
                    }
                    Ok(Err(err)) => warnings.report(
                        addr.to_string(),
                        format_args!("key join via {seed} ({addr}) failed: {err}"),
                    ),
                    Err(_) => warnings.report(
                        addr.to_string(),
                        format_args!("key join via {seed} ({addr}) timed out"),
                    ),
                }
            }
        }
        tokio::time::sleep(KEY_JOIN_INTERVAL).await;
    }
}

async fn known_member_addr(
    group: &Arc<RwLock<GroupState>>,
    address_book: &AddressBook,
    addr: std::net::SocketAddr,
) -> bool {
    let endpoint = endpoints::format_endpoint(addr.ip(), addr.port());
    let active = group.read().await.active_peers();
    let book = address_book.read().await;
    active.iter().any(|peer| {
        book.get(peer)
            .is_some_and(|info| info.endpoints.contains(&endpoint))
    })
}

async fn shutdown_signal(stop: &tokio::sync::Notify) {
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("install SIGTERM handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = terminate.recv() => {}
            _ = stop.notified() => {}
        }
    }

    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

/// Scan for a batch of filesystem events (empty `paths` means a full
/// rescan). Scans and remote applies are serialized by the reconcile gate,
/// so if a sync holds it the scan is deferred to a full rescan that runs as
/// soon as the gate frees, rather than blocking the event loop.
async fn handle_filesystem_event(shared: &DaemonShared, paths: Vec<PathBuf>) {
    match Arc::clone(&shared.reconcile_gate).try_lock_owned() {
        Ok(_gate) => {
            background_scan(shared, paths).await;
        }
        Err(_) => {
            shared.state.write().await.require_full_scan();
            shared.sync_activity.defer_rescan();
            tracing::debug!("filesystem event deferred while remote sync is active");
            if shared.sync_activity.schedule_drain() {
                let shared = shared.clone();
                tokio::spawn(async move {
                    let _gate = shared.reconcile_gate.lock().await;
                    shared.sync_activity.drain_started();
                    if shared.sync_activity.take_pending_rescan() {
                        tracing::debug!("running deferred filesystem rescan");
                        background_scan(&shared, Vec::new()).await;
                    }
                });
            }
        }
    }
}

async fn background_scan(shared: &DaemonShared, paths: Vec<PathBuf>) {
    if let Err(err) = apply_filesystem_paths(shared, paths).await {
        tracing::warn!("scan failed: {err}");
    }
}

/// Scan and publish local changes. The caller must hold the reconcile gate:
/// the filesystem is read without the state lock (so peers' RPCs are served
/// while large files hash), which is only safe while no remote entries are
/// being applied.
pub async fn apply_filesystem_paths(
    shared: &DaemonShared,
    paths: Vec<PathBuf>,
) -> io::Result<StateSnapshot> {
    let state = &shared.state;
    let scan_start = Instant::now();
    let path_count = paths.len();
    let scan_cause = if paths.is_empty() {
        "full-rescan"
    } else {
        "event-paths"
    };
    let (before_state, before_live, recovering) = {
        let state = state.read().await;
        (state.root_hash(), state.live_root_hash(), !state.is_ready())
    };
    let changes = sync::scan_paths(state, paths).await?;
    let (snapshot, changes_count, hint) = {
        let state = state.read().await;
        let snapshot = StateSnapshot::from_state(&state);
        let hint = if changes.is_empty() {
            None
        } else {
            print_changes(before_state, before_live, &state, &changes);
            build_tree_hint(&state, &changes, &snapshot, &shared.local_origin)
        };
        (snapshot, changes.len(), hint)
    };
    tracing::debug!(
        "filesystem scan cause={} paths={} changes={} elapsed_ms={}",
        scan_cause,
        path_count,
        changes_count,
        scan_start.elapsed().as_millis()
    );
    if !snapshot.ready {
        return Ok(snapshot);
    }
    if recovering {
        // Peers may have joined or announced while we could not reconcile.
        publish_sync_state(
            &shared.publisher,
            Arc::clone(&shared.group),
            &snapshot,
            &shared.local_origin,
        )
        .await;
        let peers = shared.group.read().await.active_peers();
        probe_all_peers(&shared.publisher, shared, &peers);
    } else if changes_count > 0 {
        tracing::info!("filesystem changed paths={changes_count}");
        publish_filesystem_changed(
            &shared.publisher,
            Arc::clone(&shared.group),
            &snapshot,
            &shared.local_origin,
            hint,
        )
        .await;
    }
    Ok(snapshot)
}

pub(crate) async fn publish_sync_state(
    rpc_client: &RpcClient,
    group: Arc<RwLock<GroupState>>,
    state: &StateSnapshot,
    origin: &str,
) {
    if !state.ready {
        return;
    }
    let message = GossipMessage::SyncState {
        origin: origin.to_string(),
        state_root: state.state_root,
        live_root: state.live_root,
        lamport: state.lamport,
        state_nodes: state.state_nodes,
        live_nodes: state.live_nodes,
        gc_watermark: state.gc_watermark.clone(),
    };
    publish(rpc_client, group, message).await;
}

async fn publish_filesystem_changed(
    rpc_client: &RpcClient,
    group: Arc<RwLock<GroupState>>,
    state: &StateSnapshot,
    origin: &str,
    hint: Option<TreeHint>,
) {
    let message = GossipMessage::FilesystemChanged {
        origin: origin.to_string(),
        state_root: state.state_root,
        live_root: state.live_root,
        lamport: state.lamport,
        hint,
    };
    publish(rpc_client, group, message).await;
}

async fn publish_endpoints(
    rpc_client: &RpcClient,
    group: Arc<RwLock<GroupState>>,
    origin: &str,
    listen_port: u16,
    name: Option<&str>,
) {
    let message = GossipMessage::Endpoints {
        origin: origin.to_string(),
        listen_port,
        endpoints: endpoints::local_endpoints(listen_port),
        name: name.map(str::to_string),
    };
    publish(rpc_client, group, message).await;
}

async fn publish_peers(rpc_client: &RpcClient, group: Arc<RwLock<GroupState>>, origin: &str) {
    let members = group.read().await.members();
    let message = GossipMessage::Peers {
        origin: origin.to_string(),
        members,
    };
    publish(rpc_client, group, message).await;
}

fn request_peer_lists(
    rpc_client: RpcClient,
    group: Arc<RwLock<GroupState>>,
    peers: Vec<NodeId>,
    publisher: RpcClient,
    local_origin: String,
) {
    tokio::spawn(async move {
        let mut requests = tokio::task::JoinSet::new();
        for peer in peers {
            if requests.len() >= WIDTH {
                let _ = requests.join_next().await;
            }
            let rpc_client = rpc_client.clone();
            let group = Arc::clone(&group);
            let publisher = publisher.clone();
            let local_origin = local_origin.clone();
            requests.spawn(async move {
                match rpc_client.get_peers(peer).await {
                    Ok(members) => {
                        let update = match group.write().await.merge_members(members) {
                            Ok(update) => update,
                            Err(err) => {
                                tracing::warn!("get-peers peer={} merge failed: {err}", peer);
                                return;
                            }
                        };
                        if update.changed {
                            tracing::info!(
                                "get-peers peer={} updated active={}",
                                peer,
                                update.active_peers.len()
                            );
                            if update.removed_self {
                                tracing::warn!("this node is marked removed from the group");
                            } else {
                                publish_peers(&publisher, Arc::clone(&group), &local_origin).await;
                            }
                        }
                    }
                    Err(err) => {
                        tracing::debug!("get-peers peer={} failed: {err}", peer);
                    }
                }
            });
        }
        while requests.join_next().await.is_some() {}
    });
}

fn build_tree_hint(
    state: &FolderState,
    changes: &[Change],
    snapshot: &StateSnapshot,
    origin: &str,
) -> Option<TreeHint> {
    let mut prefixes = Vec::new();
    let mut seen = BTreeSet::new();
    push_hint_prefix(&mut prefixes, &mut seen, "");
    for change in changes {
        for prefix in path_prefixes(&change.path) {
            push_hint_prefix(&mut prefixes, &mut seen, &prefix);
        }
    }

    let mut hint = TreeHint {
        truncated: false,
        nodes: Vec::new(),
    };
    for prefix in prefixes {
        let Some(node) = state.tree().nodes.get(&prefix) else {
            continue;
        };
        // Even a JSON array of 32 zeros takes 65 bytes. Avoid cloning
        // and serializing wide nodes that cannot possibly fit the hint.
        if node.entries.len() + node.children.len() > MAX_FILESYSTEM_CHANGED_BYTES / 65 {
            hint.truncated = true;
            break;
        }
        let mut candidate = hint.clone();
        candidate.nodes.push(node.clone());
        if filesystem_changed_len(snapshot, origin, Some(&candidate))
            <= MAX_FILESYSTEM_CHANGED_BYTES
        {
            hint = candidate;
        } else {
            hint.truncated = true;
            break;
        }
    }

    if hint.nodes.is_empty() {
        None
    } else {
        Some(hint)
    }
}

fn filesystem_changed_len(
    snapshot: &StateSnapshot,
    origin: &str,
    hint: Option<&TreeHint>,
) -> usize {
    GossipMessage::FilesystemChanged {
        origin: origin.to_string(),
        state_root: snapshot.state_root,
        live_root: snapshot.live_root,
        lamport: snapshot.lamport,
        hint: hint.cloned(),
    }
    .to_bytes()
    .len()
}

fn push_hint_prefix(prefixes: &mut Vec<String>, seen: &mut BTreeSet<String>, prefix: &str) {
    let normalized = prefix.trim_matches('/').to_string();
    if seen.insert(normalized.clone()) {
        prefixes.push(normalized);
    }
}

fn path_prefixes(path: &str) -> Vec<String> {
    let parts: Vec<&str> = path
        .trim_matches('/')
        .split('/')
        .filter(|p| !p.is_empty())
        .collect();
    let mut out = Vec::new();
    for end in 1..=parts.len() {
        out.push(parts[..end].join("/"));
    }
    out
}

async fn publish(rpc_client: &RpcClient, group: Arc<RwLock<GroupState>>, message: GossipMessage) {
    tracing::debug!("announce send {}", summarize_message(&message));
    let peers = group.read().await.active_peers();
    let message = Arc::new(message);
    for peer in peers {
        enqueue_announcement(rpc_client, &group, peer, Arc::clone(&message));
    }
}

fn enqueue_announcement(
    rpc: &RpcClient,
    group: &Arc<RwLock<GroupState>>,
    peer: NodeId,
    message: Arc<GossipMessage>,
) {
    let job = rpc.announcements.offer(peer, message, |a, b| {
        std::mem::discriminant(&**a) == std::mem::discriminant(&**b)
    });
    let Some(mut job) = job else { return };
    let rpc = rpc.clone();
    let group = Arc::clone(group);
    tokio::spawn(async move {
        loop {
            let (peer, message) = job;
            let greeting = matches!(&*message, GossipMessage::SyncState { .. });
            let active = group.read().await.is_active_member(&peer);
            let sent = if active {
                match rpc.announce(peer, (*message).clone()).await {
                    Ok(()) => true,
                    Err(err) => {
                        tracing::debug!("announce peer={peer} failed: {err}");
                        false
                    }
                }
            } else {
                false
            };
            if greeting && !sent {
                rpc.greeted
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .remove(&peer);
            }
            let Some(next) = rpc.announcements.finish(peer) else {
                break;
            };
            job = next;
        }
    });
}

/// Retry the first state greeting on subsequent contact if delivery failed.
async fn greet_peer(peer: NodeId, shared: &DaemonShared) {
    if shared
        .publisher
        .greeted
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .contains(&peer)
    {
        return;
    }
    let snapshot = {
        let state = shared.state.read().await;
        if !state.is_ready() {
            return;
        }
        StateSnapshot::from_state(&state)
    };
    shared
        .publisher
        .greeted
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .insert(peer);
    let message = GossipMessage::SyncState {
        origin: shared.local_origin.clone(),
        state_root: snapshot.state_root,
        live_root: snapshot.live_root,
        lamport: snapshot.lamport,
        state_nodes: snapshot.state_nodes,
        live_nodes: snapshot.live_nodes,
        gc_watermark: snapshot.gc_watermark,
    };
    enqueue_announcement(&shared.publisher, &shared.group, peer, Arc::new(message));
}

async fn handle_announcement(
    peer: NodeId,
    message: GossipMessage,
    source_ip: std::net::IpAddr,
    shared: DaemonShared,
) -> io::Result<()> {
    // The announcement's self-asserted origin must match the cryptographically
    // authenticated RPC peer. Otherwise a member could forge another member's
    // origin and pollute root reports (e.g. to trigger premature tombstone GC).
    if message.origin() != peer.to_string() {
        tracing::warn!(
            "ignored announcement: origin {} does not match authenticated peer {peer}",
            message.origin()
        );
        return Ok(());
    }
    if message.origin() == shared.local_origin {
        return Ok(());
    }
    if !is_active_origin(&shared.group, message.origin()).await {
        tracing::debug!("ignored announcement from non-member {}", message.origin());
        return Ok(());
    }
    shared.status.note_seen(peer);
    greet_peer(peer, &shared).await;
    if let Some(snapshot) = merge_remote_gc_watermark(
        Arc::clone(&shared.state),
        peer,
        message_gc_watermark(&message),
    )
    .await?
    {
        publish_sync_state(
            &shared.publisher,
            Arc::clone(&shared.group),
            &snapshot,
            &shared.local_origin,
        )
        .await;
    }
    let local = {
        let state = shared.state.read().await;
        StateSnapshot::from_state(&state)
    };
    print_remote_message(&message, &local);
    if let Some((origin, report)) = root_report_from_message(&message) {
        shared.status.note_root(
            peer,
            report.state_root,
            report.live_root,
            report.lamport,
            false,
        );
        shared.root_reports.write().await.update(origin, report);
    }
    match &message {
        GossipMessage::Endpoints {
            listen_port,
            endpoints: advertised,
            name,
            ..
        } => {
            // The address the peer actually reached us from, paired with its
            // advertised listen port, is the most likely routable endpoint;
            // it goes first in the candidate list.
            let observed = endpoints::format_endpoint(source_ip, *listen_port);
            let changed = endpoints::merge_peer_endpoints(
                &shared.address_book,
                peer,
                Some(observed),
                advertised,
                name.clone(),
            )
            .await;
            if changed {
                tracing::info!("endpoints updated for {peer}");
                let book = shared.address_book.read().await.clone();
                if let Err(err) = endpoints::save_address_book(&shared.state_dir, &book) {
                    tracing::warn!("could not persist endpoints: {err}");
                }
            }
        }
        GossipMessage::Peers { members, .. } => {
            let update = shared.group.write().await.merge_members(members.clone())?;
            if update.changed {
                tracing::info!("peers updated active={}", update.active_peers.len());
                if update.removed_self {
                    tracing::warn!("this node is marked removed from the group");
                }
            }
            maybe_gc_tombstones(
                Arc::clone(&shared.state),
                Arc::clone(&shared.group),
                Arc::clone(&shared.root_reports),
                &shared.publisher,
                &shared.local_origin,
            )
            .await;
        }
        _ => maybe_probe_remote_rpc(shared.publisher.clone(), message, shared),
    }
    Ok(())
}

async fn is_active_origin(group: &Arc<RwLock<GroupState>>, origin: &str) -> bool {
    let Ok(peer) = origin.parse::<NodeId>() else {
        return false;
    };
    group.read().await.is_active_member(&peer)
}

fn message_gc_watermark(message: &GossipMessage) -> Option<&GcWatermark> {
    match message {
        GossipMessage::SyncState { gc_watermark, .. } => Some(gc_watermark),
        GossipMessage::FilesystemChanged { .. }
        | GossipMessage::Peers { .. }
        | GossipMessage::Endpoints { .. } => None,
    }
}

async fn merge_remote_gc_watermark(
    state: Arc<RwLock<FolderState>>,
    peer: NodeId,
    gc_watermark: Option<&GcWatermark>,
) -> io::Result<Option<StateSnapshot>> {
    let Some(gc_watermark) = gc_watermark else {
        return Ok(None);
    };
    if gc_watermark.is_empty() {
        return Ok(None);
    }

    let mut state = state.write().await;
    if !state.is_ready() || !state.accepts_source(peer) {
        return Ok(None);
    }
    let (changed, pruned) = state.merge_gc_watermark(gc_watermark)?;
    if changed {
        tracing::debug!("gc watermark updated origins={}", gc_watermark.len());
    }
    if pruned == 0 {
        return Ok(None);
    }
    tracing::info!("gc watermark pruned {pruned} tombstones");
    Ok(Some(StateSnapshot::from_state(&state)))
}

fn root_report_from_message(message: &GossipMessage) -> Option<(String, RootReport)> {
    match message {
        GossipMessage::SyncState {
            origin,
            state_root,
            live_root,
            lamport,
            ..
        }
        | GossipMessage::FilesystemChanged {
            origin,
            state_root,
            live_root,
            lamport,
            ..
        } => Some((
            origin.clone(),
            RootReport {
                received: Instant::now(),
                state_root: *state_root,
                live_root: *live_root,
                lamport: *lamport,
            },
        )),
        GossipMessage::Peers { .. } | GossipMessage::Endpoints { .. } => None,
    }
}

pub async fn maybe_gc_tombstones(
    state: Arc<RwLock<FolderState>>,
    group: Arc<RwLock<GroupState>>,
    root_reports: Arc<RwLock<RootReports>>,
    rpc_client: &RpcClient,
    local_origin: &str,
) {
    let (local_root, active_peer_ids) = {
        let state = state.read().await;
        let group = group.read().await;
        if !state.is_ready() {
            return;
        }
        (state.root_hash(), group.active_peer_ids())
    };
    let converged = root_reports
        .read()
        .await
        .all_active_match(local_root, &active_peer_ids);
    if !converged {
        return;
    }

    let snapshot = {
        let mut state = state.write().await;
        if !state.is_ready() || state.root_hash() != local_root {
            return;
        }
        // A long wait for the writer can outlive a report or a membership
        // change. Check current evidence at the point of collection.
        let members = group.read().await;
        let reports = root_reports.read().await;
        if !reports.all_active_match(local_root, &members.active_peer_ids()) {
            return;
        }
        drop(reports);
        drop(members);
        let pruned = match state.gc_tombstones_for_converged_root() {
            Ok(pruned) => pruned,
            Err(err) => {
                tracing::warn!("cannot persist tombstone collection: {err}");
                return;
            }
        };
        if pruned == 0 {
            return;
        }
        tracing::info!("gc converged root pruned {pruned} tombstones");
        StateSnapshot::from_state(&state)
    };
    publish_sync_state(rpc_client, group, &snapshot, local_origin).await;
}

fn maybe_probe_remote_rpc(rpc_client: RpcClient, message: GossipMessage, shared: DaemonShared) {
    let (origin, request) = match message {
        GossipMessage::SyncState {
            origin,
            state_root,
            live_root,
            lamport,
            ..
        } => (
            origin,
            ProbeRequest {
                state_root,
                live_root,
                lamport,
                hint: None,
                use_advertised_root: false,
            },
        ),
        GossipMessage::FilesystemChanged {
            origin,
            state_root,
            live_root,
            lamport,
            hint,
            ..
        } => (
            origin,
            ProbeRequest {
                state_root,
                live_root,
                lamport,
                hint,
                use_advertised_root: true,
            },
        ),
        GossipMessage::Peers { .. } | GossipMessage::Endpoints { .. } => return,
    };
    let Ok(peer) = origin.parse::<NodeId>() else {
        tracing::warn!("cannot RPC probe peer with invalid origin {origin}");
        return;
    };

    schedule_probe(&rpc_client, &shared, peer, request);
}

/// Reuse a successful GetRoot from a local wait. Go through the same
/// per-peer queue and reconcile gate as an ordinary announcement.
pub(crate) fn reconcile_reported_root(
    shared: &DaemonShared,
    peer: NodeId,
    state_root: [u8; 32],
    live_root: [u8; 32],
    lamport: u64,
) {
    let request = ProbeRequest {
        state_root,
        live_root,
        lamport,
        hint: None,
        use_advertised_root: true,
    };
    schedule_probe(&shared.publisher, shared, peer, request);
}

fn schedule_probe(rpc: &RpcClient, shared: &DaemonShared, peer: NodeId, request: ProbeRequest) {
    let Some(mut job) = shared.probe_coalescer.offer(peer, request, |_, _| true) else {
        return;
    };
    let shared = shared.clone();
    let rpc = rpc.clone();
    tokio::spawn(async move {
        loop {
            let (peer, request) = job;
            if shared.group.read().await.is_active_member(&peer) {
                run_probe(&rpc, &shared, peer, request).await;
            }
            let Some(next) = shared.probe_coalescer.finish(peer) else {
                break;
            };
            job = next;
        }
    });
}

/// Ask every known peer for its current root and reconcile if it
/// differs. Used after startup and recovery: announcements a peer
/// sent while this daemon was down are gone, and without this a
/// restarted node would wait for the next heartbeat (60 s) to catch
/// up. The zero roots are placeholders — with
/// `use_advertised_root: false` the probe fetches the real root
/// first and no-ops when it matches.
fn probe_all_peers(rpc_client: &RpcClient, shared: &DaemonShared, peers: &[NodeId]) {
    for &peer in peers {
        let request = ProbeRequest {
            state_root: [0; 32],
            live_root: [0; 32],
            lamport: 0,
            hint: None,
            use_advertised_root: false,
        };
        schedule_probe(rpc_client, shared, peer, request);
    }
}

async fn run_probe(
    rpc_client: &RpcClient,
    shared: &DaemonShared,
    peer: NodeId,
    request: ProbeRequest,
) {
    // Never hold the mutation gate while discovering or checking an
    // offline peer. A changed directory is pinned again when fetched.
    let mut remote = sync::RemoteRoot {
        state_root: request.state_root,
        live_root: request.live_root,
        lamport: request.lamport,
        hint: request.hint,
    };
    if !request.use_advertised_root {
        let same = {
            let state = shared.state.read().await;
            state.root_hash() == remote.state_root && state.live_root_hash() == remote.live_root
        };
        if !same {
            match tokio::time::timeout(Duration::from_secs(2), rpc_client.get_root(peer)).await {
                Ok(Ok((state, live, lamport))) => {
                    remote.state_root = state;
                    remote.live_root = live;
                    remote.lamport = lamport;
                }
                failure => {
                    let error = match failure {
                        Ok(Err(err)) => err.to_string(),
                        _ => "root probe timed out".to_owned(),
                    };
                    shared.status.record_sync(peer, 0, Some(error.clone()));
                    tracing::warn!("sync peer={peer} root probe failed: {error}");
                    return;
                }
            }
        }
    }
    {
        let _reconcile = shared.reconcile_gate.lock().await;
        let (local, allowed) = {
            let state = shared.state.read().await;
            // This covers startup, announcements and wait-triggered pulls.
            // Check after queuing, since the operator may just have promoted us.
            (
                StateSnapshot::from_state(&state),
                state.accepts_source(peer),
            )
        };
        if !local.ready || !shared.group.read().await.is_active_member(&peer) {
            return;
        }
        let sync_result = if !allowed
            || (remote.state_root == local.state_root && remote.live_root == local.live_root)
        {
            Ok(None)
        } else {
            shared.status.begin_sync(peer);
            sync::reconcile_with_advertised_root(
                rpc_client.clone(),
                Arc::clone(&shared.state),
                peer,
                remote,
                shared.downloads.clone(),
            )
            .await
            .map(Some)
        };

        match sync_result {
            Ok(None) => {}
            Ok(Some(changes)) if changes.is_empty() => {
                shared.status.record_sync(peer, 0, None);
                tracing::info!("sync peer={} no changes applied", peer);
            }
            Ok(Some(changes)) => {
                shared.status.record_sync(peer, changes.len(), None);
                tracing::info!("sync peer={} applied {} changes", peer, changes.len());
                let snapshot = {
                    let state = shared.state.read().await;
                    StateSnapshot::from_state(&state)
                };
                publish_sync_state(
                    &shared.publisher,
                    Arc::clone(&shared.group),
                    &snapshot,
                    &shared.local_origin,
                )
                .await;
            }
            Err(err) => {
                shared.status.record_sync(peer, 0, Some(err.to_string()));
                tracing::warn!("sync peer={} failed: {err}", peer);
            }
        }

        if shared.sync_activity.take_pending_rescan() {
            tracing::debug!("running deferred filesystem rescan after remote sync");
            background_scan(shared, Vec::new()).await;
        }
        // Events deferred after this point are drained by the task that
        // `handle_filesystem_event` spawned, once this task drops the gate.
        shared.status.end_sync(peer);

        maybe_gc_tombstones(
            Arc::clone(&shared.state),
            Arc::clone(&shared.group),
            Arc::clone(&shared.root_reports),
            &shared.publisher,
            &shared.local_origin,
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::state::FolderState;
    use std::fs;

    #[tokio::test]
    async fn pinned_replica_only_adopts_the_writers_gc_watermark() {
        let tmp = tempfile::tempdir().unwrap();
        let writer = NodeId::from_bytes([1; 32]);
        let former = NodeId::from_bytes([2; 32]);
        let mut state = FolderState::new(tmp.path().to_owned(), former.to_string()).unwrap();
        state.set_writer(writer, state.live_root_hash()).unwrap();
        let state = Arc::new(RwLock::new(state));
        let watermark = GcWatermark::from([(former.to_string(), 42)]);
        merge_remote_gc_watermark(state.clone(), former, Some(&watermark))
            .await
            .unwrap();
        assert!(state.read().await.gc_watermark().is_empty());
        merge_remote_gc_watermark(state.clone(), writer, Some(&watermark))
            .await
            .unwrap();
        assert_eq!(state.read().await.gc_watermark(), &watermark);
    }

    #[test]
    fn stale_reports_do_not_authorize_tombstone_collection() {
        let peers = vec!["peer".to_owned()];
        let mut reports = RootReports::default();
        let report = RootReport {
            received: Instant::now() - live::FRESH_FOR,
            state_root: [1; 32],
            live_root: [2; 32],
            lamport: 5,
        };
        reports.update(peers[0].clone(), report);
        assert!(!reports.all_active_match(report.state_root, &peers));
        reports.update(
            peers[0].clone(),
            RootReport {
                received: Instant::now(),
                lamport: 4,
                ..report
            },
        );
        assert!(!reports.all_active_match(report.state_root, &peers));
        reports.update(
            peers[0].clone(),
            RootReport {
                received: Instant::now(),
                ..report
            },
        );
        assert!(reports.all_active_match(report.state_root, &peers));
    }

    #[test]
    fn probe_coalescer_keeps_only_the_latest_root_per_peer() {
        fn req(lamport: u64) -> ProbeRequest {
            ProbeRequest {
                state_root: [lamport as u8; 32],
                live_root: [0; 32],
                lamport,
                hint: None,
                use_advertised_root: false,
            }
        }
        let queue = Fanout::default();
        let peer = NodeId::from_bytes([1; 32]);
        assert_eq!(queue.offer(peer, req(1), |_, _| true).unwrap().1.lamport, 1);
        for seq in 2..=50 {
            assert!(queue.offer(peer, req(seq), |_, _| true).is_none());
        }
        assert_eq!(queue.finish(peer).unwrap().1.lamport, 50);
        assert!(queue.finish(peer).is_none());
        assert!(queue.offer(peer, req(51), |_, _| true).is_some());
    }

    #[test]
    fn seed_warnings_repeat_only_after_the_interval_or_a_success() {
        let mut warnings = SeedWarnings::default();
        let start = std::time::Instant::now();
        assert!(warnings.due("seed".into(), start));
        assert!(!warnings.due("seed".into(), start + Duration::from_secs(30)));
        assert!(warnings.due("other".into(), start), "keys are independent");
        assert!(warnings.due("seed".into(), start + KEY_JOIN_WARN_INTERVAL));
        warnings.clear("seed");
        assert!(warnings.due("seed".into(), start + KEY_JOIN_WARN_INTERVAL));
    }

    #[test]
    fn filesystem_tree_hint_stays_under_budget() {
        let tmp = tempfile::tempdir().unwrap();
        let mut state = FolderState::new(tmp.path().to_path_buf(), "node-a".to_string()).unwrap();

        let dir = tmp.path().join("a").join("b");
        fs::create_dir_all(&dir).unwrap();
        fs::write(dir.join("c.txt"), "hello").unwrap();

        let changes = state.apply_paths(vec![tmp.path().join("a")]).unwrap();
        let snapshot = StateSnapshot::from_state(&state);
        let hint = build_tree_hint(&state, &changes, &snapshot, "node-a");

        assert!(hint.as_ref().is_some_and(|hint| !hint.nodes.is_empty()));
        assert!(
            filesystem_changed_len(&snapshot, "node-a", hint.as_ref())
                <= MAX_FILESYSTEM_CHANGED_BYTES
        );
    }
}
