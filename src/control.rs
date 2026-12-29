//! Local control socket: `<folder>/.lil/control.sock`.
//!
//! Lets local tools (a Docker volume plugin, health checks, scripts) query
//! and drive the running daemon without parsing files or racing timers.
//! The protocol is one JSON request line per connection, answered by one
//! JSON response line with an `ok` field. The socket is mode 0600 inside
//! the 0700 `.lil` directory, so only the daemon's user can use it.
//!
//! Requests:
//!
//! * `{"cmd":"ping"}`: answered at once without touching sync state; for
//!   health checks.
//! * `{"cmd":"status"}`: the same live snapshot as `.lil/status.json`.
//! * `stop`: the background owner accepts its own PID and folder device/inode.
//! * `{"cmd":"rescan"}`: scan the whole folder now and announce changes.
//! * `set_writer`: pin local pulls to writer_id after verifying checkpoint.
//! * `{"cmd":"flush","min_peers":1,"timeout_ms":30000}`: rescan, then wait
//!   until at least `min_peers` active peers (default: all, and at least
//!   one) hold this node's state. Use before a task moves to another node.
//!   Until enough peers have joined, it keeps waiting; `min_peers: 0`
//!   succeeds without any.
//! * `{"cmd":"wait","min_peers":1,"timeout_ms":30000}`: like `flush` without
//!   the rescan. Disconnected groups can agree on different states.
//! * `wait_checkpoint`: requires the source flush's `checkpoint` (live root)
//!   as well as ordinary wait's matching round. A separate verb prevents
//!   older daemons from silently ignoring a new field on `wait`.

use std::collections::HashMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{UnixListener, UnixStream};
use tokio::task::JoinSet;

use crate::daemon::{DaemonShared, apply_filesystem_paths, publish_sync_state};
use crate::identity::NodeId;
use crate::live::DaemonInfo;
use crate::state::hex;
use crate::ui::StateSnapshot;

pub const CONTROL_SOCKET: &str = "control.sock";
const MAX_REQUEST_BYTES: u64 = 64 * 1024;
const DEFAULT_TIMEOUT_MS: u64 = 30_000;
const MAX_TIMEOUT_MS: u64 = 3_600_000;
/// How often a barrier re-asks peers for their roots.
const POLL_INTERVAL: Duration = Duration::from_millis(250);
/// Per-peer limit for one `GetRoot` while polling; an unreachable peer
/// must not stall the whole barrier.
const PEER_PROBE_TIMEOUT: Duration = Duration::from_secs(2);
/// A client that connects but never sends a request line is dropped.
const REQUEST_READ_TIMEOUT: Duration = Duration::from_secs(10);
/// Client-side grace past a barrier's own timeout before the CLI gives
/// up on a wedged daemon.
const CLIENT_GRACE: Duration = Duration::from_secs(30);
/// Client-side limits for commands whose server side has no timeout of
/// its own. A rescan of a large folder legitimately takes a long time;
/// the others should answer at once.
const CLIENT_TIMEOUT_PING: Duration = Duration::from_secs(10);
const CLIENT_TIMEOUT_STATUS: Duration = Duration::from_secs(30);
const CLIENT_TIMEOUT_RESCAN: Duration = Duration::from_secs(3600);

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "cmd", rename_all = "snake_case", deny_unknown_fields)]
pub enum ControlRequest {
    Ping,
    Status,
    Stop {
        pid: u32,
        folder: [u64; 2],
    },
    Rescan,
    SetWriter {
        writer_id: String,
        checkpoint: String,
    },
    Flush {
        #[serde(default)]
        min_peers: Option<usize>,
        #[serde(default = "default_timeout")]
        timeout_ms: u64,
    },
    Wait {
        #[serde(default)]
        min_peers: Option<usize>,
        #[serde(default = "default_timeout")]
        timeout_ms: u64,
    },
    WaitCheckpoint {
        checkpoint: String,
        #[serde(default)]
        min_peers: Option<usize>,
        #[serde(default = "default_timeout")]
        timeout_ms: u64,
    },
}

fn default_timeout() -> u64 {
    DEFAULT_TIMEOUT_MS
}

pub fn socket_path(folder: &Path) -> PathBuf {
    folder.join(crate::ignore::STATE_DIR).join(CONTROL_SOCKET)
}

/// Bind the control socket and serve it until the daemon exits. A socket
/// that cannot be bound (e.g. a path over the ~108-byte Unix limit) is
/// logged and skipped; the daemon still syncs.
pub fn spawn(shared: DaemonShared, info: Arc<DaemonInfo>) {
    let path = shared.state_dir.join(CONTROL_SOCKET);
    // The daemon lock is held, so any existing socket is stale.
    let _ = std::fs::remove_file(&path);
    let listener = match UnixListener::bind(&path) {
        Ok(listener) => listener,
        Err(err) => {
            tracing::warn!("control socket {} unavailable: {err}", path.display());
            return;
        }
    };
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600));
    }
    tracing::info!("control socket {}", path.display());
    tokio::spawn(async move {
        loop {
            let (stream, _) = match listener.accept().await {
                Ok(conn) => conn,
                Err(err) => {
                    tracing::debug!("control accept failed: {err}");
                    continue;
                }
            };
            let shared = shared.clone();
            let info = Arc::clone(&info);
            tokio::spawn(async move {
                if let Err(err) = serve(stream, &shared, &info).await {
                    tracing::debug!("control connection failed: {err}");
                }
            });
        }
    });
}

pub fn remove_socket(state_dir: &Path) {
    let _ = std::fs::remove_file(state_dir.join(CONTROL_SOCKET));
}

async fn serve(stream: UnixStream, shared: &DaemonShared, info: &DaemonInfo) -> io::Result<()> {
    let (read, mut write) = stream.into_split();
    let mut line = String::new();
    // Only the request read is time-bounded; handling a flush/wait may
    // legitimately run for its full requested timeout.
    tokio::time::timeout(
        REQUEST_READ_TIMEOUT,
        BufReader::new(read.take(MAX_REQUEST_BYTES)).read_line(&mut line),
    )
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "control request read timed out"))??;
    let request = serde_json::from_str::<ControlRequest>(line.trim());
    let stopping = matches!(request, Ok(ControlRequest::Stop { .. }));
    let response = match request {
        Ok(request) => handle(request, shared, info).await,
        Err(err) => json!({ "ok": false, "error": format!("bad request: {err}") }),
    };
    let mut bytes = serde_json::to_vec(&response).map_err(io::Error::other)?;
    bytes.push(b'\n');
    write.write_all(&bytes).await?;
    write.shutdown().await?;
    // Reply before waking the shutdown loop, which tears down this runtime.
    if stopping && response["ok"] == true {
        shared.stop_requested.notify_one();
    }
    Ok(())
}

async fn handle(request: ControlRequest, shared: &DaemonShared, info: &DaemonInfo) -> Value {
    match request {
        ControlRequest::Ping => json!({ "ok": true }),
        ControlRequest::Stop { pid, folder } => {
            if pid != std::process::id() || shared.stop_folder != Some(folder) {
                return json!({"ok": false, "error": "PID or folder does not match this background daemon"});
            }
            json!({"ok": true, "stopping": pid})
        }
        ControlRequest::Status => {
            let status = crate::live::collect(shared, info).await;
            json!({ "ok": true, "status": status })
        }
        ControlRequest::Rescan => match rescan(shared).await {
            Ok(snapshot) if snapshot.ready => {
                json!({ "ok": true, "state_root": hex(snapshot.state_root) })
            }
            Ok(_) => json!({ "ok": false, "error": "scan superseded by deferred rescan" }),
            Err(err) => scan_error(err),
        },
        ControlRequest::SetWriter {
            writer_id,
            checkpoint,
        } => {
            let Ok(writer) = writer_id.parse::<NodeId>() else {
                return json!({"ok": false, "error": "expected a full writer node ID"});
            };
            let Ok(hash) = blake3::Hash::from_hex(&checkpoint) else {
                return json!({"ok": false, "error": "checkpoint must be a 64-digit hex live root"});
            };
            // Drain any old pull before validating the disk. Keep the gate
            // through publication of the durable policy to queued probes.
            let _gate = shared.reconcile_gate.lock().await;
            if let Err(err) = apply_filesystem_paths(shared, Vec::new()).await {
                return scan_error(err);
            }
            let mut state = shared.state.write().await;
            let group = shared.group.read().await;
            if !group.is_active_member(&writer) {
                return json!({"ok": false, "error": "writer must be an active member"});
            }
            if let Err(err) = state.set_writer(writer, *hash.as_bytes()) {
                return json!({"ok": false, "error": err.to_string()});
            }
            tracing::info!("pinned local writer {writer} at {hash}");
            json!({"ok": true, "writer_id": writer.to_string(), "checkpoint": hash.to_string()})
        }
        ControlRequest::Flush {
            min_peers,
            timeout_ms,
        } => {
            let started = Instant::now();
            if let Err(err) = rescan(shared).await {
                return scan_error(err);
            }
            barrier(shared, min_peers, timeout_ms, started, false, None).await
        }
        ControlRequest::Wait {
            min_peers,
            timeout_ms,
        } => barrier(shared, min_peers, timeout_ms, Instant::now(), true, None).await,
        ControlRequest::WaitCheckpoint {
            checkpoint,
            min_peers,
            timeout_ms,
        } => {
            let Ok(hash) = blake3::Hash::from_hex(&checkpoint) else {
                return json!({"ok": false, "error": "checkpoint must be a 64-digit hex live root"});
            };
            barrier(
                shared,
                min_peers,
                timeout_ms,
                Instant::now(),
                true,
                Some(*hash.as_bytes()),
            )
            .await
        }
    }
}

fn scan_error(err: io::Error) -> Value {
    tracing::warn!("requested scan failed: {err}");
    json!({ "ok": false, "error": format!("scan failed: {err}") })
}

/// Full rescan under the reconcile gate, waiting for any running sync.
async fn rescan(shared: &DaemonShared) -> io::Result<StateSnapshot> {
    let _gate = shared.reconcile_gate.lock().await;
    apply_filesystem_paths(shared, Vec::new()).await
}

type RootPair = ([u8; 32], [u8; 32]);

#[derive(Clone, Copy)]
struct Round {
    local: RootPair,
    checkpoint: Option<[u8; 32]>,
    needed: usize,
    deadline: Instant,
}

impl Round {
    fn on_checkpoint(self) -> bool {
        self.checkpoint.is_none_or(|root| self.local.1 == root)
    }

    fn accepts(self, pair: RootPair) -> bool {
        self.on_checkpoint() && pair == self.local
    }
}

/// Wait until enough active peers report this node's roots.
///
/// Each round checks one verified pair of roots. If a scan or remote
/// apply changes that pair during the probes, discard the round.
async fn barrier(
    shared: &DaemonShared,
    min_peers: Option<usize>,
    timeout_ms: u64,
    started: Instant,
    catch_up: bool,
    checkpoint: Option<[u8; 32]>,
) -> Value {
    let deadline = started + Duration::from_millis(timeout_ms.min(MAX_TIMEOUT_MS));
    let mut announced = None;
    let mut requested = catch_up.then(HashMap::new);
    loop {
        let (snapshot, writer) = {
            let state = shared.state.read().await;
            (StateSnapshot::from_state(&state), state.writer())
        };
        if !snapshot.ready {
            if Instant::now() >= deadline {
                return json!({
                    "ok": false,
                    "error": "timed out waiting for verified local state",
                    "waited_ms": started.elapsed().as_millis() as u64,
                });
            }
            tokio::time::sleep(
                POLL_INTERVAL.min(deadline.saturating_duration_since(Instant::now())),
            )
            .await;
            continue;
        }
        let current = (snapshot.state_root, snapshot.live_root);
        // GC may legitimately change the state root since the writer
        // flushed. Pin its live root across rounds, and require both
        // current roots to match within a round.
        if announced != Some(current) {
            publish_sync_state(
                &shared.publisher,
                Arc::clone(&shared.group),
                &snapshot,
                &shared.local_origin,
            )
            .await;
            announced = Some(current);
        }
        let peers = shared.group.read().await.active_peers();
        // A node that has not joined anyone yet (or a group smaller than
        // asked for) keeps waiting: peers may still join before the deadline.
        // Only an explicit `--peers 0` succeeds without any peer.
        let needed = min_peers.unwrap_or(peers.len());
        let enough_members = needed <= peers.len() && (needed > 0 || min_peers.is_some());
        let round = Round {
            local: current,
            checkpoint,
            needed,
            deadline,
        };
        let (matched, lagging) = if enough_members && needed > 0 {
            probe(shared, &peers, round, requested.as_mut()).await
        } else {
            (Vec::new(), Vec::new())
        };
        let waited_ms = started.elapsed().as_millis() as u64;
        let unchanged = {
            let state = shared.state.read().await;
            let group = shared.group.read().await;
            state.is_ready()
                && state.writer() == writer
                && (state.root_hash(), state.live_root_hash()) == current
                && group.active_peers() == peers
        };
        let expired = Instant::now() >= deadline;
        if enough_members
            && round.on_checkpoint()
            && matched.len() >= needed
            && unchanged
            && !expired
        {
            return json!({
                "ok": true,
                "state_root": hex(current.0),
                "live_root": hex(current.1),
                "checkpoint": hex(current.1),
                "writer_id": writer.map(|id| id.to_string()),
                "matched": matched,
                "needed": needed,
                "waited_ms": waited_ms,
            });
        }
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining <= POLL_INTERVAL {
            tokio::time::sleep(remaining).await;
            let waited_ms = started.elapsed().as_millis() as u64;
            let error = if !unchanged {
                "timed out: state or membership changed during peer checks".to_string()
            } else if !round.on_checkpoint() {
                "timed out waiting for writer checkpoint".to_string()
            } else if enough_members {
                format!("timed out: {} of {needed} peers in sync", matched.len())
            } else {
                format!(
                    "timed out: needed {} peers but the group has {} active",
                    needed.max(1),
                    peers.len()
                )
            };
            return json!({
                "ok": false,
                "error": error,
                "live_root": hex(current.1),
                "required_checkpoint": checkpoint.map(hex),
                "matched": matched,
                "lagging": lagging,
                "waited_ms": waited_ms,
            });
        }
        tokio::time::sleep(POLL_INTERVAL).await;
    }
}

async fn probe(
    shared: &DaemonShared,
    peers: &[NodeId],
    round: Round,
    mut requested: Option<&mut HashMap<NodeId, [u8; 32]>>,
) -> (Vec<String>, Vec<String>) {
    let mut set = JoinSet::new();
    let mut pending = peers.iter().copied();
    let (mut matched, mut lagging) = (Vec::new(), Vec::new());
    loop {
        while set.len() < crate::fanout::WIDTH && Instant::now() < round.deadline {
            let Some(peer) = pending.next() else { break };
            let rpc = shared.publisher.clone();
            set.spawn(async move {
                let limit = PEER_PROBE_TIMEOUT
                    .min(round.deadline.saturating_duration_since(Instant::now()));
                let roots = tokio::time::timeout(limit, rpc.get_root(peer)).await;
                (peer, roots.ok().and_then(Result::ok))
            });
        }
        let Some(result) = set.join_next().await else {
            break;
        };
        let Ok((peer, report)) = result else { continue };
        if let Some((state, live, lamport)) = report {
            if round.accepts((state, live)) {
                matched.push(peer.to_string());
                // A slow extra member must not consume the caller's entire
                // timeout after the requested quorum already responded.
                if matched.len() >= round.needed {
                    break;
                }
                continue;
            }
            // A startup probe may have failed during a peer's refresh.
            // Wait already has a fresh authenticated root. Use it to
            // catch up once per peer version, without waiting for gossip.
            if (state, live) != round.local
                && let Some(requested) = requested.as_mut()
                && requested.insert(peer, state) != Some(state)
            {
                crate::daemon::reconcile_reported_root(shared, peer, state, live, lamport);
            }
        } else {
            shared.status.probe_failed(peer);
        }
        lagging.push(peer.to_string());
    }
    if matched.len() < round.needed {
        lagging.extend(pending.map(|peer| peer.to_string()));
    }
    matched.sort();
    lagging.sort();
    (matched, lagging)
}

/// How long the CLI waits for one control request before giving up.
/// Without this, a wedged daemon hangs the CLI forever.
fn client_timeout(request: &ControlRequest) -> Duration {
    match request {
        ControlRequest::Ping | ControlRequest::Stop { .. } => CLIENT_TIMEOUT_PING,
        ControlRequest::Status => CLIENT_TIMEOUT_STATUS,
        ControlRequest::Rescan | ControlRequest::SetWriter { .. } => CLIENT_TIMEOUT_RESCAN,
        ControlRequest::Flush { timeout_ms, .. }
        | ControlRequest::Wait { timeout_ms, .. }
        | ControlRequest::WaitCheckpoint { timeout_ms, .. } => {
            Duration::from_millis((*timeout_ms).min(MAX_TIMEOUT_MS)) + CLIENT_GRACE
        }
    }
}

/// Client side, used by the `flush`, `wait` and `rescan` subcommands.
pub async fn request(folder: &Path, request: &ControlRequest) -> io::Result<Value> {
    tokio::time::timeout(client_timeout(request), request_inner(folder, request))
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "daemon did not answer on its control socket in time; it may be wedged",
            )
        })?
}

pub(crate) fn folder_id(folder: &Path) -> io::Result<[u64; 2]> {
    use std::os::unix::fs::MetadataExt;
    let metadata = std::fs::metadata(folder)?;
    Ok([metadata.dev(), metadata.ino()])
}

/// Connect before reading the PID. This stream can only reach this
/// listener's lifetime, even if both the pathname and PID are reused.
pub async fn stop(folder: &Path) -> io::Result<()> {
    tokio::time::timeout(CLIENT_TIMEOUT_PING, async {
        let id = folder_id(folder)?;
        let stream = connect(folder).await?;
        let path = folder
            .join(crate::ignore::STATE_DIR)
            .join(crate::commands::PID_FILE);
        let pid = std::fs::read_to_string(&path)
            .map_err(|err| {
                io::Error::new(
                    err.kind(),
                    format!(
                        "cannot read background daemon PID at {}: {err}",
                        path.display()
                    ),
                )
            })?
            .trim()
            .parse::<u32>()
            .map_err(|_| io::Error::other("invalid background daemon PID"))?;
        let reply = exchange(stream, &ControlRequest::Stop { pid, folder: id }).await?;
        if reply["ok"] != true || reply["stopping"] != pid {
            return Err(io::Error::other(format!("daemon refused stop: {reply}")));
        }
        println!("stopping {pid}");
        Ok(())
    })
    .await
    .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "daemon did not acknowledge stop"))?
}

async fn request_inner(folder: &Path, request: &ControlRequest) -> io::Result<Value> {
    exchange(connect(folder).await?, request).await
}

async fn connect(folder: &Path) -> io::Result<UnixStream> {
    let path = socket_path(folder);
    UnixStream::connect(&path).await.map_err(|err| {
        io::Error::new(
            err.kind(),
            format!(
                "no daemon control socket at {} ({err}); is lilswarmsync running?",
                path.display()
            ),
        )
    })
}

async fn exchange(mut stream: UnixStream, request: &ControlRequest) -> io::Result<Value> {
    let mut line = serde_json::to_vec(request).map_err(io::Error::other)?;
    line.push(b'\n');
    stream.write_all(&line).await?;
    let mut response = String::new();
    BufReader::new(stream).read_line(&mut response).await?;
    let reply: Value = serde_json::from_str(response.trim()).map_err(io::Error::other)?;
    if let ControlRequest::WaitCheckpoint { checkpoint, .. } = request
        && reply["ok"] == true
        && (!reply["checkpoint"]
            .as_str()
            .is_some_and(|root| root.eq_ignore_ascii_case(checkpoint))
            || reply["live_root"] != reply["checkpoint"])
    {
        return Err(io::Error::other(
            "daemon did not confirm the requested checkpoint",
        ));
    }
    Ok(reply)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests_parse_with_defaults() {
        let r: ControlRequest = serde_json::from_str(r#"{"cmd":"flush"}"#).unwrap();
        assert_eq!(
            r,
            ControlRequest::Flush {
                min_peers: None,
                timeout_ms: DEFAULT_TIMEOUT_MS
            }
        );
        let r: ControlRequest =
            serde_json::from_str(r#"{"cmd":"wait","min_peers":1,"timeout_ms":5}"#).unwrap();
        assert_eq!(
            r,
            ControlRequest::Wait {
                min_peers: Some(1),
                timeout_ms: 5
            }
        );
        assert_eq!(
            serde_json::from_str::<ControlRequest>(r#"{"cmd":"ping"}"#).unwrap(),
            ControlRequest::Ping
        );
        assert!(serde_json::from_str::<ControlRequest>(r#"{"cmd":"rm -rf"}"#).is_err());
    }

    #[test]
    fn checkpoint_counts_only_the_current_pair_even_across_gc() {
        let live = [1; 32];
        let before = ([2; 32], live);
        let after = ([3; 32], live);
        let stale = ([4; 32], [0; 32]);
        let reports = [before, stale, after, (after.0, stale.1)];
        let mut round = Round {
            local: before,
            checkpoint: Some(live),
            needed: 2,
            deadline: Instant::now(),
        };
        for pair in [before, after, stale] {
            round.local = pair;
            let matches: Vec<_> = reports
                .iter()
                .copied()
                .filter(|p| round.accepts(*p))
                .collect();
            if pair == stale {
                assert!(matches.is_empty());
            } else {
                assert_eq!(matches, vec![pair]);
            }
        }
    }

    #[test]
    fn checkpoint_requests_cannot_downgrade_to_ordinary_wait() {
        let request = ControlRequest::WaitCheckpoint {
            checkpoint: hex([7; 32]),
            min_peers: Some(1),
            timeout_ms: 123,
        };
        let mut json = serde_json::to_value(&request).unwrap();
        assert_eq!(json["cmd"], "wait_checkpoint");
        assert_eq!(
            serde_json::from_value::<ControlRequest>(json.clone()).unwrap(),
            request
        );
        json["cmd"] = json!("wait");
        assert!(serde_json::from_value::<ControlRequest>(json).is_err());
    }

    #[test]
    fn client_timeouts_bound_every_command() {
        assert_eq!(client_timeout(&ControlRequest::Ping), CLIENT_TIMEOUT_PING);
        assert_eq!(
            client_timeout(&ControlRequest::Wait {
                min_peers: Some(1),
                timeout_ms: 5_000,
            }),
            Duration::from_millis(5_000) + CLIENT_GRACE
        );
        // An over-max request is clamped to the server-side cap + grace.
        assert_eq!(
            client_timeout(&ControlRequest::Flush {
                min_peers: None,
                timeout_ms: u64::MAX,
            }),
            Duration::from_millis(MAX_TIMEOUT_MS) + CLIENT_GRACE
        );
    }
}
