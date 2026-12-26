//! Terminal output: the live status view, change/peer/state log helpers, and
//! the `StateSnapshot` and `StatusState` types shared with the daemon.

use crate::identity::NodeId;
pub use crate::live::StatusState;
use crate::message::GossipMessage;
use crate::state::{Change, FolderState, hex};
use std::io::{self, Write};
use std::time::Duration;

#[derive(Clone)]
pub struct StateSnapshot {
    pub ready: bool,
    pub state_root: [u8; 32],
    pub live_root: [u8; 32],
    pub lamport: u64,
    pub state_nodes: usize,
    pub live_nodes: usize,
    pub gc_watermark: crate::state::GcWatermark,
}

impl StateSnapshot {
    pub fn from_state(state: &FolderState) -> Self {
        Self {
            ready: state.is_ready(),
            state_root: state.root_hash(),
            live_root: state.live_root_hash(),
            lamport: state.lamport(),
            state_nodes: state.tree().nodes.len(),
            live_nodes: state.live_tree().nodes.len(),
            gc_watermark: state.gc_watermark().clone(),
        }
    }
}

pub async fn status_view_loop(shared: crate::daemon::DaemonShared, info: crate::live::DaemonInfo) {
    loop {
        let status = crate::live::collect(&shared, &info).await;
        let nodes = shared.state.read().await.tree().nodes.len();
        print!("\x1b[2J\x1b[H");
        println!(
            "lilswarmsync {}  {}",
            short_id(&shared.local_origin),
            if status.degraded { "degraded" } else { "ready" }
        );
        println!("root {}  nodes {nodes}\n", status.state_root);
        let now = crate::live::unix_ms();
        for peer in &status.peers {
            let color = match peer.state.as_str() {
                "synced" => 32,
                "syncing" | "waiting" | "out of sync" => 33,
                _ => 31,
            };
            let label = peer.name.as_deref().unwrap_or(&peer.id);
            let seen = peer
                .last_seen_ms
                .map(|ms| format!("{} ago", crate::live::format_age(now.saturating_sub(ms))))
                .unwrap_or_else(|| "never".into());
            println!(
                "\x1b[{color}m{:<14}\x1b[0m {}  seen {seen}",
                peer.state,
                truncate_label(label)
            );
        }
        if status.peers.is_empty() {
            println!("no peers");
        }
        let _ = io::stdout().flush();
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
}

pub fn print_start(
    state: &FolderState,
    local_id: NodeId,
    rpc_port: u16,
    bootstrap: &[NodeId],
    poll: bool,
    interval_ms: u64,
) {
    tracing::info!("node {}", local_id);
    tracing::info!("rpc port {}", rpc_port);
    tracing::info!(
        "invite command: lilswarmsync invite {}",
        state.root().display()
    );
    tracing::info!("known peers {}", bootstrap.len());
    tracing::info!("watching {}", state.root().display());
    if poll {
        tracing::info!("mode poll interval={}ms", interval_ms.max(50));
    } else {
        tracing::info!("mode fs-events debounce={}ms", interval_ms.max(20));
    }
    tracing::info!("state root {}", hex(state.root_hash()));
    tracing::info!("live root {}", hex(state.live_root_hash()));
    tracing::info!(
        "nodes state={} live={}",
        state.tree().nodes.len(),
        state.live_tree().nodes.len()
    );
}

pub fn print_changes(
    before_state: [u8; 32],
    before_live: [u8; 32],
    state: &FolderState,
    changes: &[Change],
) {
    for change in changes {
        tracing::info!(
            "{} {} v{}:{}",
            change.verb(),
            change.path,
            change.new.version.lamport,
            change.new.version.origin
        );
    }

    tracing::info!(
        "state root {} -> {} nodes={}",
        hex(before_state),
        hex(state.root_hash()),
        state.tree().nodes.len()
    );
    tracing::info!(
        "live root {} -> {} nodes={}",
        hex(before_live),
        hex(state.live_root_hash()),
        state.live_tree().nodes.len()
    );
}

pub fn print_remote_message(message: &GossipMessage, state: &StateSnapshot) {
    match message {
        GossipMessage::SyncState {
            origin,
            state_root,
            live_root,
            lamport,
            state_nodes,
            live_nodes,
            gc_watermark,
        } => {
            tracing::info!(
                "peer state origin={} lamport={} state_root={} live_root={} state_nodes={} live_nodes={} gc_origins={} state_match={} live_match={}",
                origin,
                lamport,
                hex(*state_root),
                hex(*live_root),
                state_nodes,
                live_nodes,
                gc_watermark.len(),
                *state_root == state.state_root,
                *live_root == state.live_root
            );
        }
        GossipMessage::FilesystemChanged {
            origin,
            state_root,
            live_root,
            lamport,
            hint,
        } => {
            let hint_nodes = hint.as_ref().map(|hint| hint.nodes.len()).unwrap_or(0);
            let hint_truncated = hint.as_ref().map(|hint| hint.truncated).unwrap_or(false);
            tracing::info!(
                "peer filesystem origin={} lamport={} hint_nodes={} hint_truncated={} state_root={} live_root={} state_match={} live_match={}",
                origin,
                lamport,
                hint_nodes,
                hint_truncated,
                hex(*state_root),
                hex(*live_root),
                *state_root == state.state_root,
                *live_root == state.live_root
            );
        }
        GossipMessage::Peers { origin, members } => {
            tracing::info!("peer list origin={} members={}", origin, members.len());
        }
        GossipMessage::Endpoints {
            origin, endpoints, ..
        } => {
            tracing::info!(
                "peer endpoints origin={} endpoints={}",
                origin,
                endpoints.join(",")
            );
        }
    }
}

pub fn summarize_message(message: &GossipMessage) -> String {
    match message {
        GossipMessage::SyncState {
            origin,
            state_root,
            lamport,
            ..
        } => format!(
            "sync-state origin={origin} lamport={lamport} state_root={}",
            hex(*state_root)
        ),
        GossipMessage::FilesystemChanged {
            origin,
            lamport,
            hint,
            ..
        } => {
            let hint_nodes = hint.as_ref().map(|hint| hint.nodes.len()).unwrap_or(0);
            format!("filesystem-changed origin={origin} lamport={lamport} hint_nodes={hint_nodes}")
        }
        GossipMessage::Peers { origin, members } => {
            format!("peers origin={origin} members={}", members.len())
        }
        GossipMessage::Endpoints {
            origin, endpoints, ..
        } => {
            format!("endpoints origin={origin} count={}", endpoints.len())
        }
    }
}

fn short_id(id: &str) -> String {
    id.chars().take(12).collect()
}

fn truncate_label(label: &str) -> String {
    const MAX_LABEL: usize = 32;
    let mut chars = label.chars();
    let mut out: String = chars.by_ref().take(MAX_LABEL).collect();
    if chars.next().is_some() {
        out.push_str("...");
    }
    out
}
