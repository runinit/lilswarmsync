//! RPC client and server over Noise-encrypted TCP. The server dispatches
//! requests (root, node, entry, object, peers, join, announce); the client
//! drives sync and gossip on behalf of the daemon.

use crate::delta::{self, ChunkCache, ChunkParams, Plan, Source};
use crate::endpoints::AddressBook;
use crate::group::{self, GroupState, MemberEntry};
use crate::groupkey::GroupKey;
use crate::identity::{Identity, NodeId};
use crate::protocol::{PAGE_ROWS, PageRequest, RequestMessage, ResponseMessage, Section};
use crate::state::{Entry, FolderState, TreeNode, hex};
use crate::transport::{MAX_BLOB_BYTES, NoiseConnection, max_plaintext_chunk};
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{RwLock, Semaphore, mpsc};
use tokio::time::{Duration, Instant, timeout};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(20);
/// Total budget for one `connect` across all of a peer's endpoints, and
/// the per-endpoint share of it. Previously each of up to 8 endpoints
/// got `CONNECT_TIMEOUT`, so one unreachable peer could hold the
/// reconcile gate (and with it, local announcements) for minutes.
const CONNECT_BUDGET: Duration = Duration::from_secs(30);
const CONNECT_PER_ENDPOINT: Duration = Duration::from_secs(10);

/// Time left for the next connect attempt: the per-attempt cap or the
/// remaining budget, whichever is smaller; `None` once spent.
fn attempt_budget(deadline: Instant, now: Instant, per_attempt: Duration) -> Option<Duration> {
    (deadline > now).then(|| per_attempt.min(deadline - now))
}

/// How long to wait for an object header. For `GetChunkList` the
/// sender must read and chunk the whole object before it can reply,
/// so a flat 30 s silently degrades multi-GiB deltas on slow disks
/// into full transfers. Scale with size at a pessimistic chunking
/// rate, capped so a wedged peer still times out eventually.
fn object_header_timeout(expected_size: u64) -> Duration {
    const ASSUMED_CHUNK_BYTES_PER_SEC: u64 = 32 * 1024 * 1024;
    const MAX_HEADER_TIMEOUT: Duration = Duration::from_secs(1800);
    let scaled = Duration::from_secs(expected_size / ASSUMED_CHUNK_BYTES_PER_SEC);
    (OBJECT_HEADER_TIMEOUT + scaled).min(MAX_HEADER_TIMEOUT)
}
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
const OBJECT_HEADER_TIMEOUT: Duration = Duration::from_secs(30);
const OBJECT_READ_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(30);

/// The server closes a connection that sends no request for this long.
const SERVER_IDLE_TIMEOUT: Duration = Duration::from_secs(120);
/// Pooled client connections idle longer than this are discarded rather
/// than reused; kept well under `SERVER_IDLE_TIMEOUT` so the client does not
/// race the server closing them.
const POOL_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Cap on concurrently served inbound connections, members or not, so a
/// connection flood cannot exhaust file descriptors.
const MAX_INBOUND_CONNECTIONS: usize = 256;
/// Largest request accepted from a peer that is not in the member ledger.
/// The only request such a peer can usefully send is `Join`.
const MAX_NON_MEMBER_REQUEST_BYTES: usize = 4096;

const POOL_SIZE: usize = crate::sync::MAX_CONCURRENT_FETCHES;

/// Most ranges a receiver will request in one `GetChunks`; beyond this the
/// request JSON gets large and a full transfer is cheaper anyway.
const MAX_DELTA_RANGES: usize = 100_000;

/// Chunk lists served recently, shared by every connection. Keyed by
/// content hash, so it is valid regardless of which path holds the object.
static CHUNK_CACHE: std::sync::LazyLock<ChunkCache> =
    std::sync::LazyLock::new(|| ChunkCache::new(64));

struct ConnPool {
    idle: Mutex<HashMap<NodeId, VecDeque<(NoiseConnection, Instant)>>>,
}

impl ConnPool {
    fn checkout(&self, peer: NodeId) -> Option<NoiseConnection> {
        let mut idle = self.idle.lock().expect("conn pool poisoned");
        let queue = idle.get_mut(&peer)?;
        while let Some((conn, since)) = queue.pop_front() {
            if since.elapsed() < POOL_IDLE_TIMEOUT {
                return Some(conn);
            }
        }
        None
    }

    fn checkin(&self, peer: NodeId, conn: NoiseConnection) {
        let mut idle = self.idle.lock().expect("conn pool poisoned");
        let queue = idle.entry(peer).or_default();
        if queue.len() < POOL_SIZE {
            queue.push_back((conn, Instant::now()));
        }
    }
}

impl Default for ConnPool {
    fn default() -> Self {
        Self {
            idle: Mutex::new(HashMap::new()),
        }
    }
}

static NEXT_REQUEST_ID: AtomicU64 = AtomicU64::new(1);

fn next_request_id() -> u64 {
    NEXT_REQUEST_ID.fetch_add(1, Ordering::Relaxed)
}

#[derive(Debug, Clone)]
pub enum RpcEvent {
    PeerJoined {
        peer: NodeId,
    },
    Announcement {
        peer: NodeId,
        message: crate::message::GossipMessage,
        /// IP the peer's connection was observed from; combined with the
        /// peer's advertised listen port to learn a routable endpoint.
        source_ip: std::net::IpAddr,
    },
}

#[derive(Clone)]
pub struct RpcClient {
    identity: Arc<Identity>,
    addresses: AddressBook,
    pool: Arc<ConnPool>,
    pub announcements: Arc<crate::fanout::Fanout<Arc<crate::message::GossipMessage>>>,
    pub greeted: Arc<Mutex<std::collections::HashSet<NodeId>>>,
    status: Option<Arc<crate::live::StatusState>>,
    #[cfg(test)]
    pub legacy_server: bool,
    #[cfg(test)]
    pub legacy_reads: Arc<AtomicU64>,
}

impl RpcClient {
    pub fn new(identity: Arc<Identity>, addresses: AddressBook) -> Self {
        Self {
            identity,
            addresses,
            pool: Arc::new(ConnPool::default()),
            announcements: Arc::default(),
            greeted: Arc::default(),
            status: None,
            #[cfg(test)]
            legacy_server: false,
            #[cfg(test)]
            legacy_reads: Arc::default(),
        }
    }

    pub fn with_status(mut self, status: Arc<crate::live::StatusState>) -> Self {
        self.status = Some(status);
        self
    }

    pub async fn get_root(&self, peer: NodeId) -> io::Result<([u8; 32], [u8; 32], u64)> {
        let request_id = next_request_id();
        match self
            .round_trip(peer, RequestMessage::GetRoot { request_id })
            .await?
        {
            ResponseMessage::Root {
                request_id: actual,
                state_root,
                live_root,
                lamport,
            } if actual == request_id => {
                if let Some(status) = &self.status {
                    status.note_root(peer, state_root, live_root, lamport, true);
                }
                Ok((state_root, live_root, lamport))
            }
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            response => Err(io::Error::other(format!(
                "unexpected GetRoot response from {peer}: {response:?}"
            ))),
        }
    }

    pub async fn get_peers(&self, peer: NodeId) -> io::Result<Vec<MemberEntry>> {
        let request_id = next_request_id();
        match self
            .round_trip(peer, RequestMessage::GetPeers { request_id })
            .await?
        {
            ResponseMessage::Peers {
                request_id: actual,
                members,
            } if actual == request_id => Ok(members),
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            response => Err(io::Error::other(format!(
                "unexpected GetPeers response from {peer}: {response:?}"
            ))),
        }
    }

    pub async fn node_page(
        &self,
        peer: NodeId,
        prefix: &str,
        page: PageRequest,
    ) -> io::Result<PageReply> {
        let request_id = next_request_id();
        let request_page = Some(page.clone());
        // Simulate an old responder ignoring the additive request field.
        #[cfg(test)]
        let request_page = if self.legacy_server {
            None
        } else {
            request_page
        };
        let request = RequestMessage::GetNode {
            request_id,
            prefix: prefix.to_string(),
            page: request_page,
        };
        match self.round_trip(peer, request).await? {
            ResponseMessage::Node {
                request_id: actual,
                node: Some(node),
            } if actual == request_id
                && page.section == Section::Entries
                && page.after.is_none() =>
            {
                Ok(PageReply::Legacy(node))
            }
            ResponseMessage::NodePage {
                request_id: actual,
                hash,
                items,
                more,
            } if actual == request_id
                && hash == page.hash
                && page.section != Section::Values
                && items.len() <= PAGE_ROWS
                && (!more || items.len() == PAGE_ROWS) =>
            {
                let mut previous = page.after.as_deref();
                for (name, _) in &items {
                    if name.is_empty()
                        || name.contains('/')
                        || previous.is_some_and(|p| name.as_str() <= p)
                    {
                        return Err(io::Error::other("invalid directory cursor order"));
                    }
                    previous = Some(name);
                }
                Ok(PageReply::Hashes(items, more))
            }
            ResponseMessage::Entries {
                request_id: actual,
                entries,
            } if actual == request_id
                && page.section == Section::Values
                && entries.len() <= PAGE_ROWS =>
            {
                Ok(PageReply::Values(entries))
            }
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            _ => Err(io::Error::other("unexpected or stale directory page")),
        }
    }

    /// Only used after a peer explicitly returned an old, complete Node.
    /// Pre-page servers close the connection on an unknown request.
    pub async fn legacy_page(
        &self,
        peer: NodeId,
        prefix: &str,
        offset: usize,
        first: bool,
    ) -> io::Result<LegacyPage> {
        #[cfg(test)]
        self.legacy_reads.fetch_add(1, Ordering::Relaxed);
        let request_id = next_request_id();
        let request = RequestMessage::GetEntriesPage {
            request_id,
            prefix: prefix.to_string(),
            offset: offset as u64,
            limit: PAGE_ROWS as u64,
        };
        let response = match self.round_trip(peer, request).await {
            Err(e)
                if first
                    && matches!(
                        e.kind(),
                        io::ErrorKind::UnexpectedEof
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::BrokenPipe
                    ) =>
            {
                return self
                    .get_entries_legacy(peer, prefix)
                    .await
                    .map(LegacyPage::All);
            }
            result => result?,
        };
        match response {
            ResponseMessage::EntriesPage {
                request_id: actual,
                entries,
                next_offset,
            } if actual == request_id
                && entries.len() <= PAGE_ROWS
                && next_offset.is_none_or(|n| {
                    n == (offset + entries.len()) as u64 && !entries.is_empty()
                }) =>
            {
                Ok(LegacyPage::Page(entries))
            }
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            _ => Err(io::Error::other("invalid legacy page")),
        }
    }

    async fn get_entries_legacy(&self, peer: NodeId, prefix: &str) -> io::Result<Vec<Entry>> {
        let request_id = next_request_id();
        let request = RequestMessage::GetEntries {
            request_id,
            prefix: prefix.to_string(),
        };
        match self.round_trip(peer, request).await? {
            ResponseMessage::Entries {
                request_id: actual,
                entries,
            } if actual == request_id => Ok(entries),
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            response => Err(io::Error::other(format!(
                "unexpected GetEntries response from {peer}: {response:?}"
            ))),
        }
    }

    pub async fn get_object_to_file(
        &self,
        peer: NodeId,
        content_hash: [u8; 32],
        expected_size: u64,
        dest: &Path,
    ) -> io::Result<()> {
        let request_id = next_request_id();
        let request = RequestMessage::GetObject {
            request_id,
            content_hash,
        };
        let (mut conn, header) = self
            .open_stream_timed(peer, &request, OBJECT_HEADER_TIMEOUT)
            .await?;
        let size = match header {
            ResponseMessage::ObjectHeader {
                request_id: actual,
                size,
            } if actual == request_id => size,
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => return Err(io::Error::other(message)),
            response => {
                return Err(io::Error::other(format!(
                    "unexpected GetObject response from {peer}: {response:?}"
                )));
            }
        };
        if size != expected_size {
            return Err(io::Error::other(format!(
                "object size mismatch from {peer}: expected {expected_size}, got {size}"
            )));
        }

        let result = stream_to_file(peer, &mut conn, size, content_hash, dest).await;
        match &result {
            Ok(_) => self.pool.checkin(peer, conn),
            Err(_) => {
                let _ = tokio::fs::remove_file(dest).await;
            }
        }
        result
    }

    /// Send a streaming request, preferring a pooled connection and
    /// retrying once on a fresh one if the pooled connection is stale.
    async fn open_stream_timed(
        &self,
        peer: NodeId,
        request: &RequestMessage,
        header_timeout: Duration,
    ) -> io::Result<(NoiseConnection, ResponseMessage)> {
        // One deadline includes endpoint discovery, a stale pooled
        // connection, any reconnect and the complete response header.
        rpc_timeout(header_timeout, "open object stream", peer, async {
            if let Some(mut pooled) = self.pool.checkout(peer) {
                match request_object_header_timed(peer, &mut pooled, request, header_timeout).await
                {
                    Ok(header) => return Ok((pooled, header)),
                    Err(err) => {
                        tracing::debug!("pooled connection to {peer} stale, retrying: {err}")
                    }
                }
            }
            let mut conn = self.connect(peer).await?;
            let header =
                request_object_header_timed(peer, &mut conn, request, header_timeout).await?;
            Ok((conn, header))
        })
        .await
    }

    /// Rebuild object `content_hash` into `dest`, reusing chunks of the
    /// local `basis` file and fetching only the ranges it lacks. The result
    /// is verified chunk by chunk and as a whole; on any error the caller
    /// should fall back to `get_object_to_file`.
    pub async fn get_object_delta(
        &self,
        peer: NodeId,
        content_hash: [u8; 32],
        expected_size: u64,
        basis: &Path,
        dest: &Path,
    ) -> io::Result<DeltaStats> {
        let result = self
            .get_object_delta_inner(peer, content_hash, expected_size, basis, dest)
            .await;
        if result.is_err() {
            let _ = tokio::fs::remove_file(dest).await;
        }
        result
    }

    async fn get_object_delta_inner(
        &self,
        peer: NodeId,
        content_hash: [u8; 32],
        expected_size: u64,
        basis: &Path,
        dest: &Path,
    ) -> io::Result<DeltaStats> {
        let request_id = next_request_id();
        let request = RequestMessage::GetChunkList {
            request_id,
            content_hash,
        };
        let (mut conn, header) = self
            .open_stream_timed(peer, &request, object_header_timeout(expected_size))
            .await?;
        let (size, params, count) = match header {
            ResponseMessage::ChunkListHeader {
                request_id: actual,
                size,
                params,
                count,
            } if actual == request_id => (size, params.validate()?, count),
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => {
                self.pool.checkin(peer, conn);
                return Err(io::Error::other(message));
            }
            response => {
                return Err(io::Error::other(format!(
                    "unexpected GetChunkList response from {peer}: {response:?}"
                )));
            }
        };
        if size != expected_size {
            return Err(io::Error::other(format!(
                "object size mismatch from {peer}: expected {expected_size}, got {size}"
            )));
        }
        if count > params.max_chunks(size) || count > delta::MAX_CHUNKS {
            return Err(io::Error::other(format!(
                "implausible chunk count {count} from {peer}"
            )));
        }
        let mut records = vec![0_u8; count as usize * delta::CHUNK_RECORD_BYTES];
        rpc_timeout(
            OBJECT_READ_IDLE_TIMEOUT,
            "chunk list transfer",
            peer,
            conn.recv_plain_exact(&mut records),
        )
        .await?;
        let target = delta::decode_records(&records)?;
        delta::validate_list(&target, params, size)?;

        let basis_path = basis.to_path_buf();
        let basis_list =
            tokio::task::spawn_blocking(move || delta::chunk_file(&basis_path, params))
                .await
                .map_err(io::Error::other)??;
        let plan = delta::plan(&target, &basis_list);
        if plan.remote_ranges.len() > MAX_DELTA_RANGES {
            self.pool.checkin(peer, conn);
            return Err(io::Error::other(
                "delta too fragmented; using full transfer",
            ));
        }

        if !plan.remote_ranges.is_empty() {
            let request_id = next_request_id();
            let request = RequestMessage::GetChunks {
                request_id,
                content_hash,
                ranges: plan.remote_ranges.clone(),
            };
            match request_object_header(peer, &mut conn, &request).await? {
                ResponseMessage::ChunksHeader {
                    request_id: actual,
                    total,
                } if actual == request_id && total == plan.fetch_bytes => {}
                ResponseMessage::Error {
                    request_id: actual,
                    message,
                } if actual == request_id => {
                    self.pool.checkin(peer, conn);
                    return Err(io::Error::other(message));
                }
                response => {
                    return Err(io::Error::other(format!(
                        "unexpected GetChunks response from {peer}: {response:?}"
                    )));
                }
            }
        }

        // From here the connection carries exactly `fetch_bytes` of range
        // data. Any error below abandons it (it is not returned to the pool).
        rebuild(peer, &mut conn, &plan, basis, dest, content_hash).await?;
        self.pool.checkin(peer, conn);
        Ok(DeltaStats {
            size,
            reused_bytes: plan.reused_bytes,
            fetched_bytes: plan.fetch_bytes,
            chunks: target.len(),
        })
    }

    /// Dial `addr` directly (it need not be a known peer), prove the group
    /// key, and check the responder's proof. Returns `None` when `addr` is
    /// this node itself (seed lists usually include every task).
    pub async fn key_join_endpoint(
        &self,
        addr: SocketAddr,
        key: &GroupKey,
    ) -> io::Result<Option<(NodeId, Vec<MemberEntry>)>> {
        let local = self.identity.node_id();
        let endpoint = addr.to_string();
        let mut conn = timeout(
            CONNECT_TIMEOUT,
            NoiseConnection::connect(&endpoint, &self.identity),
        )
        .await
        .map_err(|_| io::Error::new(io::ErrorKind::TimedOut, format!("connect {endpoint}")))??;
        let peer = conn.peer();
        if peer == local {
            return Ok(None);
        }
        let request_id = next_request_id();
        let request = RequestMessage::KeyJoin {
            request_id,
            joiner_id: local.to_string(),
            proof: key.join_proof(&local, &peer),
        };
        let response: ResponseMessage = rpc_timeout(REQUEST_TIMEOUT, "key join", peer, async {
            conn.send_json(&request).await?;
            conn.recv_json().await
        })
        .await?;
        match response {
            ResponseMessage::KeyJoinAccepted {
                request_id: actual,
                members,
                proof,
            } if actual == request_id => {
                if !key.verify_accept(&proof, &local, &peer) {
                    return Err(io::Error::other(format!(
                        "{peer} at {endpoint} did not prove the group key"
                    )));
                }
                self.pool.checkin(peer, conn);
                Ok(Some((peer, members)))
            }
            ResponseMessage::JoinRejected {
                request_id: actual,
                reason,
            } if actual == request_id => Err(io::Error::other(reason)),
            response => Err(io::Error::other(format!(
                "unexpected KeyJoin response from {peer}: {response:?}"
            ))),
        }
    }

    pub async fn join_group(
        &self,
        peer: NodeId,
        secret: String,
        joiner_id: NodeId,
    ) -> io::Result<Vec<MemberEntry>> {
        let request_id = next_request_id();
        let request = RequestMessage::Join {
            request_id,
            secret,
            joiner_id: joiner_id.to_string(),
        };
        match self.round_trip(peer, request).await? {
            ResponseMessage::JoinAccepted {
                request_id: actual,
                members,
            } if actual == request_id => Ok(members),
            ResponseMessage::JoinRejected {
                request_id: actual,
                reason,
            } if actual == request_id => Err(io::Error::other(reason)),
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            response => Err(io::Error::other(format!(
                "unexpected Join response from {peer}: {response:?}"
            ))),
        }
    }

    pub async fn announce(
        &self,
        peer: NodeId,
        message: crate::message::GossipMessage,
    ) -> io::Result<()> {
        let request_id = next_request_id();
        match self
            .round_trip(
                peer,
                RequestMessage::Announce {
                    request_id,
                    message,
                },
            )
            .await?
        {
            ResponseMessage::Ok { request_id: actual } if actual == request_id => Ok(()),
            ResponseMessage::Error {
                request_id: actual,
                message,
            } if actual == request_id => Err(io::Error::other(message)),
            response => Err(io::Error::other(format!(
                "unexpected Announce response from {peer}: {response:?}"
            ))),
        }
    }

    async fn round_trip(
        &self,
        peer: NodeId,
        request: RequestMessage,
    ) -> io::Result<ResponseMessage> {
        rpc_timeout(
            REQUEST_TIMEOUT,
            "RPC including discovery and retry",
            peer,
            async {
                if let Some(mut conn) = self.pool.checkout(peer) {
                    let result = async {
                        conn.send_json(&request).await?;
                        conn.recv_json().await
                    }
                    .await;
                    if let Ok(response) = result {
                        self.pool.checkin(peer, conn);
                        return Ok(response);
                    }
                    tracing::debug!("pooled connection to {peer} stale, retrying");
                }
                let mut conn = self.connect(peer).await?;
                conn.send_json(&request).await?;
                let response = conn.recv_json().await?;
                self.pool.checkin(peer, conn);
                Ok(response)
            },
        )
        .await
    }

    async fn connect(&self, peer: NodeId) -> io::Result<NoiseConnection> {
        let endpoints = self.wait_for_endpoints(peer).await?;
        let deadline = Instant::now() + CONNECT_BUDGET;
        let mut last_err = io::Error::other(format!("no endpoints known for peer {peer}"));
        for endpoint in &endpoints {
            let Some(budget) = attempt_budget(deadline, Instant::now(), CONNECT_PER_ENDPOINT)
            else {
                last_err = io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("connect budget spent for peer {peer}"),
                );
                break;
            };
            let conn = rpc_timeout(
                budget,
                "connect",
                peer,
                NoiseConnection::connect(endpoint, &self.identity),
            )
            .await;
            match conn {
                Ok(conn) if conn.peer() == peer => return Ok(conn),
                Ok(conn) => {
                    last_err = io::Error::other(format!(
                        "connected to {endpoint}, expected {peer}, got {}",
                        conn.peer()
                    ));
                }
                Err(err) => {
                    tracing::debug!("connect peer={peer} endpoint={endpoint} failed: {err}");
                    last_err = err;
                }
            }
        }
        Err(last_err)
    }

    async fn wait_for_endpoints(&self, peer: NodeId) -> io::Result<Vec<String>> {
        let deadline = Instant::now() + DISCOVERY_TIMEOUT;
        loop {
            let endpoints = self
                .addresses
                .read()
                .await
                .get(&peer)
                .map(|info| info.endpoints.clone())
                .unwrap_or_default();
            if !endpoints.is_empty() {
                return Ok(endpoints);
            }
            if Instant::now() >= deadline {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    format!("no known address for peer {peer}"),
                ));
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct DeltaStats {
    pub size: u64,
    pub reused_bytes: u64,
    pub fetched_bytes: u64,
    pub chunks: usize,
}

// Create under the caller's active download lease. An asynchronous open
// could outlive a cancelled lease and recreate the already-removed path.
fn create_receive_file(dest: &Path) -> io::Result<tokio::fs::File> {
    std::fs::File::create(dest).map(tokio::fs::File::from_std)
}

/// Write the target object to `dest` following `plan`: local chunks are
/// read from `basis`, remote chunks from `conn` in file order. Each chunk
/// and the whole file are checked against the sender's hashes.
async fn rebuild(
    peer: NodeId,
    conn: &mut NoiseConnection,
    plan: &Plan,
    basis: &Path,
    dest: &Path,
    content_hash: [u8; 32],
) -> io::Result<()> {
    let mut out = tokio::io::BufWriter::with_capacity(1024 * 1024, create_receive_file(dest)?);
    let mut basis = tokio::fs::File::open(basis).await?;
    let mut whole = blake3::Hasher::new();
    let mut buf = Vec::new();
    for (chunk, source) in &plan.steps {
        buf.resize(chunk.len as usize, 0);
        match source {
            Source::Local { basis_offset } => {
                basis.seek(io::SeekFrom::Start(*basis_offset)).await?;
                basis.read_exact(&mut buf).await?;
            }
            Source::Remote => {
                rpc_timeout(
                    OBJECT_READ_IDLE_TIMEOUT,
                    "chunk transfer",
                    peer,
                    conn.recv_plain_exact(&mut buf),
                )
                .await?;
            }
        }
        if *blake3::hash(&buf).as_bytes() != chunk.hash {
            return Err(io::Error::other(match source {
                Source::Local { .. } => "local basis changed during delta transfer",
                Source::Remote => "remote chunk hash mismatch",
            }));
        }
        whole.update(&buf);
        out.write_all(&buf).await?;
    }
    out.flush().await?;
    sync_received_file(out.into_inner(), plan.reused_bytes + plan.fetch_bytes).await?;
    let actual = *whole.finalize().as_bytes();
    if actual != content_hash {
        return Err(io::Error::other(format!(
            "rebuilt object hash mismatch: expected {}, got {}",
            hex(content_hash),
            hex(actual)
        )));
    }
    Ok(())
}

pub enum LegacyPage {
    Page(Vec<Entry>),
    All(Vec<Entry>),
}

pub enum PageReply {
    Legacy(TreeNode),
    Hashes(Vec<(String, [u8; 32])>, bool),
    Values(Vec<Entry>),
}

fn direct_entry(state: &FolderState, prefix: &str, name: &str) -> Option<Entry> {
    if prefix.is_empty() {
        state.entry(name)
    } else {
        state.entry(&format!("{prefix}/{name}"))
    }
}

fn node_page_response(
    state: &FolderState,
    prefix: &str,
    request_id: u64,
    page: PageRequest,
) -> ResponseMessage {
    use std::ops::Bound::{Excluded, Unbounded};
    let prefix = prefix.trim_matches('/');
    let Some(node) = state
        .tree()
        .nodes
        .get(prefix)
        .filter(|n| n.hash == page.hash)
    else {
        return ResponseMessage::Error {
            request_id,
            message: "stale directory hash, retry from current root".into(),
        };
    };
    let map = if page.section == Section::Children {
        &node.children
    } else {
        &node.entries
    };
    let start = page.after.map_or(Unbounded, Excluded);
    let mut range = map.range((start, Unbounded));
    if page.section == Section::Values {
        let Some(entries) = range
            .take(PAGE_ROWS)
            .map(|(name, _)| direct_entry(state, prefix, name))
            .collect::<Option<Vec<_>>>()
        else {
            return ResponseMessage::Error {
                request_id,
                message: "directory entry missing from index".into(),
            };
        };
        return ResponseMessage::Entries {
            request_id,
            entries,
        };
    }
    let items = range
        .by_ref()
        .take(PAGE_ROWS)
        .map(|(name, hash)| (name.clone(), *hash))
        .collect();
    ResponseMessage::NodePage {
        request_id,
        hash: node.hash,
        items,
        more: range.next().is_some(),
    }
}

/// Pre-cursor clients still use offsets. Skip keys without cloning the node
/// and materialize only the requested values.
fn legacy_entries(
    state: &FolderState,
    prefix: &str,
    offset: usize,
    limit: usize,
) -> (Vec<Entry>, Option<u64>) {
    let prefix = prefix.trim_matches('/');
    let Some(node) = state.tree().nodes.get(prefix) else {
        return (vec![], None);
    };
    let entries = node
        .entries
        .keys()
        .skip(offset)
        .take(limit)
        .filter_map(|name| direct_entry(state, prefix, name))
        .collect();
    let end = offset.saturating_add(limit);
    (entries, (end < node.entries.len()).then_some(end as u64))
}

async fn request_object_header(
    peer: NodeId,
    conn: &mut NoiseConnection,
    request: &RequestMessage,
) -> io::Result<ResponseMessage> {
    request_object_header_timed(peer, conn, request, OBJECT_HEADER_TIMEOUT).await
}

async fn request_object_header_timed(
    peer: NodeId,
    conn: &mut NoiseConnection,
    request: &RequestMessage,
    timeout_after: Duration,
) -> io::Result<ResponseMessage> {
    rpc_timeout(timeout_after, "read object header", peer, async {
        conn.send_json(request).await?;
        conn.recv_json().await
    })
    .await
}

/// Queue an event for the daemon loop without ever blocking. The
/// channel is bounded: on overflow the event is dropped, which is
/// safe because announcements repeat on the heartbeat and peer lists
/// are re-published periodically.
pub fn emit_event(events: &mpsc::Sender<RpcEvent>, event: RpcEvent) {
    if let Err(err) = events.try_send(event) {
        tracing::debug!("rpc event dropped: {err}");
    }
}

pub async fn spawn_server(
    identity: Arc<Identity>,
    state: Arc<RwLock<FolderState>>,
    group: Arc<RwLock<GroupState>>,
    invites_path: PathBuf,
    events: mpsc::Sender<RpcEvent>,
    port: u16,
    group_key: Option<Arc<GroupKey>>,
) -> io::Result<(u16, tokio::task::JoinHandle<()>)> {
    let listener = TcpListener::bind(("0.0.0.0", port)).await.map_err(|err| {
        io::Error::new(
            err.kind(),
            format!("could not bind RPC listener on port {port}: {err}"),
        )
    })?;
    let port = listener.local_addr()?.port();
    let slots = Arc::new(Semaphore::new(MAX_INBOUND_CONNECTIONS));
    let handle = tokio::spawn(async move {
        loop {
            let (stream, addr) = match listener.accept().await {
                Ok(accepted) => accepted,
                Err(err) => {
                    // Typically EMFILE; back off instead of spinning.
                    tracing::debug!("rpc accept failed: {err}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let Ok(slot) = Arc::clone(&slots).try_acquire_owned() else {
                tracing::debug!("rpc connection limit reached; dropping connection from {addr}");
                continue;
            };
            let identity = Arc::clone(&identity);
            let state = Arc::clone(&state);
            let group = Arc::clone(&group);
            let invites_path = invites_path.clone();
            let events = events.clone();
            let group_key = group_key.clone();
            tokio::spawn(async move {
                let _slot = slot;
                if let Err(err) = handle_connection(
                    stream,
                    addr,
                    identity,
                    state,
                    group,
                    invites_path,
                    events,
                    group_key,
                )
                .await
                {
                    if matches!(
                        err.kind(),
                        io::ErrorKind::BrokenPipe
                            | io::ErrorKind::ConnectionReset
                            | io::ErrorKind::ConnectionAborted
                    ) {
                        tracing::debug!("rpc connection from {addr} closed: {err}");
                    } else {
                        tracing::warn!("rpc connection from {addr} failed: {err}");
                    }
                }
            });
        }
    });
    Ok((port, handle))
}

#[allow(clippy::too_many_arguments)]
async fn handle_connection(
    stream: TcpStream,
    addr: SocketAddr,
    identity: Arc<Identity>,
    state: Arc<RwLock<FolderState>>,
    group: Arc<RwLock<GroupState>>,
    invites_path: PathBuf,
    events: mpsc::Sender<RpcEvent>,
    group_key: Option<Arc<GroupKey>>,
) -> io::Result<()> {
    let mut conn = NoiseConnection::accept(stream, &identity).await?;
    let local_id = identity.node_id();
    let peer = conn.peer();
    tracing::debug!("incoming rpc peer={peer} addr={addr}");
    loop {
        // Non-members may only send small requests (in practice, `Join`);
        // re-checked per request because a successful join makes the peer
        // a member mid-connection.
        let max_request = if group.read().await.is_known_member(&peer) {
            MAX_BLOB_BYTES
        } else {
            MAX_NON_MEMBER_REQUEST_BYTES
        };
        let request: RequestMessage =
            match timeout(SERVER_IDLE_TIMEOUT, conn.recv_json_limited(max_request)).await {
                Err(_) => {
                    tracing::debug!("closing idle rpc connection peer={peer} addr={addr}");
                    break;
                }
                Ok(Ok(r)) => r,
                Ok(Err(e)) if e.kind() == io::ErrorKind::UnexpectedEof => break,
                Ok(Err(e)) => return Err(e),
            };
        if let RequestMessage::GetObject {
            request_id,
            content_hash,
        } = request
        {
            handle_get_object(&mut conn, request_id, content_hash, peer, &state, &group).await?;
        } else if let RequestMessage::GetChunkList {
            request_id,
            content_hash,
        } = request
        {
            handle_get_chunk_list(&mut conn, request_id, content_hash, peer, &state, &group)
                .await?;
        } else if let RequestMessage::GetChunks {
            request_id,
            content_hash,
            ranges,
        } = request
        {
            handle_get_chunks(
                &mut conn,
                request_id,
                content_hash,
                ranges,
                peer,
                &state,
                &group,
            )
            .await?;
        } else {
            let response = handle_request(
                request,
                peer,
                addr.ip(),
                &state,
                &group,
                &invites_path,
                &events,
                (local_id, group_key.as_deref()),
            )
            .await;
            conn.send_json(&response).await?;
        }
    }
    Ok(())
}

async fn handle_get_object(
    conn: &mut NoiseConnection,
    request_id: u64,
    content_hash: [u8; 32],
    peer: NodeId,
    state: &Arc<RwLock<FolderState>>,
    group: &Arc<RwLock<GroupState>>,
) -> io::Result<()> {
    let Some((path, expected_size)) =
        member_object(conn, request_id, content_hash, peer, state, group).await?
    else {
        return Ok(());
    };

    let file = tokio::fs::File::open(&path)
        .await
        .map_err(|err| io::Error::other(format!("open {}: {err}", path.display())))?;
    let size = file.metadata().await?.len();
    if size != expected_size {
        conn.send_json(&ResponseMessage::Error {
            request_id,
            message: format!(
                "object {} changed before transfer: expected {expected_size} bytes, got {size}",
                hex(content_hash)
            ),
        })
        .await?;
        return Ok(());
    }
    conn.send_json(&ResponseMessage::ObjectHeader { request_id, size })
        .await?;
    // Send exactly the announced size. The file can change while being
    // read; extra bytes would desynchronize the connection for the next
    // request, so stop at `size`. If it shrank, fail the connection so the
    // receiver errors out instead of waiting for bytes that never come.
    let mut file = file.take(size);
    let mut sent = 0u64;
    let mut buf = vec![0_u8; max_plaintext_chunk()];
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        conn.send_plain_chunk(&buf[..n]).await?;
        sent += n as u64;
    }
    if sent != size {
        return Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            format!(
                "object {} shrank during transfer: sent {sent} of {size} bytes",
                hex(content_hash)
            ),
        ));
    }
    Ok(())
}

/// Look up a live object for a member, or send the error response.
async fn member_object(
    conn: &mut NoiseConnection,
    request_id: u64,
    content_hash: [u8; 32],
    peer: NodeId,
    state: &Arc<RwLock<FolderState>>,
    group: &Arc<RwLock<GroupState>>,
) -> io::Result<Option<(PathBuf, u64)>> {
    let message = if !group.read().await.is_active_member(&peer) {
        "peer is not a group member".to_string()
    } else {
        let state = state.read().await;
        if !state.can_serve_data() {
            "local state is not ready".to_string()
        } else if let Some(object) = state.object_file(content_hash) {
            return Ok(Some(object));
        } else {
            format!("object {} not found", hex(content_hash))
        }
    };
    conn.send_json(&ResponseMessage::Error {
        request_id,
        message,
    })
    .await?;
    Ok(None)
}

async fn handle_get_chunk_list(
    conn: &mut NoiseConnection,
    request_id: u64,
    content_hash: [u8; 32],
    peer: NodeId,
    state: &Arc<RwLock<FolderState>>,
    group: &Arc<RwLock<GroupState>>,
) -> io::Result<()> {
    let Some((path, expected_size)) =
        member_object(conn, request_id, content_hash, peer, state, group).await?
    else {
        return Ok(());
    };
    let params = ChunkParams::for_size(expected_size);
    let list = match CHUNK_CACHE.get(content_hash, params) {
        Some(list) => list,
        None => {
            let chunked = tokio::task::spawn_blocking(move || delta::chunk_file(&path, params))
                .await
                .map_err(io::Error::other)?;
            match chunked {
                // The file may have changed since it was indexed; never
                // describe content that does not match the requested hash.
                Ok(list) if list.file_hash == content_hash && list.size == expected_size => {
                    let list = Arc::new(list);
                    CHUNK_CACHE.insert(content_hash, Arc::clone(&list));
                    list
                }
                Ok(_) => {
                    conn.send_json(&ResponseMessage::Error {
                        request_id,
                        message: format!("object {} changed on disk", hex(content_hash)),
                    })
                    .await?;
                    return Ok(());
                }
                Err(err) => {
                    conn.send_json(&ResponseMessage::Error {
                        request_id,
                        message: format!("chunk object {}: {err}", hex(content_hash)),
                    })
                    .await?;
                    return Ok(());
                }
            }
        }
    };

    conn.send_json(&ResponseMessage::ChunkListHeader {
        request_id,
        size: list.size,
        params: list.params,
        count: list.chunks.len() as u64,
    })
    .await?;
    let records = delta::encode_records(&list.chunks);
    let per_frame = max_plaintext_chunk() / delta::CHUNK_RECORD_BYTES * delta::CHUNK_RECORD_BYTES;
    for frame in records.chunks(per_frame) {
        conn.send_plain_chunk(frame).await?;
    }
    Ok(())
}

fn validate_ranges(ranges: &[(u64, u64)], size: u64) -> Result<u64, String> {
    if ranges.len() > MAX_DELTA_RANGES {
        return Err(format!("too many ranges: {}", ranges.len()));
    }
    let mut next_free = 0u64;
    let mut total = 0u64;
    for &(offset, len) in ranges {
        let end = offset.checked_add(len).ok_or("range overflows")?;
        if len == 0 || offset < next_free || end > size {
            return Err(format!(
                "invalid range {offset}+{len} for {size}-byte object"
            ));
        }
        next_free = end;
        total += len;
    }
    Ok(total)
}

async fn handle_get_chunks(
    conn: &mut NoiseConnection,
    request_id: u64,
    content_hash: [u8; 32],
    ranges: Vec<(u64, u64)>,
    peer: NodeId,
    state: &Arc<RwLock<FolderState>>,
    group: &Arc<RwLock<GroupState>>,
) -> io::Result<()> {
    let Some((path, expected_size)) =
        member_object(conn, request_id, content_hash, peer, state, group).await?
    else {
        return Ok(());
    };
    let total = match validate_ranges(&ranges, expected_size) {
        Ok(total) => total,
        Err(message) => {
            conn.send_json(&ResponseMessage::Error {
                request_id,
                message,
            })
            .await?;
            return Ok(());
        }
    };
    let mut file = tokio::fs::File::open(&path)
        .await
        .map_err(|err| io::Error::other(format!("open {}: {err}", path.display())))?;
    if file.metadata().await?.len() != expected_size {
        conn.send_json(&ResponseMessage::Error {
            request_id,
            message: format!("object {} changed before transfer", hex(content_hash)),
        })
        .await?;
        return Ok(());
    }
    conn.send_json(&ResponseMessage::ChunksHeader { request_id, total })
        .await?;
    // Exactly `total` bytes follow. If the file shrinks underneath us, fail
    // the connection rather than desynchronising it; the receiver verifies
    // every chunk hash, so changed bytes are caught there.
    let mut buf = vec![0_u8; max_plaintext_chunk()];
    for (offset, len) in ranges {
        file.seek(io::SeekFrom::Start(offset)).await?;
        let mut remaining = len;
        while remaining > 0 {
            let want = (remaining as usize).min(buf.len());
            let n = file.read(&mut buf[..want]).await?;
            if n == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    format!("object {} shrank during transfer", hex(content_hash)),
                ));
            }
            conn.send_plain_chunk(&buf[..n]).await?;
            remaining -= n as u64;
        }
    }
    Ok(())
}

async fn check_member(
    group: &Arc<RwLock<GroupState>>,
    peer: NodeId,
    request_id: u64,
) -> Result<(), ResponseMessage> {
    if group.read().await.is_active_member(&peer) {
        Ok(())
    } else {
        Err(ResponseMessage::Error {
            request_id,
            message: "peer is not a group member".to_string(),
        })
    }
}

async fn check_known_member(
    group: &Arc<RwLock<GroupState>>,
    peer: NodeId,
    request_id: u64,
) -> Result<(), ResponseMessage> {
    if group.read().await.is_known_member(&peer) {
        Ok(())
    } else {
        Err(ResponseMessage::Error {
            request_id,
            message: "peer is not a group member".to_string(),
        })
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_request(
    request: RequestMessage,
    peer: NodeId,
    source_ip: std::net::IpAddr,
    state: &Arc<RwLock<FolderState>>,
    group: &Arc<RwLock<GroupState>>,
    invites_path: &Path,
    events: &mpsc::Sender<RpcEvent>,
    (local_id, group_key): (NodeId, Option<&GroupKey>),
) -> ResponseMessage {
    match request {
        RequestMessage::KeyJoin {
            request_id,
            joiner_id,
            proof,
        } => {
            let Some(key) = group_key else {
                return ResponseMessage::JoinRejected {
                    request_id,
                    reason: "this node does not accept group-key joins".to_string(),
                };
            };
            if joiner_id != peer.to_string() || !key.verify_join(&proof, &peer, &local_id) {
                tracing::warn!("rejected group-key join from {peer} at {source_ip}: bad proof");
                return ResponseMessage::JoinRejected {
                    request_id,
                    reason: "group key proof rejected".to_string(),
                };
            }
            let mut group = group.write().await;
            // A removed node stays removed even if it still holds the key;
            // only an invite ticket (an operator's decision) re-admits it.
            if group.is_removed_member(&peer) {
                tracing::warn!("rejected group-key join from removed peer {peer} at {source_ip}");
                return ResponseMessage::JoinRejected {
                    request_id,
                    reason: "this node was removed from the group".to_string(),
                };
            }
            match group.add_active_peer(peer) {
                Ok(added) => {
                    if added {
                        emit_event(events, RpcEvent::PeerJoined { peer });
                    }
                    ResponseMessage::KeyJoinAccepted {
                        request_id,
                        members: group.members(),
                        proof: key.accept_proof(&peer, &local_id),
                    }
                }
                Err(err) => ResponseMessage::JoinRejected {
                    request_id,
                    reason: format!("could not add peer: {err}"),
                },
            }
        }
        RequestMessage::Join {
            request_id,
            secret,
            joiner_id,
        } => {
            if joiner_id != peer.to_string() {
                return ResponseMessage::JoinRejected {
                    request_id,
                    reason: "joiner id does not match RPC peer".to_string(),
                };
            }
            // File locking and I/O; keep it off the async workers.
            let path = invites_path.to_path_buf();
            let consumed =
                tokio::task::spawn_blocking(move || group::consume_invite(&path, &secret))
                    .await
                    .unwrap_or_else(|err| Err(io::Error::other(err)));
            match consumed {
                Ok(true) => {
                    let mut group = group.write().await;
                    match group.add_active_peer(peer) {
                        Ok(_) => {
                            emit_event(events, RpcEvent::PeerJoined { peer });
                            ResponseMessage::JoinAccepted {
                                request_id,
                                members: group.members(),
                            }
                        }
                        Err(err) => ResponseMessage::JoinRejected {
                            request_id,
                            reason: format!("could not add peer: {err}"),
                        },
                    }
                }
                Ok(false) => ResponseMessage::JoinRejected {
                    request_id,
                    reason: "invalid or expired ticket".to_string(),
                },
                Err(err) => ResponseMessage::JoinRejected {
                    request_id,
                    reason: format!("could not validate ticket: {err}"),
                },
            }
        }
        RequestMessage::GetRoot { request_id } => {
            if let Err(e) = check_member(group, peer, request_id).await {
                return e;
            }
            let state = state.read().await;
            if !state.is_ready() {
                return ResponseMessage::Error {
                    request_id,
                    message: "local state is not ready".into(),
                };
            }
            ResponseMessage::Root {
                request_id,
                state_root: state.root_hash(),
                live_root: state.live_root_hash(),
                lamport: state.lamport(),
            }
        }
        RequestMessage::GetPeers { request_id } => {
            if let Err(e) = check_known_member(group, peer, request_id).await {
                return e;
            }
            ResponseMessage::Peers {
                request_id,
                members: group.read().await.members(),
            }
        }
        RequestMessage::GetNode {
            request_id,
            prefix,
            page,
        } => {
            if let Err(e) = check_member(group, peer, request_id).await {
                return e;
            }
            let state = state.read().await;
            if !state.can_serve_data() {
                return ResponseMessage::Error {
                    request_id,
                    message: "local state is not ready".into(),
                };
            }
            if let Some(page) = page {
                return node_page_response(&state, &prefix, request_id, page);
            }
            ResponseMessage::Node {
                request_id,
                node: state.node(&prefix),
            }
        }
        RequestMessage::GetEntries { request_id, prefix } => {
            if let Err(e) = check_member(group, peer, request_id).await {
                return e;
            }
            let state = state.read().await;
            if !state.can_serve_data() {
                return ResponseMessage::Error {
                    request_id,
                    message: "local state is not ready".into(),
                };
            }
            ResponseMessage::Entries {
                request_id,
                entries: legacy_entries(&state, &prefix, 0, usize::MAX).0,
            }
        }
        RequestMessage::GetEntriesPage {
            request_id,
            prefix,
            offset,
            limit,
        } => {
            if let Err(e) = check_member(group, peer, request_id).await {
                return e;
            }
            let state = state.read().await;
            if !state.can_serve_data() {
                return ResponseMessage::Error {
                    request_id,
                    message: "local state is not ready".into(),
                };
            }
            let (entries, next_offset) = legacy_entries(
                &state,
                &prefix,
                usize::try_from(offset).unwrap_or(usize::MAX),
                limit.clamp(1, 4096) as usize,
            );
            ResponseMessage::EntriesPage {
                request_id,
                entries,
                next_offset,
            }
        }
        RequestMessage::Announce {
            request_id,
            message,
        } => {
            if let Err(e) = check_member(group, peer, request_id).await {
                return e;
            }
            emit_event(
                events,
                RpcEvent::Announcement {
                    peer,
                    message,
                    source_ip,
                },
            );
            ResponseMessage::Ok { request_id }
        }
        RequestMessage::GetObject { .. }
        | RequestMessage::GetChunkList { .. }
        | RequestMessage::GetChunks { .. } => unreachable!("handled before handle_request"),
    }
}

/// Both transfer modes hash the input bytes. Check the output separately
/// before allowing the caller to install the staged file.
async fn sync_received_file(file: tokio::fs::File, expected: u64) -> io::Result<()> {
    let actual = file.metadata().await?.len();
    if actual != expected {
        return Err(io::Error::other(format!(
            "received file size mismatch: expected {expected}, got {actual}"
        )));
    }
    file.sync_all().await
}

async fn stream_to_file(
    peer: NodeId,
    conn: &mut NoiseConnection,
    size: u64,
    expected_hash: [u8; 32],
    dest: &Path,
) -> io::Result<()> {
    let mut file = create_receive_file(dest)?;
    let mut hasher = blake3::Hasher::new();
    let mut remaining = size;
    let mut buf = vec![0u8; max_plaintext_chunk()];

    while remaining > 0 {
        let to_read = (remaining as usize).min(buf.len());
        rpc_timeout(
            OBJECT_READ_IDLE_TIMEOUT,
            "object transfer",
            peer,
            conn.recv_plain_exact(&mut buf[..to_read]),
        )
        .await?;
        hasher.update(&buf[..to_read]);
        file.write_all(&buf[..to_read]).await?;
        remaining -= to_read as u64;
    }

    // Tokio may still have the last write in flight. Only a subsequent
    // write or flush reports its failure, even if sync_all succeeds.
    file.flush().await?;
    sync_received_file(file, size).await?;

    let actual_hash = *hasher.finalize().as_bytes();
    if actual_hash != expected_hash {
        return Err(io::Error::other(format!(
            "object hash mismatch: expected {}, got {}",
            hex(expected_hash),
            hex(actual_hash),
        )));
    }

    Ok(())
}

async fn rpc_timeout<T>(
    duration: Duration,
    operation: &str,
    peer: NodeId,
    future: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    timeout(duration, future).await.map_err(|_| {
        io::Error::new(
            io::ErrorKind::TimedOut,
            format!(
                "{operation} timed out after {}s for peer {peer}",
                duration.as_secs()
            ),
        )
    })?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_ranges_rejects_bad_requests() {
        assert_eq!(validate_ranges(&[(0, 10), (20, 5)], 100), Ok(15));
        assert!(validate_ranges(&[(0, 0)], 100).is_err(), "empty range");
        assert!(validate_ranges(&[(90, 20)], 100).is_err(), "past end");
        assert!(
            validate_ranges(&[(20, 5), (0, 10)], 100).is_err(),
            "unordered"
        );
        assert!(
            validate_ranges(&[(0, 10), (5, 10)], 100).is_err(),
            "overlapping"
        );
        assert!(validate_ranges(&[(u64::MAX, 2)], 100).is_err(), "overflow");
    }

    #[test]
    fn attempt_budget_caps_at_per_attempt_and_at_deadline() {
        let per = Duration::from_secs(10);
        let now = Instant::now();
        let deadline = now + Duration::from_secs(30);
        // Plenty of budget: the per-attempt cap applies.
        assert_eq!(attempt_budget(deadline, now, per), Some(per));
        // Little budget left: the remainder applies.
        assert_eq!(
            attempt_budget(now + Duration::from_secs(3), now, per),
            Some(Duration::from_secs(3))
        );
        // Spent (or exactly at) the deadline: no further attempts.
        assert_eq!(attempt_budget(now, now, per), None);
        assert_eq!(attempt_budget(now, now + Duration::from_secs(1), per), None);
        // Eight worst-case attempts fit the advertised total: the sum of
        // sequential attempt budgets never exceeds CONNECT_BUDGET.
        let mut spent = Duration::ZERO;
        let mut at = now;
        let dl = now + CONNECT_BUDGET;
        while let Some(b) = attempt_budget(dl, at, CONNECT_PER_ENDPOINT) {
            spent += b;
            at += b;
        }
        assert_eq!(spent, CONNECT_BUDGET);
    }

    #[test]
    fn legacy_offsets_skip_without_cloning_the_directory() {
        let tmp = tempfile::tempdir().unwrap();
        for i in 0..10 {
            std::fs::write(tmp.path().join(i.to_string()), b"x").unwrap();
        }
        let state = FolderState::new(tmp.path().to_owned(), "test".into()).unwrap();
        let (first, next) = legacy_entries(&state, "", 0, 4);
        assert_eq!(first.len(), 4);
        assert_eq!(next, Some(4));
        let (last, next) = legacy_entries(&state, "/", 8, 4);
        assert_eq!(last.len(), 2);
        assert_eq!(last[0].path, "8");
        assert_eq!(next, None);
        assert!(legacy_entries(&state, "", usize::MAX, 4).0.is_empty());
    }

    #[test]
    fn object_header_timeout_scales_with_size_and_caps() {
        assert_eq!(object_header_timeout(0), OBJECT_HEADER_TIMEOUT);
        assert_eq!(
            object_header_timeout(1024 * 1024),
            OBJECT_HEADER_TIMEOUT,
            "small objects keep the flat timeout"
        );
        // 3.2 GiB at 32 MiB/s = 100 s over the base 30 s.
        assert_eq!(
            object_header_timeout(100 * 32 * 1024 * 1024),
            Duration::from_secs(130)
        );
        assert_eq!(
            object_header_timeout(u64::MAX),
            Duration::from_secs(1800),
            "capped"
        );
    }

    #[tokio::test]
    async fn stream_deadline_includes_pooled_failure_and_rediscovery() {
        let dir = tempfile::tempdir().unwrap();
        let local = Arc::new(Identity::load_or_create(&dir.path().join("local")).unwrap());
        let remote = Identity::load_or_create(&dir.path().join("remote")).unwrap();
        let peer = remote.node_id();
        let client = RpcClient::new(local, crate::endpoints::new_address_book());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap().to_string();
        let server = tokio::spawn(async move {
            let (socket, _) = listener.accept().await.unwrap();
            let mut conn = NoiseConnection::accept(socket, &remote).await.unwrap();
            let request: RequestMessage = conn.recv_json().await.unwrap();
            assert!(matches!(request, RequestMessage::GetObject { .. }));
            // Drop the pooled connection without replying. No replacement
            // address is available, so a retry enters discovery.
        });
        let conn = NoiseConnection::connect(&address, &client.identity)
            .await
            .unwrap();
        client.pool.checkin(peer, conn);
        let request = RequestMessage::GetObject {
            request_id: 1,
            content_hash: [0; 32],
        };
        let result = timeout(
            Duration::from_secs(2),
            client.open_stream_timed(peer, &request, Duration::from_millis(100)),
        )
        .await
        .expect("retry escaped the overall deadline");
        let Err(err) = result else {
            panic!("expected a timeout")
        };
        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(err.to_string().contains("open object stream"));
        server.await.unwrap();
    }

    #[tokio::test]
    async fn rpc_timeout_returns_timed_out_error() {
        let peer = NodeId::from_bytes([9; 32]);
        let err = rpc_timeout(Duration::from_millis(1), "test operation", peer, async {
            tokio::time::sleep(Duration::from_secs(60)).await;
            Ok(())
        })
        .await
        .unwrap_err();

        assert_eq!(err.kind(), io::ErrorKind::TimedOut);
        assert!(err.to_string().contains("test operation timed out"));
    }
}
