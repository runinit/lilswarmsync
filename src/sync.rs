//! Sync reconciliation: walks the remote Merkle tree to find differing nodes,
//! then fetches and applies missing entries. Coordinates concurrent file
//! downloads with `DownloadCoordinator` to avoid duplicate transfers.

use crate::identity::NodeId;
use crate::message::TreeHint;
use crate::protocol::{PAGE_ROWS, PageRequest, Section};
use crate::rpc::{LegacyPage, PageReply, RpcClient};
use crate::state::{
    Change, Entry, EntryKind, FolderState, TreeNode, entry_hash, hex, tree_node_hash,
};
use crate::tree::{NodeHasher, display_prefix};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
use tokio::sync::{Notify, RwLock};
use tokio::task::JoinSet;

pub const MAX_CONCURRENT_FETCHES: usize = 8;
const MAX_STAGED_BYTES: u64 = 64 * 1024 * 1024;

pub struct RemoteRoot {
    pub state_root: [u8; 32],
    pub live_root: [u8; 32],
    pub lamport: u64,
    pub hint: Option<TreeHint>,
}

#[derive(Clone, Default)]
pub struct DownloadCoordinator {
    #[cfg(test)]
    space_limit: Option<u64>,
    active: Arc<Mutex<HashMap<[u8; 32], Arc<DownloadSlot>>>>,
}

struct DownloadSlot {
    state: Mutex<DownloadState>,
    notify: Notify,
}

#[derive(Default)]
struct DownloadState {
    waiters: usize,
    claimed_targets: HashSet<DownloadTarget>,
    result: Option<Result<PathBuf, String>>,
    tmp_path: Option<PathBuf>,
}

// Every participant must release its slot even if its future is aborted.
struct DownloadLease {
    coordinator: DownloadCoordinator,
    content_hash: [u8; 32],
    slot: Arc<DownloadSlot>,
    leader: bool,
}

impl Drop for DownloadLease {
    fn drop(&mut self) {
        if self.leader {
            let mut state = self.slot.state.lock().expect("download slot poisoned");
            if state.result.is_none() {
                state.result = Some(Err("download cancelled".to_string()));
                self.slot.notify.notify_waiters();
            }
        }
        if let Some(path) = self.coordinator.release(self.content_hash, &self.slot) {
            let _ = std::fs::remove_file(path);
        }
    }
}

impl DownloadSlot {
    async fn wait_result(&self) -> io::Result<PathBuf> {
        loop {
            // Register before checking the result so a concurrent completion
            // cannot notify between the check and the start of the wait.
            let notified = self.notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            let result = self
                .state
                .lock()
                .expect("download slot poisoned")
                .result
                .clone();
            if let Some(result) = result {
                return result.map_err(io::Error::other);
            }
            notified.await;
        }
    }
}

#[derive(Debug, Clone, Eq, Hash, PartialEq)]
struct DownloadTarget {
    path: String,
    lamport: u64,
    origin: String,
}

impl DownloadTarget {
    fn from_entry(entry: &crate::state::Entry) -> Self {
        Self {
            path: entry.path.clone(),
            lamport: entry.version.lamport,
            origin: entry.version.origin.clone(),
        }
    }
}

impl DownloadCoordinator {
    fn acquire(&self, content_hash: [u8; 32]) -> (Arc<DownloadSlot>, bool) {
        let mut active = self.active.lock().expect("download coordinator poisoned");
        if let Some(slot) = active.get(&content_hash) {
            slot.state.lock().expect("download slot poisoned").waiters += 1;
            return (Arc::clone(slot), false);
        }

        let slot = Arc::new(DownloadSlot {
            state: Mutex::new(DownloadState {
                waiters: 1,
                claimed_targets: HashSet::new(),
                result: None,
                tmp_path: None,
            }),
            notify: Notify::new(),
        });
        active.insert(content_hash, Arc::clone(&slot));
        (slot, true)
    }

    fn acquire_lease(&self, content_hash: [u8; 32]) -> DownloadLease {
        let (slot, leader) = self.acquire(content_hash);
        DownloadLease {
            coordinator: self.clone(),
            content_hash,
            slot,
            leader,
        }
    }

    fn claim_target(slot: &Arc<DownloadSlot>, entry: &crate::state::Entry) -> bool {
        let mut state = slot.state.lock().expect("download slot poisoned");
        state
            .claimed_targets
            .insert(DownloadTarget::from_entry(entry))
    }

    /// If the caller is the slot's only participant, detach the slot so no
    /// later request can join it, and hand over the shared file so it can be
    /// moved instead of copied.
    fn take_if_sole(&self, content_hash: [u8; 32], slot: &Arc<DownloadSlot>) -> Option<PathBuf> {
        let mut active = self.active.lock().expect("download coordinator poisoned");
        let mut state = slot.state.lock().expect("download slot poisoned");
        if state.waiters != 1 {
            return None;
        }
        if active
            .get(&content_hash)
            .is_some_and(|active_slot| Arc::ptr_eq(active_slot, slot))
        {
            active.remove(&content_hash);
        }
        state.tmp_path.take()
    }

    fn release(&self, content_hash: [u8; 32], slot: &Arc<DownloadSlot>) -> Option<PathBuf> {
        let mut active = self.active.lock().expect("download coordinator poisoned");
        let mut state = slot.state.lock().expect("download slot poisoned");
        state.waiters = state.waiters.saturating_sub(1);
        if state.waiters != 0 {
            return None;
        }
        let shared_tmp = state.tmp_path.clone();
        if active
            .get(&content_hash)
            .is_some_and(|active_slot| Arc::ptr_eq(active_slot, slot))
        {
            active.remove(&content_hash);
            shared_tmp
        } else {
            None
        }
    }
}

#[cfg(test)]
pub async fn reconcile_with_peer(
    rpc: RpcClient,
    state: Arc<RwLock<FolderState>>,
    downloads: DownloadCoordinator,
    peer: NodeId,
) -> io::Result<Vec<Change>> {
    let (remote_root, remote_live_root, remote_lamport) = rpc.get_root(peer).await?;
    reconcile_with_advertised_root(
        rpc,
        state,
        peer,
        RemoteRoot {
            state_root: remote_root,
            live_root: remote_live_root,
            lamport: remote_lamport,
            hint: None,
        },
        downloads,
    )
    .await
}

/// Called under the reconcile gate for both local scans and remote rule changes.
pub(crate) async fn scan_paths(
    state: &RwLock<FolderState>,
    paths: Vec<PathBuf>,
) -> io::Result<Vec<Change>> {
    // Scanning stats, hashes, and sleeps waiting for unstable files; run it
    // on the blocking pool so a slow file cannot stall the async workers
    // serving RPCs and announcements.
    let job = state.write().await.take_scan_job();
    let observed = tokio::task::spawn_blocking(move || {
        let mut job = job;
        let observation = if paths.is_empty() {
            job.observe_full()
        } else {
            job.observe_paths(paths)
        };
        (job, observation)
    })
    .await;
    let (job, observation) = match observed {
        Ok(result) => result,
        Err(err) => {
            state.write().await.require_full_scan();
            return Err(io::Error::other(err));
        }
    };
    let mut state = state.write().await;
    let observation = match observation {
        Ok(observation) => observation,
        Err(err) => {
            state.abort_scan(job);
            return Err(err);
        }
    };
    state.finish_scan(job, observation)
}

pub async fn reconcile_with_advertised_root(
    rpc: RpcClient,
    state: Arc<RwLock<FolderState>>,
    peer: NodeId,
    remote: RemoteRoot,
    downloads: DownloadCoordinator,
) -> io::Result<Vec<Change>> {
    tracing::info!(
        "sync peer={} remote_lamport={} state_root={} live_root={}",
        peer,
        remote.lamport,
        hex(remote.state_root),
        hex(remote.live_root)
    );

    let local_root = {
        let state = state.read().await;
        state.root_hash()
    };
    if local_root == remote.state_root {
        return Ok(Vec::new());
    }

    let hinted_nodes = remote.hint.map(HintedNodes::from).unwrap_or_default();
    let mut ctx = ReconcileContext {
        incomplete: None,
        rpc: &rpc,
        state: &state,
        peer,
        hinted_nodes: &hinted_nodes,
        downloads: &downloads,
    };
    let mut changes = Vec::new();
    let mut stack = vec![Walk::Node(String::new(), remote.state_root)];
    while let Some(work) = stack.pop() {
        match work {
            Walk::Node(prefix, hash) => {
                reconcile_node(&mut ctx, &prefix, hash, &mut changes, &mut stack).await?
            }
            Walk::Children(prefix, page) => {
                let PageReply::Hashes(items, _) =
                    rpc.node_page(peer, &prefix, page.request).await?
                else {
                    return Err(io::Error::other("missing child page"));
                };
                let mut digest = NodeHasher::new(&prefix);
                for (name, hash) in &items {
                    digest.add(true, name, hash);
                }
                if digest.finish() != page.digest {
                    return Err(io::Error::other("child page changed"));
                }
                let state = state.read().await;
                let local = state.tree().nodes.get(&prefix);
                for (name, hash) in items {
                    if local.and_then(|n| n.children.get(&name)) != Some(&hash) {
                        stack.push(Walk::Node(join_path(&prefix, &name), hash));
                    }
                }
            }
        }
    }

    // Recheck the paths of accepted deletions for surviving local edits.
    // The rule file already triggered a full rescan.
    let tombstoned: Vec<PathBuf> = {
        let s = state.read().await;
        changes
            .iter()
            // Never canonicalize descendants through a replacement link
            // or try to rescan a path underneath a regular file.
            .filter(|c| {
                c.new.kind == EntryKind::Tombstone
                    && c.path != crate::ignore::IGNORE_FILE_NAME
                    && !s.has_blocking_ancestor(&c.new)
            })
            .map(|c| s.root().join(&c.path))
            .collect()
    };
    if !tombstoned.is_empty() {
        changes.extend(scan_paths(&state, tombstoned).await?);
    }

    match ctx.incomplete {
        Some(err) => Err(err),
        None => Ok(changes),
    }
}

struct ReconcileContext<'a> {
    incomplete: Option<io::Error>,
    rpc: &'a RpcClient,
    state: &'a Arc<RwLock<FolderState>>,
    peer: NodeId,
    hinted_nodes: &'a HintedNodes,
    downloads: &'a DownloadCoordinator,
}

enum Walk {
    Node(String, [u8; 32]),
    Children(String, ChangedPage),
}

struct ChangedPage {
    request: PageRequest,
    digest: [u8; 32],
}

async fn reconcile_node(
    ctx: &mut ReconcileContext<'_>,
    prefix: &str,
    hash: [u8; 32],
    changes: &mut Vec<Change>,
    stack: &mut Vec<Walk>,
) -> io::Result<()> {
    if ctx
        .state
        .read()
        .await
        .tree()
        .nodes
        .get(prefix)
        .is_some_and(|n| n.hash == hash)
    {
        return Ok(());
    }
    // Hints fit in a small announcement. Use their verified hashes
    // directly if no entry values are needed.
    if let Some(hint) = ctx.hinted_nodes.get(prefix, hash) {
        let state = ctx.state.read().await;
        let local = state.tree().nodes.get(prefix);
        if local.is_some_and(|n| n.entries == hint.entries) {
            queue_changed_children(prefix, local, &hint, stack);
            return Ok(());
        }
    }
    // Verify the complete canonical node before applying any part. Retain
    // one cursor and digest per changed page, never all its rows.
    let mut node = NodeHasher::new(&display_prefix(prefix));
    let mut changed = Vec::new();
    for section in [Section::Entries, Section::Children] {
        let child = section == Section::Children;
        let mut request = PageRequest {
            hash,
            section,
            after: None,
        };
        loop {
            let reply = ctx.rpc.node_page(ctx.peer, prefix, request.clone()).await?;
            let (items, more) = match reply {
                PageReply::Legacy(remote) => {
                    if remote.prefix != display_prefix(prefix)
                        || remote.hash != hash
                        || tree_node_hash(&remote) != hash
                    {
                        return Err(io::Error::other("stale legacy node"));
                    }
                    let local = ctx.state.read().await.node(prefix);
                    if local.as_ref().is_none_or(|n| n.entries != remote.entries) {
                        reconcile_legacy(ctx, prefix, local.as_ref(), &remote, changes).await?;
                    }
                    queue_changed_children(prefix, local.as_ref(), &remote, stack);
                    return Ok(());
                }
                PageReply::Hashes(items, more) => (items, more),
                PageReply::Values(_) => return Err(io::Error::other("expected directory hashes")),
            };
            let mut digest = NodeHasher::new(prefix);
            let mut differs = false;
            let mut rules = false;
            {
                let state = ctx.state.read().await;
                let local = state
                    .tree()
                    .nodes
                    .get(prefix)
                    .map(|n| if child { &n.children } else { &n.entries });
                for (name, value) in &items {
                    node.add(child, name, value);
                    digest.add(child, name, value);
                    differs |= local.and_then(|m| m.get(name)) != Some(value);
                    rules |= prefix.is_empty() && name == crate::ignore::IGNORE_FILE_NAME;
                }
            }
            if differs {
                let page = ChangedPage {
                    request: request.clone(),
                    digest: digest.finish(),
                };
                if child {
                    stack.push(Walk::Children(prefix.to_owned(), page));
                } else if rules {
                    // Rules can sort after a full page of punctuation names.
                    changed.insert(0, page);
                } else {
                    changed.push(page);
                }
            }
            if !more {
                break;
            }
            request.after = items.into_iter().last().map(|(name, _)| name);
        }
    }
    if node.finish() != hash {
        return Err(io::Error::other("directory hash mismatch"));
    }
    for mut page in changed {
        page.request.section = Section::Values;
        let PageReply::Values(entries) = ctx.rpc.node_page(ctx.peer, prefix, page.request).await?
        else {
            return Err(io::Error::other("missing entry page"));
        };
        let mut digest = NodeHasher::new(prefix);
        for entry in &entries {
            let name = entry.path.rsplit('/').next().unwrap_or_default();
            if entry.path != join_path(prefix, name) {
                return Err(io::Error::other("entry outside requested directory"));
            }
            digest.add(false, name, &entry_hash(entry));
        }
        if digest.finish() != page.digest {
            return Err(io::Error::other("entry page changed"));
        }
        apply_page(ctx, entries, changes).await?;
    }
    Ok(())
}

#[derive(Default)]
struct HintedNodes {
    nodes: BTreeMap<String, TreeNode>,
}

impl HintedNodes {
    fn get(&self, prefix: &str, expected_hash: [u8; 32]) -> Option<TreeNode> {
        self.nodes
            .get(&normalize_prefix(prefix))
            .filter(|node| node.hash == expected_hash)
            .cloned()
    }
}

impl From<TreeHint> for HintedNodes {
    fn from(hint: TreeHint) -> Self {
        let nodes = hint
            .nodes
            .into_iter()
            .filter(|node| tree_node_hash(node) == node.hash)
            .map(|node| (normalize_prefix(&node.prefix), node))
            .collect();
        Self { nodes }
    }
}

/// A changed rule file is a prerequisite for deciding which siblings may
/// be received. Fail closed if it cannot be fetched or the rescan fails.
async fn apply_ignore_file(
    ctx: &ReconcileContext<'_>,
    entry: crate::state::Entry,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    let tmp = if entry.kind == EntryKind::File {
        let hash = entry
            .content_hash
            .ok_or_else(|| io::Error::other("missing .nolil hash"))?;
        if entry.size > ctx.downloads.available(ctx.state.read().await.root())? {
            return Err(io::Error::other("insufficient staging space for .nolil"));
        }
        let received = fetch_object_once(
            ctx.downloads.clone(),
            ctx.rpc.clone(),
            Arc::clone(ctx.state),
            ctx.peer,
            hash,
            entry.size,
            &entry,
        )
        .await?
        .ok_or_else(|| io::Error::other(".nolil transfer still in progress"))?;
        Some(received)
    } else {
        None
    };
    {
        let mut state = ctx.state.write().await;
        let applied = state.apply_remote_entries(vec![(entry, tmp.map(RecvTmp::into_path))])?;
        if applied.is_empty() {
            return Ok(());
        }
        changes.extend(applied);
        state.require_full_scan();
    }
    changes.extend(scan_paths(ctx.state, Vec::new()).await?);
    Ok(())
}

async fn reconcile_legacy(
    ctx: &mut ReconcileContext<'_>,
    prefix: &str,
    local_node: Option<&TreeNode>,
    remote_node: &TreeNode,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    // The old Node already holds all hashes. Keep offsets only for pages
    // that differ, and process the rules page first even on legacy peers.
    let mut offsets = Vec::new();
    let mut expected = remote_node.entries.iter();
    for offset in (0..remote_node.entries.len()).step_by(PAGE_ROWS) {
        let mut changed = false;
        let mut rules = false;
        for (name, hash) in expected.by_ref().take(PAGE_ROWS) {
            changed |= local_node.and_then(|n| n.entries.get(name)) != Some(hash);
            rules |= prefix.is_empty() && name == crate::ignore::IGNORE_FILE_NAME;
        }
        if changed {
            if rules {
                offsets.insert(0, offset)
            } else {
                offsets.push(offset)
            }
        }
    }
    for (i, offset) in offsets.into_iter().enumerate() {
        let (values, start, len) = match ctx
            .rpc
            .legacy_page(ctx.peer, prefix, offset, i == 0)
            .await?
        {
            LegacyPage::Page(entries) => (
                entries,
                offset,
                PAGE_ROWS.min(remote_node.entries.len() - offset),
            ),
            LegacyPage::All(mut entries) => {
                entries.sort_by(|a, b| a.path.cmp(&b.path));
                (entries, 0, remote_node.entries.len())
            }
        };
        if values.len() != len
            || values
                .iter()
                .zip(remote_node.entries.iter().skip(start))
                .any(|(e, (name, hash))| {
                    e.path != join_path(prefix, name) || entry_hash(e) != *hash
                })
        {
            return Err(io::Error::other("legacy directory changed while paging"));
        }
        apply_page(ctx, values, changes).await?;
        if len == remote_node.entries.len() {
            break;
        }
    }
    Ok(())
}

async fn apply_page(
    ctx: &mut ReconcileContext<'_>,
    mut to_apply: Vec<crate::state::Entry>,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    if let Some(i) = to_apply
        .iter()
        .position(|entry| entry.path == crate::ignore::IGNORE_FILE_NAME)
        && ctx.state.read().await.should_accept_remote(&to_apply[i])
    {
        apply_ignore_file(ctx, to_apply.remove(i), changes).await?;
    }
    {
        let state = ctx.state.read().await;
        to_apply.retain(|entry| {
            if state.should_accept_remote(entry) {
                return true;
            }
            if state.is_stale_restore(entry) {
                ctx.incomplete.get_or_insert_with(|| io::Error::other(format!(
                    "peer {} offered stale path {:?} after deletion GC, isolate and reseed the stale replica", ctx.peer, entry.path
                )));
            }
            false
        });
    }

    let (files, others): (Vec<_>, Vec<_>) = to_apply
        .into_iter()
        .partition(|e| e.kind == EntryKind::File);
    if !others.is_empty() {
        install_batch(
            ctx.state,
            others.into_iter().map(|e| (e, None)).collect(),
            changes,
        )
        .await?;
    }
    let mut files = files.into_iter();
    while let Some(first) = files.as_slice().first() {
        let available = ctx.downloads.available(ctx.state.read().await.root())?;
        let count = staging_count(files.as_slice(), available);
        if count == 0 {
            ctx.incomplete.get_or_insert_with(|| {
                io::Error::other(format!(
                    "insufficient staging space for {:?}: need {} bytes, {available} available",
                    first.path, first.size
                ))
            });
            files.next();
            continue;
        }
        let mut jobs = JoinSet::new();
        let mut batch = Vec::with_capacity(count);
        let mut pending = files.by_ref().take(count);
        loop {
            // A completed but uncollected job occupies a slot too.
            while jobs.len() < MAX_CONCURRENT_FETCHES {
                let Some(entry) = pending.next() else { break };
                let rpc = ctx.rpc.clone();
                let state = Arc::clone(ctx.state);
                let downloads = ctx.downloads.clone();
                let peer = ctx.peer;
                jobs.spawn(async move {
                    let hash = entry.content_hash.ok_or_else(|| {
                        io::Error::other(format!("remote file {} has no content hash", entry.path))
                    })?;
                    let tmp =
                        fetch_object_once(downloads, rpc, state, peer, hash, entry.size, &entry)
                            .await
                            .map_err(|err| {
                                io::Error::new(
                                    err.kind(),
                                    format!("download {:?}: {err}", entry.path),
                                )
                            })?;
                    Ok::<_, io::Error>((entry, tmp))
                });
            }
            let Some(result) = jobs.join_next().await else {
                break;
            };
            match result.map_err(io::Error::other)? {
                Ok((entry, Some(tmp))) => batch.push((entry, Some(tmp))),
                Ok((_, None)) => {}
                Err(err) => {
                    ctx.incomplete.get_or_insert(err);
                }
            }
        }
        if !batch.is_empty() {
            install_batch(ctx.state, batch, changes).await?;
        }
    }
    Ok(())
}

// Account for both a shared download and an independent copy per target.
// A file larger than the normal budget runs alone, so it can take the
// original file without making a second copy. Recheck space each batch.
fn staging_count(files: &[Entry], available: u64) -> usize {
    let mut remaining = available.min(MAX_STAGED_BYTES);
    let mut count = 0;
    for file in files.iter().take(PAGE_ROWS) {
        if file.size > remaining / 2 {
            if count == 0 && file.size <= available {
                return 1;
            }
            break;
        }
        remaining -= file.size * 2;
        count += 1;
    }
    count
}

impl DownloadCoordinator {
    fn available(&self, root: &std::path::Path) -> io::Result<u64> {
        #[cfg(test)]
        if let Some(limit) = self.space_limit {
            return Ok(limit);
        }
        use std::os::unix::ffi::OsStrExt;
        let path =
            std::ffi::CString::new(root.join(crate::ignore::STATE_DIR).as_os_str().as_bytes())?;
        let mut stats = std::mem::MaybeUninit::<libc::statvfs>::uninit();
        // SAFETY: the path is NUL-terminated and the buffer is initialized
        // by statvfs on success. Errors leave it unread.
        let stats = unsafe {
            if libc::statvfs(path.as_ptr(), stats.as_mut_ptr()) != 0 {
                return Err(io::Error::last_os_error());
            }
            stats.assume_init()
        };
        #[allow(clippy::unnecessary_cast)]
        Ok((stats.f_bavail as u64).saturating_mul(stats.f_frsize as u64))
    }
}

async fn install_batch(
    state: &RwLock<FolderState>,
    batch: Vec<(Entry, Option<RecvTmp>)>,
    changes: &mut Vec<Change>,
) -> io::Result<()> {
    // Keep ownership guards armed across the final cancellation point.
    let mut state = state.write().await;
    let batch = batch
        .into_iter()
        .map(|(entry, tmp)| (entry, tmp.map(RecvTmp::into_path)))
        .collect();
    for change in state.apply_remote_entries(batch)? {
        log_applied(&change);
        changes.push(change);
    }
    Ok(())
}

async fn fetch_object_once(
    downloads: DownloadCoordinator,
    rpc: RpcClient,
    state: Arc<RwLock<FolderState>>,
    peer: NodeId,
    content_hash: [u8; 32],
    expected_size: u64,
    entry: &crate::state::Entry,
) -> io::Result<Option<RecvTmp>> {
    let lease = downloads.acquire_lease(content_hash);
    let slot = &lease.slot;

    if lease.leader {
        let shared_tmp_path = state.read().await.tmp_recv_path(entry);
        slot.state.lock().expect("download slot poisoned").tmp_path = Some(shared_tmp_path.clone());
        tracing::debug!(
            "download leader peer={} object={} path={}",
            peer,
            hex(content_hash),
            entry.path
        );
        let result = download_object(
            &rpc,
            &state,
            peer,
            content_hash,
            expected_size,
            entry,
            &shared_tmp_path,
        )
        .await
        .map(|_| shared_tmp_path)
        .map_err(|err| err.to_string());
        {
            let mut state = slot.state.lock().expect("download slot poisoned");
            state.result = Some(result);
        }
        slot.notify.notify_waiters();
    } else {
        tracing::debug!(
            "download waiting for in-flight object={} path={}",
            hex(content_hash),
            entry.path
        );
    }

    let shared_tmp_path = slot.wait_result().await?;

    if !DownloadCoordinator::claim_target(slot, entry) {
        tracing::debug!(
            "download joined in-flight object={} path={} target already claimed",
            hex(content_hash),
            entry.path
        );
        return Ok(None);
    }

    if let Some(shared) = downloads.take_if_sole(content_hash, slot) {
        return Ok(Some(RecvTmp::new(shared)));
    }
    // The blocking task owns both guards. If its caller is cancelled,
    // the copy cannot finish after cleanup and recreate a receive file.
    let own_tmp = RecvTmp::new(state.read().await.tmp_recv_path(entry));
    tokio::task::spawn_blocking(move || {
        materialize_shared_object(&shared_tmp_path, own_tmp.path())?;
        drop(lease);
        Ok(Some(own_tmp))
    })
    .await
    .map_err(io::Error::other)?
}

/// A received object waiting to be installed. The file is deleted when the
/// guard is dropped (an error or an aborted task) unless `into_path` hands
/// it over first.
struct RecvTmp(Option<PathBuf>);

impl RecvTmp {
    fn new(path: PathBuf) -> Self {
        Self(Some(path))
    }

    fn path(&self) -> &PathBuf {
        self.0.as_ref().expect("recv tmp already taken")
    }

    fn into_path(mut self) -> PathBuf {
        self.0.take().expect("recv tmp already taken")
    }
}

impl Drop for RecvTmp {
    fn drop(&mut self) {
        if let Some(path) = self.0.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

/// Whether chunking `basis_len` bytes locally can plausibly pay for
/// itself against a `target_len` object. A basis many times larger
/// than the target costs a full local read to save at most one target
/// transfer, and the idle connection may not survive the wait.
fn basis_worth_chunking(basis_len: u64, target_len: u64) -> bool {
    basis_len <= target_len.saturating_mul(4)
}

/// Fetch an object into `dest`, as a delta against the local copy of the
/// same path when there is one worth using, otherwise in full.
async fn download_object(
    rpc: &RpcClient,
    state: &Arc<RwLock<FolderState>>,
    peer: NodeId,
    content_hash: [u8; 32],
    expected_size: u64,
    entry: &crate::state::Entry,
    dest: &std::path::Path,
) -> io::Result<()> {
    if expected_size >= crate::delta::DELTA_MIN_SIZE {
        let basis = state.read().await.delta_basis(&entry.path);
        if let Some(basis) = basis.filter(|basis| {
            std::fs::metadata(basis)
                .is_ok_and(|meta| basis_worth_chunking(meta.len(), expected_size))
        }) {
            match rpc
                .get_object_delta(peer, content_hash, expected_size, &basis, dest)
                .await
            {
                Ok(stats) => {
                    tracing::info!(
                        "delta path={} size={} reused={} fetched={} chunks={}",
                        entry.path,
                        stats.size,
                        stats.reused_bytes,
                        stats.fetched_bytes,
                        stats.chunks
                    );
                    return Ok(());
                }
                Err(err) => tracing::info!(
                    "delta transfer of {} failed, falling back to full: {err}",
                    entry.path
                ),
            }
        }
    }
    rpc.get_object_to_file(peer, content_hash, expected_size, dest)
        .await
}

fn materialize_shared_object(shared_tmp_path: &PathBuf, own_tmp_path: &PathBuf) -> io::Result<()> {
    // These files are renamed into independent user-visible destinations.
    // Sharing a writable inode would couple subsequent edits and permissions.
    std::fs::copy(shared_tmp_path, own_tmp_path)?;
    // The copy must be durable before it is renamed into place.
    std::fs::File::open(own_tmp_path)?.sync_all()
}

fn log_applied(change: &Change) {
    tracing::info!(
        "sync applied {} {} v{}:{}",
        change.verb(),
        change.path,
        change.new.version.lamport,
        change.new.version.origin
    );
}

fn queue_changed_children(
    prefix: &str,
    local_node: Option<&TreeNode>,
    remote_node: &TreeNode,
    stack: &mut Vec<Walk>,
) {
    for (name, hash) in &remote_node.children {
        if local_node.and_then(|n| n.children.get(name)) != Some(hash) {
            stack.push(Walk::Node(join_path(prefix, name), *hash));
        }
    }
}

fn join_path(prefix: &str, name: &str) -> String {
    let prefix = prefix.trim_matches('/');
    if prefix.is_empty() {
        name.to_string()
    } else {
        format!("{prefix}/{name}")
    }
}

fn normalize_prefix(prefix: &str) -> String {
    prefix.trim_matches('/').to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn basis_worth_chunking_rejects_much_larger_basis() {
        assert!(basis_worth_chunking(0, 100));
        assert!(basis_worth_chunking(100, 100));
        assert!(basis_worth_chunking(400, 100));
        assert!(!basis_worth_chunking(401, 100));
        assert!(!basis_worth_chunking(1 << 40, 1 << 20));
        assert!(basis_worth_chunking(u64::MAX, u64::MAX));
    }

    #[tokio::test]
    async fn aborted_download_leader_wakes_waiters_and_allows_retry() {
        let coordinator = DownloadCoordinator::default();
        let hash = [7; 32];
        let tmp = tempfile::tempdir().unwrap();
        let partial = tmp.path().join("partial");
        std::fs::write(&partial, "partial transfer").unwrap();
        let leader = coordinator.acquire_lease(hash);
        leader.slot.state.lock().unwrap().tmp_path = Some(partial.clone());
        let waiter = coordinator.acquire_lease(hash);
        assert!(!waiter.leader);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(async move {
            let _leader = leader;
            ready_tx.send(()).unwrap();
            std::future::pending::<()>().await;
        });
        ready_rx.await.unwrap();
        tasks.abort_all();
        while tasks.join_next().await.is_some() {}

        let err =
            tokio::time::timeout(std::time::Duration::from_secs(1), waiter.slot.wait_result())
                .await
                .unwrap()
                .unwrap_err();
        assert!(err.to_string().contains("cancelled"));
        drop(waiter);
        assert!(coordinator.active.lock().unwrap().is_empty());
        assert!(!partial.exists());
        assert!(coordinator.acquire_lease(hash).leader);
    }

    #[tokio::test]
    async fn aborted_download_waiter_releases_its_slot() {
        let coordinator = DownloadCoordinator::default();
        let hash = [7; 32];
        let leader = coordinator.acquire_lease(hash);
        let waiter = coordinator.acquire_lease(hash);
        let (ready_tx, ready_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            ready_tx.send(()).unwrap();
            waiter.slot.wait_result().await
        });
        ready_rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert_eq!(leader.slot.state.lock().unwrap().waiters, 1);
        drop(leader);
        assert!(coordinator.active.lock().unwrap().is_empty());
    }

    #[test]
    fn shared_download_targets_have_independent_content_and_permissions() {
        let tmp = tempfile::tempdir().unwrap();
        let shared = tmp.path().join("shared");
        let first = tmp.path().join("first");
        let second = tmp.path().join("second");
        std::fs::write(&shared, "original").unwrap();
        materialize_shared_object(&shared, &first).unwrap();
        materialize_shared_object(&shared, &second).unwrap();

        std::fs::write(&first, "edited").unwrap();
        assert_eq!(std::fs::read(&second).unwrap(), b"original");
        assert_eq!(std::fs::read(&shared).unwrap(), b"original");

        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            std::fs::set_permissions(&first, std::fs::Permissions::from_mode(0o600)).unwrap();
            std::fs::set_permissions(&second, std::fs::Permissions::from_mode(0o644)).unwrap();
            assert_eq!(
                std::fs::metadata(&first).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn sole_participant_takes_the_shared_file_and_detaches_the_slot() {
        let coordinator = DownloadCoordinator::default();
        let hash = [8; 32];
        let (slot, _) = coordinator.acquire(hash);
        slot.state.lock().unwrap().tmp_path = Some(PathBuf::from("shared"));

        let (other, _) = coordinator.acquire(hash);
        assert!(
            coordinator.take_if_sole(hash, &slot).is_none(),
            "two participants must copy"
        );
        assert!(coordinator.release(hash, &other).is_none());

        assert_eq!(
            coordinator.take_if_sole(hash, &slot),
            Some(PathBuf::from("shared"))
        );
        // A new request for the same object starts its own download.
        assert!(coordinator.active.lock().unwrap().is_empty());
        // Releasing afterwards must not delete the moved file.
        assert!(coordinator.release(hash, &slot).is_none());
    }

    #[test]
    fn recv_tmp_deletes_unless_handed_over() {
        let tmp = tempfile::tempdir().unwrap();
        let dropped = tmp.path().join("dropped");
        let kept = tmp.path().join("kept");
        std::fs::write(&dropped, "x").unwrap();
        std::fs::write(&kept, "x").unwrap();

        drop(RecvTmp::new(dropped.clone()));
        let handed = RecvTmp::new(kept.clone()).into_path();

        assert!(!dropped.exists());
        assert_eq!(handed, kept);
        assert!(kept.exists());
    }

    #[test]
    fn download_coordinator_allows_one_claim_per_object() {
        let coordinator = DownloadCoordinator::default();
        let hash = [7; 32];
        let (first, first_leader) = coordinator.acquire(hash);
        let (second, second_leader) = coordinator.acquire(hash);

        assert!(first_leader);
        assert!(!second_leader);
        assert!(Arc::ptr_eq(&first, &second));
        let entry = test_entry("same.txt", 1);
        assert!(DownloadCoordinator::claim_target(&first, &entry));
        assert!(!DownloadCoordinator::claim_target(&second, &entry));

        assert!(coordinator.release(hash, &first).is_none());
        assert!(coordinator.release(hash, &second).is_none());
        assert!(coordinator.active.lock().unwrap().is_empty());
    }

    #[test]
    fn download_coordinator_allows_same_hash_for_different_targets() {
        let coordinator = DownloadCoordinator::default();
        let hash = [7; 32];
        let (slot, first_leader) = coordinator.acquire(hash);

        assert!(first_leader);
        assert!(DownloadCoordinator::claim_target(
            &slot,
            &test_entry("first.txt", 1)
        ));
        assert!(DownloadCoordinator::claim_target(
            &slot,
            &test_entry("second.txt", 1)
        ));

        assert!(coordinator.release(hash, &slot).is_none());
    }

    /// One node: its folder, state, membership, and the RPC server serving
    /// them on a localhost port.
    struct TestNode {
        _dir: tempfile::TempDir,
        root: PathBuf,
        id: NodeId,
        identity: Arc<crate::identity::Identity>,
        state: Arc<RwLock<FolderState>>,
        group: Arc<RwLock<crate::group::GroupState>>,
        port: u16,
        server: tokio::task::JoinHandle<()>,
    }

    impl Drop for TestNode {
        fn drop(&mut self) {
            self.server.abort();
        }
    }

    impl TestNode {
        async fn start(files: &[(String, String)]) -> Self {
            let dir = tempfile::tempdir().unwrap();
            let root = std::fs::canonicalize(dir.path()).unwrap();
            for (path, contents) in files {
                let path = root.join(path);
                std::fs::create_dir_all(path.parent().unwrap()).unwrap();
                std::fs::write(path, contents).unwrap();
            }
            let state_dir = root.join(".lil");
            let identity = Arc::new(
                crate::identity::Identity::load_or_create(&state_dir.join("private.key")).unwrap(),
            );
            let id = identity.node_id();
            let state = Arc::new(RwLock::new(
                FolderState::new(root.clone(), id.to_string()).unwrap(),
            ));
            let group = Arc::new(RwLock::new(
                crate::group::GroupState::load_or_init(state_dir.join("peers.json"), id).unwrap(),
            ));
            let (events, _) = tokio::sync::mpsc::channel(16);
            let (port, server) = crate::rpc::spawn_server(
                Arc::clone(&identity),
                Arc::clone(&state),
                Arc::clone(&group),
                state_dir.join("invites.json"),
                events,
                0,
                None,
            )
            .await
            .unwrap();
            Self {
                _dir: dir,
                root,
                id,
                identity,
                state,
                group,
                port,
                server,
            }
        }

        async fn trust(&self, other: &TestNode) {
            self.group.write().await.add_active_peer(other.id).unwrap();
        }

        async fn client_for(&self, server: &TestNode) -> RpcClient {
            let book = crate::endpoints::new_address_book();
            book.write().await.insert(
                server.id,
                crate::endpoints::PeerInfo {
                    endpoints: vec![format!("127.0.0.1:{}", server.port)],
                    name: None,
                },
            );
            RpcClient::new(Arc::clone(&self.identity), book)
        }

        /// Pull `from`'s state into this node over a real connection.
        async fn pull(&self, rpc: &RpcClient, from: &TestNode) -> Vec<Change> {
            reconcile_with_peer(
                rpc.clone(),
                Arc::clone(&self.state),
                DownloadCoordinator::default(),
                from.id,
            )
            .await
            .unwrap()
        }

        fn read(&self, path: &str) -> String {
            std::fs::read_to_string(self.root.join(path)).unwrap()
        }

        async fn rescan(&self) {
            self.state.write().await.rescan().unwrap();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn old_directory_tombstone_does_not_block_a_new_exception() {
        use std::fs;
        let a = TestNode::start(&[]).await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        b.trust(&a).await;
        let from_a = b.client_for(&a).await;
        let build = a.root.join("build");
        fs::create_dir(&build).unwrap();
        a.rescan().await;
        b.pull(&from_a, &a).await;
        fs::remove_dir(&build).unwrap();
        a.rescan().await;
        b.pull(&from_a, &a).await;
        assert_eq!(
            b.state.read().await.entry("build").unwrap().kind,
            EntryKind::Tombstone
        );

        fs::write(a.root.join(".nolil"), "build/\n!build/keep.txt\n").unwrap();
        fs::create_dir(&build).unwrap();
        fs::write(build.join("keep.txt"), "new").unwrap();
        a.rescan().await;
        {
            let state = a.state.read().await;
            let mut child = state.entry("build/keep.txt").unwrap();
            assert!(!state.has_blocking_ancestor(&child));
            child.version = state.entry("build").unwrap().version;
            assert!(state.has_blocking_ancestor(&child));
        }
        b.pull(&from_a, &a).await;
        assert_eq!(b.read("build/keep.txt"), "new");
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
        for node in [&a, &b] {
            assert_eq!(
                node.state
                    .write()
                    .await
                    .gc_tombstones_for_converged_root()
                    .unwrap(),
                1
            );
            *node.state.write().await =
                FolderState::new(node.root.clone(), node.id.to_string()).unwrap();
            assert_eq!(node.read("build/keep.txt"), "new");
        }
        b.rescan().await;
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ignore_exception_below_excluded_directory_round_trips() {
        let a = TestNode::start(&[
            (".nolil".into(), "build/\n!build/keep.txt\n".into()),
            ("build/keep.txt".into(), "keep".into()),
            ("build/omit.txt".into(), "omit".into()),
            ("sub/build".into(), "file named build".into()),
            (r"bad\name".into(), "local only".into()),
        ])
        .await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        b.trust(&a).await;
        b.pull(&b.client_for(&a).await, &a).await;
        assert_eq!(b.read("build/keep.txt"), "keep");
        assert_eq!(b.read("sub/build"), "file named build");
        assert!(!b.root.join("build/omit.txt").exists());
        assert!(!b.root.join(r"bad\name").exists());
        assert_eq!(a.read(r"bad\name"), "local only");
        b.rescan().await;
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
        assert_eq!(
            crate::state::load_stored_entries(&a.root).unwrap(),
            crate::state::load_stored_entries(&b.root).unwrap()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ignore_change_preserves_remote_bytes_and_allows_a_clean_join_and_reinclude() {
        use std::fs;
        let a = TestNode::start(&[("private".into(), "original".into())]).await;
        let b = TestNode::start(&[]).await;
        let c = TestNode::start(&[]).await;
        for other in [&b, &c] {
            a.trust(other).await;
            other.trust(&a).await;
        }
        let from_a = b.client_for(&a).await;
        b.pull(&from_a, &a).await;
        fs::write(a.root.join(".nolil"), "private\n").unwrap();
        fs::remove_file(a.root.join("private")).unwrap();
        fs::write(a.root.join("public"), "transfer me").unwrap();
        a.rescan().await;
        assert!(
            !a.state
                .read()
                .await
                .should_accept_remote(&b.state.read().await.entry("private").unwrap())
        );
        b.pull(&from_a, &a).await;
        assert_eq!(b.read("private"), "original");
        assert_eq!(b.read("public"), "transfer me");
        c.pull(&c.client_for(&a).await, &a).await;
        assert!(!c.root.join("private").exists());
        assert_eq!(c.read("public"), "transfer me");
        for node in [&a, &b, &c] {
            assert_eq!(node.read(".nolil"), "private\n");
            assert!(
                !crate::state::load_stored_entries(&node.root)
                    .unwrap()
                    .contains_key("private")
            );
            assert_eq!(
                node.state.read().await.root_hash(),
                a.state.read().await.root_hash()
            );
        }
        fs::remove_file(a.root.join(".nolil")).unwrap();
        a.rescan().await;
        b.pull(&from_a, &a).await;
        a.pull(&a.client_for(&b).await, &b).await;
        assert_eq!(a.read("private"), "original");
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
    }

    #[test]
    fn staging_limits_count_bytes_copies_and_large_singletons() {
        let mut files = vec![test_entry("file", 1); PAGE_ROWS + 1];
        assert_eq!(staging_count(&files, u64::MAX), PAGE_ROWS);
        assert_eq!(staging_count(&files, 10), 5);
        for f in &mut files {
            f.size = MAX_STAGED_BYTES / 4;
        }
        assert_eq!(staging_count(&files, u64::MAX), 2);
        files[0].size = MAX_STAGED_BYTES + 1;
        assert_eq!(staging_count(&files, MAX_STAGED_BYTES), 0);
        assert_eq!(staging_count(&files, u64::MAX), 1);
        files[0].size = u64::MAX;
        assert_eq!(staging_count(&files, u64::MAX), 1);
    }

    #[tokio::test]
    async fn cancelled_install_removes_staged_files_while_waiting_for_lock() {
        let b = TestNode::start(&[]).await;
        let entry = test_entry("pending", 1);
        let guard = b.state.read().await;
        let path = guard.tmp_recv_path(&entry);
        std::fs::write(&path, b"x").unwrap();
        let staged = vec![(entry, Some(RecvTmp::new(path.clone())))];
        let state = Arc::clone(&b.state);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(async move {
            tx.send(()).unwrap();
            install_batch(&state, staged, &mut Vec::new()).await
        });
        rx.await.unwrap();
        task.abort();
        assert!(task.await.unwrap_err().is_cancelled());
        assert!(!path.exists());
        assert!(!b.root.join("pending").exists());
    }

    #[tokio::test]
    async fn low_space_skips_large_object_and_installs_smaller_sibling() {
        let a = TestNode::start(&[
            ("big".into(), "too big".into()),
            ("small".into(), "ok".into()),
        ])
        .await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        let rpc = b.client_for(&a).await;
        let downloads = DownloadCoordinator {
            space_limit: Some(3),
            ..Default::default()
        };
        let err = reconcile_with_peer(rpc.clone(), Arc::clone(&b.state), downloads.clone(), a.id)
            .await
            .unwrap_err();
        assert!(err.to_string().contains("insufficient staging space"));
        assert!(!b.root.join("big").exists());
        assert_eq!(b.read("small"), "ok");
        assert!(downloads.active.lock().unwrap().is_empty());
        assert!(std::fs::read_dir(b.root.join(".lil")).unwrap().all(|p| {
            !p.unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with("recv-")
        }));
        b.pull(&rpc, &a).await;
        assert_eq!(b.read("big"), "too big");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn unavailable_object_reports_incomplete_pull_but_keeps_independent_files() {
        let a = TestNode::start(&[
            ("absent".into(), "vanished".into()),
            ("ready".into(), "ok".into()),
            ("nested/also".into(), "ok too".into()),
        ])
        .await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        b.trust(&a).await;
        std::fs::remove_file(a.root.join("absent")).unwrap();
        let from_a = b.client_for(&a).await;
        let error = reconcile_with_peer(
            from_a.clone(),
            Arc::clone(&b.state),
            DownloadCoordinator::default(),
            a.id,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("absent"), "{error}");
        assert_eq!(b.read("ready"), "ok");
        assert_eq!(b.read("nested/also"), "ok too");
        assert!(!b.root.join("absent").exists());
        assert_ne!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
        let stored = crate::state::load_stored_entries(&b.root).unwrap();
        assert!(stored.contains_key("ready") && stored.contains_key("nested/also"));
        assert!(!stored.contains_key("absent"));
        std::fs::write(a.root.join("absent"), "vanished").unwrap();
        b.pull(&from_a, &a).await;
        assert_eq!(b.read("absent"), "vanished");
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn pre_delete_snapshot_cannot_restore_a_collected_file() {
        use std::fs;
        let a = TestNode::start(&[("file".into(), "v1".into())]).await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        b.trust(&a).await;
        let from_a = b.client_for(&a).await;
        let from_b = a.client_for(&b).await;
        b.pull(&from_a, &a).await;
        let saved = b.root.join(".lil");
        let index = fs::read(saved.join("entries.bin")).unwrap();
        let clock = fs::read(saved.join("lamport")).unwrap();
        fs::remove_file(a.root.join("file")).unwrap();
        a.rescan().await;
        b.pull(&from_a, &a).await;
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
        for node in [&a, &b] {
            assert_eq!(
                node.state
                    .write()
                    .await
                    .gc_tombstones_for_converged_root()
                    .unwrap(),
                1
            );
            assert!(!node.root.join("file").exists());
        }
        // Restore the same identity, clock, indexed bytes and pre-GC history.
        fs::write(saved.join("entries.bin"), index).unwrap();
        fs::write(saved.join("lamport"), clock).unwrap();
        fs::remove_file(saved.join("gc-watermark.bin")).unwrap();
        fs::write(b.root.join("file"), "v1").unwrap();
        for node in [&a, &b] {
            *node.state.write().await =
                FolderState::new(node.root.clone(), node.id.to_string()).unwrap();
        }
        assert_eq!(
            b.state.read().await.entry("file").unwrap().version.lamport,
            1
        );
        let error = reconcile_with_peer(
            from_b,
            Arc::clone(&a.state),
            DownloadCoordinator::default(),
            b.id,
        )
        .await
        .unwrap_err();
        assert!(error.to_string().contains("reseed"));
        assert!(!a.root.join("file").exists());
        assert!(
            !crate::state::load_stored_entries(&a.root)
                .unwrap()
                .contains_key("file")
        );
        assert_ne!(
            a.state.read().await.live_root_hash(),
            b.state.read().await.live_root_hash()
        );
    }

    #[cfg(unix)]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn newer_child_survives_parent_delete_file_and_symlink_in_both_pull_orders() {
        use std::fs;
        for replacement in [EntryKind::Tombstone, EntryKind::File, EntryKind::Symlink] {
            for editor_first in [true, false] {
                let a = TestNode::start(&[("dir/child".into(), "original".into())]).await;
                let b = TestNode::start(&[]).await;
                a.trust(&b).await;
                b.trust(&a).await;
                let from_a = b.client_for(&a).await;
                let from_b = a.client_for(&b).await;
                b.pull(&from_a, &a).await;

                let dir = a.root.join("dir");
                fs::remove_dir_all(&dir).unwrap();
                match replacement {
                    EntryKind::File => fs::write(&dir, "replacement").unwrap(),
                    EntryKind::Symlink => std::os::unix::fs::symlink("target", &dir).unwrap(),
                    EntryKind::Tombstone => {}
                    _ => unreachable!(),
                }
                a.rescan().await;
                for edit in ["one", "two", "three", "survivor"] {
                    fs::write(b.root.join("dir/child"), edit).unwrap();
                    b.rescan().await;
                }
                let deleted = a.state.read().await.entry("dir/child").unwrap();
                assert_eq!(deleted.version.lamport, 4);
                assert_eq!(
                    b.state
                        .read()
                        .await
                        .entry("dir/child")
                        .unwrap()
                        .version
                        .lamport,
                    6
                );
                if !editor_first {
                    a.pull(&from_b, &b).await;
                    a.rescan().await;
                }
                b.pull(&from_a, &a).await;
                let copies: Vec<_> = fs::read_dir(&b.root)
                    .unwrap()
                    .map(|e| e.unwrap().file_name().into_string().unwrap())
                    .filter(|name| name.starts_with("dir.conflict-"))
                    .collect();
                let saved = if replacement == EntryKind::Tombstone {
                    assert!(copies.is_empty());
                    "dir/child".to_owned()
                } else {
                    assert_eq!(
                        copies.len(),
                        1,
                        "{replacement:?}, editor first {editor_first}"
                    );
                    format!("{}/child", copies[0])
                };
                assert_eq!(b.read(&saved), "survivor");
                b.rescan().await;
                a.pull(&from_b, &b).await;
                for node in [&a, &b] {
                    node.rescan().await;
                    assert_eq!(node.read(&saved), "survivor");
                    match replacement {
                        EntryKind::File => assert_eq!(node.read("dir"), "replacement"),
                        EntryKind::Symlink => assert_eq!(
                            fs::read_link(node.root.join("dir")).unwrap(),
                            PathBuf::from("target")
                        ),
                        _ => assert!(node.root.join("dir").is_dir()),
                    }
                    let index = crate::state::load_stored_entries(&node.root).unwrap();
                    if replacement == EntryKind::Tombstone {
                        assert_eq!(index["dir/child"].version.lamport, 6);
                        assert_eq!(index["dir/child"].version.origin, b.id.to_string());
                    } else {
                        assert_eq!(index["dir/child"], deleted);
                    }
                    assert_eq!(index[&saved].kind, EntryKind::File);
                }
                assert_eq!(
                    a.state.read().await.root_hash(),
                    b.state.read().await.root_hash()
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn flat_directory_spanning_multiple_entry_pages_syncs() {
        // Cross multiple hash and value pages.
        let files: Vec<(String, String)> = (0..1100)
            .map(|i| (format!("flat/file-{i:04}.txt"), format!("c{i}")))
            .collect();
        let a = TestNode::start(&files).await;
        let b = TestNode::start(&[]).await;
        let rpc = b.client_for(&a).await;
        a.trust(&b).await;
        b.trust(&a).await;

        let changes = b.pull(&rpc, &a).await;
        assert!(changes.len() >= 1100, "got {} changes", changes.len());
        assert_eq!(
            rpc.legacy_reads.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        assert_eq!(b.read("flat/file-0000.txt"), "c0");
        assert_eq!(b.read("flat/file-1099.txt"), "c1099");
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn two_nodes_sync_over_tcp() {
        let files: Vec<(String, String)> = (0..20)
            .map(|i| (format!("docs/file-{i:02}.txt"), format!("contents {i}")))
            .collect();
        let a = TestNode::start(&files).await;
        let b = TestNode::start(&[]).await;
        let rpc = b.client_for(&a).await;

        // A refuses a peer that is not in its ledger.
        let err = rpc.get_root(a.id).await.unwrap_err();
        assert!(err.to_string().contains("not a group member"), "{err}");

        a.trust(&b).await;
        b.trust(&a).await;

        // Initial sync: 20 objects over the pooled connections.
        b.pull(&rpc, &a).await;
        for (path, contents) in &files {
            assert_eq!(&b.read(path), contents);
        }
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );

        // A edits a file that B has also edited locally, before B's watcher
        // reported it: A's version lands, B's edit survives as a copy.
        std::fs::write(a.root.join("docs/file-00.txt"), "edited on A").unwrap();
        a.rescan().await;
        std::fs::write(b.root.join("docs/file-00.txt"), "edited on B").unwrap();
        b.pull(&rpc, &a).await;
        assert_eq!(b.read("docs/file-00.txt"), "edited on A");
        let copies: Vec<_> = std::fs::read_dir(b.root.join("docs"))
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .filter(|name| name.starts_with("file-00.conflict-"))
            .collect();
        assert_eq!(copies.len(), 1, "{copies:?}");
        assert_eq!(b.read(&format!("docs/{}", copies[0])), "edited on B");

        // A deletes the directory while B keeps an ignored file in it.
        std::fs::write(b.root.join(".nolil"), "*.log\n").unwrap();
        std::fs::write(b.root.join("docs/debug.log"), "local only").unwrap();
        b.rescan().await;
        std::fs::remove_dir_all(a.root.join("docs")).unwrap();
        a.rescan().await;
        b.pull(&rpc, &a).await;
        assert!(!b.root.join("docs/file-05.txt").exists());
        assert_eq!(b.read("docs/debug.log"), "local only");

        // The pooled connection is still in sync after all of the above.
        let (root, _, _) = rpc.get_root(a.id).await.unwrap();
        assert_eq!(root, a.state.read().await.root_hash());
    }

    #[tokio::test]
    async fn server_rejects_oversized_requests_from_non_members() {
        let a = TestNode::start(&[]).await;
        let b = TestNode::start(&[]).await;
        let rpc = b.client_for(&a).await;
        // A non-member announcing a large payload is cut off before the
        // server reads it, rather than answered.
        let message = crate::message::GossipMessage::Peers {
            origin: b.id.to_string(),
            members: (0..200)
                .map(|i| crate::group::MemberEntry {
                    id: format!("{i:064}"),
                    status: crate::group::MemberStatus::Active,
                    lamport: i,
                })
                .collect(),
        };
        let err = rpc.announce(a.id, message).await.unwrap_err();
        assert!(!err.to_string().contains("not a group member"), "{err}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn paged_node_exceeds_both_legacy_wire_limits() {
        use crate::protocol::ResponseMessage;
        use crate::transport::MAX_BLOB_BYTES;
        let a = TestNode::start(&[("z-last".into(), "real bytes".into())]).await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        let rpc = b.client_for(&a).await;
        // Only one file requires transfer, even though comparing the
        // directory needs many pages of long, valid component names.
        let mut entries: Vec<_> = (0..48_000)
            .map(|n| {
                let mut e = test_entry(&format!("{n:06}-{}", "x".repeat(240)), 1);
                e.kind = EntryKind::Tombstone;
                e.content_hash = None;
                e.size = 0;
                e
            })
            .collect();
        b.state
            .write()
            .await
            .seed_test_index(entries.iter().cloned());
        entries.push(a.state.read().await.entry("z-last").unwrap());
        a.state
            .write()
            .await
            .seed_test_index(entries.iter().cloned());
        let node = a.state.read().await.node("");
        let node_bytes = serde_json::to_vec(&ResponseMessage::Node {
            request_id: 1,
            node,
        })
        .unwrap()
        .len();
        let value_bytes = serde_json::to_vec(&ResponseMessage::Entries {
            request_id: 1,
            entries,
        })
        .unwrap()
        .len();
        eprintln!("legacy node={node_bytes} entries={value_bytes} cap={MAX_BLOB_BYTES}");
        assert!(node_bytes > MAX_BLOB_BYTES && value_bytes > MAX_BLOB_BYTES);
        let changes = b.pull(&rpc, &a).await;
        assert_eq!(changes.len(), 1);
        assert_eq!(b.read("z-last"), "real bytes");
        assert_eq!(
            a.state.read().await.root_hash(),
            b.state.read().await.root_hash()
        );
        assert_eq!(
            rpc.legacy_reads.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cursor_rejects_changes_and_legacy_node_is_explicit() {
        use crate::protocol::PAGE_ROWS;
        let files: Vec<_> = (0..PAGE_ROWS + 2)
            .map(|i| (format!("d{i:03}/file"), "kept".into()))
            .collect();
        let a = TestNode::start(&files).await;
        let b = TestNode::start(&[]).await;
        let mut rpc = b.client_for(&a).await;
        a.trust(&b).await;
        let hash = a.state.read().await.root_hash();
        let mut cursor = PageRequest {
            hash,
            section: Section::Children,
            after: None,
        };
        let PageReply::Hashes(first, true) = rpc.node_page(a.id, "", cursor.clone()).await.unwrap()
        else {
            panic!("missing first page")
        };
        cursor.after = Some(first.last().unwrap().0.clone());
        let PageReply::Hashes(last, false) = rpc.node_page(a.id, "", cursor.clone()).await.unwrap()
        else {
            panic!("missing continuation")
        };
        assert_eq!(first.len(), PAGE_ROWS);
        assert_eq!(last.len(), 2);
        assert!(first.last().unwrap().0 < last[0].0);
        std::fs::write(a.root.join("added"), b"changed").unwrap();
        a.rescan().await;
        for section in [Section::Entries, Section::Children, Section::Values] {
            cursor.section = section;
            let Err(err) = rpc.node_page(a.id, "", cursor.clone()).await else {
                panic!("accepted stale cursor")
            };
            assert!(err.to_string().contains("stale directory"));
        }
        assert_eq!(
            rpc.legacy_reads.load(std::sync::atomic::Ordering::Relaxed),
            0
        );
        rpc.legacy_server = true;
        let PageReply::Legacy(node) = rpc
            .node_page(
                a.id,
                "",
                PageRequest {
                    hash: a.state.read().await.root_hash(),
                    section: Section::Entries,
                    after: None,
                },
            )
            .await
            .unwrap()
        else {
            panic!("old server did not return Node")
        };
        assert_eq!(node.children.len(), PAGE_ROWS + 2);
        let old = TestNode::start(&[("note".into(), "legacy".into())]).await;
        old.trust(&b).await;
        let mut rpc = b.client_for(&old).await;
        rpc.legacy_server = true;
        b.pull(&rpc, &old).await;
        assert_eq!(b.read("note"), "legacy");
        assert_eq!(
            rpc.legacy_reads.load(std::sync::atomic::Ordering::Relaxed),
            1
        );
    }

    /// Isolate index lookup from transfers, filesystem writes and tree updates.
    #[cfg(target_os = "linux")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    #[ignore = "release-mode latency measurement"]
    async fn profile_descendant_lookup() {
        use std::time::{Duration, Instant};
        fn cpu() -> Duration {
            let mut t = libc::timespec {
                tv_sec: 0,
                tv_nsec: 0,
            };
            // SAFETY: t is writable and lives through the call.
            assert_eq!(
                unsafe { libc::clock_gettime(libc::CLOCK_THREAD_CPUTIME_ID, &mut t) },
                0
            );
            Duration::new(t.tv_sec as u64, t.tv_nsec as u32)
        }
        let a = TestNode::start(&[]).await;
        let b = TestNode::start(&[]).await;
        a.trust(&b).await;
        let rpc = b.client_for(&a).await;
        let paths: Vec<_> = (0..100_000).map(|n| format!("f{n:06}")).collect();
        a.state
            .write()
            .await
            .seed_test_index(paths.iter().map(|p| test_entry(p, 1)));
        let expected = rpc.get_root(a.id).await.unwrap();
        for _ in 0..5 {
            let guard = a.state.write().await;
            let rpc = rpc.clone();
            let id = a.id;
            let (tx, rx) = tokio::sync::oneshot::channel();
            let reader = tokio::spawn(async move {
                let start = Instant::now();
                tx.send(()).unwrap();
                assert_eq!(rpc.get_root(id).await.unwrap(), expected);
                start.elapsed()
            });
            rx.await.unwrap();
            let start = Instant::now();
            let before = cpu();
            for path in &paths {
                assert_eq!(guard.live_descendants(path).count(), 0);
            }
            let elapsed = cpu() - before;
            drop(guard);
            let held = start.elapsed();
            eprintln!(
                "100k flat lookups cpu={elapsed:?} locked_work={held:?} GetRoot={:?}",
                reader.await.unwrap()
            );
        }
    }

    fn test_entry(path: &str, lamport: u64) -> crate::state::Entry {
        crate::state::Entry {
            path: path.to_string(),
            kind: EntryKind::File,
            content_hash: Some([7; 32]),
            symlink_target: None,
            size: 1,
            mode: None,
            meta: crate::entries::FileMeta::default(),
            version: crate::state::Version {
                lamport,
                origin: "node-a".to_string(),
            },
        }
    }
}
