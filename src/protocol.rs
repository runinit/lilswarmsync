//! RPC message enums: `RequestMessage` and `ResponseMessage`. Defines the
//! wire protocol between RPC client and server (join, tree queries, file
//! transfer, peer list, gossip announce).

use crate::delta::ChunkParams;
use crate::group::MemberEntry;
use crate::message::GossipMessage;
use crate::state::{Entry, TreeNode};
use serde::{Deserialize, Serialize};

/// One fixed-size section in canonical Merkle order. Every continuation
/// seeks strictly past the previous name and pins the same directory hash.
pub const PAGE_ROWS: usize = 256;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum Section {
    Entries,
    Children,
    Values,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PageRequest {
    pub hash: [u8; 32],
    pub section: Section,
    pub after: Option<String>,
}

#[derive(Debug, Serialize, Deserialize)]
pub enum RequestMessage {
    Join {
        request_id: u64,
        secret: String,
        joiner_id: String,
    },
    /// Join by proving possession of the shared group key (see groupkey.rs).
    KeyJoin {
        request_id: u64,
        joiner_id: String,
        proof: String,
    },
    GetRoot {
        request_id: u64,
    },
    GetPeers {
        request_id: u64,
    },
    GetNode {
        request_id: u64,
        prefix: String,
        // Old servers ignore this field and return an ordinary Node.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        page: Option<PageRequest>,
    },
    GetEntries {
        request_id: u64,
        prefix: String,
    },
    /// Paged form of `GetEntries` (additive): entries of `prefix` in
    /// name order, `limit` at a time starting at `offset`. Old peers
    /// cannot parse this variant; new clients fall back to
    /// `GetEntries` when it fails.
    GetEntriesPage {
        request_id: u64,
        prefix: String,
        offset: u64,
        limit: u64,
    },
    GetObject {
        request_id: u64,
        content_hash: [u8; 32],
    },
    /// Ask for an object's content-defined chunk list (delta transfer).
    /// Answered by `ChunkListHeader` followed by `count` raw chunk records.
    GetChunkList {
        request_id: u64,
        content_hash: [u8; 32],
    },
    /// Ask for byte ranges of an object, ascending and non-overlapping.
    /// Answered by `ChunksHeader` followed by the bytes of every range.
    GetChunks {
        request_id: u64,
        content_hash: [u8; 32],
        ranges: Vec<(u64, u64)>,
    },
    Announce {
        request_id: u64,
        message: GossipMessage,
    },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum ResponseMessage {
    JoinAccepted {
        request_id: u64,
        members: Vec<MemberEntry>,
    },
    Ok {
        request_id: u64,
    },
    JoinRejected {
        request_id: u64,
        reason: String,
    },
    KeyJoinAccepted {
        request_id: u64,
        members: Vec<MemberEntry>,
        proof: String,
    },
    Root {
        request_id: u64,
        state_root: [u8; 32],
        live_root: [u8; 32],
        lamport: u64,
    },
    Peers {
        request_id: u64,
        members: Vec<MemberEntry>,
    },
    Node {
        request_id: u64,
        node: Option<TreeNode>,
    },
    NodePage {
        request_id: u64,
        hash: [u8; 32],
        items: Vec<(String, [u8; 32])>,
        more: bool,
    },
    Entries {
        request_id: u64,
        entries: Vec<Entry>,
    },
    EntriesPage {
        request_id: u64,
        entries: Vec<Entry>,
        /// Offset of the next page, or `None` on the last page.
        next_offset: Option<u64>,
    },
    ObjectHeader {
        request_id: u64,
        size: u64,
    },
    ChunkListHeader {
        request_id: u64,
        size: u64,
        params: ChunkParams,
        count: u64,
    },
    ChunksHeader {
        request_id: u64,
        total: u64,
    },
    Error {
        request_id: u64,
        message: String,
    },
}
