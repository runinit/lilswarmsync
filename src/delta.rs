//! Delta transfers using content-defined chunking (FastCDC).
//!
//! A sender splits an object into variable-size chunks whose boundaries
//! depend on content, not offsets, so an insertion near the start of a file
//! only changes the chunks around it. The receiver chunks its local copy of
//! the same path (the *basis*) with identical parameters, reuses every chunk
//! it already has, and asks the sender only for the byte ranges it lacks.
//!
//! Correctness never depends on the basis: every chunk is checked against
//! the sender's BLAKE3 chunk hash and the rebuilt file against the object's
//! content hash before it is installed. Any mismatch falls back to a full
//! transfer.

use std::collections::{HashMap, VecDeque};
use std::fs::File;
use std::io::{self, BufReader, Read};
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

/// Objects smaller than this are always sent whole; the chunk list round
/// trip costs more than it saves.
pub const DELTA_MIN_SIZE: u64 = 256 * 1024;

/// Wire size of one chunk record: `u32` big-endian length + BLAKE3 hash.
pub const CHUNK_RECORD_BYTES: usize = 4 + 32;

/// Upper bound on records in one list, so a hostile header cannot make the
/// receiver allocate without limit (2M records = 72 MiB).
pub const MAX_CHUNKS: u64 = 2_000_000;

const MIN_AVG: u32 = 16 * 1024;
const MAX_AVG: u32 = 1024 * 1024;
/// Aim for roughly this many chunks per file before clamping.
const TARGET_CHUNKS: u64 = 8192;

/// FastCDC parameters, chosen by the sender from the object size and sent
/// to the receiver so both sides cut identical boundaries.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ChunkParams {
    pub avg: u32,
}

impl ChunkParams {
    pub fn for_size(size: u64) -> Self {
        let wanted = (size / TARGET_CHUNKS).max(1).next_power_of_two();
        let avg = wanted.clamp(MIN_AVG as u64, MAX_AVG as u64) as u32;
        Self { avg }
    }

    /// Validate parameters received from a peer.
    pub fn validate(self) -> io::Result<Self> {
        if self.avg.is_power_of_two() && (MIN_AVG..=MAX_AVG).contains(&self.avg) {
            Ok(self)
        } else {
            Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("invalid chunk average size {}", self.avg),
            ))
        }
    }

    fn min(self) -> usize {
        self.avg as usize / 4
    }

    fn avg(self) -> usize {
        self.avg as usize
    }

    fn max(self) -> usize {
        self.avg as usize * 4
    }

    /// Largest number of chunks a file of `size` bytes can produce.
    pub fn max_chunks(self, size: u64) -> u64 {
        size / self.min() as u64 + 1
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkRef {
    pub len: u32,
    pub hash: [u8; 32],
}

#[derive(Debug, Clone)]
pub struct ChunkList {
    pub params: ChunkParams,
    pub size: u64,
    /// BLAKE3 of the whole content, computed in the same pass.
    pub file_hash: [u8; 32],
    pub chunks: Vec<ChunkRef>,
}

/// Chunk everything `reader` yields.
pub fn chunk_reader<R: Read>(reader: R, params: ChunkParams) -> io::Result<ChunkList> {
    let mut whole = blake3::Hasher::new();
    let mut chunks = Vec::new();
    let mut size = 0u64;
    let cdc = fastcdc::v2020::StreamCDC::new(reader, params.min(), params.avg(), params.max());
    for chunk in cdc {
        let chunk = chunk.map_err(|err| match err {
            fastcdc::v2020::Error::IoError(err) => err,
            other => io::Error::other(other.to_string()),
        })?;
        whole.update(&chunk.data);
        size += chunk.data.len() as u64;
        chunks.push(ChunkRef {
            len: chunk.data.len() as u32,
            hash: *blake3::hash(&chunk.data).as_bytes(),
        });
    }
    Ok(ChunkList {
        params,
        size,
        file_hash: *whole.finalize().as_bytes(),
        chunks,
    })
}

pub fn chunk_file(path: &Path, params: ChunkParams) -> io::Result<ChunkList> {
    let file = File::open(path)?;
    chunk_reader(BufReader::with_capacity(1024 * 1024, file), params)
}

pub fn encode_records(chunks: &[ChunkRef]) -> Vec<u8> {
    let mut out = Vec::with_capacity(chunks.len() * CHUNK_RECORD_BYTES);
    for chunk in chunks {
        out.extend_from_slice(&chunk.len.to_be_bytes());
        out.extend_from_slice(&chunk.hash);
    }
    out
}

pub fn decode_records(bytes: &[u8]) -> io::Result<Vec<ChunkRef>> {
    if !bytes.len().is_multiple_of(CHUNK_RECORD_BYTES) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "chunk list length is not a whole number of records",
        ));
    }
    let (records, _) = bytes.as_chunks::<CHUNK_RECORD_BYTES>();
    Ok(records
        .iter()
        .map(|rec| ChunkRef {
            len: u32::from_be_bytes(rec[..4].try_into().expect("4 bytes")),
            hash: rec[4..].try_into().expect("32 bytes"),
        })
        .collect())
}

/// Check a received chunk list against the object it claims to describe.
pub fn validate_list(chunks: &[ChunkRef], params: ChunkParams, size: u64) -> io::Result<()> {
    let total: u64 = chunks.iter().map(|c| c.len as u64).sum();
    let bad_len = chunks
        .iter()
        .any(|c| c.len == 0 || c.len as usize > params.max());
    if total != size || bad_len {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            format!("chunk list does not describe a {size}-byte object"),
        ));
    }
    Ok(())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// Copy from the basis file at this offset.
    Local { basis_offset: u64 },
    /// Read from the sender's range stream (ranges arrive in file order).
    Remote,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Plan {
    pub steps: Vec<(ChunkRef, Source)>,
    /// Merged `(offset, len)` ranges of the target object to request.
    pub remote_ranges: Vec<(u64, u64)>,
    pub reused_bytes: u64,
    pub fetch_bytes: u64,
}

/// Decide, chunk by chunk, where each piece of the target comes from.
pub fn plan(target: &[ChunkRef], basis: &ChunkList) -> Plan {
    let mut have: HashMap<[u8; 32], (u64, u32)> = HashMap::with_capacity(basis.chunks.len());
    let mut offset = 0u64;
    for chunk in &basis.chunks {
        have.entry(chunk.hash).or_insert((offset, chunk.len));
        offset += chunk.len as u64;
    }

    let mut steps = Vec::with_capacity(target.len());
    let mut remote_ranges: Vec<(u64, u64)> = Vec::new();
    let (mut reused_bytes, mut fetch_bytes) = (0u64, 0u64);
    let mut target_offset = 0u64;
    for chunk in target {
        match have.get(&chunk.hash) {
            Some(&(basis_offset, len)) if len == chunk.len => {
                steps.push((*chunk, Source::Local { basis_offset }));
                reused_bytes += chunk.len as u64;
            }
            _ => {
                steps.push((*chunk, Source::Remote));
                fetch_bytes += chunk.len as u64;
                match remote_ranges.last_mut() {
                    Some((start, len)) if *start + *len == target_offset => {
                        *len += chunk.len as u64
                    }
                    _ => remote_ranges.push((target_offset, chunk.len as u64)),
                }
            }
        }
        target_offset += chunk.len as u64;
    }
    Plan {
        steps,
        remote_ranges,
        reused_bytes,
        fetch_bytes,
    }
}

/// Small FIFO cache of chunk lists keyed by content hash, so serving the
/// same object to several peers chunks it once.
type CacheKey = ([u8; 32], ChunkParams);
/// Cached lists plus their insertion order (for FIFO eviction).
type CacheInner = (HashMap<CacheKey, Arc<ChunkList>>, VecDeque<CacheKey>);

pub struct ChunkCache {
    inner: Mutex<CacheInner>,
    capacity: usize,
}

impl ChunkCache {
    pub fn new(capacity: usize) -> Self {
        Self {
            inner: Mutex::new((HashMap::new(), VecDeque::new())),
            capacity,
        }
    }

    pub fn get(&self, hash: [u8; 32], params: ChunkParams) -> Option<Arc<ChunkList>> {
        self.inner
            .lock()
            .expect("chunk cache poisoned")
            .0
            .get(&(hash, params))
            .cloned()
    }

    pub fn insert(&self, hash: [u8; 32], list: Arc<ChunkList>) {
        let mut guard = self.inner.lock().expect("chunk cache poisoned");
        let (map, order) = &mut *guard;
        let key = (hash, list.params);
        if map.insert(key, list).is_none() {
            order.push_back(key);
        }
        while order.len() > self.capacity {
            if let Some(old) = order.pop_front() {
                map.remove(&old);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data(len: usize, seed: u64) -> Vec<u8> {
        // xorshift: incompressible, deterministic test data.
        let mut x = seed | 1;
        (0..len)
            .map(|_| {
                x ^= x << 13;
                x ^= x >> 7;
                x ^= x << 17;
                x as u8
            })
            .collect()
    }

    #[test]
    fn params_scale_with_size_and_validate() {
        assert_eq!(ChunkParams::for_size(0).avg, MIN_AVG);
        assert_eq!(ChunkParams::for_size(1 << 30).avg, 128 * 1024);
        assert_eq!(ChunkParams::for_size(1 << 40).avg, MAX_AVG);
        assert!(ChunkParams { avg: 3000 }.validate().is_err());
        assert!(ChunkParams { avg: 1 << 30 }.validate().is_err());
    }

    #[test]
    fn records_round_trip() {
        let list = chunk_reader(&data(2_000_000, 1)[..], ChunkParams::for_size(2_000_000)).unwrap();
        let decoded = decode_records(&encode_records(&list.chunks)).unwrap();
        assert_eq!(decoded, list.chunks);
        validate_list(&decoded, list.params, list.size).unwrap();
        assert!(validate_list(&decoded, list.params, list.size + 1).is_err());
        assert!(decode_records(&[0; 35]).is_err());
    }

    #[test]
    fn insertion_reuses_most_chunks() {
        let old = data(4_000_000, 7);
        let mut new = old.clone();
        // Insert 1000 bytes near the start and overwrite a span near the end.
        new.splice(10_000..10_000, data(1000, 99));
        new[3_500_000..3_500_100].fill(0xAB);

        let params = ChunkParams::for_size(new.len() as u64);
        let target = chunk_reader(&new[..], params).unwrap();
        let basis = chunk_reader(&old[..], params).unwrap();
        let plan = plan(&target.chunks, &basis);

        assert_eq!(plan.reused_bytes + plan.fetch_bytes, new.len() as u64);
        assert!(
            plan.fetch_bytes < new.len() as u64 / 10,
            "fetched {}",
            plan.fetch_bytes
        );
        assert!(plan.remote_ranges.len() <= 4);

        // Rebuild from the plan and check it is byte-identical.
        let mut rebuilt = Vec::new();
        let mut target_offset = 0usize;
        for (chunk, source) in &plan.steps {
            let len = chunk.len as usize;
            match source {
                Source::Local { basis_offset } => {
                    let start = *basis_offset as usize;
                    rebuilt.extend_from_slice(&old[start..start + len]);
                }
                Source::Remote => {
                    rebuilt.extend_from_slice(&new[target_offset..target_offset + len])
                }
            }
            target_offset += len;
        }
        assert_eq!(rebuilt, new);
    }

    #[test]
    fn remote_ranges_are_merged_and_ordered() {
        let target = chunk_reader(&data(1_000_000, 3)[..], ChunkParams { avg: MIN_AVG }).unwrap();
        let empty = ChunkList {
            params: target.params,
            size: 0,
            file_hash: [0; 32],
            chunks: vec![],
        };
        let plan = plan(&target.chunks, &empty);
        assert_eq!(plan.remote_ranges, vec![(0, 1_000_000)]);
        assert_eq!(plan.reused_bytes, 0);
    }

    #[test]
    fn cache_evicts_oldest() {
        let cache = ChunkCache::new(2);
        let p = ChunkParams { avg: MIN_AVG };
        let list = |n: u8| {
            Arc::new(ChunkList {
                params: p,
                size: n as u64,
                file_hash: [n; 32],
                chunks: vec![],
            })
        };
        cache.insert([1; 32], list(1));
        cache.insert([2; 32], list(2));
        cache.insert([3; 32], list(3));
        assert!(cache.get([1; 32], p).is_none());
        assert!(cache.get([3; 32], p).is_some());
    }
}
