//! Shared group key: an alternative to invite tickets for clusters that add
//! and replace nodes automatically (Docker Swarm, autoscaling groups).
//!
//! Every node started with the same key file accepts every other key holder
//! as a member. Admission is a mutual proof over the already authenticated
//! Noise connection:
//!
//! ```text
//! joiner    -> KeyJoin  { proof = MAC(key, "join"   || joiner_id || responder_id) }
//! responder -> Accepted { proof = MAC(key, "accept" || joiner_id || responder_id), members }
//! ```
//!
//! Binding both node IDs means a proof is useless to anyone but its two
//! parties (the IDs are tied to Ed25519 keys by the transport). The joiner
//! checks the responder's proof before trusting its member list, so a rogue
//! node answering at a seed address cannot feed it a fake group.
//!
//! A node removed with `lilswarmsync remove` is refused even with the key,
//! and the seed loop does not re-add it; only an invite ticket re-admits
//! that node ID. The key still admits any *new* node ID, so a removed
//! node that can mint a fresh identity is only kept out by rotating the key.

use std::io;
use std::path::Path;

use crate::identity::NodeId;

const KEY_CONTEXT: &str = "lilswarmsync group key v1";
const MIN_SECRET_BYTES: usize = 16;

pub struct GroupKey {
    key: [u8; 32],
}

impl GroupKey {
    /// Load a key file. Any secret of at least 16 bytes works (surrounding
    /// whitespace is ignored); `lilswarmsync keygen` prints a suitable one.
    pub fn load(path: &Path) -> io::Result<Self> {
        let raw = std::fs::read(path).map_err(|err| {
            io::Error::new(
                err.kind(),
                format!("read group key {}: {err}", path.display()),
            )
        })?;
        Self::from_secret(raw.trim_ascii()).map_err(|err| {
            io::Error::new(err.kind(), format!("group key {}: {err}", path.display()))
        })
    }

    pub fn from_secret(secret: &[u8]) -> io::Result<Self> {
        if secret.len() < MIN_SECRET_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("secret must be at least {MIN_SECRET_BYTES} bytes"),
            ));
        }
        Ok(Self {
            key: blake3::derive_key(KEY_CONTEXT, secret),
        })
    }

    fn mac(&self, label: &[u8], joiner: &NodeId, responder: &NodeId) -> blake3::Hash {
        let mut hasher = blake3::Hasher::new_keyed(&self.key);
        hasher.update(label);
        hasher.update(joiner.as_bytes());
        hasher.update(responder.as_bytes());
        hasher.finalize()
    }

    pub fn join_proof(&self, joiner: &NodeId, responder: &NodeId) -> String {
        self.mac(b"lilswarmsync-key-join", joiner, responder)
            .to_hex()
            .to_string()
    }

    pub fn accept_proof(&self, joiner: &NodeId, responder: &NodeId) -> String {
        self.mac(b"lilswarmsync-key-accept", joiner, responder)
            .to_hex()
            .to_string()
    }

    pub fn verify_join(&self, proof: &str, joiner: &NodeId, responder: &NodeId) -> bool {
        verify(self.mac(b"lilswarmsync-key-join", joiner, responder), proof)
    }

    pub fn verify_accept(&self, proof: &str, joiner: &NodeId, responder: &NodeId) -> bool {
        verify(
            self.mac(b"lilswarmsync-key-accept", joiner, responder),
            proof,
        )
    }
}

/// `blake3::Hash` equality is constant-time.
fn verify(expected: blake3::Hash, proof: &str) -> bool {
    blake3::Hash::from_hex(proof).is_ok_and(|given| given == expected)
}

/// A fresh random secret, hex-encoded, for `docker secret create`.
pub fn generate() -> io::Result<String> {
    let bytes = crate::group::generate_secret()?;
    Ok(bytes.iter().map(|b| format!("{b:02x}")).collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn proofs_bind_key_and_both_identities() {
        let key = GroupKey::from_secret(b"correct horse battery staple").unwrap();
        let other = GroupKey::from_secret(b"another secret of enough length").unwrap();
        let (a, b, c) = (
            NodeId::from_bytes([1; 32]),
            NodeId::from_bytes([2; 32]),
            NodeId::from_bytes([3; 32]),
        );
        let proof = key.join_proof(&a, &b);
        assert!(key.verify_join(&proof, &a, &b));
        assert!(!other.verify_join(&proof, &a, &b), "wrong key");
        assert!(!key.verify_join(&proof, &c, &b), "other joiner");
        assert!(!key.verify_join(&proof, &a, &c), "other responder");
        assert!(
            !key.verify_accept(&proof, &a, &b),
            "join proof is not an accept proof"
        );
        assert!(!key.verify_join("not hex", &a, &b));
    }

    #[test]
    fn short_secrets_are_rejected_and_whitespace_ignored() {
        assert!(GroupKey::from_secret(b"short").is_err());
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("key");
        std::fs::write(&path, "  0123456789abcdef0123\n").unwrap();
        let loaded = GroupKey::load(&path).unwrap();
        let direct = GroupKey::from_secret(b"0123456789abcdef0123").unwrap();
        assert_eq!(loaded.key, direct.key);
        assert_eq!(generate().unwrap().len(), 64);
    }
}
