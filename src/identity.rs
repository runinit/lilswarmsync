//! Ed25519 node identity: key generation, loading from and saving to disk,
//! the `NodeId` (verifying key) type, and signature helpers.

use ed25519_dalek::{Signature, Signer, SigningKey, Verifier, VerifyingKey};
use std::fmt;
use std::fs;
use std::io;
use std::path::Path;
use std::str::FromStr;

#[derive(Debug, Clone, Copy, Eq, PartialEq, Ord, PartialOrd, Hash)]
pub struct NodeId([u8; 32]);

impl NodeId {
    pub fn from_bytes(bytes: [u8; 32]) -> Self {
        Self(bytes)
    }

    pub fn as_bytes(&self) -> &[u8; 32] {
        &self.0
    }

    pub fn verify(&self, message: &[u8], signature: &[u8; 64]) -> io::Result<()> {
        let key = VerifyingKey::from_bytes(&self.0)
            .map_err(|err| io::Error::other(format!("invalid node id: {err}")))?;
        let signature = Signature::from_bytes(signature);
        key.verify(message, &signature)
            .map_err(|err| io::Error::other(format!("invalid identity signature: {err}")))
    }
}

impl fmt::Display for NodeId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(f, "{byte:02x}")?;
        }
        Ok(())
    }
}

impl FromStr for NodeId {
    type Err = io::Error;

    fn from_str(value: &str) -> io::Result<Self> {
        if value.len() != 64 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!(
                    "invalid node id length: expected 64 hex chars, got {}",
                    value.len()
                ),
            ));
        }
        let mut bytes = [0_u8; 32];
        for (i, chunk) in value.as_bytes().as_chunks::<2>().0.iter().enumerate() {
            let s = std::str::from_utf8(chunk)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
            bytes[i] = u8::from_str_radix(s, 16)
                .map_err(|err| io::Error::new(io::ErrorKind::InvalidInput, err))?;
        }
        Ok(Self(bytes))
    }
}

#[derive(Clone, Debug)]
pub struct Identity {
    signing_key: SigningKey,
}

impl Identity {
    /// Load the node key, creating it on first use. The key file is kept at
    /// mode 0600 and its directory (`.lil`) at 0700, so other local accounts
    /// cannot read the key or the membership and endpoint files beside it.
    /// Keys created by older versions with looser permissions are tightened.
    pub fn load_or_create(path: &Path) -> io::Result<Self> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
            restrict_permissions(parent, 0o700)?;
            // Persist creation of the state directory itself.
            crate::state::sync_parent_dir(parent)?;
        }
        match fs::read(path) {
            Ok(bytes) => {
                let bytes: [u8; 32] = bytes
                    .try_into()
                    .map_err(|_| io::Error::other("invalid ed25519 key file length"))?;
                restrict_permissions(path, 0o600)?;
                // Retry an interrupted first creation before using the key.
                crate::state::sync_parent_dir(path)?;
                return Ok(Self {
                    signing_key: SigningKey::from_bytes(&bytes),
                });
            }
            Err(err) if err.kind() == io::ErrorKind::NotFound => {}
            Err(err) => return Err(err),
        }

        let mut bytes = [0u8; 32];
        getrandom::getrandom(&mut bytes).map_err(io::Error::other)?;
        match write_new_private_file(path, &bytes) {
            Ok(()) => {}
            // Another process created the key first; use that one.
            Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                return Self::load_or_create(path);
            }
            Err(err) => return Err(err),
        }
        Ok(Self {
            signing_key: SigningKey::from_bytes(&bytes),
        })
    }

    /// Load an existing node key without creating it or changing any
    /// permissions, for read-only commands. Fails with `NotFound` if the
    /// key does not exist.
    pub fn load(path: &Path) -> io::Result<Self> {
        let bytes: [u8; 32] = fs::read(path)?
            .try_into()
            .map_err(|_| io::Error::other("invalid ed25519 key file length"))?;
        Ok(Self {
            signing_key: SigningKey::from_bytes(&bytes),
        })
    }

    pub fn node_id(&self) -> NodeId {
        NodeId::from_bytes(self.signing_key.verifying_key().to_bytes())
    }

    pub fn sign(&self, message: &[u8]) -> [u8; 64] {
        self.signing_key.sign(message).to_bytes()
    }
}

/// Create `path` exclusively with mode 0600 (on Unix) and write `bytes`.
fn write_new_private_file(path: &Path, bytes: &[u8]) -> io::Result<()> {
    use std::io::Write;
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(path)?;
    let result = file.write_all(bytes).and_then(|()| file.sync_all());
    if result.is_err() {
        drop(file);
        let _ = fs::remove_file(path);
        return result;
    }
    // Fsync the directory too: without it a power loss right after first
    // boot can roll back the key file's creation, and the next boot
    // would silently mint a second identity for this folder.
    crate::state::sync_parent_dir(path)
}

/// Clear group/other permission bits on `path` if any are set.
#[cfg(unix)]
fn restrict_permissions(path: &Path, mode: u32) -> io::Result<()> {
    use std::os::unix::fs::PermissionsExt;
    let current = fs::metadata(path)?.permissions().mode() & 0o777;
    if current & 0o077 != 0 {
        fs::set_permissions(path, fs::Permissions::from_mode(mode))?;
    }
    Ok(())
}

#[cfg(not(unix))]
fn restrict_permissions(_path: &Path, _mode: u32) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn node_id_hex_roundtrips() {
        let id = NodeId::from_bytes([7; 32]);
        assert_eq!(id.to_string().parse::<NodeId>().unwrap(), id);
    }

    #[cfg(unix)]
    #[test]
    fn key_file_and_state_dir_are_private() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let dir = tmp.path().join(".lil");
        let key = dir.join("private.key");
        let created = Identity::load_or_create(&key).unwrap();
        let mode = |p: &Path| fs::metadata(p).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode(&key), 0o600);
        assert_eq!(mode(&dir), 0o700);

        // Keys written by older versions with default permissions are
        // tightened on load.
        fs::set_permissions(&key, fs::Permissions::from_mode(0o644)).unwrap();
        fs::set_permissions(&dir, fs::Permissions::from_mode(0o755)).unwrap();
        let loaded = Identity::load_or_create(&key).unwrap();
        assert_eq!(loaded.node_id(), created.node_id());
        assert_eq!(mode(&key), 0o600);
        assert_eq!(mode(&dir), 0o700);
    }

    #[test]
    fn identity_signatures_verify() {
        let identity = Identity {
            signing_key: SigningKey::from_bytes(&[9; 32]),
        };
        let message = b"hello";
        let signature = identity.sign(message);
        identity.node_id().verify(message, &signature).unwrap();
    }
}
