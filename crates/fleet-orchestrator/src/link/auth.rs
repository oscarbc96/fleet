//! Link handshake proofs.
//!
//! `proof = HMAC-SHA256(key, "fleet-hub-v1|" + role + "|" + host + "|" + worker_nonce + hub_nonce)`
//! with both nonces as 32 raw bytes. Host names cannot contain `|` and the nonces have a fixed
//! length, so the encoding has one reading. Key bytes, nonces and proofs are never logged, put
//! in an error or shown by `Debug`.

use hmac::{Hmac, Mac};
use sha2::Sha256;
use subtle::{Choice, ConditionallySelectable, ConstantTimeEq};
use zeroize::Zeroizing;

use crate::{Error, Result};

const MIN_KEY_LEN: usize = 32;

/// A link key, wiped on drop.
pub struct LinkKey(Zeroizing<Vec<u8>>);

impl std::fmt::Debug for LinkKey {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("LinkKey(..)")
    }
}

impl LinkKey {
    /// The secret as read from the vault, without surrounding whitespace.
    pub fn from_secret(s: &str) -> Result<LinkKey> {
        let key = s.trim().as_bytes();
        if key.len() < MIN_KEY_LEN {
            return Err(Error::Other(format!(
                "link key is shorter than {MIN_KEY_LEN} bytes"
            )));
        }
        Ok(LinkKey(Zeroizing::new(key.to_vec())))
    }
}

/// Which side a proof speaks for, so that one side's proof cannot be reflected back.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Role {
    Worker,
    Coordinator,
}

impl Role {
    fn as_str(self) -> &'static str {
        match self {
            Role::Worker => "worker",
            Role::Coordinator => "coordinator",
        }
    }
}

/// A fresh random nonce from the operating system.
pub fn nonce() -> Result<[u8; 32]> {
    let mut n = [0; 32];
    getrandom::fill(&mut n).map_err(|e| Error::Other(format!("no randomness: {e}")))?;
    Ok(n)
}

pub fn proof(key: &LinkKey, role: Role, host: &str, worker: &[u8; 32], hub: &[u8; 32]) -> [u8; 32] {
    let mut mac = <Hmac<Sha256> as hmac::digest::KeyInit>::new_from_slice(&key.0)
        .expect("HMAC takes a key of any length");
    for part in [
        b"fleet-hub-v1|".as_slice(),
        role.as_str().as_bytes(),
        b"|",
        host.as_bytes(),
        b"|",
        worker,
        hub,
    ] {
        mac.update(part);
    }
    mac.finalize().into_bytes().into()
}

/// The index of the first key that made `got`. Every key is tried and compared in constant
/// time, so the time taken does not tell which key matched or how close a guess came.
pub fn verify(
    keys: &[LinkKey],
    role: Role,
    host: &str,
    worker: &[u8; 32],
    hub: &[u8; 32],
    got: &[u8],
) -> Option<usize> {
    let mut found = Choice::from(0);
    let mut index = 0u64;
    for (i, key) in keys.iter().enumerate() {
        let ok = proof(key, role, host, worker, hub).ct_eq(got);
        index.conditional_assign(&(i as u64), ok & !found);
        found |= ok;
    }
    bool::from(found).then_some(index as usize)
}
