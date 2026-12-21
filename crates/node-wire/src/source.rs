//! The CI source service's messages: a bundle the app asks the node to
//! prepare, the node's answer, and the capability it reports.
use ghostrack_source_store::Object;
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use uuid::Uuid;

/// A request to bundle one commit of a repository for a run.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Bundle {
    pub id: Uuid,
    pub node: Uuid,
    pub account: Uuid,
    pub rid: String,
    pub commit: String,
    pub expires: i64,
}

/// Where a bundle stands.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Prepared {
    Pending,
    Rejected,
    Ready(Object),
}

/// The source service's identity, its version and the read keys it loaded.
#[derive(Debug, Deserialize, Serialize)]
pub struct Capability {
    pub node: Uuid,
    pub version: i32,
    pub key_fingerprint: String,
}

/// The fingerprint of a set of read keys, in any order.
pub fn loaded_key_fingerprint(keys: &mut [[u8; 32]]) -> String {
    keys.sort_unstable();
    let mut hash = Sha256::new();
    for key in keys {
        hash.update(key);
    }
    hex(&hash.finalize().into())
}

/// A read key as the node keeps it: 64 hexadecimal digits.
///
/// # Errors
///
/// When the text is not one such key.
pub fn decode_public_key(text: &str) -> anyhow::Result<[u8; 32]> {
    let text = text.as_bytes();
    anyhow::ensure!(text.len() == 64, "expected a source verification key");
    let mut bytes = [0; 32];
    for (index, chunk) in text.chunks_exact(2).enumerate() {
        bytes[index] = u8::from_str_radix(std::str::from_utf8(chunk)?, 16)?;
    }
    Ok(bytes)
}

/// A key's 64 lowercase hexadecimal digits.
#[must_use]
pub fn hex(key: &[u8; 32]) -> String {
    use std::fmt::Write as _;
    let mut text = String::with_capacity(64);
    for byte in key {
        let _ = write!(text, "{byte:02x}");
    }
    text
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_round_trip_and_fingerprint_in_any_order() {
        let (first, second) = ([1_u8; 32], [2_u8; 32]);
        assert_eq!(decode_public_key(&hex(&first)).unwrap(), first);
        assert!(decode_public_key("01").is_err());
        assert!(decode_public_key(&"g".repeat(64)).is_err());
        assert_eq!(
            loaded_key_fingerprint(&mut [first, second]),
            loaded_key_fingerprint(&mut [second, first])
        );
        assert_ne!(
            loaded_key_fingerprint(&mut [first]),
            loaded_key_fingerprint(&mut [first, second])
        );
    }
}
