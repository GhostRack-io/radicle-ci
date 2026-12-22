//! Upload grants. A grant's token is JSON naming the CID, kind and size of
//! the one artifact it admits, signed by the app with one of its grant keys
//! in the shared envelope ([`ghostrack_grant`]) and in a domain of its own.
//! It travels as `Authorization: Grant <token>`. A node verifies it offline
//! with the public keys it fetched before, so uploads work while the app's
//! backend is down.
//!
//! The app grants several artifacts at once with one token for each. Those
//! tokens share their grant's ID.
//!
//! A grant that names a repository and a commit makes a release of what is
//! uploaded under it.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use ed25519_dalek::{SigningKey, VerifyingKey};
use ghostrack_grant::Sealed;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{GrantKey, Kind, parse_cid};

/// The grant's version.
pub const VERSION: u32 = 1;
/// What an upload grant's signature covers before its JSON.
const DOMAIN: &[u8] = b"ghostrack:artifact:upload:v1\0";
/// The most bytes of one header value the HTTP proxy before the nodes
/// passes on: it answers a longer one with 431, and no node sees the request.
pub const MAX_HEADER_VALUE_BYTES: usize = 4096;
/// The most bytes of a grant's token: `Grant ` and the token are one
/// `Authorization` value.
pub const MAX_GRANT_BYTES: usize = MAX_HEADER_VALUE_BYTES - "Grant ".len();
/// The most bytes of an artifact's name.
pub const MAX_NAME_BYTES: usize = 255;

/// One artifact a grant admits.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct GrantArtifact {
    pub cid: String,
    pub kind: Kind,
    pub bytes: u64,
    pub name: String,
}

impl GrantArtifact {
    /// Whether a grant may name it: a canonical CID of its kind, a size
    /// the database holds and a name of at most 255 bytes on one line.
    pub fn well_formed(&self) -> bool {
        parse_cid(&self.cid).is_some_and(|(kind, _)| kind == self.kind)
            && i64::try_from(self.bytes).is_ok()
            && self.name.len() <= MAX_NAME_BYTES
            && !self.name.contains(['\0', '\n', '\r'])
    }
}

/// A grant as signed, for one of its artifacts.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    pub v: u32,
    pub grant_id: Uuid,
    pub key_id: Uuid,
    pub account: Option<Uuid>,
    pub rid: Option<String>,
    pub commit: Option<String>,
    pub expires_at: DateTime<Utc>,
    pub artifact: GrantArtifact,
}

impl Grant {
    /// The artifact, when it is `cid`.
    pub fn artifact(&self, cid: &str) -> Option<&GrantArtifact> {
        (self.artifact.cid == cid).then_some(&self.artifact)
    }

    /// Whether the grant's shape is one a node accepts: version 1 and a
    /// well-formed artifact.
    pub fn well_formed(&self) -> bool {
        self.v == VERSION && self.artifact.well_formed()
    }
}

/// Why a node refuses a grant.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum GrantError {
    #[error("the grant is malformed")]
    Malformed,
    #[error("the grant's key is unknown")]
    UnknownKey,
    #[error("the grant's signature does not verify")]
    BadSignature,
    #[error("the grant has expired")]
    Expired,
}

impl GrantError {
    /// The refusal's code.
    pub fn code(self) -> &'static str {
        match self {
            Self::Malformed => "invalid_grant",
            Self::UnknownKey => "unknown_grant_key",
            Self::BadSignature => "invalid_grant_signature",
            Self::Expired => "grant_expired",
        }
    }
}

/// Why a grant is not signed.
#[derive(Debug, thiserror::Error)]
pub enum SignError {
    /// No well-formed grant is: the largest one fits.
    #[error("the grant is too large")]
    TooLarge,
    #[error("the grant does not serialize")]
    Json(#[from] serde_json::Error),
}

/// Sign a grant's exact JSON bytes into its token.
///
/// # Errors
/// A grant whose token would be over [`MAX_GRANT_BYTES`], or one that does
/// not serialize.
pub fn sign(key: &SigningKey, grant: &Grant) -> Result<String, SignError> {
    let json = serde_json::to_vec(grant)?;
    // Only the size can refuse a payload.
    ghostrack_grant::seal(key, DOMAIN, &json, MAX_GRANT_BYTES).map_err(|_| SignError::TooLarge)
}

/// The part of a grant read before its signature verifies: which key
/// signed it.
#[derive(Deserialize)]
struct SignedBy {
    key_id: Uuid,
}

/// The grant in a token, verified against the public key `key` finds by key
/// ID, and unexpired at `now`.
///
/// # Errors
/// A malformed or too long grant, an unknown key, a signature that does not
/// verify over the exact bytes, or an expired grant.
pub fn verify(
    token: &str,
    key: impl Fn(Uuid) -> Option<VerifyingKey>,
    now: DateTime<Utc>,
) -> Result<Grant, GrantError> {
    let sealed = Sealed::parse(token, MAX_GRANT_BYTES).map_err(|_| GrantError::Malformed)?;
    let SignedBy { key_id } =
        serde_json::from_slice(sealed.payload()).map_err(|_| GrantError::Malformed)?;
    let public = key(key_id).ok_or(GrantError::UnknownKey)?;
    if !sealed.verify(DOMAIN, &public) {
        return Err(GrantError::BadSignature);
    }
    let grant: Grant =
        serde_json::from_slice(sealed.payload()).map_err(|_| GrantError::Malformed)?;
    if !grant.well_formed() {
        return Err(GrantError::Malformed);
    }
    if grant.expires_at <= now {
        return Err(GrantError::Expired);
    }
    Ok(grant)
}

/// The grant token of an `Authorization` value: `Grant <token>`.
pub fn from_authorization(value: &str) -> Option<&str> {
    let (scheme, token) = value.split_once(' ')?;
    scheme
        .eq_ignore_ascii_case("Grant")
        .then(|| token.trim_start_matches(' '))
        .filter(|token| !token.is_empty())
}

/// A public key as `GET /grant-keys` carries it; none for text that is no
/// Ed25519 public key.
pub fn public_key(key: &GrantKey) -> Option<VerifyingKey> {
    let bytes: [u8; 32] = URL_SAFE_NO_PAD
        .decode(&key.public_key)
        .ok()?
        .try_into()
        .ok()?;
    VerifyingKey::from_bytes(&bytes).ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cid_text;

    fn grant(key_id: Uuid, expires_at: DateTime<Utc>) -> Grant {
        Grant {
            v: VERSION,
            grant_id: Uuid::now_v7(),
            key_id,
            account: Some(Uuid::now_v7()),
            rid: None,
            commit: None,
            expires_at,
            artifact: GrantArtifact {
                cid: cid_text(Kind::Blob, &[1; 32]),
                kind: Kind::Blob,
                bytes: 5,
                name: "a.bin".into(),
            },
        }
    }

    #[test]
    fn a_grant_verifies_offline_only_over_its_exact_bytes_and_until_it_expires() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        let valid = grant(key_id, now + chrono::TimeDelta::minutes(10));
        let token = sign(&key, &valid).unwrap();
        assert_eq!(verify(&token, keys, now), Ok(valid.clone()));
        // It admits its own CID only.
        assert_eq!(valid.artifact(&valid.artifact.cid), Some(&valid.artifact));
        assert_eq!(valid.artifact(&cid_text(Kind::Blob, &[2; 32])), None);
        assert_eq!(
            from_authorization(&format!("Grant {token}")),
            Some(token.as_str())
        );
        assert_eq!(from_authorization(&format!("Bearer {token}")), None);
        // Expired.
        let expired = sign(&key, &grant(key_id, now - chrono::TimeDelta::seconds(1))).unwrap();
        assert_eq!(verify(&expired, keys, now), Err(GrantError::Expired));
        // An unknown key.
        let unknown = sign(
            &key,
            &grant(Uuid::now_v7(), now + chrono::TimeDelta::minutes(1)),
        )
        .unwrap();
        assert_eq!(verify(&unknown, keys, now), Err(GrantError::UnknownKey));
        // Another key's signature, and the same JSON written otherwise.
        let other = sign(&SigningKey::from_bytes(&[8; 32]), &valid).unwrap();
        assert_eq!(verify(&other, keys, now), Err(GrantError::BadSignature));
        let (_, signature) = token.split_once('.').unwrap();
        let pretty = serde_json::to_vec_pretty(&valid).unwrap();
        let rewritten = format!("{}.{signature}", URL_SAFE_NO_PAD.encode(pretty));
        assert_eq!(verify(&rewritten, keys, now), Err(GrantError::BadSignature));
        assert_eq!(verify("x.y", keys, now), Err(GrantError::Malformed));
    }

    #[test]
    fn a_grant_verifies_only_in_its_own_domain() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        let valid = grant(key_id, now + chrono::TimeDelta::minutes(10));
        let json = serde_json::to_vec(&valid).unwrap();
        let sealed =
            |domain: &[u8]| ghostrack_grant::seal(&key, domain, &json, MAX_GRANT_BYTES).unwrap();
        assert_eq!(
            verify(&sealed(b"ghostrack:artifact:upload:v1\0"), keys, now),
            Ok(valid.clone())
        );
        for other in [&b""[..], b"ghostrack:source:upload:v1\0"] {
            assert_eq!(
                verify(&sealed(other), keys, now),
                Err(GrantError::BadSignature)
            );
        }
    }

    #[test]
    fn the_largest_token_fits_one_header_value_and_a_longer_one_is_refused() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        // Each field at its longest: JSON writes a control character in six
        // bytes, and the time with its nanoseconds.
        let expires_at = DateTime::from_timestamp(now.timestamp() + 600, 123_456_789).unwrap();
        let mut largest = grant(key_id, expires_at);
        largest.rid = Some(format!("rad:z{}", "3".repeat(60)));
        largest.commit = Some("a".repeat(64));
        largest.artifact = GrantArtifact {
            cid: cid_text(Kind::Collection, &[7; 32]),
            kind: Kind::Collection,
            bytes: i64::MAX.unsigned_abs(),
            name: "\u{1}".repeat(MAX_NAME_BYTES),
        };
        assert!(largest.well_formed());
        let token = sign(&key, &largest).unwrap();
        assert!(format!("Grant {token}").len() <= MAX_HEADER_VALUE_BYTES);
        assert_eq!(verify(&token, keys, now), Ok(largest.clone()));
        // A longer one is neither signed nor read.
        largest.artifact.name = "n".repeat(MAX_GRANT_BYTES);
        assert!(matches!(sign(&key, &largest), Err(SignError::TooLarge)));
        let json = serde_json::to_vec(&largest).unwrap();
        let token = ghostrack_grant::seal(&key, DOMAIN, &json, usize::MAX).unwrap();
        assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
    }

    #[test]
    fn a_signed_grant_of_another_shape_is_malformed() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        let mut unnamed = grant(key_id, now + chrono::TimeDelta::minutes(10));
        unnamed.artifact.cid.clear();
        let token = sign(&key, &unnamed).unwrap();
        assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
        let json = serde_json::to_vec(&serde_json::json!({ "key_id": key_id })).unwrap();
        let token = ghostrack_grant::seal(&key, DOMAIN, &json, MAX_GRANT_BYTES).unwrap();
        assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
    }

    #[test]
    fn an_artifact_is_a_canonical_cid_of_its_kind_with_a_size_and_a_name() {
        let valid = grant(Uuid::now_v7(), Utc::now());
        assert!(valid.well_formed());
        let with = |change: fn(&mut GrantArtifact)| {
            let mut artifact = valid.artifact.clone();
            change(&mut artifact);
            artifact.well_formed()
        };
        assert!(with(|artifact| artifact.name = "n".repeat(MAX_NAME_BYTES)));
        assert!(with(|artifact| artifact.bytes = i64::MAX.unsigned_abs()));
        assert!(!with(|artifact| artifact.kind = Kind::Collection));
        assert!(!with(|artifact| artifact.cid.make_ascii_uppercase()));
        assert!(!with(
            |artifact| artifact.bytes = i64::MAX.unsigned_abs() + 1
        ));
        assert!(!with(
            |artifact| artifact.name = "n".repeat(MAX_NAME_BYTES + 1)
        ));
        for name in ["a\0", "a\r", "a\n"] {
            let mut artifact = valid.artifact.clone();
            artifact.name = name.into();
            assert!(!artifact.well_formed(), "{name:?}");
        }
        let mut other_version = valid;
        other_version.v = 2;
        assert!(!other_version.well_formed());
    }
}
