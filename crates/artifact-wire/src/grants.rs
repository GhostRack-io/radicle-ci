//! Upload grants. A grant is JSON naming the CIDs, kinds and sizes one
//! upload may bring, signed by the app with one of its grant keys in the
//! shared envelope ([`ghostrack_grant`]) and in a domain of its own. It
//! travels as `Authorization: Grant <token>`. A node verifies it offline
//! with the public keys it fetched before, so uploads work while the app's
//! backend is down.
//!
//! A grant that names a repository and a commit makes a release of what is
//! uploaded under it.
use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
use chrono::{DateTime, Utc};
use ed25519_dalek::{SigningKey, VerifyingKey};
use ghostrack_grant::Sealed;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::{GrantKey, Kind, MAX_GRANT_ARTIFACTS, parse_cid};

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

/// A grant as signed.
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
    pub artifacts: Vec<GrantArtifact>,
}

impl Grant {
    /// The artifact of `cid`, when the grant admits it.
    pub fn artifact(&self, cid: &str) -> Option<&GrantArtifact> {
        self.artifacts.iter().find(|artifact| artifact.cid == cid)
    }

    /// The sum of the artifacts' sizes.
    pub fn total_bytes(&self) -> u64 {
        self.artifacts
            .iter()
            .fold(0_u64, |sum, artifact| sum.saturating_add(artifact.bytes))
    }

    /// Whether the grant's shape is one a node accepts: version 1, 1 to
    /// 256 artifacts, each a canonical CID of its kind, named, and none
    /// twice.
    pub fn well_formed(&self) -> bool {
        self.v == VERSION
            && (1..=MAX_GRANT_ARTIFACTS).contains(&self.artifacts.len())
            && self.artifacts.iter().enumerate().all(|(index, artifact)| {
                parse_cid(&artifact.cid).is_some_and(|(kind, _)| kind == artifact.kind)
                    && i64::try_from(artifact.bytes).is_ok()
                    && artifact.name.len() <= MAX_NAME_BYTES
                    && !artifact.name.contains(['\0', '\n', '\r'])
                    && self.artifacts[..index]
                        .iter()
                        .all(|before| before.cid != artifact.cid)
            })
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
    /// Fewer artifacts or shorter names fit.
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
            artifacts: vec![GrantArtifact {
                cid: cid_text(Kind::Blob, &[1; 32]),
                kind: Kind::Blob,
                bytes: 5,
                name: "a.bin".into(),
            }],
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
    fn a_token_fits_one_header_value_or_is_neither_signed_nor_read() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        let of = |artifacts: u8, name: usize| {
            let mut grant = grant(key_id, now + chrono::TimeDelta::minutes(10));
            grant.rid = Some(format!("rad:z{}", "3".repeat(28)));
            grant.commit = Some("a".repeat(40));
            grant.artifacts = (0..artifacts)
                .map(|seed| GrantArtifact {
                    cid: cid_text(Kind::Blob, &[seed; 32]),
                    kind: Kind::Blob,
                    bytes: 1 << 20,
                    name: "n".repeat(name),
                })
                .collect();
            assert!(grant.well_formed());
            grant
        };
        for fits in [of(20, 20), of(7, MAX_NAME_BYTES)] {
            let token = sign(&key, &fits).unwrap();
            assert!(format!("Grant {token}").len() <= 4096);
            assert_eq!(verify(&token, keys, now), Ok(fits));
        }
        for large in [of(u8::MAX, 1), of(21, 20), of(8, MAX_NAME_BYTES)] {
            assert!(matches!(sign(&key, &large), Err(SignError::TooLarge)));
            let json = serde_json::to_vec(&large).unwrap();
            let token = ghostrack_grant::seal(&key, DOMAIN, &json, usize::MAX).unwrap();
            assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
        }
    }

    #[test]
    fn a_signed_grant_of_another_shape_is_malformed() {
        let key = SigningKey::from_bytes(&[9; 32]);
        let key_id = Uuid::now_v7();
        let keys = |id: Uuid| (id == key_id).then(|| key.verifying_key());
        let now = Utc::now();
        let mut empty = grant(key_id, now + chrono::TimeDelta::minutes(10));
        empty.artifacts.clear();
        let token = sign(&key, &empty).unwrap();
        assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
        let json = serde_json::to_vec(&serde_json::json!({ "key_id": key_id })).unwrap();
        let token = ghostrack_grant::seal(&key, DOMAIN, &json, MAX_GRANT_BYTES).unwrap();
        assert_eq!(verify(&token, keys, now), Err(GrantError::Malformed));
    }

    #[test]
    fn a_grant_names_each_cid_once_with_its_kind() {
        let key_id = Uuid::now_v7();
        let mut twice = grant(key_id, Utc::now());
        twice.artifacts.push(twice.artifacts[0].clone());
        assert!(!twice.well_formed());
        let mut wrong_kind = grant(key_id, Utc::now());
        wrong_kind.artifacts[0].kind = Kind::Collection;
        assert!(!wrong_kind.well_formed());
        let mut empty = grant(key_id, Utc::now());
        empty.artifacts.clear();
        assert!(!empty.well_formed());
        assert!(grant(key_id, Utc::now()).well_formed());
    }
}
