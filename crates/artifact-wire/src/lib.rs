//! What the artifact nodes and the GhostRack CI app exchange: the node API's
//! messages, codes and limits, the grants an upload needs ([`grants`]), and
//! how both write a CID, a location and a size.
pub mod grants;

use std::net::Ipv4Addr;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The node API's path under the app's origin.
pub const PREFIX: &str = "/v1/apps/radicle_ci/artifact-nodes/v1";
/// The most holdings one `POST /holdings` carries.
pub const MAX_HOLDINGS: usize = 1_000;
/// The most wants one `GET /sync/wants` lists.
pub const MAX_WANTS: usize = 100;
/// The most CIDs one `POST /sync/done` carries.
pub const MAX_SYNC_REPORT: usize = 1_000;
/// The most CIDs one `POST /ipfs` carries.
pub const MAX_IPFS_REPORT: usize = 1_000;
/// The most CIDs one `GET /deletions` lists.
pub const MAX_DELETIONS: usize = 1_000;
/// The most nodes one `GET /peers` lists.
pub const MAX_PEERS: usize = 256;

/// The error codes of the node API.
pub mod codes {
    pub const NOT_PRIMARY: &str = "not_primary";
    pub const UNAUTHORIZED: &str = "unauthorized";
    pub const UNAVAILABLE: &str = "unavailable";
    pub const INVALID_REQUEST: &str = "invalid_request";
    pub const NOT_FOUND: &str = "not_found";
    pub const ENDPOINT_KEY_CHANGED: &str = "endpoint_key_changed";
    /// A store call for a store that is not the node's.
    pub const WRONG_STORE: &str = "wrong_store";
    /// A CID no grant admitted.
    pub const UNKNOWN_OBJECT: &str = "unknown_object";
    pub const UNKNOWN_GRANT: &str = "unknown_grant";
    /// Another node deletes the store's copy: retry later.
    pub const DELETING: &str = "deleting";
    /// The deleting node is gone: the caller deletes the copy itself.
    pub const FINISH_DELETE: &str = "finish_delete";
    /// `stored` without a retained holding.
    pub const NOT_RETAINED: &str = "not_retained";
    /// `deleted` from a node that is not deleting the copy.
    pub const NOT_DELETING: &str = "not_deleting";
    pub const TOO_LARGE: &str = "too_large";
    /// `POST /ipfs` with a `UnixFS` CID other than the one stored: the CIDs
    /// are deterministic, so one side has a bug.
    pub const IPFS_CID_DIFFERS: &str = "ipfs_cid_differs";
}

/// A refusal's body.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Failure {
    pub code: String,
}

pub use ghostrack_artifact_cid::Kind;

/// The kind and BLAKE3 digest of a CID in its canonical text form
/// (`b` and lower-case base32, as upstream prints it), or none for any
/// other text.
pub fn parse_cid(text: &str) -> Option<(Kind, [u8; 32])> {
    ghostrack_artifact_cid::parse(text)
}

/// The CID of `kind` over a BLAKE3 digest, in its canonical text form.
pub fn cid_text(kind: Kind, digest: &[u8; 32]) -> String {
    ghostrack_artifact_cid::text(kind, digest)
}

/// A node's `radiroh://` location in upstream's form: its 32-byte endpoint
/// key in RFC 4648 base32, lower case and without padding (upstream's
/// `EndpointId::to_url`), never iroh's own text form.
pub fn radiroh_url(key: &[u8; 32]) -> String {
    format!("radiroh://{}", ghostrack_artifact_cid::base32(key))
}

/// A name as a URL path, as the database's `artifact_url_path` writes it:
/// each `/`-separated segment percent-encoded as UTF-8, keeping
/// `A-Z a-z 0-9 - . _ ~`. A `.` or `..` part is joined to its neighbours
/// with `%2F`, and a lone one ends with it: URL parsers resolve a dot
/// segment even when it is percent-encoded (`%2E%2E`), so none may be
/// left to move the path out of `/<cid>/`. The node decodes `%2F` back.
pub fn url_path(name: &str) -> String {
    use std::fmt::Write as _;
    let dot = |part: &str| matches!(part, "." | "..");
    let mut path = String::with_capacity(name.len());
    let mut previous: Option<&str> = None;
    for segment in name.split('/') {
        if let Some(previous) = previous {
            path.push_str(if dot(previous) || dot(segment) {
                "%2F"
            } else {
                "/"
            });
        }
        previous = Some(segment);
        for byte in segment.bytes() {
            if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
                path.push(char::from(byte));
            } else {
                let _ = write!(path, "%{byte:02X}");
            }
        }
    }
    if dot(name) {
        path.push_str("%2F");
    }
    path
}

/// `GET /node`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct NodeIdentity {
    pub node_id: Uuid,
    pub name: String,
    pub origin: String,
    #[serde(default)]
    pub store_id: Option<Uuid>,
    /// The store's kind, `s3` or `sftp`.
    #[serde(default)]
    pub store_kind: Option<String>,
    /// The node's address as peers dial it, with the iroh port of its
    /// heartbeat. None from an older backend.
    #[serde(default)]
    pub ipv4: Option<Ipv4Addr>,
}

/// A tier's limit and use, in bytes.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Usage {
    #[serde(default)]
    pub limit: Option<u64>,
    pub used: u64,
}

/// `POST /heartbeat`.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Heartbeat {
    /// The node's iroh endpoint ID: its Ed25519 public key, hex.
    pub endpoint_key: String,
    /// The UDP port its iroh endpoint listens on at the node's address.
    #[serde(default)]
    pub iroh_port: Option<u16>,
    pub local: Usage,
    #[serde(default)]
    pub backing: Option<Usage>,
    /// The libp2p peer ID of the node's IPFS host while it runs; none clears
    /// it.
    #[serde(default)]
    pub ipfs_peer_id: Option<String>,
}

/// A grant signing key, as nodes verify grants with it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct GrantKey {
    pub key_id: Uuid,
    /// The Ed25519 public key, base64url without padding.
    pub public_key: String,
}

/// `GET /grant-keys`.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct GrantKeys {
    pub keys: Vec<GrantKey>,
}

/// Another node, as `GET /peers` lists it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Peer {
    pub node_id: Uuid,
    pub name: String,
    /// The node's own proxy name.
    pub origin: String,
    #[serde(default)]
    pub endpoint_key: Option<String>,
    #[serde(default)]
    pub store_id: Option<Uuid>,
    /// The node's IPv4 address and iroh port, which fills dial first.
    #[serde(default)]
    pub ipv4: Option<String>,
    #[serde(default)]
    pub iroh_port: Option<u16>,
    /// The node's last heartbeat: a miss is redirected only to a node seen
    /// in the last 5 minutes.
    #[serde(default)]
    pub seen_at: Option<DateTime<Utc>>,
}

/// `GET /peers`.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Peers {
    pub peers: Vec<Peer>,
}

/// One local holding the node added.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Added {
    pub cid: String,
    pub stored_at: DateTime<Utc>,
}

/// `POST /holdings`: the local tier's changes, idempotent.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Holdings {
    #[serde(default)]
    pub added: Vec<Added>,
    #[serde(default)]
    pub removed: Vec<String>,
}

/// A node that holds a CID, in one tier.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Holder {
    pub node_id: Uuid,
    pub tier: String,
    #[serde(default)]
    pub store_id: Option<Uuid>,
}

/// `GET /objects/{cid}`: a CID a grant admitted, and who holds it.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct ObjectInfo {
    pub cid: String,
    pub kind: Kind,
    pub bytes: u64,
    #[serde(default)]
    pub holders: Vec<Holder>,
}

/// `POST /uploads/complete`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct UploadComplete {
    pub grant_id: Uuid,
    pub cid: String,
}

/// A published CID for a node to sync from the others.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Want {
    pub cid: String,
    pub kind: Kind,
    pub bytes: u64,
}

/// `GET /sync/wants?limit=N[&after=NEXT]`: at most [`MAX_WANTS`], newest
/// publication first. `next`, when there may be more, asks for the page after
/// this one.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Wants {
    #[serde(default)]
    pub wants: Vec<Want>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next: Option<String>,
}

/// `POST /sync/done`: CIDs the node synced or passed over, idempotent; at
/// most [`MAX_SYNC_REPORT`] in all.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct SyncDone {
    #[serde(default)]
    pub done: Vec<String>,
    #[serde(default)]
    pub skipped: Vec<String>,
}

/// A local artifact's `UnixFS` root CID.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct IpfsIndexed {
    pub cid: String,
    pub ipfs_cid: String,
}

/// `POST /ipfs`: the node indexed these artifacts, idempotent; at most
/// [`MAX_IPFS_REPORT`].
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct IpfsReport {
    #[serde(default)]
    pub indexed: Vec<IpfsIndexed>,
}

/// `GET /deletions?limit=N`: CIDs the node holds that are released everywhere,
/// for it to delete from both tiers.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Deletions {
    #[serde(default)]
    pub cids: Vec<String>,
}

/// The body of the four store calls.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct StoreCall {
    pub cid: String,
    #[serde(default)]
    pub bytes: Option<u64>,
}

/// `retain`'s answer: the node's backing holding.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Retained {
    /// `writing`, or `live` when the node retained it before.
    pub state: String,
}

/// A store's copy whose deleting node is revoked or silent for a day: a
/// node of the store claims it with `retain` (`finish_delete`), deletes it
/// and calls `deleted`.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Orphan {
    pub cid: String,
    pub bytes: u64,
}

/// `GET /stores/{store}/orphans`: at most 100.
#[derive(Clone, Debug, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct Orphans {
    pub orphans: Vec<Orphan>,
}

/// `release`'s answer: whether the node deletes the store's copy.
#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct Released {
    pub delete: bool,
}

/// A 32-byte key from its 64 hexadecimal digits.
pub fn key_bytes(hex: &str) -> Option<[u8; 32]> {
    if hex.len() != 64 {
        return None;
    }
    let mut key = [0_u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(hex.get(index * 2..index * 2 + 2)?, 16).ok()?;
    }
    Some(key)
}

/// Bytes as lower-case hexadecimal digits.
pub fn key_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut text, byte| {
        let _ = write!(text, "{byte:02x}");
        text
    })
}

/// A store or node name: a host label's tail of 1 to 32 characters.
pub fn valid_name(name: &str) -> bool {
    (1..=32).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        && !name.starts_with('-')
        && !name.ends_with('-')
}

/// The first characters of a CID that its pages show.
pub const SHORT_CID: usize = 12;

/// A size as people read it, its unit after a no-break space.
#[must_use]
pub fn size(bytes: i64) -> String {
    const UNITS: [&str; 5] = ["B", "KiB", "MiB", "GiB", "TiB"];
    let bytes = u64::try_from(bytes).unwrap_or(0);
    if bytes < 1024 {
        return format!("{bytes}\u{a0}B");
    }
    let (mut unit, mut scale) = (0, 1_u128);
    while unit < UNITS.len() - 1 && u128::from(bytes) >= scale * 1024 {
        scale *= 1024;
        unit += 1;
    }
    let tenths = (u128::from(bytes) * 10 + scale / 2) / scale;
    // One decimal below 10, none above.
    if tenths < 100 {
        format!("{}.{}\u{a0}{}", tenths / 10, tenths % 10, UNITS[unit])
    } else {
        format!("{}\u{a0}{}", tenths.div_ceil(10), UNITS[unit])
    }
}

#[cfg(test)]
mod tests {
    /// Nodes installed before the address and backends that do not send it
    /// yet read each other's identities.
    #[test]
    fn an_identitys_address_is_additive() {
        /// `NodeIdentity` as nodes had it before item 360h.
        #[derive(serde::Deserialize)]
        struct Older {
            name: String,
            #[serde(default)]
            store_kind: Option<String>,
        }
        let id = "0190a3c0-0000-7000-8000-000000000001";
        let older = serde_json::json!({"node_id": id, "name": "de-1",
            "origin": "https://de-1.example.org", "store_id": null, "store_kind": null});
        let identity: super::NodeIdentity = serde_json::from_value(older).unwrap();
        assert_eq!(identity.ipv4, None);
        let newer = super::NodeIdentity {
            ipv4: Some(std::net::Ipv4Addr::new(203, 0, 113, 9)),
            ..identity
        };
        let sent = serde_json::to_value(&newer).unwrap();
        assert_eq!(sent["ipv4"], "203.0.113.9");
        let read: Older = serde_json::from_value(sent).unwrap();
        assert_eq!((read.name.as_str(), read.store_kind), ("de-1", None));
    }

    /// Upstream's form, as its `EndpointId::to_url` printed it:
    /// `radiroh-probe url <key>` (`tools/radiroh-probe`, rad-artifact
    /// 0.23.3's `radicle-artifact-core`). The key is RFC 8032's first test
    /// public key.
    #[test]
    fn radiroh_urls_are_upstreams() {
        let mut key = [0_u8; 32];
        let hex = "3b6a27bcceb6a42d62a3a8d02a6f0d73653215771de243a63ac048a18b59da29";
        for (index, byte) in key.iter_mut().enumerate() {
            *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16).unwrap();
        }
        assert_eq!(
            super::radiroh_url(&key),
            "radiroh://hnvcppgow2sc2yvdvdicu3ynonsteflxdxrehjr2ybekdc2z3iuq"
        );
        assert_eq!(
            super::radiroh_url(&[0; 32]),
            "radiroh://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
        );
    }

    #[test]
    fn names_are_encoded_segment_by_segment() {
        use super::url_path;
        assert_eq!(url_path("tool-1.2_x~y"), "tool-1.2_x~y");
        assert_eq!(url_path("dist/a b.tar.gz"), "dist/a%20b.tar.gz");
        assert_eq!(url_path("ü\"%?#;\\"), "%C3%BC%22%25%3F%23%3B%5C");
        assert_eq!(url_path("../x/./y/..."), "..%2Fx%2F.%2Fy/...");
        assert_eq!(url_path("../tool"), "..%2Ftool");
        assert_eq!(url_path("dist/.."), "dist%2F..");
        assert_eq!(url_path(".."), "..%2F");
        assert_eq!(url_path("."), ".%2F");
        assert_eq!(url_path("a//b/"), "a//b/");
        assert_eq!(url_path("--dash"), "--dash");
    }

    #[test]
    fn sizes_keep_their_unit_on_the_line() {
        use super::size;
        assert_eq!(size(0), "0\u{a0}B");
        assert_eq!(size(1023), "1023\u{a0}B");
        assert_eq!(size(1536), "1.5\u{a0}KiB");
        assert_eq!(size(10 << 20), "10\u{a0}MiB");
        assert_eq!(size((5 << 30) + (1 << 29)), "5.5\u{a0}GiB");
        assert_eq!(size(-1), "0\u{a0}B");
    }
}
