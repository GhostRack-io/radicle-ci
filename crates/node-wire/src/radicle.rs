//! Radicle's identifiers and the refs the CI app and node pass to Git.
//!
//! A DID is `did:key:z` and the base58btc of the multicodec `0xed01` and a
//! 32-byte Ed25519 key; a node ID (NID) is the same `z6Mk…` string. A
//! repository ID (RID) is `rad:z` and the base58btc of 20 bytes.

/// The multicodec prefix of an Ed25519 public key.
pub const MULTICODEC_ED25519: [u8; 2] = [0xed, 0x01];

/// Parse a canonical Radicle repository ID or its bare node route segment.
#[must_use]
pub fn parse_radicle_rid(text: &str) -> Option<String> {
    let multibase = text.strip_prefix("rad:").unwrap_or(text);
    let encoded = multibase.strip_prefix('z')?;
    if encoded.len() > 40 {
        return None;
    }
    let raw = bs58::decode(encoded).into_vec().ok()?;
    (raw.len() == 20).then(|| format!("rad:{multibase}"))
}

/// Decode the Ed25519 key of a bare Radicle node ID.
#[must_use]
pub fn radicle_node_key(text: &str) -> Option<[u8; 32]> {
    let encoded = text.strip_prefix('z')?;
    if encoded.len() > 64 {
        return None;
    }
    let raw = bs58::decode(encoded).into_vec().ok()?;
    raw.strip_prefix(&MULTICODEC_ED25519)?.try_into().ok()
}

/// The canonical `did:key:z…` of a DID, or of the bare `z…` of a route.
#[must_use]
pub fn parse_did(text: &str) -> Option<String> {
    let multibase = text.strip_prefix("did:key:").unwrap_or(text);
    radicle_node_key(multibase)?;
    Some(format!("did:key:{multibase}"))
}

/// A RID's `z…` part: its storage directory's name and its route segment.
#[must_use]
pub fn rid_segment(rid: &str) -> &str {
    rid.strip_prefix("rad:").unwrap_or(rid)
}

/// The names the Radicle CI node passes to Git.
#[must_use]
pub fn radicle_branch_name(text: &str) -> bool {
    !text.is_empty()
        && text.len() <= 255
        && !text.starts_with(['-', '/', '.'])
        && !text.ends_with(['/', '.'])
        && !text.contains("..")
        && !text.contains("//")
        && text
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'/' | b'-'))
}

/// Validate the canonical source identity shared by rule creation and subscription.
#[must_use]
pub fn valid_radicle_ref(rid: &str, namespace: &str, exact_ref: &str) -> bool {
    parse_radicle_rid(rid).as_deref() == Some(rid)
        && (namespace.is_empty()
            || namespace
                .strip_prefix("did:key:")
                .and_then(radicle_node_key)
                .is_some())
        && (exact_ref
            .strip_prefix("refs/heads/")
            .is_some_and(radicle_branch_name)
            || (!namespace.is_empty()
                && exact_ref
                    .strip_prefix("refs/tags/")
                    .is_some_and(radicle_branch_name)))
}

/// Check a collection selector by validating one complete tag that could
/// match it. Discovery must also validate each exact returned tag.
#[must_use]
pub fn valid_radicle_tag_prefix(rid: &str, namespace: &str, prefix: &str) -> bool {
    !prefix.is_empty()
        && (valid_radicle_ref(rid, namespace, &format!("refs/tags/{prefix}"))
            || valid_radicle_ref(rid, namespace, &format!("refs/tags/{prefix}x")))
}

#[cfg(test)]
mod tests {
    use super::*;

    const RID: &str = "rad:z3PWbzRz9HsiXdhELm9rydBY4cYeK";
    const DID: &str = "did:key:z6MkeXBLjYiSvqnhFb6D7sHm8yKm4jV45wwBFRaatf1cfZ76";

    #[test]
    fn identifiers_parse_in_their_canonical_form() {
        assert_eq!(parse_radicle_rid(RID).as_deref(), Some(RID));
        assert_eq!(parse_radicle_rid(rid_segment(RID)).as_deref(), Some(RID));
        assert_eq!(parse_radicle_rid("rad:z1"), None);
        assert_eq!(parse_did(DID).as_deref(), Some(DID));
        assert_eq!(parse_did(&DID["did:key:".len()..]).as_deref(), Some(DID));
        assert_eq!(parse_did("did:key:zx"), None);
        assert_eq!(rid_segment(RID), "z3PWbzRz9HsiXdhELm9rydBY4cYeK");
    }

    #[test]
    fn refs_take_branches_and_only_a_delegate_s_tags() {
        assert!(radicle_branch_name("release/1.0"));
        for bad in ["", "-x", "/x", ".x", "x/", "x.", "a..b", "a//b", "a b"] {
            assert!(!radicle_branch_name(bad), "{bad}");
        }
        assert!(valid_radicle_ref(RID, "", "refs/heads/main"));
        assert!(!valid_radicle_ref(RID, "", "refs/tags/v1"));
        assert!(valid_radicle_ref(RID, DID, "refs/tags/v1"));
        assert!(!valid_radicle_ref(rid_segment(RID), "", "refs/heads/main"));
        assert!(valid_radicle_tag_prefix(RID, DID, "v1."));
        assert!(!valid_radicle_tag_prefix(RID, DID, ""));
        assert!(!valid_radicle_tag_prefix(RID, "", "v"));
    }
}
