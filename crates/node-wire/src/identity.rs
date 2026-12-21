//! A repository's identity document, as the node prints it.
use serde_json::Value;

use crate::radicle::{parse_did, radicle_branch_name};

/// A repository's identity document as `rad inspect <rid> --identity`
/// prints it: its name, delegates, threshold and visibility.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Document {
    pub name: Option<String>,
    pub delegates: Vec<String>,
    pub threshold: Option<i32>,
    pub visibility: &'static str,
    pub default_branch: Option<String>,
    pub allow: Vec<String>,
}

/// The document of `text`; `None` when it does not parse or names no
/// delegate (a Radicle repository always has one). Radicle leaves
/// `visibility` out of a public repository's document; a type other than
/// `public` reads as private.
#[must_use]
pub fn document(text: &str) -> Option<Document> {
    let value: Value = serde_json::from_str(text.trim()).ok()?;
    let delegates: Vec<String> = value
        .get("delegates")?
        .as_array()?
        .iter()
        .filter_map(|delegate| delegate.as_str().or_else(|| delegate.get("id")?.as_str()))
        .filter_map(parse_did)
        .collect();
    if delegates.is_empty() {
        return None;
    }
    let kind = match value.get("visibility") {
        None | Some(Value::Null) => Some("public"),
        Some(visibility) => visibility
            .get("type")
            .or(Some(visibility))
            .and_then(Value::as_str),
    };
    let allow = value
        .pointer("/visibility/allow")
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|entry| parse_did(entry.as_str()?))
        .collect();
    Some(Document {
        name: value
            .pointer("/payload/xyz.radicle.project/name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty() && name.len() <= 256)
            .map(str::to_owned),
        delegates,
        default_branch: value
            .pointer("/payload/xyz.radicle.project/defaultBranch")
            .and_then(Value::as_str)
            .filter(|branch| radicle_branch_name(branch))
            .map(str::to_owned),
        allow,
        threshold: value
            .get("threshold")
            .and_then(Value::as_i64)
            .and_then(|threshold| i32::try_from(threshold).ok()),
        visibility: if kind == Some("public") {
            "public"
        } else {
            "private"
        },
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_identity_document_names_its_delegates_and_visibility() {
        let text = r#"{"payload": {"xyz.radicle.project": {"name": "private-crate"}},
            "delegates": ["did:key:z6MkeXBLjYiSvqnhFb6D7sHm8yKm4jV45wwBFRaatf1cfZ76"],
            "threshold": 1,
            "visibility": {"type": "private", "allow": ["did:key:z6Mkeb6dsrBTX95vPgLiZAcgRr6XJthFm1czoqFEx34DQtRo"]}}"#;
        assert_eq!(
            document(text),
            Some(Document {
                name: Some("private-crate".into()),
                delegates: vec!["did:key:z6MkeXBLjYiSvqnhFb6D7sHm8yKm4jV45wwBFRaatf1cfZ76".into()],
                threshold: Some(1),
                visibility: "private",
                default_branch: None,
                allow: vec!["did:key:z6Mkeb6dsrBTX95vPgLiZAcgRr6XJthFm1czoqFEx34DQtRo".into()],
            })
        );
        let delegate = r#""did:key:z6MkeXBLjYiSvqnhFb6D7sHm8yKm4jV45wwBFRaatf1cfZ76""#;
        let public = document(&format!(
            r#"{{"delegates": [{delegate}], "visibility": {{"type": "public"}}}}"#
        ))
        .unwrap();
        assert_eq!(public.visibility, "public");
        // Radicle leaves a public repository's visibility out.
        let unnamed = document(&format!(
            r#"{{"payload": {{}}, "delegates": [{delegate}], "threshold": 1}}"#
        ))
        .unwrap();
        assert_eq!(unnamed.visibility, "public");
        let null = document(&format!(
            r#"{{"delegates": [{delegate}], "visibility": null}}"#
        ))
        .unwrap();
        assert_eq!(null.visibility, "public");
        // A private one without its allow list, and a type we do not know.
        for visibility in [r#"{"type": "private"}"#, r#"{"type": "secret"}"#, "7"] {
            let read = document(&format!(
                r#"{{"delegates": [{delegate}], "visibility": {visibility}}}"#
            ))
            .unwrap();
            assert_eq!(read.visibility, "private", "{visibility}");
        }
        // No delegate it can read: no document.
        assert_eq!(
            document(r#"{"delegates": [], "visibility": {"type": "public"}}"#),
            None
        );
        assert_eq!(
            document(r#"{"delegates": [{"key": "z6Mk"}], "threshold": 1}"#),
            None
        );
        assert_eq!(document("✗ Error: repository not found"), None);
    }
}
