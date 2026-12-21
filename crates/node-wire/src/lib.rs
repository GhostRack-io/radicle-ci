//! What the GhostRack CI app and its Radicle CI node exchange: the
//! identifiers and refs both check, the source service's messages, the tag
//! inventory, the identity document the node prints, and where the node keeps
//! its programs.

pub mod identity;
pub mod paths;
pub mod radicle;
pub mod source;
pub mod tag_inventory;

/// The node's provision version: the app accepts a node and its source
/// service only at the version it knows.
pub const PROVISION_VERSION: i32 = version(include_str!("../VERSION"));

/// The whole number of `text`, with an optional final newline.
#[allow(clippy::cast_lossless)]
const fn version(text: &str) -> i32 {
    let bytes = text.as_bytes();
    let mut end = bytes.len();
    if end > 0 && bytes[end - 1] == b'\n' {
        end -= 1;
    }
    assert!(end > 0 && end < 9, "VERSION holds one whole number");
    let mut value = 0;
    let mut index = 0;
    while index < end {
        let byte = bytes[index];
        assert!(byte.is_ascii_digit(), "VERSION holds one whole number");
        value = value * 10 + (byte - b'0') as i32;
        index += 1;
    }
    value
}

#[cfg(test)]
mod tests {
    #[test]
    fn the_version_is_read_from_its_file() {
        assert_eq!(super::version("6\n"), 6);
        assert_eq!(super::version("12"), 12);
        assert_eq!(
            super::PROVISION_VERSION,
            super::version(include_str!("../VERSION"))
        );
    }
}
