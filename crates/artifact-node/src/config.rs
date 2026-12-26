//! The node's configuration file (`artifact-node.example.toml`).
use std::fs;
use std::net::SocketAddr;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use anyhow::{Context as _, Result, ensure};
use libp2p::PeerId;
use libp2p::multiaddr::{Multiaddr, Protocol};
use serde::Deserialize;
use uuid::Uuid;
use zeroize::Zeroizing;

/// Upstream rad-artifact's relays (`IROH_RELAYS`), served over HTTPS.
pub const DEFAULT_RELAYS: [&str; 3] = [
    "eu-1.relay.iroh.radicle.garden",
    "1.eu.relay.iroh.radicle.network",
    "1.us.relay.iroh.radicle.network",
];
/// Upstream rad-artifact's pkarr servers (`IROH_PKARR_URLS`).
pub const DEFAULT_PKARR_URLS: [&str; 3] = [
    "https://dns.iroh.radicle.garden/pkarr",
    "https://1.eu.dns.iroh.radicle.network/pkarr",
    "https://1.us.dns.iroh.radicle.network/pkarr",
];

/// Permission bits a credential must not have.
const BEYOND_GROUP_READ: u32 = 0o037;

/// The text of a secret file: one only its owner may read, or a credential
/// systemd hands the unit in `$CREDENTIALS_DIRECTORY`.
///
/// # Errors
/// A missing file, or one others can read.
pub fn secret(path: &Path) -> Result<Zeroizing<String>> {
    let credentials = std::env::var_os("CREDENTIALS_DIRECTORY").map(PathBuf::from);
    secret_file(path, credentials.as_deref())
}

/// systemd's credentials belong to root, and an access list lets the
/// unit's user read them, which their mode shows as 0440: there the group
/// may read, and still nobody else.
fn secret_file(path: &Path, credentials: Option<&Path>) -> Result<Zeroizing<String>> {
    if credentials.is_none() || path.parent() != credentials {
        return ghostrack_node_listener::read_secret(path);
    }
    let read = || format!("read credential {}", path.display());
    let metadata = fs::metadata(path).with_context(read)?;
    ensure!(
        metadata.is_file() && metadata.permissions().mode() & BEYOND_GROUP_READ == 0,
        "credential {} is open to others",
        path.display()
    );
    let text = Zeroizing::new(fs::read_to_string(path).with_context(read)?);
    Ok(Zeroizing::new(text.trim().to_owned()))
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The core's HTTPS origin.
    pub core_origin: String,
    pub node_id: Uuid,
    pub name: String,
    pub token_file: PathBuf,
    /// The node's Ed25519 secret (64 hexadecimal digits, mode 0600): its
    /// iroh endpoint ID. Made here once when the file is missing.
    pub node_key_file: PathBuf,
    /// The node's own plain HTTP listener, behind its own proxy route: pings,
    /// uploads and downloads that never redirect.
    pub listen: SocketAddr,
    /// The UDP port of the iroh endpoint.
    pub iroh_port: u16,
    /// Relay hosts; upstream's when left out, none when empty.
    #[serde(default)]
    pub iroh_relays: Option<Vec<String>>,
    /// Pkarr servers; upstream's when left out, none when empty.
    #[serde(default)]
    pub iroh_pkarr_urls: Option<Vec<String>>,
    pub root: PathBuf,
    pub local: Local,
    #[serde(default)]
    pub backing: Option<Backing>,
    /// The shared download domain's listener; none without it.
    #[serde(default)]
    pub public: Option<Public>,
    /// IPFS: with the table, each local entry is indexed as a `UnixFS` DAG and
    /// served over Bitswap; without it, nothing is.
    #[serde(default)]
    pub ipfs: Option<Ipfs>,
    #[serde(default)]
    pub limits: Limits,
}

/// The `[public]` table: a plain HTTP listener for the platform's HTTP
/// proxy in HTTPS mode, which holds the certificate of the shared download
/// domain and passes `/<cid>/<name>` here.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Public {
    pub listen: SocketAddr,
}

/// The `[ipfs]` table: each local entry is indexed as a `UnixFS` DAG and served
/// on the IPFS network by the node's libp2p host ([`super::p2p`]).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Ipfs {
    /// The host's TCP and UDP (QUIC) port.
    pub port: u16,
    /// The addresses peers dial, with the forwarded external port: the
    /// only addresses the host announces.
    pub announce: Vec<String>,
    /// The host's Ed25519 secret; `<root>/ipfs.key` when left out.
    #[serde(default)]
    pub key_file: Option<PathBuf>,
    /// The DHT's bootstrap peers; [`DEFAULT_BOOTSTRAP`] when left out.
    #[serde(default)]
    pub bootstrap: Option<Vec<String>>,
    /// Established connections in total.
    #[serde(default = "default_max_connections")]
    pub max_connections: u32,
    /// Blocks read and sent at once.
    #[serde(default = "default_max_sends")]
    pub max_sends: usize,
    /// Dials without an answer, each counted for two minutes, over QUIC half
    /// a minute ([`super::dial`]).
    #[serde(default = "default_max_unanswered")]
    pub max_unanswered: u32,
}

/// The Amino DHT's bootstrap peers, Kubo's fallback list (boxo
/// `autoconf/fallbacks.go`, `FallbackBootstrapPeers`).
pub const DEFAULT_BOOTSTRAP: [&str; 7] = [
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmNnooDu7bfjPFoTZYxMNLWUQJyrVwtbZg5gBMjTezGAJN",
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmQCU2EcMqAqQPR2i9bChDtGNJchTbq5TbXJJ16u19uLTa",
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmbLHAnMoJPWSCR5Zhtx6BHJX9KiKNN6tpvbUcqanj75Nb",
    "/dnsaddr/bootstrap.libp2p.io/p2p/QmcZf59bWwK5XFi76CZX8cbJ4BhTzzA3gU1ZjYZcYW3dwt",
    "/dnsaddr/va1.bootstrap.libp2p.io/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
    "/ip4/104.131.131.82/tcp/4001/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
    "/ip4/104.131.131.82/udp/4001/quic-v1/p2p/QmaCpDMGvV2BGHeYERUEnRQAwe3N8SzbUtfsmvsqQLuvuJ",
];

fn default_max_connections() -> u32 {
    768
}

fn default_max_sends() -> usize {
    16
}

fn default_max_unanswered() -> u32 {
    320
}

impl Ipfs {
    /// The announced addresses: 1 to 8 `/ip4|ip6/<addr>/tcp/<port>` or
    /// `/ip4|ip6/<addr>/udp/<port>/quic-v1`, none private, loopback or
    /// unspecified.
    ///
    /// # Errors
    /// The first address that is not one, by its text.
    pub fn announce(&self) -> Result<Vec<Multiaddr>> {
        ensure!(
            (1..=8).contains(&self.announce.len()),
            "[ipfs] announce must list 1 to 8 addresses"
        );
        self.announce
            .iter()
            .map(|text| {
                text.parse::<Multiaddr>()
                    .ok()
                    .filter(|address| super::p2p::dialable(address, true))
                    .with_context(|| {
                        format!(
                            "[ipfs] announce {text:?} must be /ip4|ip6/<public address>/tcp/<port> or .../udp/<port>/quic-v1"
                        )
                    })
            })
            .collect()
    }

    /// The bootstrap peers, each with its peer ID.
    ///
    /// # Errors
    /// An entry that is no multiaddr ending in `/p2p/<peer ID>`, or an IP
    /// address the host does not dial.
    pub fn bootstrap(&self) -> Result<Vec<(PeerId, Multiaddr)>> {
        let texts: Vec<String> = self.bootstrap.clone().unwrap_or_else(|| {
            DEFAULT_BOOTSTRAP
                .iter()
                .map(|text| (*text).to_owned())
                .collect()
        });
        texts
            .iter()
            .map(|text| {
                let mut address = text.parse::<Multiaddr>().ok();
                let peer = match address.as_mut().and_then(Multiaddr::pop) {
                    Some(Protocol::P2p(peer)) => Some(peer),
                    _ => None,
                };
                peer.zip(address)
                    .filter(|(_, address)| match address.iter().next() {
                        Some(Protocol::Ip4(_) | Protocol::Ip6(_)) => {
                            super::p2p::dialable(address, true)
                        }
                        first => first.is_some(),
                    })
                    .with_context(|| {
                        format!(
                            "[ipfs] bootstrap {text:?} must be a public multiaddr ending in /p2p/<peer ID>"
                        )
                    })
            })
            .collect()
    }

    fn check(&self) -> Result<()> {
        ensure!(self.port != 0, "[ipfs] port must be a port");
        self.announce()?;
        self.bootstrap()?;
        ensure!(
            (16..=4096).contains(&self.max_connections),
            "[ipfs] max_connections must be 16 to 4096"
        );
        ensure!(
            (1..=256).contains(&self.max_sends),
            "[ipfs] max_sends must be 1 to 256"
        );
        ensure!(
            (16..=16384).contains(&self.max_unanswered),
            "[ipfs] max_unanswered must be 16 to 16384"
        );
        Ok(())
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Local {
    /// The most bytes the local tier takes: content, outboards and staging.
    pub limit_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BackingKind {
    S3,
    Sftp,
}

impl BackingKind {
    /// The kind as the backend's `artifact_stores.kind` names it.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::S3 => "s3",
            Self::Sftp => "sftp",
        }
    }
}

/// The `[backing]` table: the fields every kind has, and the kind's own.
#[derive(Debug, Deserialize)]
#[serde(from = "BackingFile")]
pub struct Backing {
    /// The store's ID in the backend; nodes naming the same one share it.
    pub store_id: Uuid,
    /// Keys go under `<prefix>/v1/<cid>/`.
    pub prefix: String,
    /// The most bytes this node keeps in the store; none for no limit.
    pub limit_bytes: Option<u64>,
    pub store: Store,
}

#[derive(Debug)]
pub enum Store {
    S3 {
        endpoint: String,
        bucket: String,
        region: String,
        /// TOML with `access_key` and `secret_key` (mode 0600).
        credentials_file: PathBuf,
    },
    Sftp(Sftp),
}

/// An SFTP server's work directory.
#[derive(Debug)]
pub struct Sftp {
    pub host: String,
    pub port: u16,
    pub user: String,
    /// An unencrypted OpenSSH Ed25519 or RSA key (mode 0600).
    pub private_key_file: PathBuf,
    /// The server's host key: `SHA256:` and its unpadded base64.
    pub host_key_sha256: String,
    /// The work directory, which must exist: keys go below it.
    pub directory: String,
}

/// The table as written: each kind refuses the other's fields.
#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "lowercase", deny_unknown_fields)]
enum BackingFile {
    S3 {
        store_id: Uuid,
        endpoint: String,
        bucket: String,
        region: String,
        #[serde(default)]
        prefix: String,
        credentials_file: PathBuf,
        #[serde(default)]
        limit_bytes: Option<u64>,
    },
    Sftp {
        store_id: Uuid,
        host: String,
        #[serde(default = "default_ssh_port")]
        port: u16,
        user: String,
        private_key_file: PathBuf,
        host_key_sha256: String,
        directory: String,
        #[serde(default)]
        prefix: String,
        #[serde(default)]
        limit_bytes: Option<u64>,
    },
}

fn default_ssh_port() -> u16 {
    22
}

impl From<BackingFile> for Backing {
    fn from(file: BackingFile) -> Self {
        match file {
            BackingFile::S3 {
                store_id,
                endpoint,
                bucket,
                region,
                prefix,
                credentials_file,
                limit_bytes,
            } => Self {
                store_id,
                prefix,
                limit_bytes,
                store: Store::S3 {
                    endpoint,
                    bucket,
                    region,
                    credentials_file,
                },
            },
            BackingFile::Sftp {
                store_id,
                host,
                port,
                user,
                private_key_file,
                host_key_sha256,
                directory,
                prefix,
                limit_bytes,
            } => Self {
                store_id,
                prefix,
                limit_bytes,
                store: Store::Sftp(Sftp {
                    host,
                    port,
                    user,
                    private_key_file,
                    host_key_sha256,
                    directory,
                }),
            },
        }
    }
}

impl Backing {
    pub fn kind(&self) -> BackingKind {
        match self.store {
            Store::S3 { .. } => BackingKind::S3,
            Store::Sftp(_) => BackingKind::Sftp,
        }
    }
}

impl Sftp {
    /// The server, its pinned host key and the key read from its file.
    ///
    /// # Errors
    /// A key file that is not mode 0600 or not an unencrypted Ed25519 or
    /// RSA key, or a host key that is not a SHA256 fingerprint.
    pub fn target(&self) -> Result<ghostrack_sftp::Target> {
        let field = "[backing] private_key_file";
        let text = secret(&self.private_key_file).with_context(|| format!("read {field}"))?;
        let private_key = ghostrack_sftp::russh::keys::decode_secret_key(&text, None)
            .ok()
            .filter(|key| key.algorithm().is_ed25519() || key.algorithm().is_rsa())
            .with_context(|| {
                format!("{field} must hold an unencrypted OpenSSH Ed25519 or RSA private key")
            })?;
        Ok(ghostrack_sftp::Target {
            host: self.host.clone(),
            port: self.port,
            user: self.user.clone(),
            private_key: std::sync::Arc::new(private_key),
            host_key: host_key(&self.host_key_sha256)?,
        })
    }

    fn check(&self) -> Result<()> {
        ensure!(
            !self.host.is_empty()
                && self.host.len() <= 253
                && !self
                    .host
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control() || matches!(c, '/' | '@')),
            "[backing] host must be a host name or address"
        );
        ensure!(self.port != 0, "[backing] port must be a port");
        ensure!(
            !self.user.is_empty()
                && !self
                    .user
                    .chars()
                    .any(|c| c.is_whitespace() || c.is_control()),
            "[backing] user must be an SSH user name"
        );
        host_key(&self.host_key_sha256)?;
        let relative = self.directory.strip_prefix('/').unwrap_or(&self.directory);
        ensure!(
            self.directory.len() <= 900
                && (self.directory == "/" || plain_segments(relative.trim_end_matches('/'))),
            "[backing] directory must be plain path segments"
        );
        Ok(())
    }
}

fn host_key(value: &str) -> Result<ghostrack_sftp::russh::keys::ssh_key::Fingerprint> {
    use ghostrack_sftp::russh::keys::ssh_key::Fingerprint;
    value
        .parse::<Fingerprint>()
        .ok()
        .filter(|key| matches!(key, Fingerprint::Sha256(_)) && key.to_string() == value)
        .context("[backing] host_key_sha256 must be an OpenSSH SHA256 fingerprint")
}

/// Non-empty segments of letters, digits, `-`, `_` and `.`, none of them
/// `.` or `..`.
fn plain_segments(path: &str) -> bool {
    path.split('/').all(|part| {
        !part.is_empty()
            && part != "."
            && part != ".."
            && part
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
    })
}

#[derive(Clone, Copy, Debug, Deserialize)]
#[serde(deny_unknown_fields, default)]
pub struct Limits {
    pub max_uploads: usize,
    pub max_object_bytes: u64,
    pub max_fills: usize,
    pub max_readers: usize,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            max_uploads: 4,
            max_object_bytes: 16 << 30,
            max_fills: 4,
            max_readers: 256,
        }
    }
}

impl Config {
    /// Read and check the configuration file.
    ///
    /// # Errors
    /// An unreadable or invalid file.
    pub fn load(path: &Path) -> Result<Self> {
        let text = fs::read_to_string(path)
            .with_context(|| format!("read artifact node configuration {}", path.display()))?;
        let config: Self = toml::from_str(&text).context("parse artifact node configuration")?;
        config.check()?;
        Ok(config)
    }

    /// The values a node cannot run with.
    ///
    /// # Errors
    /// The first one found.
    pub fn check(&self) -> Result<()> {
        ensure!(
            ghostrack_artifact_wire::valid_name(&self.name),
            "name must be 1 to 32 lower-case letters, digits and hyphens"
        );
        ensure!(
            self.local.limit_bytes > 0,
            "[local] limit_bytes must be set"
        );
        ensure!(self.iroh_port != 0, "iroh_port must be a port");
        let limits = &self.limits;
        ensure!(
            limits.max_uploads > 0
                && limits.max_fills > 0
                && limits.max_readers > 0
                && limits.max_object_bytes > 0,
            "[limits] must be positive"
        );
        // The sync never takes the last fill slot.
        ensure!(
            limits.max_fills >= 2,
            "[limits] max_fills must be at least 2"
        );
        if let Some(ipfs) = &self.ipfs {
            ipfs.check()?;
        }
        if let Some(backing) = &self.backing {
            ensure!(
                backing.prefix.is_empty() || plain_segments(&backing.prefix),
                "[backing] prefix must be plain path segments"
            );
            if let Store::Sftp(sftp) = &backing.store {
                sftp.check()?;
            }
        }
        Ok(())
    }

    pub fn relays(&self) -> Vec<String> {
        self.iroh_relays.clone().unwrap_or_else(|| {
            DEFAULT_RELAYS
                .iter()
                .map(|relay| (*relay).to_owned())
                .collect()
        })
    }

    pub fn pkarr_urls(&self) -> Vec<String> {
        self.iroh_pkarr_urls.clone().unwrap_or_else(|| {
            DEFAULT_PKARR_URLS
                .iter()
                .map(|url| (*url).to_owned())
                .collect()
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_example_configuration_parses() {
        let text = include_str!("../artifact-node.example.toml");
        let config: Config = toml::from_str(text).unwrap();
        config.check().unwrap();
        assert_eq!(config.limits.max_uploads, 4);
        assert_eq!(config.relays().len(), 3);
        let backing = config.backing.unwrap();
        assert_eq!(backing.kind(), BackingKind::S3);
    }

    use ghostrack_sftp::russh::keys::ssh_key::{
        HashAlg, LineEnding, PrivateKey, private::Ed25519Keypair,
    };

    fn host_key() -> String {
        PrivateKey::from(Ed25519Keypair::from_seed(&[4; 32]))
            .public_key()
            .fingerprint(HashAlg::Sha256)
            .to_string()
    }

    fn with_backing(backing: &str) -> Result<Config> {
        let text = include_str!("../artifact-node.example.toml");
        let (head, tail) = text.split_once("[backing]").unwrap();
        let (_, limits) = tail.split_once("[limits]").unwrap();
        let config: Config =
            toml::from_str(&format!("{head}[backing]\n{backing}\n[limits]{limits}"))?;
        config.check()?;
        Ok(config)
    }

    fn sftp(extra: &str) -> String {
        format!(
            "store_id = \"01900000-0000-4000-8000-000000000002\"\n\
             kind = \"sftp\"\n\
             host = \"sftp.example.net\"\n\
             user = \"artifacts\"\n\
             private_key_file = \"/run/credentials/ghostrack-artifact-node.service/sftp.key\"\n\
             host_key_sha256 = \"{}\"\n\
             {extra}",
            host_key()
        )
    }

    #[test]
    fn a_unit_credential_may_show_its_access_list_and_no_other_file_may() {
        let root = tempfile::tempdir().unwrap();
        let credentials = root.path().join("credentials");
        fs::create_dir(&credentials).unwrap();
        let file = |path: PathBuf, mode: u32| {
            fs::write(&path, "text\n").unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(mode)).unwrap();
            path
        };
        let token = file(credentials.join("token"), 0o440);
        let dir = Some(credentials.as_path());
        assert_eq!(secret_file(&token, dir).unwrap().as_str(), "text");
        assert!(secret_file(&token, None).is_err());
        assert!(secret_file(&file(credentials.join("open"), 0o444), dir).is_err());
        assert!(secret_file(&file(root.path().join("beside"), 0o440), dir).is_err());
        let private = file(root.path().join("private"), 0o600);
        assert_eq!(secret_file(&private, dir).unwrap().as_str(), "text");
        assert!(secret_file(&credentials.join("missing"), dir).is_err());
    }

    #[test]
    fn the_public_listener_is_optional() {
        let text = include_str!("../artifact-node.example.toml");
        let config: Config = toml::from_str(text).unwrap();
        assert_eq!(
            config.public.unwrap().listen,
            "0.0.0.0:8080".parse::<SocketAddr>().unwrap()
        );
        let (head, tail) = text.split_once("[public]").unwrap();
        let (_, rest) = tail.split_once("\n[").unwrap();
        let without: Config = toml::from_str(&format!("{head}[{rest}")).unwrap();
        assert!(without.public.is_none());
        let error = toml::from_str::<Config>(&text.replace(
            "listen = \"0.0.0.0:8080\"",
            "listen = \"0.0.0.0:8080\"\ntls = true",
        ))
        .unwrap_err();
        assert!(error.to_string().contains("unknown field `tls`"), "{error}");
    }

    /// The example's `[ipfs]` block, uncommented: `port` and `announce`.
    fn with_ipfs(edit: impl Fn(String) -> String) -> Result<Config> {
        let text = include_str!("../artifact-node.example.toml")
            .replace("# [ipfs]", "[ipfs]")
            .replace("# port = 4001", "port = 4001")
            .replace("# announce = ", "announce = ");
        let config: Config = toml::from_str(&edit(text))?;
        config.check()?;
        Ok(config)
    }

    #[test]
    fn peers_with_rsa_keys_like_most_bootstrap_peers_are_read() {
        use base64::Engine as _;
        // Six of the seven default bootstrap peers have RSA keys (Qm… IDs).
        let rsa = DEFAULT_BOOTSTRAP
            .iter()
            .filter(|text| text.contains("/p2p/Qm"))
            .count();
        assert_eq!(rsa, 6);
        // An RSA public key (X.509 DER) in libp2p's key encoding, as such a
        // peer sends it in the handshake.
        let der = base64::engine::general_purpose::STANDARD
            .decode(concat!(
                "MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEApKPM3aOz7ure2sf2duQI",
                "qhZmxBLphAFu7f79iWSUAeUYXhpN7Au3MD/r4Lxkz2QlcOAcNAkO0f9VWjqZePF3",
                "/4ezE5QPgEt3JE+NbgKoBCWwmA6sZkz72ZZUK/WM0oXVOUrkUDT/E61CivldBtO5",
                "5hg2vNtOiardQUftB7xmOCspfjcSHPbOOGCsq5l7y4kD/wto1LTaVC4idyXmQjQ9",
                "kVWi2N9W82V/SQba6ynTRqrEHiBdV7sHMIG1kcPrpYbVBTNhyq/LM7E3MXbeNY9J",
                "3y87nJ3daewbG5O6a+vD2qm9OpM8YlZRCMqSU0LsO0805P+VhM4xpo/lx5MAC5IA",
                "CQIDAQAB",
            ))
            .unwrap();
        let mut encoded = vec![0x08, 0x00, 0x12, 0xa6, 0x02];
        encoded.extend_from_slice(&der);
        let key = libp2p::identity::PublicKey::try_decode_protobuf(&encoded).unwrap();
        assert!(key.to_peer_id().to_base58().starts_with("Qm"));
    }

    #[test]
    fn the_ipfs_table_needs_a_port_and_public_announced_addresses() {
        let text = include_str!("../artifact-node.example.toml");
        assert!(toml::from_str::<Config>(text).unwrap().ipfs.is_none());
        // The example's block parses, with its defaults.
        let config = with_ipfs(|text| text).unwrap();
        let ipfs = config.ipfs.unwrap();
        assert_eq!(
            (
                ipfs.port,
                ipfs.max_connections,
                ipfs.max_sends,
                ipfs.max_unanswered
            ),
            (4001, 768, 16, 320)
        );
        assert_eq!(ipfs.announce().unwrap().len(), 2);
        assert_eq!(ipfs.bootstrap().unwrap().len(), DEFAULT_BOOTSTRAP.len());
        assert!(ipfs.key_file.is_none());
        // A full one parses.
        let config = with_ipfs(|text| {
            text.replace(
                "port = 4001",
                "port = 4001\nkey_file = \"/k\"\nmax_connections = 64\nmax_sends = 2\nmax_unanswered = 30\n\
                 bootstrap = [\"/ip4/198.51.100.4/tcp/4001/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8\"]",
            )
        })
        .unwrap();
        let ipfs = config.ipfs.unwrap();
        assert_eq!(
            (ipfs.max_connections, ipfs.max_sends, ipfs.max_unanswered),
            (64, 2, 30)
        );
        assert_eq!(ipfs.bootstrap().unwrap().len(), 1);
        // An empty table has no port.
        let error = toml::from_str::<Config>(&text.replace("# [ipfs]", "[ipfs]")).unwrap_err();
        assert!(
            error.to_string().contains("missing field `port`"),
            "{error}"
        );
        // An unknown field is refused.
        let error =
            with_ipfs(|text| text.replace("port = 4001", "port = 4001\nlisten = 1")).unwrap_err();
        assert!(
            error.to_string().contains("unknown field `listen`"),
            "{error}"
        );
        // Private, loopback and unspecified addresses, other shapes, none or
        // too many are refused, by the offending entry.
        for announce in [
            "/ip4/10.1.2.3/tcp/4001",
            "/ip4/192.168.1.9/udp/4001/quic-v1",
            "/ip4/127.0.0.1/tcp/4001",
            "/ip4/0.0.0.0/tcp/4001",
            "/ip6/::1/tcp/4001",
            "/ip6/fd00::1/tcp/4001",
            "/ip6/fe80::1/tcp/4001",
            "/ip4/203.0.113.9/udp/4001",
            "/ip4/203.0.113.9/tcp/4001/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8",
            "/dns4/example.org/tcp/4001",
            "/ip4/203.0.113.9/tcp/0",
        ] {
            let error = format!(
                "{:#}",
                with_ipfs(|text| text.replace(
                    "announce = [\"/ip4/203.0.113.9/tcp/4001\", ",
                    &format!("announce = [\"{announce}\", "),
                ))
                .unwrap_err()
            );
            assert!(
                error.contains(&format!("[ipfs] announce {announce:?}")),
                "{error}"
            );
        }
        assert!(
            with_ipfs(|text| text.replace(
                "announce = [\"/ip4/203.0.113.9/tcp/4001\", ",
                "announce = [\"/ip6/2001:db8::9/tcp/4001\", "
            ))
            .is_ok()
        );
        let all = |count: usize| {
            let list: Vec<String> = (0..count)
                .map(|index| format!("\"/ip4/203.0.113.{index}/tcp/4001\""))
                .collect();
            format!("announce = [{}]\n", list.join(", "))
        };
        for (count, ok) in [(0, false), (8, true), (9, false)] {
            let result = with_ipfs(|text| {
                let (head, tail) = text.split_once("announce = ").unwrap();
                let (_, rest) = tail.split_once('\n').unwrap();
                format!("{head}{}{rest}", all(count))
            });
            assert_eq!(result.is_ok(), ok, "{count}: {result:?}");
        }
        for (field, value) in [
            ("port", "0"),
            ("max_connections", "8"),
            ("max_connections", "5000"),
            ("max_sends", "0"),
            ("max_sends", "300"),
            ("max_unanswered", "8"),
            ("max_unanswered", "20000"),
            ("bootstrap", "[\"/ip4/198.51.100.4/tcp/4001\"]"),
            (
                "bootstrap",
                "[\"/ip4/10.0.0.4/tcp/4001/p2p/12D3KooWKnDdG3iXw9eTFijk3EWSunZcFi54Zka4wmtqtt6rPxc8\"]",
            ),
        ] {
            let error = format!(
                "{:#}",
                with_ipfs(|text| if field == "port" {
                    text.replace("port = 4001", &format!("port = {value}"))
                } else {
                    text.replace("port = 4001", &format!("port = 4001\n{field} = {value}"))
                })
                .unwrap_err()
            );
            assert!(
                error.contains(&format!("[ipfs] {field}")),
                "{field}: {error}"
            );
        }
    }

    /// The node has no TLS of its own: a configuration with `[tls]` is
    /// refused.
    #[test]
    fn a_tls_table_is_refused() {
        let text = include_str!("../artifact-node.example.toml");
        assert_eq!(
            toml::from_str::<Config>(text).unwrap().listen,
            "0.0.0.0:8081".parse::<SocketAddr>().unwrap()
        );
        let (head, tail) = text.split_once("[local]").unwrap();
        let with_tls = format!(
            "{head}[tls]\nname = \"a.example\"\ncertificate_file = \"/c\"\nkey_file = \"/k\"\n\n[local]{tail}"
        );
        let error = toml::from_str::<Config>(&with_tls).unwrap_err();
        assert!(error.to_string().contains("unknown field `tls`"), "{error}");
    }

    #[test]
    fn one_fill_slot_is_refused_since_the_sync_leaves_the_last() {
        let text = include_str!("../artifact-node.example.toml");
        for (fills, ok) in [(1, false), (2, true)] {
            let config: Config =
                toml::from_str(&text.replace("max_fills = 4", &format!("max_fills = {fills}")))
                    .unwrap();
            assert_eq!(config.limits.max_fills, fills);
            let checked = config.check();
            assert_eq!(checked.is_ok(), ok, "{checked:?}");
            if let Err(error) = checked {
                assert!(error.to_string().contains("max_fills"), "{error}");
            }
        }
    }

    #[test]
    fn an_sftp_backing_parses_with_its_defaults() {
        let config =
            with_backing(&sftp("directory = \"/srv/artifacts\"\nprefix = \"a/b\"")).unwrap();
        let backing = config.backing.unwrap();
        assert_eq!(backing.kind(), BackingKind::Sftp);
        assert_eq!(backing.prefix, "a/b");
        assert_eq!(backing.limit_bytes, None);
        let Store::Sftp(sftp) = backing.store else {
            panic!("an S3 store");
        };
        assert_eq!((sftp.port, sftp.directory.as_str()), (22, "/srv/artifacts"));
    }

    fn refusal(backing: &str) -> String {
        format!("{:#}", with_backing(backing).unwrap_err())
    }

    #[test]
    fn each_kind_refuses_the_others_fields() {
        let error = refusal(&sftp("directory = \"d\"\nbucket = \"b\""));
        assert!(error.contains("unknown field `bucket`"), "{error}");
        let error = refusal(
            "store_id = \"01900000-0000-4000-8000-000000000002\"\nkind = \"s3\"\n\
             endpoint = \"https://s3.example.net\"\nbucket = \"b-1\"\nregion = \"de\"\n\
             credentials_file = \"/c\"\nhost = \"h\"",
        );
        assert!(error.contains("unknown field `host`"), "{error}");
        let error = refusal(&sftp(""));
        assert!(error.contains("missing field `directory`"), "{error}");
        let error = refusal(&sftp("directory = \"d\"\nkind = \"ftp\""));
        assert!(error.contains("kind"), "{error}");
    }

    #[test]
    fn sftp_fields_are_checked_by_name() {
        for (extra, field) in [
            ("directory = \"d\"\nprefix = \"../x\"", "[backing] prefix"),
            ("directory = \"d\"\nprefix = \"/x\"", "[backing] prefix"),
            ("directory = \"../d\"", "[backing] directory"),
            ("directory = \"\"", "[backing] directory"),
            ("directory = \"d\"\nport = 0", "[backing] port"),
        ] {
            let error = refusal(&sftp(extra));
            assert!(error.contains(field), "{extra}: {error}");
        }
        let key = host_key();
        for wrong in [
            key.trim_start_matches("SHA256:").to_owned(),
            format!("{key}="),
            "MD5:00:11".to_owned(),
        ] {
            let backing = sftp("directory = \"d\"").replace(&key, &wrong);
            let error = refusal(&backing);
            assert!(error.contains("[backing] host_key_sha256"), "{error}");
        }
        assert!(with_backing(&sftp("directory = \"/\"")).is_ok());
    }

    #[test]
    fn the_sftp_key_file_is_private_and_unencrypted() {
        use std::os::unix::fs::PermissionsExt as _;
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("key");
        let key = PrivateKey::from(Ed25519Keypair::from_seed(&[5; 32]));
        fs::write(&path, key.to_openssh(LineEnding::LF).unwrap().as_bytes()).unwrap();
        let backing = sftp("directory = \"d\"").replace(
            "/run/credentials/ghostrack-artifact-node.service/sftp.key",
            path.to_str().unwrap(),
        );
        let config = with_backing(&backing).unwrap();
        let Store::Sftp(sftp) = &config.backing.as_ref().unwrap().store else {
            panic!("an S3 store");
        };
        fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
        let error = format!("{:#}", sftp.target().err().unwrap());
        assert!(error.contains("[backing] private_key_file"), "{error}");
        assert!(error.contains("mode 0600"), "{error}");
        fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
        let target = sftp.target().unwrap();
        assert_eq!(target.port, 22);
        assert_eq!(target.host_key.to_string(), host_key());
        fs::write(&path, "not a key").unwrap();
        let error = format!("{:#}", sftp.target().err().unwrap());
        assert!(
            error.contains("[backing] private_key_file must hold"),
            "{error}"
        );
    }
}
