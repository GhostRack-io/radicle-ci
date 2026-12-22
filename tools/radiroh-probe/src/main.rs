//! `radiroh-probe url <hex-key>` prints upstream's `radiroh://` URL of an
//! Ed25519 endpoint key.
//!
//! `radiroh-probe fetch <radiroh-url> <ip:port> <cid> <out-dir>` fetches a
//! blob or a collection with upstream's iroh and iroh-blobs from the
//! endpoint the URL names, dialled at `ip:port` with no relay or address
//! lookup. It checks the content against the CID, writes it under
//! `out-dir` (a blob as `blob`, a collection's members by name) and prints
//! each file's name and size.
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::str::FromStr as _;

use anyhow::{Context as _, Result, bail, ensure};
use iroh_blobs::format::collection::Collection;
use iroh_blobs::store::mem::MemStore;
use iroh_blobs::{BlobFormat, Hash, HashAndFormat};
use radicle_artifact_core::cid::{self, ArtifactKind, Cid};
use radicle_artifact_core::keys::EndpointId;

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["url", key] => {
            println!("{}", url_of(key)?);
            Ok(())
        }
        ["fetch", url, address, cid, out] => {
            fetch(url, address.parse()?, cid, Path::new(out)).await
        }
        _ => bail!(
            "usage: radiroh-probe url <hex-key> | fetch <radiroh-url> <ip:port> <cid> <out-dir>"
        ),
    }
}

fn url_of(hex: &str) -> Result<url::Url> {
    ensure!(hex.len() == 64, "the key must be 64 hexadecimal digits");
    let mut key = [0_u8; 32];
    for (index, byte) in key.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&hex[index * 2..index * 2 + 2], 16)?;
    }
    let id = iroh::EndpointId::from_bytes(&key)?;
    Ok(EndpointId::from(id).to_url())
}

async fn fetch(radiroh: &str, address: SocketAddr, text: &str, out: &Path) -> Result<()> {
    let url = url::Url::parse(radiroh)?;
    let id = EndpointId::from_url(&url)?
        .context("the URL names no endpoint")?
        .into_inner();
    let cid = Cid::from_str(text)?;
    let kind = cid::artifact_kind(&cid)?;
    let hash = Hash::from(*cid::cid_to_blake3_hash(&cid)?.as_bytes());
    let format = match kind {
        ArtifactKind::Blob => BlobFormat::Raw,
        ArtifactKind::Collection => BlobFormat::HashSeq,
    };
    let endpoint = iroh::Endpoint::builder(iroh::endpoint::presets::Minimal)
        .relay_mode(iroh::RelayMode::Disabled)
        .bind()
        .await
        .map_err(|error| anyhow::anyhow!("bind: {error}"))?;
    let connection = endpoint
        .connect(
            iroh::EndpointAddr::new(id).with_ip_addr(address),
            iroh_blobs::ALPN,
        )
        .await
        .map_err(|error| anyhow::anyhow!("connect: {error}"))?;
    let store = MemStore::new();
    store
        .remote()
        .fetch(connection, HashAndFormat { hash, format })
        .complete()
        .await
        .map_err(|error| anyhow::anyhow!("fetch: {error}"))?;
    std::fs::create_dir_all(out)?;
    let mut written: Vec<(String, PathBuf)> = Vec::new();
    match kind {
        ArtifactKind::Blob => {
            let path = out.join("blob");
            std::fs::write(&path, store.blobs().get_bytes(hash).await?)?;
            cid::verify_cid_file(&path, &cid)?;
            written.push(("blob".to_owned(), path));
        }
        ArtifactKind::Collection => {
            let collection = Collection::load(hash, store.as_ref()).await?;
            for (name, member) in collection.iter() {
                ensure!(
                    !name
                        .split('/')
                        .any(|part| part.is_empty() || part == "." || part == ".."),
                    "unsafe member name {name:?}"
                );
                let path = out.join(name);
                if let Some(parent) = path.parent() {
                    std::fs::create_dir_all(parent)?;
                }
                std::fs::write(&path, store.blobs().get_bytes(*member).await?)?;
                written.push((name.clone(), path));
            }
            let computed = cid::compute_content_id(out)?;
            ensure!(computed == cid, "the collection is {computed}, not {cid}");
        }
    }
    for (name, path) in written {
        println!("{name} {}", std::fs::metadata(path)?.len());
    }
    endpoint.close().await;
    Ok(())
}
