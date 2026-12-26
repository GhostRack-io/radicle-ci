//! Closing quiet iroh connections.
//!
//! A peer keeps its connection open with pings for as long as it likes, and
//! each one holds one of the node's places ([`super::start_iroh`]). [`Quiet`]
//! closes a connection that moved no data for [`IDLE`]; pings are no data. A
//! download whose reader takes nothing for that long ends too, and gives its
//! reader's permit back. The peer's next request opens a new connection.
use std::time::Duration;

use iroh::endpoint::{Connection, VarInt};
use iroh::protocol::{AcceptError, ProtocolHandler};
use tokio::time::{Instant, sleep};

/// How long a connection may move no data.
pub const IDLE: Duration = Duration::from_mins(1);

/// The protocol `T`, its connections closed once quiet.
#[derive(Debug)]
pub struct Quiet<T> {
    inner: T,
    idle: Duration,
}

impl<T> Quiet<T> {
    /// [`IDLE`] is the node's `idle`; tests shorten it.
    pub fn new(inner: T, idle: Duration) -> Self {
        Self { inner, idle }
    }
}

/// The stream frames `connection` sent and received.
fn moved(connection: &Connection) -> (u64, u64) {
    let stats = connection.stats();
    (stats.frame_tx.stream, stats.frame_rx.stream)
}

/// Wait until `connection` moved no data for `idle`, looked at four times
/// in it.
async fn quiet(connection: &Connection, idle: Duration) {
    let mut last = moved(connection);
    let mut since = Instant::now();
    while since.elapsed() < idle {
        sleep(idle / 4).await;
        let now = moved(connection);
        if now != last {
            last = now;
            since = Instant::now();
        }
    }
}

impl<T: ProtocolHandler> ProtocolHandler for Quiet<T> {
    async fn accept(&self, connection: Connection) -> Result<(), AcceptError> {
        let served = self.inner.accept(connection.clone());
        tokio::pin!(served);
        tokio::select! {
            done = &mut served => return done,
            () = quiet(&connection, self.idle) => {}
        }
        connection.close(VarInt::from_u32(0), b"idle");
        // The handler ends by itself, and gives the connection's place back.
        served.await
    }

    async fn shutdown(&self) {
        self.inner.shutdown().await;
    }
}

#[cfg(test)]
mod tests {
    use std::net::{Ipv4Addr, SocketAddr};
    use std::sync::Arc;

    use iroh::Endpoint;
    use iroh::endpoint::ConnectionError;
    use iroh::protocol::Router;
    use iroh_blobs::Hash;
    use iroh_blobs::store::mem::MemStore;
    use tokio::sync::Semaphore;

    use super::*;

    const SHORT: Duration = Duration::from_secs(1);

    async fn endpoint() -> Endpoint {
        Endpoint::builder(iroh::endpoint::presets::Minimal)
            .relay_mode(iroh::RelayMode::Disabled)
            .bind_addr(SocketAddr::from((Ipv4Addr::LOCALHOST, 0)))
            .unwrap()
            .bind()
            .await
            .unwrap()
    }

    /// A node's iroh side with one blob and room for one connection.
    async fn serving() -> (Router, iroh::EndpointAddr, Hash) {
        let store = MemStore::new();
        let hash = store.add_slice(vec![7_u8; 100_000]).await.unwrap().hash;
        let events = super::super::provider_events(Arc::new(Semaphore::new(4)), 1, None);
        let blobs = iroh_blobs::BlobsProtocol::new(&store, Some(events));
        let endpoint = endpoint().await;
        let address =
            iroh::EndpointAddr::new(endpoint.id()).with_ip_addr(endpoint.bound_sockets()[0]);
        let router = Router::builder(endpoint)
            .accept(iroh_blobs::ALPN, Quiet::new(blobs, SHORT))
            .spawn();
        (router, address, hash)
    }

    async fn get(connection: &Connection, hash: Hash) -> bool {
        iroh_blobs::get::request::get_blob(connection.clone(), hash)
            .await
            .is_ok_and(|bytes| bytes.len() == 100_000)
    }

    #[tokio::test]
    async fn a_quiet_connection_is_closed_and_its_place_is_free_again() {
        let (router, address, hash) = serving().await;
        let client = endpoint().await;
        let first = client
            .connect(address.clone(), iroh_blobs::ALPN)
            .await
            .unwrap();
        // While it is used, it stays, for longer than the idle time.
        let begin = Instant::now();
        while begin.elapsed() < SHORT * 2 {
            assert!(get(&first, hash).await);
            sleep(SHORT / 3).await;
        }
        assert!(first.close_reason().is_none());
        // The only place is taken.
        let other = endpoint().await;
        let refused = other
            .connect(address.clone(), iroh_blobs::ALPN)
            .await
            .unwrap();
        assert!(!get(&refused, hash).await);
        // Quiet, it is closed, though its endpoint still answers pings.
        let begin = Instant::now();
        let reason = tokio::time::timeout(SHORT * 5, first.closed())
            .await
            .unwrap();
        assert!(begin.elapsed() < SHORT * 2);
        assert!(
            matches!(&reason, ConnectionError::ApplicationClosed(close) if close.reason.as_ref() == b"idle"),
            "{reason:?}"
        );
        // Another peer takes its place.
        let next = other.connect(address, iroh_blobs::ALPN).await.unwrap();
        assert!(get(&next, hash).await);
        router.shutdown().await.unwrap();
    }
}
