//! The node's direct iroh address: the public IPv4 address the backend has
//! for it ([`NodeIdentity::ipv4`](ghostrack_artifact_wire::NodeIdentity)),
//! which peers dial too, with its iroh port. The endpoint announces it, and
//! the records it publishes hold it beside the relays and no other address
//! ([`DirectAddress::filter`]), so a `radiroh://` client reaches the node
//! with no relay.
use std::borrow::Cow;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex, MutexGuard};

use iroh::TransportAddr;
use iroh::address_lookup::AddrFilter;

use super::p2p::public_v4;

#[derive(Default)]
struct Known {
    /// The address as the backend gave it last.
    given: Option<Ipv4Addr>,
    /// The one announced: `given` when it is public.
    direct: Option<SocketAddr>,
}

/// The node's direct address, shared by its endpoint's publishers.
#[derive(Clone)]
pub struct DirectAddress {
    port: u16,
    known: Arc<Mutex<Known>>,
}

impl DirectAddress {
    /// The address at `ipv4`, whose UDP `port` is forwarded to the
    /// endpoint's own `port`; none when it is not a public one.
    pub fn new(ipv4: Option<Ipv4Addr>, port: u16) -> Self {
        let address = Self {
            port,
            known: Arc::default(),
        };
        address.change(ipv4);
        address
    }

    fn known(&self) -> MutexGuard<'_, Known> {
        self.known
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The iroh endpoint's port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The address announced, when there is one.
    pub fn get(&self) -> Option<SocketAddr> {
        self.known().direct
    }

    /// Take the address the backend gives now. Returns whether it is
    /// another one than before.
    fn change(&self, ipv4: Option<Ipv4Addr>) -> bool {
        let mut known = self.known();
        if known.given == ipv4 {
            return false;
        }
        known.given = ipv4;
        known.direct = ipv4
            .filter(|ip| public_v4(*ip))
            .map(|ip| SocketAddr::from((ip, self.port)));
        if ipv4.is_some() && known.direct.is_none() {
            tracing::warn!(
                "the backend's address for this node is not a public one; clients reach it over the relays"
            );
        }
        true
    }

    /// Take the address the backend gives now, and have the endpoint
    /// announce it in place of the last. Returns whether it is another one.
    pub async fn update(&self, ipv4: Option<Ipv4Addr>, endpoint: Option<&iroh::Endpoint>) -> bool {
        let before = self.get();
        if !self.change(ipv4) {
            return false;
        }
        let now = self.get();
        if let Some(endpoint) = endpoint.filter(|_| now != before) {
            if let Some(stale) = before {
                endpoint.remove_external_addr(&stale).await;
            }
            if let Some(direct) = now {
                endpoint.add_external_addr(direct).await;
            }
        }
        true
    }

    /// What the endpoint publishes of its addresses: the relays and the
    /// direct address. Not its interfaces' private addresses, nor those a
    /// relay saw it at.
    pub fn filter(&self) -> AddrFilter {
        let address = self.clone();
        AddrFilter::new(move |addresses| {
            let direct = address.get();
            Cow::Owned(
                addresses
                    .iter()
                    .filter(|address| match address {
                        TransportAddr::Relay(_) => true,
                        TransportAddr::Ip(ip) => Some(*ip) == direct,
                        _ => false,
                    })
                    .cloned()
                    .collect(),
            )
        })
    }
}
