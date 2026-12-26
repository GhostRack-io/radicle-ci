//! The bounds on the IPFS host's outgoing connections.
//!
//! A DHT lookup dials every peer it hears of, and many of them are gone. A
//! machine's network often limits the connections it opens in a second and
//! those it has open, where a TCP dial without an answer counts for two
//! minutes and a QUIC one for half a minute: a burst there takes the places
//! of the machine's other traffic, its DNS queries first. So [`Paced`] starts
//! the dials one after another, has a bounded number of unanswered ones, and
//! spends none on an address that cannot answer: one that is not public, or
//! an IPv6 one the machine has no route to. [`Plain`] keeps names from being
//! looked up for transports the host does not have.
use std::io;
use std::net::{Ipv6Addr, UdpSocket};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use libp2p::Transport;
use libp2p::core::transport::{DialOpts, ListenerId, TransportError, TransportEvent};
use libp2p::futures::future::BoxFuture;
use libp2p::multiaddr::{Multiaddr, Protocol};
use tokio::sync::{Mutex, OwnedSemaphorePermit, Semaphore};
use tokio::time::{Instant, sleep, sleep_until, timeout, timeout_at};

use super::p2p::{dialable, supported};

/// The time between two dials: 32 a second, half of the new connections a
/// small machine on the platform may open in one.
const EVERY: Duration = Duration::from_micros(31_250);
/// How long a dial waits for its turn: a lookup gives a peer up after 10 s,
/// and the connection needs some of them.
const TURN_WAIT: Duration = Duration::from_secs(5);
/// How long a connection may take from its turn on, its handshake included.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
/// How long the addresses of a peer are tried, one after another; one whose
/// turn did not come by then is not dialed.
pub const DIAL_TIMEOUT: Duration = Duration::from_secs(20);
/// How long an unanswered TCP dial keeps its place: Linux's connection
/// tracking forgets it after this long.
const UNANSWERED: Duration = Duration::from_mins(2);
/// The same for a QUIC dial.
const UNANSWERED_QUIC: Duration = Duration::from_secs(30);

/// The turns of the dials, in the order they were asked for.
pub struct Pace {
    /// The places of dials without an answer.
    places: Arc<Semaphore>,
    /// When the next dial may start. A dial that waits holds the lock, and
    /// one given up while it waits takes no turn.
    next: Mutex<Instant>,
    /// Dials started, since they were last taken.
    started: AtomicU64,
    /// Dials given up before their turn, since they were last taken.
    late: AtomicU64,
}

/// A started dial's place: free again once it is answered, else after the
/// time in it, also when the dial is dropped.
struct Place(Option<OwnedSemaphorePermit>, Duration);

impl Place {
    fn answered(mut self) {
        self.0 = None;
    }
}

impl Drop for Place {
    fn drop(&mut self) {
        if let Some(permit) = self.0.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let unanswered = self.1;
            runtime.spawn(async move {
                sleep(unanswered).await;
                drop(permit);
            });
        }
    }
}

impl Pace {
    /// At most `max_unanswered` dials without an answer.
    pub fn new(max_unanswered: u32) -> Self {
        Self {
            places: Arc::new(Semaphore::new(max_unanswered as usize)),
            next: Mutex::new(Instant::now()),
            started: AtomicU64::new(0),
            late: AtomicU64::new(0),
        }
    }

    /// Wait for a turn and a place, which an unanswered dial keeps for
    /// `unanswered`.
    ///
    /// # Errors
    /// None came by `deadline`.
    async fn turn(&self, deadline: Instant, unanswered: Duration) -> io::Result<Place> {
        let turn = async {
            let mut next = self.next.lock().await;
            let place = Arc::clone(&self.places).acquire_owned().await;
            sleep_until(*next).await;
            *next = Instant::now() + EVERY;
            place
        };
        if deadline > Instant::now()
            && let Ok(Ok(place)) = timeout_at(deadline, turn).await
        {
            self.started.fetch_add(1, Ordering::Relaxed);
            return Ok(Place(Some(place), unanswered));
        }
        self.late.fetch_add(1, Ordering::Relaxed);
        Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "too many dials wait",
        ))
    }

    /// The dials started and those given up, since the last call.
    pub fn take(&self) -> (u64, u64) {
        (
            self.started.swap(0, Ordering::Relaxed),
            self.late.swap(0, Ordering::Relaxed),
        )
    }
}

/// `address` without the peer ID at its end.
fn bare(address: &Multiaddr) -> Multiaddr {
    let mut bare = address.clone();
    if matches!(bare.iter().last(), Some(Protocol::P2p(_))) {
        bare.pop();
    }
    bare
}

/// Whether the machine has a route to `ip`: connecting a UDP socket sends
/// nothing and fails without one.
fn routed(ip: Ipv6Addr) -> bool {
    UdpSocket::bind((Ipv6Addr::UNSPECIFIED, 0))
        .and_then(|socket| socket.connect((ip, 9)))
        .is_ok()
}

/// A transport whose dials take turns ([`Pace`]).
pub struct Paced<T> {
    inner: T,
    pace: Arc<Pace>,
    public_only: bool,
}

impl<T> Paced<T> {
    /// `public_only`: refuse the addresses that are not public.
    pub fn new(inner: T, pace: Arc<Pace>, public_only: bool) -> Self {
        Self {
            inner,
            pace,
            public_only,
        }
    }
}

impl<T> Transport for Paced<T>
where
    T: Transport<Error = io::Error> + Unpin,
    T::Dial: Send + 'static,
    T::Output: 'static,
{
    type Output = T::Output;
    type Error = io::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = BoxFuture<'static, io::Result<T::Output>>;

    fn listen_on(
        &mut self,
        id: ListenerId,
        address: Multiaddr,
    ) -> Result<(), TransportError<io::Error>> {
        self.inner.listen_on(id, address)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.inner.remove_listener(id)
    }

    fn dial(
        &mut self,
        address: Multiaddr,
        opts: DialOpts,
    ) -> Result<Self::Dial, TransportError<io::Error>> {
        let bare = bare(&address);
        if !dialable(&bare, self.public_only) {
            return Err(TransportError::MultiaddrNotSupported(address));
        }
        let ipv6 = match bare.iter().next() {
            Some(Protocol::Ip6(ip)) => Some(ip),
            _ => None,
        };
        let unanswered = if bare.iter().any(|part| matches!(part, Protocol::Udp(_))) {
            UNANSWERED_QUIC
        } else {
            UNANSWERED
        };
        // The inner dial makes its socket now and connects once it is
        // polled, after its turn.
        let dial = self.inner.dial(address, opts)?;
        let pace = Arc::clone(&self.pace);
        // The swarm asks for all of a peer's dials at once.
        let end = Instant::now() + DIAL_TIMEOUT;
        Ok(Box::pin(async move {
            if ipv6.is_some_and(|ip| !routed(ip)) {
                return Err(io::ErrorKind::NetworkUnreachable.into());
            }
            let deadline = end.min(Instant::now() + TURN_WAIT);
            let held = pace.turn(deadline, unanswered).await?;
            let connection = timeout(CONNECT_TIMEOUT, dial)
                .await
                .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into()))?;
            held.answered();
            Ok(connection)
        }))
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<Self::ListenerUpgrade, io::Error>> {
        Pin::new(&mut self.get_mut().inner).poll(cx)
    }
}

/// A transport over a resolver of names, which dials a name only for TCP
/// and QUIC: many peers announce one for WebSocket, and a lookup of it is
/// traffic for nothing.
pub struct Plain<T>(pub T);

impl<T: Transport + Unpin> Transport for Plain<T> {
    type Output = T::Output;
    type Error = T::Error;
    type ListenerUpgrade = T::ListenerUpgrade;
    type Dial = T::Dial;

    fn listen_on(
        &mut self,
        id: ListenerId,
        address: Multiaddr,
    ) -> Result<(), TransportError<T::Error>> {
        self.0.listen_on(id, address)
    }

    fn remove_listener(&mut self, id: ListenerId) -> bool {
        self.0.remove_listener(id)
    }

    fn dial(
        &mut self,
        address: Multiaddr,
        opts: DialOpts,
    ) -> Result<T::Dial, TransportError<T::Error>> {
        let named = matches!(
            address.iter().next(),
            Some(Protocol::Dns(_) | Protocol::Dns4(_) | Protocol::Dns6(_))
        );
        if named && !supported(&bare(&address)) {
            return Err(TransportError::MultiaddrNotSupported(address));
        }
        self.0.dial(address, opts)
    }

    fn poll(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<TransportEvent<T::ListenerUpgrade, T::Error>> {
        Pin::new(&mut self.get_mut().0).poll(cx)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex as StdMutex;

    use libp2p::core::Endpoint;
    use libp2p::core::transport::PortUse;

    use super::*;

    /// A transport whose dials note when they start; those to port 1 never
    /// end.
    #[derive(Clone, Default)]
    struct Fake {
        started: Arc<StdMutex<Vec<Instant>>>,
    }

    impl Transport for Fake {
        type Output = ();
        type Error = io::Error;
        type ListenerUpgrade = std::future::Pending<io::Result<()>>;
        type Dial = BoxFuture<'static, io::Result<()>>;

        fn listen_on(
            &mut self,
            _: ListenerId,
            address: Multiaddr,
        ) -> Result<(), TransportError<io::Error>> {
            Err(TransportError::MultiaddrNotSupported(address))
        }

        fn remove_listener(&mut self, _: ListenerId) -> bool {
            false
        }

        fn dial(
            &mut self,
            address: Multiaddr,
            _: DialOpts,
        ) -> Result<Self::Dial, TransportError<io::Error>> {
            let started = Arc::clone(&self.started);
            let hangs = address
                .iter()
                .any(|part| matches!(part, Protocol::Tcp(1) | Protocol::Udp(1)));
            Ok(Box::pin(async move {
                started.lock().unwrap().push(Instant::now());
                if hangs {
                    std::future::pending::<()>().await;
                }
                Ok(())
            }))
        }

        fn poll(
            self: Pin<&mut Self>,
            _: &mut Context<'_>,
        ) -> Poll<TransportEvent<Self::ListenerUpgrade, io::Error>> {
            Poll::Pending
        }
    }

    fn dial<T: Transport>(
        transport: &mut T,
        address: &str,
    ) -> Result<T::Dial, TransportError<T::Error>> {
        transport.dial(
            address.parse().unwrap(),
            DialOpts {
                role: Endpoint::Dialer,
                port_use: PortUse::Reuse,
            },
        )
    }

    #[tokio::test(start_paused = true)]
    async fn a_burst_of_dials_is_spread_and_its_tail_given_up() {
        let fake = Fake::default();
        let pace = Arc::new(Pace::new(1000));
        let mut paced = Paced::new(fake.clone(), Arc::clone(&pace), true);
        let begin = Instant::now();
        let dials: Vec<_> = (0..300)
            .map(|_| tokio::spawn(dial(&mut paced, "/ip4/8.8.8.8/tcp/4001").unwrap()))
            .collect();
        let mut ok = 0;
        for dial in dials {
            match dial.await.unwrap() {
                Ok(()) => ok += 1,
                Err(error) => assert_eq!(error.kind(), io::ErrorKind::TimedOut),
            }
        }
        // 5 s of turns, and nothing waits longer.
        assert!((155..=161).contains(&ok), "{ok}");
        assert!(begin.elapsed() < Duration::from_secs(6));
        let started = fake.started.lock().unwrap().clone();
        assert_eq!(started.len(), ok);
        assert!(started.windows(2).all(|pair| pair[1] - pair[0] >= EVERY));
        let ok = u64::try_from(ok).unwrap();
        assert_eq!(pace.take(), (ok, 300 - ok));
        assert_eq!(pace.take(), (0, 0));
    }

    #[tokio::test(start_paused = true)]
    async fn unanswered_dials_keep_their_places_for_two_minutes() {
        let pace = Arc::new(Pace::new(3));
        let mut paced = Paced::new(Fake::default(), Arc::clone(&pace), true);
        // Answered ones give theirs back at once.
        for _ in 0..10 {
            dial(&mut paced, "/ip4/8.8.8.8/tcp/4001")
                .unwrap()
                .await
                .unwrap();
        }
        let begin = Instant::now();
        let error = dial(&mut paced, "/ip4/8.8.8.8/tcp/1")
            .unwrap()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
        let took = begin.elapsed();
        assert!(took >= CONNECT_TIMEOUT && took < CONNECT_TIMEOUT + 2 * EVERY);
        // Two more, dropped after they started.
        for _ in 0..2 {
            let dropped = tokio::spawn(dial(&mut paced, "/ip4/8.8.8.8/tcp/1").unwrap());
            sleep(Duration::from_secs(1)).await;
            dropped.abort();
        }
        sleep(Duration::from_secs(1)).await;
        assert_eq!(pace.take(), (13, 0));
        assert!(
            dial(&mut paced, "/ip4/8.8.8.8/tcp/4001")
                .unwrap()
                .await
                .is_err()
        );
        assert_eq!(pace.take(), (0, 1));
        sleep(UNANSWERED).await;
        assert_eq!(pace.places.available_permits(), 3);
        dial(&mut paced, "/ip4/8.8.8.8/tcp/4001")
            .unwrap()
            .await
            .unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn an_unanswered_quic_dial_keeps_its_place_for_half_a_minute() {
        let pace = Arc::new(Pace::new(1));
        let mut paced = Paced::new(Fake::default(), Arc::clone(&pace), true);
        let hangs = dial(&mut paced, "/ip4/8.8.8.8/udp/1/quic-v1").unwrap();
        assert_eq!(hangs.await.unwrap_err().kind(), io::ErrorKind::TimedOut);
        sleep(Duration::from_secs(29)).await;
        assert_eq!(pace.places.available_permits(), 0);
        sleep(Duration::from_secs(2)).await;
        assert_eq!(pace.places.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_dial_given_up_while_it_waits_takes_no_turn() {
        let fake = Fake::default();
        let pace = Arc::new(Pace::new(1));
        let mut paced = Paced::new(fake.clone(), Arc::clone(&pace), true);
        let mut one = || dial(&mut paced, "/ip4/8.8.8.8/udp/4001/quic-v1").unwrap();
        one().await.unwrap();
        // The second holds the next turn, the third waits behind it.
        let gone = [tokio::spawn(one()), tokio::spawn(one())];
        sleep(EVERY / 4).await;
        for dial in gone {
            dial.abort();
        }
        let begin = Instant::now();
        one().await.unwrap();
        assert_eq!(fake.started.lock().unwrap().len(), 2);
        assert!(begin.elapsed() <= EVERY);
        assert_eq!(pace.places.available_permits(), 1);
        // One first polled once its peer's time is over does not start.
        let late = one();
        sleep(DIAL_TIMEOUT).await;
        assert!(late.await.is_err());
        assert_eq!(fake.started.lock().unwrap().len(), 2);
    }

    #[tokio::test(start_paused = true)]
    async fn an_address_that_cannot_answer_takes_no_turn() {
        let peer = libp2p::PeerId::random();
        let pace = Arc::new(Pace::new(10));
        let mut paced = Paced::new(Fake::default(), Arc::clone(&pace), true);
        for address in [
            "/ip4/10.0.0.1/tcp/4001".to_owned(),
            format!("/ip4/192.168.1.2/udp/4001/quic-v1/p2p/{peer}"),
            "/ip4/127.0.0.1/tcp/4001".to_owned(),
            "/ip4/240.0.0.1/tcp/4001".to_owned(),
            "/ip6/fd00::1/tcp/4001".to_owned(),
            format!("/ip4/8.8.8.8/tcp/4001/p2p/{peer}/p2p-circuit"),
        ] {
            assert!(dial(&mut paced, &address).is_err(), "{address}");
        }
        // A link-local address needs an interface: there is no route.
        let mut any = Paced::new(Fake::default(), Arc::clone(&pace), false);
        let error = dial(&mut any, "/ip6/fe80::1/tcp/4001")
            .unwrap()
            .await
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NetworkUnreachable);
        assert_eq!(pace.take(), (0, 0));
        // A public one with its peer ID is dialed, and a private one where
        // they are allowed.
        dial(&mut paced, &format!("/ip4/8.8.8.8/tcp/4001/p2p/{peer}"))
            .unwrap()
            .await
            .unwrap();
        dial(&mut any, "/ip4/127.0.0.1/tcp/4001")
            .unwrap()
            .await
            .unwrap();
        assert_eq!(pace.take(), (2, 0));
    }

    #[test]
    fn names_are_looked_up_for_tcp_and_quic_only() {
        let peer = libp2p::PeerId::random();
        let mut plain = Plain(Fake::default());
        for (address, dialed) in [
            (format!("/dnsaddr/bootstrap.libp2p.io/p2p/{peer}"), true),
            (format!("/dns4/example.com/tcp/4001/p2p/{peer}"), true),
            ("/dns/example.com/udp/4001/quic-v1".to_owned(), true),
            ("/ip4/8.8.8.8/tcp/4001".to_owned(), true),
            (format!("/dns4/example.com/tcp/443/wss/p2p/{peer}"), false),
            ("/dns4/example.com/tcp/4001/tls/ws".to_owned(), false),
        ] {
            assert_eq!(dial(&mut plain, &address).is_ok(), dialed, "{address}");
        }
    }
}
