//! The node's side of the node API ([`ghostrack_artifact_wire`]). Every
//! call is idempotent: an unavailable backend is retried four times with
//! backoff and jitter, then the caller queues the step.
use std::time::Duration;

use futures_util::future::BoxFuture;
use reqwest::{Method, StatusCode};
use serde::Serialize;
use serde::de::DeserializeOwned;
use uuid::Uuid;
use zeroize::Zeroizing;

use ghostrack_artifact_wire::{
    Deletions, Failure, GrantKeys, Heartbeat, Holdings, IpfsReport, NodeIdentity, ObjectInfo,
    Orphans, PREFIX, Peers, Released, Retained, StoreCall, SyncDone, UploadComplete, Wants,
};

/// The code a call under `/sync/`, or `/ipfs`, is refused with when the
/// backend answers 404 without one: a backend too old to have
/// the route. Other calls take such an answer as an outage,
/// as before.
pub const NO_ROUTE: &str = "no_route";

const RETRIES: u32 = 4;
const FIRST_BACKOFF: Duration = Duration::from_millis(250);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const REQUEST_TIMEOUT: Duration = Duration::from_secs(30);
/// The most bytes of an answer: a peer list or a grant key list.
const MAX_ANSWER: usize = 4 << 20;

/// Why a call did not succeed.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum CallError {
    /// No answer, or the backend is unavailable: queue and retry later.
    #[error("the backend is unavailable")]
    Unavailable,
    /// The backend answered with a refusal and its code.
    #[error("the backend refused the call: {status} {code}")]
    Refused { status: u16, code: String },
}

impl CallError {
    pub fn code(&self) -> Option<&str> {
        match self {
            Self::Unavailable => None,
            Self::Refused { code, .. } => Some(code),
        }
    }
}

/// The node API, as the node calls it: a method, a path under the API's
/// prefix and an optional JSON body, answered with the JSON body.
pub trait Backend: Send + Sync {
    fn call(
        &self,
        method: Method,
        path: String,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>>;
}

async fn typed<T: DeserializeOwned>(
    backend: &dyn Backend,
    method: Method,
    path: String,
    body: Option<&impl Serialize>,
) -> Result<T, CallError> {
    let body = body
        .map(serde_json::to_vec)
        .transpose()
        .map_err(|_| CallError::Unavailable)?;
    let answer = backend.call(method, path, body).await?;
    serde_json::from_slice(&answer).map_err(|_| CallError::Unavailable)
}

#[derive(Serialize)]
struct Nothing {}

#[derive(serde::Deserialize)]
struct Empty {}

/// The typed calls over any [`Backend`]. Each fails with the call's
/// [`CallError`].
pub struct Api<'a>(pub &'a dyn Backend);

#[allow(clippy::missing_errors_doc)]
impl Api<'_> {
    pub async fn identity(&self) -> Result<NodeIdentity, CallError> {
        typed(self.0, Method::GET, "/node".into(), None::<&Nothing>).await
    }

    pub async fn heartbeat(&self, beat: &Heartbeat) -> Result<(), CallError> {
        typed::<Empty>(self.0, Method::POST, "/heartbeat".into(), Some(beat))
            .await
            .map(drop)
    }

    pub async fn grant_keys(&self) -> Result<GrantKeys, CallError> {
        typed(self.0, Method::GET, "/grant-keys".into(), None::<&Nothing>).await
    }

    pub async fn peers(&self) -> Result<Peers, CallError> {
        typed(self.0, Method::GET, "/peers".into(), None::<&Nothing>).await
    }

    pub async fn holdings(&self, holdings: &Holdings) -> Result<(), CallError> {
        typed::<Empty>(self.0, Method::POST, "/holdings".into(), Some(holdings))
            .await
            .map(drop)
    }

    /// A CID a grant admitted; `unknown_object` for any other.
    pub async fn object(&self, cid: &str) -> Result<ObjectInfo, CallError> {
        typed(
            self.0,
            Method::GET,
            format!("/objects/{cid}"),
            None::<&Nothing>,
        )
        .await
    }

    pub async fn upload_complete(&self, complete: &UploadComplete) -> Result<(), CallError> {
        typed::<Empty>(
            self.0,
            Method::POST,
            "/uploads/complete".into(),
            Some(complete),
        )
        .await
        .map(drop)
    }

    /// Published CIDs to sync, at most `limit`, after a page's `next`. A cursor
    /// that is not the backend's plain form is not sent: the call answers as at
    /// the end.
    pub async fn sync_wants(&self, limit: usize, after: Option<&str>) -> Result<Wants, CallError> {
        let path = match after {
            None => format!("/sync/wants?limit={limit}"),
            Some(after)
                if !after.is_empty()
                    && after
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-')) =>
            {
                format!("/sync/wants?limit={limit}&after={after}")
            }
            Some(_) => return Ok(Wants::default()),
        };
        typed(self.0, Method::GET, path, None::<&Nothing>).await
    }

    pub async fn sync_done(&self, report: &SyncDone) -> Result<(), CallError> {
        typed::<Empty>(self.0, Method::POST, "/sync/done".into(), Some(report))
            .await
            .map(drop)
    }

    /// The `UnixFS` roots of artifacts the node indexed.
    pub async fn ipfs(&self, report: &IpfsReport) -> Result<(), CallError> {
        typed::<Empty>(self.0, Method::POST, "/ipfs".into(), Some(report))
            .await
            .map(drop)
    }

    /// CIDs the node holds that are released everywhere, at most `limit`.
    pub async fn deletions(&self, limit: usize) -> Result<Deletions, CallError> {
        typed(
            self.0,
            Method::GET,
            format!("/deletions?limit={limit}"),
            None::<&Nothing>,
        )
        .await
    }

    pub async fn retain(&self, store: Uuid, cid: &str, bytes: u64) -> Result<Retained, CallError> {
        let call = StoreCall {
            cid: cid.to_owned(),
            bytes: Some(bytes),
        };
        typed(
            self.0,
            Method::POST,
            format!("/stores/{store}/retain"),
            Some(&call),
        )
        .await
    }

    pub async fn stored(&self, store: Uuid, cid: &str) -> Result<(), CallError> {
        self.store_call::<Empty>(store, "stored", cid)
            .await
            .map(drop)
    }

    pub async fn release(&self, store: Uuid, cid: &str) -> Result<Released, CallError> {
        self.store_call(store, "release", cid).await
    }

    pub async fn deleted(&self, store: Uuid, cid: &str) -> Result<(), CallError> {
        self.store_call::<Empty>(store, "deleted", cid)
            .await
            .map(drop)
    }

    pub async fn orphans(&self, store: Uuid) -> Result<Orphans, CallError> {
        typed(
            self.0,
            Method::GET,
            format!("/stores/{store}/orphans"),
            None::<&Nothing>,
        )
        .await
    }

    async fn store_call<T: DeserializeOwned>(
        &self,
        store: Uuid,
        call: &str,
        cid: &str,
    ) -> Result<T, CallError> {
        let body = StoreCall {
            cid: cid.to_owned(),
            bytes: None,
        };
        typed(
            self.0,
            Method::POST,
            format!("/stores/{store}/{call}"),
            Some(&body),
        )
        .await
    }
}

/// The node API over HTTPS with the node's bearer token.
pub struct Remote {
    base: String,
    token: Zeroizing<String>,
    client: reqwest::Client,
}

impl Remote {
    /// # Errors
    /// An origin that is not HTTPS, or a client that cannot be built.
    pub fn new(origin: &str, token: Zeroizing<String>) -> anyhow::Result<Self> {
        let origin = origin.trim_end_matches('/');
        anyhow::ensure!(
            origin.starts_with("https://") || (cfg!(test) && origin.starts_with("http://127.")),
            "core_origin must be an https:// origin"
        );
        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(CONNECT_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()?;
        Ok(Self {
            base: format!("{origin}{PREFIX}"),
            token,
            client,
        })
    }

    async fn once(
        &self,
        method: &Method,
        path: &str,
        body: Option<&Vec<u8>>,
    ) -> Result<Vec<u8>, CallError> {
        let mut request = self
            .client
            .request(method.clone(), format!("{}{path}", self.base))
            .bearer_auth(self.token.as_str());
        if let Some(body) = body {
            request = request
                .header(reqwest::header::CONTENT_TYPE, "application/json")
                .body(body.clone());
        }
        let mut response = request.send().await.map_err(|_| CallError::Unavailable)?;
        let status = response.status();
        let mut answer = Vec::new();
        while let Some(chunk) = response.chunk().await.map_err(|_| CallError::Unavailable)? {
            if answer.len() + chunk.len() > MAX_ANSWER {
                return Err(CallError::Unavailable);
            }
            answer.extend_from_slice(&chunk);
        }
        if status.is_success() {
            return Ok(answer);
        }
        let code = serde_json::from_slice::<Failure>(&answer)
            .map(|failure| failure.code)
            .unwrap_or_default();
        if status == StatusCode::NOT_FOUND
            && code.is_empty()
            && (path.starts_with("/sync/") || path == "/ipfs")
        {
            return Err(CallError::Refused {
                status: status.as_u16(),
                code: NO_ROUTE.into(),
            });
        }
        if status == StatusCode::SERVICE_UNAVAILABLE
            || status.is_server_error()
            || status == StatusCode::TOO_MANY_REQUESTS
            || code.is_empty()
        {
            return Err(CallError::Unavailable);
        }
        Err(CallError::Refused {
            status: status.as_u16(),
            code,
        })
    }
}

/// The pause before retry `attempt` (from 0): doubling, with up to half of
/// it again as jitter.
pub fn backoff(attempt: u32) -> Duration {
    let base = FIRST_BACKOFF * 2_u32.saturating_pow(attempt.min(10));
    let jitter = rand_core::RngCore::next_u32(&mut rand_core::OsRng) % 1000;
    base + base / 2 * jitter / 1000
}

impl Backend for Remote {
    fn call(
        &self,
        method: Method,
        path: String,
        body: Option<Vec<u8>>,
    ) -> BoxFuture<'_, Result<Vec<u8>, CallError>> {
        Box::pin(async move {
            let mut attempt = 0;
            loop {
                match self.once(&method, &path, body.as_ref()).await {
                    Err(CallError::Unavailable) if attempt < RETRIES => {
                        tokio::time::sleep(backoff(attempt)).await;
                        attempt += 1;
                    }
                    other => return other,
                }
            }
        })
    }
}
