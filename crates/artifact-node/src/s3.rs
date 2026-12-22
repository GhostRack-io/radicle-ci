//! A small S3 object client for the backing store, on
//! `ghostrack_s3_signing`, with the Nix app's conventions: path-style
//! requests signed with `SigV4`, no redirects, no client retries, bounded
//! connect, read and request times.
use std::collections::BTreeMap;
use std::time::Duration;

use bytes::Bytes;
use chrono::Utc;
use futures_util::{StreamExt as _, TryStreamExt as _};
use ghostrack_s3_signing::{CanonicalRequest, SigningKey, amz_date, aws_encode, hex};
use reqwest::{Method, StatusCode, Url};
use sha2::{Digest as _, Sha256};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use zeroize::Zeroizing;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);
const READ_TIMEOUT: Duration = Duration::from_secs(30);
const REQUEST_TIMEOUT: Duration = Duration::from_mins(30);
const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
/// The most bytes of an error or listing answer.
const MAX_SMALL_ANSWER: usize = 4 << 20;
/// The S3 error codes that say the store has no room; some providers answer a
/// full store with one of them, and S3 servers that know HTTP 507 use it.
const FULL_CODES: [&str; 5] = [
    "QuotaExceeded",
    "StorageQuotaExceeded",
    "InsufficientStorage",
    "NotEnoughSpace",
    "StorageFull",
];

/// A reader of an object's bytes from their start.
pub type Reader = Box<dyn tokio::io::AsyncRead + Send + Unpin>;

/// Opens a new [`Reader`] each time it is called.
pub type Source<'a> = &'a (dyn Fn() -> Reader + Send + Sync);

/// Why an S3 request failed.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum S3Error {
    #[error("the object does not exist")]
    NotFound,
    #[error("the store has no room")]
    Full,
    #[error("the store is unavailable")]
    Unavailable,
}

/// The store's location and credentials.
pub struct S3 {
    origin: Url,
    host: String,
    bucket: String,
    region: String,
    access_key: Zeroizing<String>,
    secret: Zeroizing<String>,
    client: reqwest::Client,
}

fn valid_bucket(bucket: &str) -> bool {
    (3..=63).contains(&bucket.len())
        && bucket
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'-' | b'.'))
}

impl S3 {
    /// # Errors
    /// An endpoint that is not HTTPS (loopback HTTP in tests), or invalid
    /// names or credentials.
    pub fn new(
        endpoint: &str,
        bucket: &str,
        region: &str,
        access_key: Zeroizing<String>,
        secret: Zeroizing<String>,
    ) -> anyhow::Result<Self> {
        let origin = Url::parse(endpoint)?;
        let loopback = cfg!(test)
            && origin.scheme() == "http"
            && matches!(origin.host_str(), Some("127.0.0.1"));
        anyhow::ensure!(
            (origin.scheme() == "https" || loopback)
                && origin.path() == "/"
                && origin.query().is_none()
                && origin.username().is_empty()
                && valid_bucket(bucket)
                && (1..=63).contains(&region.len())
                && !access_key.is_empty()
                && !secret.is_empty(),
            "the backing store's endpoint, bucket, region or credentials are invalid"
        );
        let host = origin
            .host_str()
            .ok_or_else(|| anyhow::anyhow!("the backing store's endpoint has no host"))?;
        let host = origin
            .port()
            .map_or_else(|| host.to_owned(), |port| format!("{host}:{port}"));
        let client = reqwest::Client::builder()
            .https_only(!loopback)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .connect_timeout(CONNECT_TIMEOUT)
            .read_timeout(READ_TIMEOUT)
            .timeout(REQUEST_TIMEOUT)
            .build()?;
        Ok(Self {
            origin,
            host,
            bucket: bucket.to_owned(),
            region: region.to_owned(),
            access_key,
            secret,
            client,
        })
    }

    fn url(&self, key: &str, query: &str) -> (Url, String) {
        let path = std::iter::once(self.bucket.as_str())
            .chain(key.split('/').filter(|_| !key.is_empty()))
            .map(aws_encode)
            .collect::<Vec<_>>()
            .join("/");
        let path = format!("/{path}");
        let mut url = self.origin.clone();
        url.set_path(&path);
        if !query.is_empty() {
            url.set_query(Some(query));
        }
        (url, path)
    }

    fn signed(
        &self,
        method: Method,
        key: &str,
        query: &str,
        payload_hash: &str,
    ) -> reqwest::RequestBuilder {
        let (url, path) = self.url(key, query);
        let now = Utc::now();
        let date = amz_date(now);
        let headers = BTreeMap::from([
            ("host", self.host.as_str()),
            ("x-amz-content-sha256", payload_hash),
            ("x-amz-date", date.as_str()),
        ]);
        let authorization = SigningKey::new(&self.region, &self.secret).authorization(
            &self.access_key,
            now,
            &CanonicalRequest {
                method: method.as_str(),
                uri: &path,
                query,
                payload_hash,
                headers: &headers,
            },
        );
        self.client
            .request(method, url)
            .header("x-amz-content-sha256", payload_hash)
            .header("x-amz-date", date)
            .header(reqwest::header::AUTHORIZATION, authorization)
    }

    async fn failure(response: reqwest::Response) -> S3Error {
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return S3Error::NotFound;
        }
        if status == StatusCode::INSUFFICIENT_STORAGE {
            return S3Error::Full;
        }
        let body = small_body(response).await.unwrap_or_default();
        let text = String::from_utf8_lossy(&body);
        if FULL_CODES
            .iter()
            .any(|code| text.contains(&format!("<Code>{code}</Code>")))
        {
            return S3Error::Full;
        }
        S3Error::Unavailable
    }

    /// PUT bytes at `key`.
    ///
    /// # Errors
    /// The store refuses or does not answer.
    pub async fn put_bytes(&self, key: &str, bytes: Bytes) -> Result<(), S3Error> {
        let hash = hex(&Sha256::digest(&bytes));
        let response = self
            .signed(Method::PUT, key, "", &hash)
            .header(reqwest::header::CONTENT_LENGTH, bytes.len())
            .body(bytes)
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        if response.status() == StatusCode::OK {
            Ok(())
        } else {
            Err(Self::failure(response).await)
        }
    }

    /// PUT the `length` bytes `source` reads at `key`, streamed. They are
    /// read twice: once for the signature's payload hash.
    ///
    /// # Errors
    /// The bytes cannot be read or are not `length` long, or the store
    /// refuses or does not answer.
    pub async fn put_reader(
        &self,
        key: &str,
        length: u64,
        source: Source<'_>,
    ) -> Result<(), S3Error> {
        let mut reader = source();
        let mut hasher = Sha256::new();
        let mut buffer = vec![0_u8; 256 * 1024];
        let mut read_total = 0_u64;
        loop {
            let read = reader
                .read(&mut buffer)
                .await
                .map_err(|_| S3Error::Unavailable)?;
            if read == 0 {
                break;
            }
            hasher.update(&buffer[..read]);
            read_total += read as u64;
        }
        if read_total != length {
            return Err(S3Error::Unavailable);
        }
        let hash = hex(&hasher.finalize());
        let response = self
            .signed(Method::PUT, key, "", &hash)
            .header(reqwest::header::CONTENT_LENGTH, length)
            .body(reqwest::Body::wrap_stream(reader_stream(source())))
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        if response.status() == StatusCode::OK {
            Ok(())
        } else {
            Err(Self::failure(response).await)
        }
    }

    /// GET `key` streamed into `output`, at most `limit` bytes, as it
    /// arrives: the writer's back-pressure holds the download. Returns its
    /// length.
    ///
    /// # Errors
    /// The object is missing or larger than `limit`, the store does not
    /// answer, or `output` fails.
    pub async fn get_into(
        &self,
        key: &str,
        limit: u64,
        output: &mut (dyn tokio::io::AsyncWrite + Send + Unpin),
    ) -> Result<u64, S3Error> {
        let response = self
            .signed(Method::GET, key, "", EMPTY_SHA256)
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        if response.status() != StatusCode::OK {
            return Err(Self::failure(response).await);
        }
        if response
            .content_length()
            .is_some_and(|length| length > limit)
        {
            return Err(S3Error::Unavailable);
        }
        let mut stream = response.bytes_stream();
        let mut length = 0_u64;
        while let Some(chunk) = stream.next().await {
            let chunk = chunk.map_err(|_| S3Error::Unavailable)?;
            length += chunk.len() as u64;
            if length > limit {
                return Err(S3Error::Unavailable);
            }
            output
                .write_all(&chunk)
                .await
                .map_err(|_| S3Error::Unavailable)?;
        }
        output.flush().await.map_err(|_| S3Error::Unavailable)?;
        Ok(length)
    }

    /// GET a small object.
    ///
    /// # Errors
    /// The object is missing or too large, or the store does not answer.
    pub async fn get_bytes(&self, key: &str) -> Result<Vec<u8>, S3Error> {
        let response = self
            .signed(Method::GET, key, "", EMPTY_SHA256)
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        if response.status() != StatusCode::OK {
            return Err(Self::failure(response).await);
        }
        small_body(response).await.ok_or(S3Error::Unavailable)
    }

    /// The object's length, or none when it is missing.
    ///
    /// # Errors
    /// The store does not answer.
    pub async fn head(&self, key: &str) -> Result<Option<u64>, S3Error> {
        let response = self
            .signed(Method::HEAD, key, "", EMPTY_SHA256)
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        match response.status() {
            StatusCode::OK => Ok(response
                .headers()
                .get(reqwest::header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok())
                .and_then(|value| value.parse().ok())),
            StatusCode::NOT_FOUND => Ok(None),
            _ => Err(S3Error::Unavailable),
        }
    }

    /// DELETE `key`; a missing key is deleted too.
    ///
    /// # Errors
    /// The store does not answer.
    pub async fn delete(&self, key: &str) -> Result<(), S3Error> {
        let response = self
            .signed(Method::DELETE, key, "", EMPTY_SHA256)
            .send()
            .await
            .map_err(|_| S3Error::Unavailable)?;
        match response.status() {
            StatusCode::OK | StatusCode::NO_CONTENT | StatusCode::NOT_FOUND => Ok(()),
            _ => Err(S3Error::Unavailable),
        }
    }

    /// Every key under `prefix` (`ListObjectsV2`).
    ///
    /// # Errors
    /// The store does not answer or answers what does not parse.
    pub async fn list(&self, prefix: &str) -> Result<Vec<String>, S3Error> {
        let mut keys = Vec::new();
        let mut token: Option<String> = None;
        loop {
            let mut query = format!("list-type=2&prefix={}", aws_encode(prefix));
            if let Some(token) = &token {
                query = format!("continuation-token={}&{query}", aws_encode(token));
            }
            let response = self
                .signed(Method::GET, "", &query, EMPTY_SHA256)
                .send()
                .await
                .map_err(|_| S3Error::Unavailable)?;
            if response.status() != StatusCode::OK {
                return Err(Self::failure(response).await);
            }
            let body = small_body(response).await.ok_or(S3Error::Unavailable)?;
            let text = String::from_utf8(body).map_err(|_| S3Error::Unavailable)?;
            keys.extend(elements(&text, "Key").into_iter().map(unescape));
            let truncated = elements(&text, "IsTruncated").first() == Some(&"true");
            token = elements(&text, "NextContinuationToken")
                .first()
                .map(|token| unescape(token));
            if !truncated || token.is_none() || keys.len() > 1_000_000 {
                return Ok(keys);
            }
        }
    }
}

fn reader_stream(
    reader: Reader,
) -> impl futures_util::Stream<Item = std::io::Result<Bytes>> + Send + 'static {
    futures_util::stream::try_unfold(reader, |mut reader| async move {
        let mut buffer = vec![0_u8; 256 * 1024];
        let read = reader.read(&mut buffer).await?;
        if read == 0 {
            return Ok(None);
        }
        buffer.truncate(read);
        Ok(Some((Bytes::from(buffer), reader)))
    })
    .into_stream()
}

async fn small_body(response: reqwest::Response) -> Option<Vec<u8>> {
    let mut stream = response.bytes_stream();
    let mut body = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.ok()?;
        if body.len() + chunk.len() > MAX_SMALL_ANSWER {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    Some(body)
}

/// The texts of every `<name>…</name>` element.
fn elements<'a>(text: &'a str, name: &str) -> Vec<&'a str> {
    let open = format!("<{name}>");
    let close = format!("</{name}>");
    let mut found = Vec::new();
    let mut rest = text;
    while let Some(start) = rest.find(&open) {
        let after = &rest[start + open.len()..];
        let Some(end) = after.find(&close) else {
            break;
        };
        found.push(&after[..end]);
        rest = &after[end + close.len()..];
    }
    found
}

fn unescape(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
        .replace("&amp;", "&")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listings_parse_keys_and_continuation() {
        let text = "<ListBucketResult><IsTruncated>true</IsTruncated>\
            <Contents><Key>p/v1/a/data</Key></Contents><Contents><Key>p/v1/a/done</Key></Contents>\
            <NextContinuationToken>t&amp;1</NextContinuationToken></ListBucketResult>";
        assert_eq!(elements(text, "Key"), ["p/v1/a/data", "p/v1/a/done"]);
        assert_eq!(elements(text, "IsTruncated"), ["true"]);
        assert_eq!(unescape(elements(text, "NextContinuationToken")[0]), "t&1");
    }
}
