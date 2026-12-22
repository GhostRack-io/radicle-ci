//! The CI node's source service: it bundles a commit the GhostRack CI app
//! asks for, keeps it in a bounded store, and serves it to builders that hold
//! a read grant signed by the app. It also lists a delegate's tags for the
//! app's tag discovery.
use std::{
    collections::BTreeMap,
    io,
    net::SocketAddr,
    os::unix::fs::{MetadataExt as _, PermissionsExt as _},
    path::{Path, PathBuf},
    process::Stdio,
    sync::Arc,
    time::Duration,
};

use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, Path as RoutePath, State},
    http::StatusCode,
    response::{IntoResponse as _, Response},
    routing::{get, post},
};
use chrono::Utc;
use ed25519_dalek::VerifyingKey;
use ghostrack_ci_node_wire::{
    PROVISION_VERSION,
    identity::{Document, document},
    paths,
    radicle::{parse_radicle_rid, radicle_branch_name, rid_segment, valid_radicle_tag_prefix},
    source::{Bundle, Capability, Prepared, decode_public_key, loaded_key_fingerprint},
    tag_inventory::{
        LISTING_BYTES, MAXIMUM_TAGS, RetiredTags, TagCursor, TagPage, TagScan, TagScanResult,
        TagStore,
    },
};
use ghostrack_source_store::{Admission, Issuer, Limits, Reservation, Store, StoreError, read};
use nix::{
    errno::Errno,
    sys::{
        prctl::set_child_subreaper,
        signal::{Signal, killpg},
        wait::{WaitPidFlag, WaitStatus, waitpid},
    },
    unistd::Pid,
};
use serde::Deserialize;
use tokio::{
    io::{AsyncReadExt as _, AsyncWriteExt as _},
    net::{TcpListener, UnixListener},
    process::Command,
    sync::Semaphore,
    time::{Instant, MissedTickBehavior, sleep, timeout_at},
};
use uuid::Uuid;

const MAXIMUM_SOURCE: u64 = 1 << 30;

/// The programs the service runs and the `PATH` it gives them.
#[derive(Clone, Copy)]
struct Programs {
    git: &'static str,
    sh: &'static str,
    path: &'static str,
}

/// The node's: its system profile.
const NODE: Programs = Programs {
    git: paths::GIT,
    sh: paths::SH,
    path: paths::PATH,
};
const PREPARE: Duration = Duration::from_mins(5);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The node's UUID, as its registration names it; or `node_file`.
    #[serde(default)]
    pub node: Option<Uuid>,
    /// A file holding the node's UUID, written when the node is registered.
    #[serde(default)]
    pub node_file: Option<PathBuf>,
    pub listen: SocketAddr,
    pub control: PathBuf,
    pub root: PathBuf,
    pub storage: PathBuf,
    pub read_keys: Vec<PathBuf>,
    pub bytes: u64,
    pub entries: usize,
    pub workers: usize,
    pub readers: usize,
}

struct Service {
    node: Uuid,
    store: Store,
    storage: PathBuf,
    slots: Arc<Semaphore>,
    key_fingerprint: String,
    tags: Option<TagStore>,
    tag_slot: Arc<Semaphore>,
}

/// Serve verified sources publicly only through the owner's HTTPS proxy.
/// The private Unix socket handles bundle preparation and deletion.
///
/// # Errors
///
/// When the config, storage or listener cannot be opened.
pub async fn run(config: Config) -> anyhow::Result<()> {
    // Wait for Git helpers that are orphaned when a bundle is interrupted.
    set_child_subreaper(true)?;
    let node = node_id(config.node, config.node_file.as_deref()).await?;
    anyhow::ensure!(
        (1..=16).contains(&config.workers) && config.bytes >= MAXIMUM_SOURCE,
        "invalid CI source node limits"
    );
    let parent = config
        .control
        .parent()
        .ok_or_else(|| anyhow::anyhow!("control socket needs a directory"))?;
    let metadata = tokio::fs::metadata(parent).await?;
    anyhow::ensure!(
        metadata.uid() == 0 && metadata.permissions().mode().trailing_zeros() >= 6,
        "the control socket needs a private root-owned directory"
    );
    let mut keys = Vec::new();
    anyhow::ensure!(
        (1..=4).contains(&config.read_keys.len()),
        "expected one to four CI source key files"
    );
    for path in config.read_keys {
        let contents = tokio::fs::read_to_string(path).await?;
        for text in contents.lines() {
            anyhow::ensure!(keys.len() < 4, "expected at most four CI source read keys");
            keys.push(VerifyingKey::from_bytes(&decode_public_key(text.trim())?)?);
        }
    }
    let key_fingerprint =
        loaded_key_fingerprint(&mut keys.iter().map(VerifyingKey::to_bytes).collect::<Vec<_>>());

    let (store, tags) = open_stores(
        config.root,
        Limits {
            bytes: config.bytes,
            entries: config.entries,
            per_account: config.entries,
        },
    )
    .await?;
    let state = Arc::new(Service {
        node,
        store: store.clone(),
        storage: config.storage,
        slots: Arc::new(Semaphore::new(config.workers)),
        key_fingerprint,
        tags,
        tag_slot: Arc::new(Semaphore::new(1)),
    });
    let read = read::router(Issuer::RadicleCi, node, keys, store.clone(), config.readers)?.merge(
        Router::new()
            .route("/v1/source-capability", get(capability))
            .with_state(state.clone()),
    );
    let control = Router::new()
        .route("/capability", get(capability))
        .route("/prepare", post(prepare))
        .route("/tag-inventory/v1/capability", get(tag_capability))
        .route("/tag-inventory/v1/scan", post(tag_scan))
        .route("/tag-inventory/v1/page", post(tag_page))
        .route("/tag-inventory/v1/retire", post(tag_retire))
        .route("/status/{id}", get(status))
        .route("/remove/{id}", post(remove))
        .layer(DefaultBodyLimit::max(4096))
        .with_state(state);
    // Behind the HTTP proxy: its few ingress addresses are every peer.
    let limits = ghostrack_node_listener::Limits::behind_proxy(config.readers);
    let public = TcpListener::bind(config.listen).await?;
    let local = UnixListener::bind(&config.control)?;
    tokio::spawn(async move {
        let mut ticks = tokio::time::interval(Duration::from_secs(15));
        ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticks.tick().await;
            if let Err(error) = store.expire(Utc::now().timestamp(), 32).await {
                tracing::warn!(%error, "CI source expiry will retry");
            }
        }
    });
    let (_stop, stopped) = tokio::sync::watch::channel(false);
    tokio::select! {
        result = axum::serve(local, control) => result?,
        result = ghostrack_node_listener::serve_plain(
            "radicle-ci-source", public, limits, read, stopped,
        ) => result?,
    }
    Ok(())
}

/// The node's UUID: given in the config, or read from the file the
/// registration wrote.
async fn node_id(node: Option<Uuid>, file: Option<&Path>) -> anyhow::Result<Uuid> {
    match (node, file) {
        (Some(node), None) => Ok(node),
        (None, Some(file)) => {
            let text = tokio::fs::read_to_string(file).await?;
            Ok(Uuid::parse_str(text.trim())?)
        }
        _ => anyhow::bail!("the CI source node config needs one of node and node_file"),
    }
}

async fn capability(State(service): State<Arc<Service>>) -> Json<Capability> {
    Json(Capability {
        node: service.node,
        version: PROVISION_VERSION,
        key_fingerprint: service.key_fingerprint.clone(),
    })
}

async fn open_stores(root: PathBuf, limits: Limits) -> anyhow::Result<(Store, Option<TagStore>)> {
    // The bundle store recovers UUID-named directories. Keep the inventory
    // in a sibling directory so either store can recover independently.
    let tag_root = root.file_name().map(|name| {
        let mut sibling = name.to_os_string();
        sibling.push("-tags");
        root.with_file_name(sibling)
    });
    let store = Store::open(root, limits).await?;
    let tags = if let Some(path) = tag_root {
        match tokio::task::spawn_blocking(move || TagStore::open(path)).await? {
            Ok(tags) => Some(tags),
            Err(error) => {
                tracing::warn!(%error, "CI source tag inventory is unavailable");
                None
            }
        }
    } else {
        None
    };
    Ok((store, tags))
}

async fn tag_capability(State(service): State<Arc<Service>>) -> Result<Json<Uuid>, StatusCode> {
    service
        .tags
        .as_ref()
        .map(|_| Json(service.node))
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

async fn tag_scan(
    State(service): State<Arc<Service>>,
    Json(scan): Json<TagScan>,
) -> Result<Json<TagScanResult>, StatusCode> {
    let store = service
        .tags
        .clone()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let permit = Arc::clone(&service.tag_slot)
        .try_acquire_owned()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let result = tokio::time::timeout(Duration::from_secs(4), async {
        if scan.source.is_nil()
            || !valid_radicle_tag_prefix(&scan.repository, &scan.delegate, &scan.prefix)
        {
            return Err(StatusCode::BAD_REQUEST);
        }
        let identity = tag_identity(&scan).await?;
        if identity.visibility != "public" || !identity.delegates.contains(&scan.delegate) {
            return Ok(TagScanResult::Private);
        }
        let listed = list_tags(NODE, &service.storage, &scan).await;
        let tags = listed.map_err(|error| {
            tracing::debug!(%error, source = %scan.source, "Radicle tag inventory read failed");
            StatusCode::SERVICE_UNAVAILABLE
        })?;
        let current = tag_identity(&scan).await?;
        if current.visibility != "public" || !current.delegates.contains(&scan.delegate) {
            return Ok(TagScanResult::Private);
        }
        let result = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            store.observe(&scan, tags, Utc::now())
        })
        .await
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
        result.map_err(|error| {
            tracing::debug!(%error, "Radicle tag inventory could not be saved");
            StatusCode::SERVICE_UNAVAILABLE
        })
    })
    .await;
    result
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
        .map(Json)
}

async fn tag_identity(scan: &TagScan) -> Result<Document, StatusCode> {
    let argv = paths::rad_argv(&["inspect", &scan.repository, "--identity"]);
    tag_command(NODE.path, &argv, &[], 64 * 1024)
        .await
        .ok()
        .and_then(|answer| document(&answer))
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)
}

async fn tag_retire(
    State(service): State<Arc<Service>>,
    Json(inventory): Json<RetiredTags>,
) -> Result<Json<bool>, StatusCode> {
    let permit = Arc::clone(&service.tag_slot)
        .try_acquire_owned()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let store = service
        .tags
        .clone()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        store.retire(inventory)
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(true))
}

async fn tag_page(
    State(service): State<Arc<Service>>,
    Json(cursor): Json<TagCursor>,
) -> Result<Json<TagPage>, StatusCode> {
    let permit = Arc::clone(&service.tag_slot)
        .try_acquire_owned()
        .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    let store = service
        .tags
        .clone()
        .ok_or(StatusCode::SERVICE_UNAVAILABLE)?;
    let page = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        store.page(cursor)
    })
    .await
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?
    .map_err(|_| StatusCode::SERVICE_UNAVAILABLE)?;
    Ok(Json(page))
}

async fn list_tags(
    programs: Programs,
    storage: &Path,
    scan: &TagScan,
) -> anyhow::Result<BTreeMap<String, String>> {
    let repository = storage.join(rid_segment(&scan.repository));
    let git = [
        programs.git.to_owned(),
        "--git-dir".to_owned(),
        repository
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("invalid source directory"))?
            .to_owned(),
    ];
    let namespace = format!(
        "refs/namespaces/{}/refs/tags/",
        scan.delegate.trim_start_matches("did:key:")
    );
    let pattern = format!("{namespace}{}*", scan.prefix);
    let descendants = format!("{pattern}/**");
    let argv = git
        .iter()
        .cloned()
        .chain([
            "for-each-ref".into(),
            format!("--count={}", MAXIMUM_TAGS + 1),
            "--format=%(refname) %(objectname)".into(),
            "--".into(),
            pattern,
            descendants,
        ])
        .collect::<Vec<_>>();
    let listing = tag_command(programs.path, &argv, &[], LISTING_BYTES).await?;
    let mut refs = Vec::new();
    let mut requests = String::new();
    for line in listing.lines() {
        use std::fmt::Write as _;
        let (reference, oid) = line
            .split_once(' ')
            .ok_or_else(|| anyhow::anyhow!("invalid tag listing"))?;
        let Some(name) = reference
            .strip_prefix(&namespace)
            .filter(|name| name.starts_with(&scan.prefix))
        else {
            continue;
        };
        anyhow::ensure!(
            radicle_branch_name(name) && ghostrack_client_api::flake_ref::is_commit(oid),
            "invalid Radicle tag"
        );
        refs.push(name);
        // Peel fully so Git distinguishes a non-commit from a missing object.
        writeln!(requests, "{oid}^{{}}")?;
        anyhow::ensure!(
            refs.len() <= MAXIMUM_TAGS,
            "Radicle tag inventory exceeded its limit"
        );
    }
    let argv = git
        .into_iter()
        .chain([
            "cat-file".into(),
            "--batch-check=%(objectname) %(objecttype)".into(),
        ])
        .collect::<Vec<_>>();
    let peeled = tag_command(programs.path, &argv, requests.as_bytes(), LISTING_BYTES).await?;
    anyhow::ensure!(
        peeled.lines().count() == refs.len(),
        "incomplete Radicle tag listing"
    );
    let mut tags = BTreeMap::new();
    for (name, object) in refs.into_iter().zip(peeled.lines()) {
        let (oid, kind) = object
            .split_once(' ')
            .ok_or_else(|| anyhow::anyhow!("invalid peeled Radicle tag"))?;
        anyhow::ensure!(
            ghostrack_client_api::flake_ref::is_commit(oid)
                && matches!(kind, "commit" | "tree" | "blob"),
            "missing or invalid Radicle tag object"
        );
        if kind == "commit" {
            anyhow::ensure!(
                tags.insert(name.to_owned(), oid.to_owned()).is_none(),
                "duplicate peeled Radicle tag"
            );
        }
    }
    Ok(tags)
}

async fn tag_command(
    path: &str,
    argv: &[String],
    input: &[u8],
    limit: usize,
) -> anyhow::Result<String> {
    let mut child = Command::new(&argv[0])
        .args(&argv[1..])
        .current_dir("/")
        .env_clear()
        .env("PATH", path)
        .env("LC_ALL", "C")
        .env("GIT_NO_LAZY_FETCH", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .process_group(0)
        .spawn()?;
    let mut group = ProcessGroup {
        id: Pid::from_raw(i32::try_from(
            child
                .id()
                .ok_or_else(|| anyhow::anyhow!("tag reader did not start"))?,
        )?),
        drained: false,
    };
    let mut stdin = child
        .stdin
        .take()
        .ok_or_else(|| anyhow::anyhow!("tag reader input unavailable"))?;
    let stdout = child
        .stdout
        .take()
        .ok_or_else(|| anyhow::anyhow!("tag reader output unavailable"))?;
    let mut output = Vec::new();
    let mut bounded = stdout.take((limit + 1) as u64);
    let (status, (), output) = tokio::try_join!(
        child.wait(),
        async move { stdin.write_all(input).await },
        async move {
            bounded.read_to_end(&mut output).await?;
            Ok::<_, io::Error>(output)
        },
    )?;
    group.drained = true;
    anyhow::ensure!(
        status.success() && output.len() <= limit,
        "tag reader failed or exceeded its output limit"
    );
    Ok(String::from_utf8(output)?)
}

async fn prepare(State(service): State<Arc<Service>>, Json(request): Json<Bundle>) -> Response {
    match admitted(service, request).await {
        Ok(prepared) => Json(prepared).into_response(),
        Err(status) => status.into_response(),
    }
}

async fn admitted(service: Arc<Service>, request: Bundle) -> Result<Prepared, StatusCode> {
    let now = Utc::now().timestamp();
    if request.node != service.node
        || request.expires <= now
        || request.expires > now + 15 * 60 * 60
        || parse_radicle_rid(&request.rid).is_none_or(|parsed| parsed != request.rid)
        || request.commit.len() != 40
        || !request.commit.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(StatusCode::BAD_REQUEST);
    }
    let Ok(slot) = Arc::clone(&service.slots).try_acquire_owned() else {
        return Ok(Prepared::Pending);
    };
    let reservation = Reservation {
        id: request.id,
        account: request.account,
        maximum_bytes: MAXIMUM_SOURCE,
        accepted_at: now,
        expires_at: request.expires,
        declared: None,
    };
    let source = match service.store.reserve(reservation, now).await {
        Ok(Admission::Ready(stored)) => return Ok(Prepared::Ready(stored.object)),
        Ok(Admission::Write(writer)) => writer,
        Err(StoreError::Busy) => return Ok(Prepared::Pending),
        Err(_) => return Err(StatusCode::SERVICE_UNAVAILABLE),
    };
    let scratch = source.directory().join("git");
    let rejected = source.directory().join("rejected");
    if tokio::fs::try_exists(&rejected).await.unwrap_or(false) {
        return Ok(Prepared::Rejected);
    }
    let accepted_for =
        Duration::from_secs(u64::try_from(request.expires - now).unwrap_or_default());
    tokio::spawn(async move {
        let _slot = slot;
        let deadline = Instant::now() + PREPARE.min(accepted_for);
        if let Err(error) =
            run_bundle(NODE, &service.storage, &scratch, &request, source, deadline).await
        {
            if let Err(write_error) = tokio::fs::File::create(&rejected).await {
                tracing::warn!(%write_error, run = %request.id, "could not persist CI source rejection");
            }
            tracing::warn!(run = %request.id, %error, "CI source bundle was not prepared");
        }
    });
    Ok(Prepared::Pending)
}

async fn run_bundle(
    programs: Programs,
    storage: &Path,
    scratch: &Path,
    request: &Bundle,
    writer: ghostrack_source_store::Writer,
    deadline: Instant,
) -> anyhow::Result<()> {
    // Recover an interrupted generator before reusing its reservation.
    match tokio::fs::remove_dir_all(scratch).await {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    // Borrow the repository's object database in an empty bare repository.
    // Git writes only to stdout; the store counts and hashes every chunk.
    let rid = rid_segment(&request.rid);
    let repository = storage.join(rid);
    let mut command = Command::new(programs.sh);
    command
        .arg("-ec")
        .arg(
            r#"
tmp=$3
# The store removes this bounded path even if the node lost power.
git init --quiet --bare "$tmp"
printf '%s/objects\n' "$1" >"$tmp/objects/info/alternates"
git -C "$tmp" update-ref refs/heads/ci "$2"
exec git -C "$tmp" -c pack.threads=1 -c pack.windowMemory=64m bundle create --quiet - refs/heads/ci
"#,
        )
        .arg("sh")
        .arg(repository)
        .arg(&request.commit)
        .arg(scratch);
    let staged = stage_bundle(command, writer, deadline).await?;
    tokio::fs::remove_dir_all(scratch).await?;
    staged.commit(Utc::now().timestamp()).await?;
    Ok(())
}

struct ProcessGroup {
    id: Pid,
    drained: bool,
}

impl ProcessGroup {
    async fn drain(&mut self, child: &mut tokio::process::Child) -> anyhow::Result<()> {
        match killpg(self.id, Signal::SIGKILL) {
            Ok(()) | Err(Errno::ESRCH) => {}
            Err(error) => return Err(error.into()),
        }
        child.wait().await?;
        loop {
            // Tokio owns the leader. After it is reaped, collect its
            // reparented children, including ones that closed stdout.
            match waitpid(Pid::from_raw(-self.id.as_raw()), Some(WaitPidFlag::WNOHANG)) {
                Ok(WaitStatus::Exited(..) | WaitStatus::Signaled(..)) | Err(Errno::EINTR) => {
                    continue;
                }
                Err(Errno::ECHILD) => match killpg(self.id, None) {
                    Err(Errno::ESRCH) => {
                        self.drained = true;
                        return Ok(());
                    }
                    answer => answer?,
                },
                Ok(_) => (),
                Err(error) => return Err(error.into()),
            }
            // Retain the admission slot even if the kernel delays exit.
            sleep(Duration::from_millis(20)).await;
        }
    }
}

impl Drop for ProcessGroup {
    fn drop(&mut self) {
        if !self.drained {
            let _ = killpg(self.id, Signal::SIGKILL);
        }
    }
}

async fn stage_bundle(
    mut command: Command,
    writer: ghostrack_source_store::Writer,
    deadline: Instant,
) -> anyhow::Result<ghostrack_source_store::Staged> {
    anyhow::ensure!(Instant::now() < deadline, "bundle deadline expired");
    let mut child = command
        .process_group(0)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null())
        .kill_on_drop(true)
        .spawn()?;
    let id = child.id().ok_or_else(|| anyhow::anyhow!("no Git child"))?;
    let mut group = ProcessGroup {
        id: Pid::from_raw(i32::try_from(id)?),
        drained: false,
    };
    let result = timeout_at(deadline, async {
        let stdout = child
            .stdout
            .take()
            .ok_or_else(|| anyhow::anyhow!("no Git output"))?;
        let staged = writer.stage(stdout).await?;
        anyhow::ensure!(
            child.wait().await?.success(),
            "Git could not bundle the commit"
        );
        Ok(staged)
    })
    .await;
    group.drain(&mut child).await?;
    result.map_err(|_| io::Error::new(io::ErrorKind::TimedOut, "bundle deadline expired"))?
}

async fn status(
    State(service): State<Arc<Service>>,
    RoutePath(id): RoutePath<Uuid>,
) -> Json<Prepared> {
    Json(
        service
            .store
            .stored(id, Utc::now().timestamp())
            .map_or(Prepared::Pending, |saved| Prepared::Ready(saved.object)),
    )
}

async fn remove(State(service): State<Arc<Service>>, RoutePath(id): RoutePath<Uuid>) -> StatusCode {
    match service.store.remove(id).await {
        Ok(true) => StatusCode::NO_CONTENT,
        Ok(false) => StatusCode::CONFLICT,
        Err(_) => StatusCode::SERVICE_UNAVAILABLE,
    }
}

#[cfg(test)]
mod tests {
    use sha2::{Digest as _, Sha256};

    use super::*;

    /// The test host's programs, where the node's system profile is not.
    const HOST: Programs = Programs {
        git: "/usr/bin/git",
        sh: "/bin/sh",
        path: "/usr/bin:/bin",
    };

    #[tokio::test]
    async fn source_node_reopens_bundle_and_tag_state_independently() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let root = directory.path().join("source-store");
        let limits = Limits {
            bytes: MAXIMUM_SOURCE,
            entries: 1,
            per_account: 1,
        };
        let (store, tags) = open_stores(root.clone(), limits).await?;
        let tags = tags.expect("tag store");
        let scan = TagScan {
            source: Uuid::now_v7(),
            expected_epoch: None,
            expected_high: 0,
            prefix: "v".into(),
            repository: String::new(),
            delegate: String::new(),
        };
        let TagScanResult::Complete { epoch, high, .. } =
            tags.observe(&scan, [("v1".into(), "1".repeat(40))].into(), Utc::now())?
        else {
            anyhow::bail!("expected a complete baseline");
        };
        drop((store, tags));
        let (_, reopened) = open_stores(root, limits).await?;
        let tags = reopened.expect("reopened tag store");
        let cursor = TagCursor {
            source: scan.source,
            epoch,
            after: 0,
            through: high,
        };
        assert!(matches!(tags.page(cursor)?, TagPage::Found(revisions) if revisions.len() == 1));
        assert!(
            tags.page(TagCursor {
                through: high + 1,
                ..cursor
            })
            .is_err()
        );
        let scan = TagScan {
            expected_epoch: Some(epoch),
            expected_high: high + 1,
            ..scan
        };
        assert!(
            tags.observe(&scan, [("v2".into(), "2".repeat(40))].into(), Utc::now())
                .is_err()
        );
        let exact_root = directory.path().join("bundles-only");
        std::fs::write(directory.path().join("bundles-only-tags"), b"unavailable")?;
        let (_, unavailable) = open_stores(exact_root, limits).await?;
        assert!(unavailable.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn the_node_id_comes_from_the_config_or_its_file() -> anyhow::Result<()> {
        let directory = tempfile::tempdir()?;
        let node = Uuid::now_v7();
        let file = directory.path().join("node-id");
        std::fs::write(&file, format!("{node}\n"))?;
        assert_eq!(node_id(Some(node), None).await?, node);
        assert_eq!(node_id(None, Some(&file)).await?, node);
        assert!(node_id(Some(node), Some(&file)).await.is_err());
        assert!(node_id(None, None).await.is_err());
        assert!(
            node_id(None, Some(&directory.path().join("missing")))
                .await
                .is_err()
        );
        let example = include_str!("../ci-source.toml.example");
        let parsed: Config = toml::from_str(example)?;
        // The store refuses any file in its root, so the node's file is
        // outside it.
        let node_file = parsed.node_file.expect("node_file in the example");
        assert!(parsed.node.is_none() && !node_file.starts_with(&parsed.root));
        assert_eq!(node_file, Path::new(paths::NODE_ID));
        assert_eq!(parsed.read_keys, [Path::new(paths::READ_KEYS)]);
        assert_eq!(parsed.control, Path::new(paths::CONTROL));
        assert_eq!(parsed.storage, Path::new(paths::STORAGE));
        // The commented alternative names the UUID itself.
        let with_node: Config = toml::from_str(
            &example
                .replace("\nnode_file = ", "\n# node_file = ")
                .replace("# node = ", "node = "),
        )?;
        assert!(with_node.node.is_some() && with_node.node_file.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn tag_identity_runner_gives_its_programs_the_system_profile() -> anyhow::Result<()> {
        // runuser is found on this PATH on the node (the module installs
        // util-linux); here the shell is named by its path.
        let path = tag_command(
            NODE.path,
            &["/bin/sh".into(), "-c".into(), "printf %s \"$PATH\"".into()],
            &[],
            1024,
        )
        .await?;
        assert_eq!(path, paths::PATH);
        Ok(())
    }

    #[tokio::test]
    async fn full_generator_capacity_reports_pending_without_reserving_bytes() -> anyhow::Result<()>
    {
        let root = tempfile::tempdir()?;
        let store = Store::open(
            root.path().into(),
            Limits {
                bytes: MAXIMUM_SOURCE,
                entries: 1,
                per_account: 1,
            },
        )
        .await?;
        let service = Arc::new(Service {
            node: Uuid::now_v7(),
            store,
            storage: root.path().to_owned(),
            slots: Arc::new(Semaphore::new(1)),
            key_fingerprint: String::new(),
            tags: None,
            tag_slot: Arc::new(Semaphore::new(1)),
        });
        let _slot = service.slots.try_acquire()?;
        let id = Uuid::now_v7();
        let now = Utc::now().timestamp();
        let bundle = Bundle {
            id,
            node: service.node,
            account: Uuid::now_v7(),
            rid: "rad:z3PWbzRz9HsiXdhELm9rydBY4cYeK".into(),
            commit: "0".repeat(40),
            expires: now + 60,
        };
        let answer = admitted(service.clone(), bundle).await.unwrap();
        assert!(matches!(answer, Prepared::Pending));
        assert!(!root.path().join(id.to_string()).exists());
        Ok(())
    }

    #[tokio::test]
    async fn bundle_failures_reap_helpers_that_closed_stdout() -> anyhow::Result<()> {
        set_child_subreaper(true)?;
        let root = tempfile::tempdir()?;
        let store = Store::open(
            root.path().join("sources"),
            Limits {
                bytes: 2,
                entries: 2,
                per_account: 1,
            },
        )
        .await?;
        let pid_file = root.path().join("helper");
        for program in ["sleep 300", "printf 123"] {
            let mut command = Command::new("/bin/sh");
            command
                .arg("-ec")
                .arg("sleep 300 >/dev/null 2>&1 & printf '%s' \"$!\" >\"$1\"; eval \"$2\"")
                .arg("sh")
                .arg(&pid_file)
                .arg(program);
            let now = Utc::now().timestamp();
            let reservation = Reservation {
                id: Uuid::now_v7(),
                account: Uuid::now_v7(),
                maximum_bytes: 1,
                declared: None,
                accepted_at: now,
                expires_at: now + 60,
            };
            let Admission::Write(writer) = store.reserve(reservation, now).await? else {
                panic!("expected new source reservation")
            };
            let deadline = Instant::now() + Duration::from_millis(300);
            let result = tokio::time::timeout(
                Duration::from_secs(5),
                stage_bundle(command, writer, deadline),
            )
            .await?;
            let error = result
                .err()
                .expect("the generator timed out or exceeded quota");
            if program.starts_with("sleep") {
                assert_eq!(
                    error.downcast_ref::<io::Error>().unwrap().kind(),
                    io::ErrorKind::TimedOut
                );
            } else {
                assert!(matches!(
                    error.downcast_ref::<StoreError>(),
                    Some(StoreError::Mismatch)
                ));
            }
            let helper = tokio::fs::read_to_string(&pid_file).await?.parse::<i32>()?;
            assert_eq!(
                nix::sys::signal::kill(Pid::from_raw(helper), None),
                Err(Errno::ESRCH)
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn git_bundle_is_stored_under_the_committed_length_and_digest() {
        let fixture = tempfile::tempdir().unwrap();
        let rid = format!("rad:z{}", "1".repeat(25));
        let storage = fixture.path().join("storage");
        let repository = storage.join(rid_segment(&rid));
        std::fs::create_dir(&storage).unwrap();
        let git = |args: &[&str]| {
            let result = std::process::Command::new("git")
                .args(args)
                .output()
                .unwrap();
            assert!(
                result.status.success(),
                "{}",
                String::from_utf8_lossy(&result.stderr)
            );
            String::from_utf8(result.stdout).unwrap().trim().to_owned()
        };
        git(&["init", "--quiet", "--bare", repository.to_str().unwrap()]);
        let repo = repository.to_str().unwrap();
        let tree = git(&["-C", repo, "mktree"]);
        let commit = git(&[
            "-C",
            repo,
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.test",
            "commit-tree",
            &tree,
            "-m",
            "CI source",
        ]);
        let annotated = git(&[
            "-C",
            repo,
            "-c",
            "user.name=Fixture",
            "-c",
            "user.email=fixture@example.test",
            "tag",
            "-a",
            "fixture",
            "-m",
            "release",
            &commit,
        ]);
        assert!(annotated.is_empty());
        let object = git(&["-C", repo, "rev-parse", "refs/tags/fixture"]);
        for (radicle_ref, revision) in [
            ("refs/namespaces/zdelegate/refs/tags/v1.0", commit.as_str()),
            (
                "refs/namespaces/zdelegate/refs/tags/v1/rc/2",
                object.as_str(),
            ),
            ("refs/namespaces/zdelegate/refs/tags/other", commit.as_str()),
            ("refs/namespaces/zother/refs/tags/v1.3", commit.as_str()),
            ("refs/namespaces/zdelegate/refs/tags/v1.tree", tree.as_str()),
        ] {
            git(&["-C", repo, "update-ref", radicle_ref, revision]);
        }
        let scan = TagScan {
            source: Uuid::now_v7(),
            expected_epoch: None,
            expected_high: 0,
            prefix: "v1".into(),
            repository: rid.clone(),
            delegate: "did:key:zdelegate".into(),
        };
        let tags = list_tags(HOST, &storage, &scan).await.unwrap();
        assert_eq!(
            tags,
            BTreeMap::from([
                ("v1.0".into(), commit.clone()),
                ("v1/rc/2".into(), commit.clone())
            ])
        );
        std::fs::write(
            repository.join("refs/namespaces/zdelegate/refs/tags/v1.missing"),
            format!("{}\n", "f".repeat(40)),
        )
        .unwrap();
        assert!(list_tags(HOST, &storage, &scan).await.is_err());
        let now = Utc::now().timestamp();
        let id = Uuid::now_v7();
        let node = Uuid::now_v7();
        let account = Uuid::now_v7();
        let expires = now + 60;
        let root = fixture.path().join("sources");
        let store = Store::open(
            root,
            Limits {
                bytes: MAXIMUM_SOURCE,
                entries: 1,
                per_account: 1,
            },
        )
        .await
        .unwrap();
        let Admission::Write(writer) = store
            .reserve(
                Reservation {
                    id,
                    account,
                    maximum_bytes: MAXIMUM_SOURCE,
                    accepted_at: now,
                    expires_at: expires,
                    declared: None,
                },
                now,
            )
            .await
            .unwrap()
        else {
            panic!("a new source can be staged")
        };
        let scratch = writer.directory().join("git");
        // Simulate an interrupted first attempt that left a Git ref lock.
        let locks = scratch.join("refs/heads");
        std::fs::create_dir_all(&locks).unwrap();
        std::fs::write(locks.join("ci.lock"), b"interrupted").unwrap();
        run_bundle(
            HOST,
            &storage,
            &scratch,
            &Bundle {
                id,
                node,
                account,
                rid,
                commit: commit.clone(),
                expires,
            },
            writer,
            Instant::now() + PREPARE,
        )
        .await
        .unwrap();
        let saved = store.stored(id, now).unwrap();
        let mut data = Vec::new();
        let mut reader = store.reader(saved.object, now).await.unwrap();
        while let Some(chunk) = reader.next().await.unwrap() {
            data.extend(chunk);
        }
        let bundle = fixture.path().join("source.bundle");
        std::fs::write(&bundle, &data).unwrap();
        let heads = git(&["bundle", "list-heads", bundle.to_str().unwrap()]);
        assert_eq!(heads, format!("{commit} refs/heads/ci"));
        assert_eq!(data.len() as u64, saved.object.bytes);
        let digest: [u8; 32] = Sha256::digest(&data).into();
        assert_eq!(digest, saved.object.sha256);
        assert!(!scratch.exists());
    }
}
