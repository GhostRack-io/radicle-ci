//! The adapter script under `sh`, from its source file, with a spool of its
//! own.
use std::{
    io::Write as _,
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

const SUCCESS: &str = r#"{"response":"finished","result":"success"}"#;
const FAILURE: &str = r#"{"response":"finished","result":"failure"}"#;
const WAITING: &str = r#"{"response":"waiting"}"#;
const REQUEST: &[u8] = b"{\"request\":\"trigger\",\"version\":1}\n";

/// The shells the script runs under here: `sh`, and the others there are.
fn shells() -> Vec<&'static str> {
    ["sh", "dash", "bash"]
        .into_iter()
        .filter(|shell| Command::new(shell).args(["-c", ":"]).status().is_ok())
        .collect()
}

fn script() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("ghostrack-ci-adapter")
}

fn spool() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    for directory in ["requests", "results", "bin"] {
        std::fs::create_dir(root.path().join(directory)).unwrap();
    }
    root
}

fn adapter(root: &Path, timeout: &str) -> Command {
    adapter_under("sh", root, timeout)
}

fn adapter_under(shell: &str, root: &Path, timeout: &str) -> Command {
    let mut command = Command::new(shell);
    command
        .arg(script())
        .env("GHOSTRACK_CI_SPOOL", root)
        .env("GHOSTRACK_CI_TIMEOUT", timeout)
        .env("GHOSTRACK_CI_POLL", "1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped());
    command
}

fn requested(root: &Path) -> String {
    for _ in 0..100 {
        let found = std::fs::read_dir(root.join("requests"))
            .unwrap()
            .filter_map(Result::ok)
            .map(|entry| entry.file_name().to_string_lossy().into_owned())
            .find(|name| {
                Path::new(name)
                    .extension()
                    .is_some_and(|extension| extension == "json")
            });
        if let Some(name) = found {
            return name.trim_end_matches(".json").to_owned();
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    panic!("the request is not spooled");
}

/// The spooled request, then `triggered` and the result's line together, and
/// exit 0; with no result in time, `failure`.
#[test]
fn the_adapter_answers_triggered_with_its_result_and_exits_0() {
    for shell in shells() {
        answers_with_its_result(shell);
    }
}

fn answers_with_its_result(shell: &str) {
    let root = spool();
    let run = |timeout: &str, answer: Option<&str>| {
        let mut child = adapter_under(shell, root.path(), timeout).spawn().unwrap();
        child.stdin.take().unwrap().write_all(REQUEST).unwrap();
        let id = requested(root.path());
        assert_eq!(
            std::fs::read_to_string(root.path().join(format!("requests/{id}.json"))).unwrap(),
            "{\"request\":\"trigger\",\"version\":1}\n"
        );
        if let Some(answer) = answer {
            std::fs::write(
                root.path().join(format!("results/{id}.json")),
                format!("{answer}\n"),
            )
            .unwrap();
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(lines.len(), 2, "{stdout}");
        // This request names no repository: the account's page.
        assert_eq!(
            lines[0],
            format!(
                "{{\"response\":\"triggered\",\"run_id\":{{\"id\":\"{id}\"}},\"info_url\":\"https://ghostrack.io/apps/radicle_ci/runs/{id}\"}}"
            )
        );
        // Both files are gone.
        assert!(!root.path().join(format!("requests/{id}.json")).exists());
        assert!(!root.path().join(format!("results/{id}.json")).exists());
        lines[1].to_owned()
    };
    assert_eq!(run("30", Some(SUCCESS)), SUCCESS);
    assert_eq!(run("30", Some(FAILURE)), FAILURE);
    // Anything else the file says is a failure.
    assert_eq!(
        run(
            "30",
            Some(r#"{"response":"finished","result":"success","x":1}"#)
        ),
        FAILURE
    );
    // No result in time: failure.
    assert_eq!(run("1", None), FAILURE);
}

/// It prints nothing while the run goes on: the broker would write a run
/// that has started to the job on Radicle.
#[test]
fn the_adapter_says_nothing_before_the_result() {
    use std::io::Read as _;

    let root = spool();
    let mut child = adapter(root.path(), "30").spawn().unwrap();
    child.stdin.take().unwrap().write_all(REQUEST).unwrap();
    let id = requested(root.path());
    let mut stdout = child.stdout.take().unwrap();
    let (first, read) = std::sync::mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut byte = [0; 1];
        stdout.read_exact(&mut byte).unwrap();
        first.send(()).unwrap();
        let mut rest = String::from(char::from(byte[0]));
        stdout.read_to_string(&mut rest).unwrap();
        rest
    });
    assert!(read.recv_timeout(Duration::from_millis(2500)).is_err());
    std::fs::write(
        root.path().join(format!("results/{id}.json")),
        format!("{SUCCESS}\n"),
    )
    .unwrap();
    let stdout = reader.join().unwrap();
    assert_eq!(stdout.lines().count(), 2, "{stdout}");
    assert_eq!(stdout.lines().last(), Some(SUCCESS));
    assert!(child.wait().unwrap().success());
}

/// A patch that waits for a delegate says nothing at all, and leaves no file.
#[test]
fn the_adapter_says_nothing_for_a_waiting_patch() {
    for shell in shells() {
        let root = spool();
        let mut child = adapter_under(shell, root.path(), "30").spawn().unwrap();
        child.stdin.take().unwrap().write_all(REQUEST).unwrap();
        let id = requested(root.path());
        std::fs::write(
            root.path().join(format!("results/{id}.json")),
            format!("{WAITING}\n"),
        )
        .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        assert_eq!(output.stdout, b"", "{shell}");
        for directory in ["requests", "results"] {
            let left = std::fs::read_dir(root.path().join(directory)).unwrap();
            assert_eq!(left.count(), 0, "{directory}");
        }
    }
}

/// A request that cannot be spooled is a failed run, at once.
#[test]
fn the_adapter_fails_a_request_it_cannot_spool() {
    for shell in shells() {
        let root = spool();
        std::fs::remove_dir(root.path().join("requests")).unwrap();
        let mut child = adapter_under(shell, root.path(), "30").spawn().unwrap();
        child.stdin.take().unwrap().write_all(REQUEST).unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let stdout = String::from_utf8(output.stdout).unwrap();
        let lines: Vec<&str> = stdout.lines().collect();
        assert_eq!(lines.len(), 2, "{stdout}");
        assert!(
            lines[0].starts_with(r#"{"response":"triggered","#),
            "{stdout}"
        );
        assert_eq!(lines[1], FAILURE);
    }
}

/// The wait is the kernel clock's, not its sleeps': a sleep that runs three
/// times longer than asked does not stretch it.
#[test]
fn the_adapter_times_out_by_the_clock_not_by_its_sleeps() {
    let root = spool();
    // `sleep N` that sleeps 3 N seconds.
    let slow = root.path().join("bin/sleep");
    std::fs::write(
        &slow,
        "#!/bin/sh\nPATH=/usr/bin:/bin\nexport PATH\nexec sleep $(($1 * 3))\n",
    )
    .unwrap();
    std::fs::set_permissions(&slow, std::os::unix::fs::PermissionsExt::from_mode(0o755)).unwrap();
    let started = Instant::now();
    let mut child = adapter(root.path(), "3")
        .env(
            "PATH",
            format!("{}:/usr/bin:/bin", root.path().join("bin").display()),
        )
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(REQUEST).unwrap();
    let output = child.wait_with_output().unwrap();
    let elapsed = started.elapsed();
    assert!(output.status.success());
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert_eq!(stdout.lines().last(), Some(FAILURE));
    // By its sleeps it would wait 3 sleeps of 3 s: 9 s.
    assert!(elapsed < Duration::from_secs(7), "{elapsed:?}");
}

/// The `triggered` line links the run's page for the job on Radicle: the
/// public page when the request says its repository is public, the account's
/// page for a private one and for a request it cannot read. (Needs `jq`.)
#[test]
fn the_adapter_links_the_public_page_only_for_a_public_repository() {
    let root = spool();
    let first_line = |request: &str, bases: Option<(&str, &str)>| {
        let mut command = adapter(root.path(), "1");
        if let Some((public, account)) = bases {
            command
                .env("GHOSTRACK_CI_PUBLIC_RUNS", public)
                .env("GHOSTRACK_CI_ACCOUNT_RUNS", account);
        }
        let mut child = command.spawn().unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(format!("{request}\n").as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success());
        let line = String::from_utf8(output.stdout)
            .unwrap()
            .lines()
            .next()
            .unwrap()
            .to_owned();
        let value: serde_json::Value = serde_json::from_str(&line).unwrap();
        assert_eq!(value["response"], "triggered");
        let id = value["run_id"]["id"].as_str().unwrap().to_owned();
        (id, value["info_url"].as_str().unwrap().to_owned())
    };
    for (request, public) in [
        (
            r#"{"request":"trigger","repository":{"private":false}}"#,
            true,
        ),
        (
            r#"{"request":"trigger","repository":{"private":true}}"#,
            false,
        ),
        (r#"{"request":"trigger","repository":{}}"#, false),
        (
            r#"{"request":"trigger","repository":{"private":"false"}}"#,
            false,
        ),
        ("not json", false),
    ] {
        let (id, info_url) = first_line(request, None);
        let expected = if public {
            format!("https://ci.radicle.ghostrack.io/runs/{id}")
        } else {
            format!("https://ghostrack.io/apps/radicle_ci/runs/{id}")
        };
        assert_eq!(info_url, expected, "{request}");
    }
    // The broker's configuration can move both pages.
    let bases = Some(("https://ci.example.test/runs", "https://example.test/runs"));
    let (id, info_url) = first_line(
        r#"{"request":"trigger","repository":{"private":false}}"#,
        bases,
    );
    assert_eq!(info_url, format!("https://ci.example.test/runs/{id}"));
    let (id, info_url) = first_line("not json", bases);
    assert_eq!(info_url, format!("https://example.test/runs/{id}"));
}

/// A request line longer than the limit is cut to it.
#[test]
fn the_adapter_keeps_at_most_the_request_limit() {
    let root = spool();
    let mut child = adapter(root.path(), "30")
        .env("GHOSTRACK_CI_REQUEST_BYTES", "8")
        .spawn()
        .unwrap();
    child
        .stdin
        .take()
        .unwrap()
        .write_all(b"0123456789abcdef\n")
        .unwrap();
    let id = requested(root.path());
    assert_eq!(
        std::fs::read_to_string(root.path().join(format!("requests/{id}.json"))).unwrap(),
        "01234567\n"
    );
    std::fs::write(
        root.path().join(format!("results/{id}.json")),
        format!("{SUCCESS}\n"),
    )
    .unwrap();
    let output = child.wait_with_output().unwrap();
    assert!(output.status.success());
}

/// Without its environment the adapter uses the spool the CI node's module
/// keeps in RAM, and the app's timings and pages.
#[test]
fn the_adapter_defaults_are_the_ci_nodes() {
    let script = std::fs::read_to_string(script()).unwrap();
    for default in [
        "spool=${GHOSTRACK_CI_SPOOL:-/run/ghostrack-ci}\n",
        "timeout=${GHOSTRACK_CI_TIMEOUT:-52200}\n",
        "poll=${GHOSTRACK_CI_POLL:-2}\n",
        "request_bytes=${GHOSTRACK_CI_REQUEST_BYTES:-1048576}\n",
        "public_runs=${GHOSTRACK_CI_PUBLIC_RUNS:-https://ci.radicle.ghostrack.io/runs}\n",
        "account_runs=${GHOSTRACK_CI_ACCOUNT_RUNS:-https://ghostrack.io/apps/radicle_ci/runs}\n",
    ] {
        assert!(script.contains(default), "{default}");
    }
}
