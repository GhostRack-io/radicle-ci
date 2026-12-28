//! Where the CI node keeps its programs and files: the one table the app,
//! the node's NixOS module (`nix/ci-node.nix`) and the source service take
//! their paths from.

/// A program of the node's system profile.
macro_rules! program {
    ($name:literal) => {
        concat!("/run/current-system/sw/bin/", $name)
    };
}

/// The system profile's programs, and the one `PATH` the broker gives its
/// adapters and the source service gives the programs it runs.
pub const PATH: &str = "/run/current-system/sw/bin";

/// Radicle's command line, and the tools for its artifacts and its jobs.
pub const RAD: &str = program!("rad");
pub const RAD_ARTIFACT: &str = program!("rad-artifact");
/// Nodes at an older revision of this configuration do not have it.
pub const RAD_JOB: &str = program!("rad-job");
/// The CI broker and its tool.
pub const CIB: &str = program!("cib");
pub const CIBTOOL: &str = program!("cibtool");
/// The adapter the broker runs once per event: the plain script, so that
/// `pgrep -f` finds a running one by this path.
pub const ADAPTER: &str = program!("ghostrack-ci-adapter");
/// Git, and the shells scripts run under.
pub const GIT: &str = program!("git");
pub const BASH: &str = program!("bash");
pub const SH: &str = program!("sh");

/// The `radicle` user's home and Radicle's directory under it.
pub const HOME: &str = "/home/radicle";
pub const RAD_HOME: &str = "/home/radicle/.radicle";
/// Radicle's storage: a directory per repository, named by its RID's `z…`.
pub const STORAGE: &str = "/home/radicle/.radicle/storage";

/// The node's provision version, from `VERSION`.
pub const VERSION_FILE: &str = "/etc/ghostrack-radicle-ci/version";

/// The node's registered UUID, which the app writes and the source service
/// answers with.
pub const NODE_ID: &str = "/var/lib/ghostrack-ci-source/node-id";
/// The source service's read keys, one or two, which the app writes.
pub const READ_KEYS: &str = "/var/lib/ghostrack-ci-source/read-keys";
/// The source service's control socket.
pub const CONTROL: &str = "/run/ghostrack-ci-source/control.sock";

/// The spool between the adapter and the app: a request per run in
/// `requests/` and its result in `results/`, all owned by `radicle`, mode
/// 0700. It is in RAM: a reboot ends every adapter anyway.
pub const SPOOL: &str = "/run/ghostrack-ci";
pub const REQUESTS: &str = "/run/ghostrack-ci/requests";
pub const RESULTS: &str = "/run/ghostrack-ci/results";

/// The variable in each of the node's units' environment that stamps the
/// unit's settings (a hash of all the module defines it with). A switch
/// restarts none of the units: the app restarts one whose running process
/// carries another stamp than the unit names now, or another program.
pub const UNIT_STAMP: &str = "GHOSTRACK_CI_UNIT";

/// `rad` with `args`, as the `radicle` user.
#[must_use]
pub fn rad_argv(args: &[&str]) -> Vec<String> {
    [
        "runuser",
        "-u",
        "radicle",
        "--",
        "env",
        &format!("HOME={HOME}"),
        &format!("RAD_HOME={RAD_HOME}"),
        RAD,
    ]
    .iter()
    .map(|arg| (*arg).to_owned())
    .chain(args.iter().map(|arg| (*arg).to_owned()))
    .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rad_runs_as_the_radicle_user() {
        assert_eq!(
            rad_argv(&["self", "--did"]),
            [
                "runuser",
                "-u",
                "radicle",
                "--",
                "env",
                "HOME=/home/radicle",
                "RAD_HOME=/home/radicle/.radicle",
                "/run/current-system/sw/bin/rad",
                "self",
                "--did"
            ]
        );
    }

    #[test]
    fn the_files_hang_together() {
        for program in [
            RAD,
            RAD_ARTIFACT,
            RAD_JOB,
            CIB,
            CIBTOOL,
            ADAPTER,
            GIT,
            BASH,
            SH,
        ] {
            assert!(program.starts_with(&format!("{PATH}/")), "{program}");
        }
        assert_eq!(RAD_HOME, format!("{HOME}/.radicle"));
        assert_eq!(STORAGE, format!("{RAD_HOME}/storage"));
        assert_eq!(REQUESTS, format!("{SPOOL}/requests"));
        assert_eq!(RESULTS, format!("{SPOOL}/results"));
    }

    /// The NixOS module names each file the app and the source service
    /// share with it, and the units' stamp, so that the table and the
    /// module cannot drift.
    #[test]
    fn the_nixos_module_names_each_shared_file() {
        let module = include_str!("../../../nix/ci-node.nix");
        for path in [
            HOME,
            RAD_HOME,
            STORAGE,
            VERSION_FILE,
            NODE_ID,
            READ_KEYS,
            CONTROL,
            SPOOL,
            REQUESTS,
            RESULTS,
        ] {
            assert!(module.contains(&format!("\"{path}\"")), "{path}");
        }
        assert!(module.contains(&format!("stamp = \"{UNIT_STAMP}\";")));
    }
}
