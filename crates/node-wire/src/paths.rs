//! Where the CI node keeps its programs and the `radicle` user's files: the
//! one table the app and the node's services take their paths from.

/// The `radicle` user's home and Radicle's directory under it.
pub const HOME: &str = "/home/radicle";
pub const RAD_HOME: &str = "/home/radicle/.radicle";

/// Radicle's command line, its node and the artifact tool.
pub const RAD: &str = "/usr/local/bin/rad";
pub const RADICLE_NODE: &str = "/usr/local/bin/radicle-node";
pub const RAD_ARTIFACT: &str = "/usr/local/bin/rad-artifact";
/// The CI broker and its tool.
pub const CIB: &str = "/usr/bin/cib";
pub const CIBTOOL: &str = "/usr/bin/cibtool";
/// The adapter the broker runs once per event.
pub const ADAPTER: &str = "/usr/local/bin/ghostrack-ci-adapter";
/// Git, and the shells scripts run under.
pub const GIT: &str = "/usr/bin/git";
pub const BASH: &str = "/bin/bash";
pub const SH: &str = "/bin/sh";

/// The `PATH` the broker gives its adapters.
pub const BROKER_PATH: &str = "/usr/local/bin:/usr/bin:/bin";
/// The `PATH` the source service gives the programs it runs.
pub const SOURCE_PATH: &str = "/usr/sbin:/usr/bin:/bin";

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
    #[test]
    fn rad_runs_as_the_radicle_user() {
        assert_eq!(
            super::rad_argv(&["self", "--did"]),
            [
                "runuser",
                "-u",
                "radicle",
                "--",
                "env",
                "HOME=/home/radicle",
                "RAD_HOME=/home/radicle/.radicle",
                "/usr/local/bin/rad",
                "self",
                "--did"
            ]
        );
    }
}
