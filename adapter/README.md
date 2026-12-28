# GhostRack CI adapter

This adapter bridges the Radicle CI broker and the GhostRack CI app. It
takes a trigger from the broker and hands it to the app through a local
spool. The GhostRack CI app must consume the request, run the job and
write the result. For hosted CI, follow the [GhostRack Radicle CI guide](https://docs.ghostrack.io/using/radicle-ci/).
GhostRack runs the broker and adapter for you.

## Install

Both forms require Linux with `/proc` mounted, `/bin/sh`, and the
`cat`, `head`, `mv`, `rm` and `sleep` utilities on `PATH`. Install the
shell script directly or build the Rust executable, which embeds and runs
the same script with inherited stdin, stdout and stderr.

```sh
install -m 0755 ghostrack-ci-adapter /usr/local/bin/ghostrack-ci-adapter
```

```sh
cargo install --path . --locked
```

The repository's flake also provides the script as the package
`ghostrack-ci-adapter`, which the CI node's NixOS module installs as
`/run/current-system/sw/bin/ghostrack-ci-adapter`.

Point the broker at the path where you installed the adapter. This
example uses the shell script's installation path.

```yaml
max_run_time: "15h"
adapters:
  ghostrack:
    command: /usr/local/bin/ghostrack-ci-adapter
```

Refer to the [broker user guide](https://radicle-ci-broker.liw.fi/userguide.html)
to configure triggers for the `ghostrack` adapter.

## Broker and spool contract

The adapter implements the version 1 adapter contract used by the
Radicle CI broker 0.32.1. The broker passes a single JSON trigger line
on stdin. The adapter generates a run ID and writes the line (up to
1 MiB) to `requests/<id>.json`. Once it has the result it emits a
`triggered` response followed by a `finished` response, one JSON object per
stdout line. It prints nothing before that, so the broker writes a run to the
commit's job on Radicle only when it ends.

```json
{"response":"triggered","run_id":{"id":"<id>"},"info_url":"<run page>"}
{"response":"finished","result":"success"}
```

The `info_url` is the run's public page when the request says its
repository is not private, and the account's run page otherwise. The
adapter reads that field with `jq`; without `jq` it gives the account's
page.

The default spool is `/run/ghostrack-ci`, in RAM: a reboot ends every
adapter anyway. Provision the spool and its `requests/` and `results/`
directories with mode 0700, owned by the account under which the broker
runs. The adapter creates request
files with an owner-only umask. The GhostRack CI app needs access to the
same spool. It writes a single `finished` line to a temporary file in
`results/`, then atomically renames it to `results/<id>.json`. For success,
the first line must be exactly `{"response":"finished","result":"success"}`,
with that field order and no added whitespace. For a patch that waits for a
delegate's approval it must be exactly `{"response":"waiting"}`: the adapter
then prints nothing and exits 0, and the job on Radicle gets no run. The broker
logs that the adapter gave no first message. Any other first line yields
`failure`. The adapter removes the request and result files after reading
the result.

The adapter polls every 2 seconds and returns both responses, with
`failure`, if no result arrives within 14 hours and 30 minutes or the request
could not be spooled.
Set the broker's `max_run_time` above the adapter timeout so the final
response can reach the broker.

## Environment

The broker's adapter configuration can set these; each defaults to the
value above.

| Variable | What it sets |
|---|---|
| `GHOSTRACK_CI_SPOOL` | The spool directory |
| `GHOSTRACK_CI_TIMEOUT` | How long to wait for a result, in whole seconds |
| `GHOSTRACK_CI_POLL` | How often to look for the result, in whole seconds |
| `GHOSTRACK_CI_REQUEST_BYTES` | The most of a request line kept |
| `GHOSTRACK_CI_PUBLIC_RUNS` | The base of a public run's page |
| `GHOSTRACK_CI_ACCOUNT_RUNS` | The base of the account's run page |

## License

Apache 2.0. See [LICENSE-APACHE](../LICENSE-APACHE).
