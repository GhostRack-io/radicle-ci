# radicle-ci

The Radicle CI node and the Radicle Artifact nodes of the GhostRack CI app:
what the app and the nodes exchange, the CI node's source service and broker
adapter, the artifact node, and NixOS modules that set the nodes up. It also
holds the NixOS configurations of GhostRack's own nodes and of its public
Radicle seed.

| Part | What it does |
|---|---|
| `crates/node-wire` (`ghostrack-ci-node-wire`) | The identifiers and refs the app and node check, the source service's messages, the tag inventory, the identity document the node prints, and where the node keeps its programs. `VERSION` holds the node's provision version |
| `crates/ci-source-node` (`ghostrack-ci-source-node`) | The node's source service: bundles a commit the app asks for into a bounded store and serves it to builders that hold a read grant signed by the app |
| `crates/artifact-wire` (`ghostrack-artifact-wire`) | What the app and the artifact nodes exchange: the node API's messages and limits, and the signed grants uploads need |
| `crates/artifact-node` (`ghostrack-artifact-node`) | An artifact node: keeps Radicle artifacts in a local cache before an optional S3 or SFTP store, takes uploads under a grant, and serves them over HTTP, iroh (`radiroh://`) and IPFS |
| `adapter/` (`ghostrack-ci-adapter`) | The adapter the Radicle CI broker runs for each event. See its [README](adapter/README.md) |
| `nix/ci-node.nix` | The NixOS module `nixosModules.ci-node` |
| `nix/artifact-node.nix` | The NixOS module `nixosModules.artifact-node` |
| `nix/radicle/` | Patched Radicle packages (`overlays.radicle`) and NixOS modules for a node (`radicle-node`), a full seed (`radicle-seed-node`), or a full seed with its website (`radicle-seed`) |
| `nix/machines/` | The configurations of GhostRack's own machines |
| `tools/radiroh-probe` | Fetches from an artifact node with upstream's iroh, for an interop test. Its own crate, outside the workspace |
| `vendor/` | A libp2p crate with one version requirement lifted. See its [note](vendor/libp2p-swarm-0.48.0/GHOSTRACK.md) |

## The CI node's NixOS module

```nix
{
  imports = [ radicle-ci.nixosModules.ci-node ];
  services.ghostrack-ci-node.enable = true;
}
```

It runs radicle-node, two CI brokers (`cib` for free and `cib-paid` for paid
repositories) and the source service. radicle-node, radicle-ci-broker,
radicle-job and radicle-artifact come from the configuration's own `pkgs`. nixpkgs marks
radicle-node insecure because traffic between nodes is neither encrypted nor
authenticated, so a configuration permits it explicitly.

The app writes the node's key and configs at runtime. Until they are in place
each unit stays inactive. A switch restarts none of the node's units, so it
never ends a running job: the app restarts a unit whose program or settings
changed once no adapter runs. The paths the app and the node share are in
`crates/node-wire/src/paths.rs`; the node's programs are those of its system
profile, `/run/current-system/sw/bin`.

## The artifact node's NixOS module

```nix
{
  imports = [ radicle-ci.nixosModules.artifact-node ];
  services.ghostrack-artifact-node.enable = true;
}
```

One configuration serves every node. Each node's settings and secrets are
files put in place on it, never in the Nix store:

| File | Content |
|---|---|
| `/var/lib/ghostrack-artifact-node/node.toml` | The settings, as in the [example](crates/artifact-node/artifact-node.example.toml), readable by the user `ghostrack-artifact` |
| `/var/lib/ghostrack-artifact-secrets/token` | The node's token |
| `/var/lib/ghostrack-artifact-secrets/sftp.key` | The SSH key of an SFTP backing store |
| `/var/lib/ghostrack-artifact-secrets/s3.toml` | The credentials of an S3 backing store |

The unit stays inactive until `node.toml` is there. It reads the secrets at
each start.

## GhostRack's machines

Each is a GhostRack NixOS container with the guest module of
[nixos-ghostrack](https://github.com/GhostRack-io/nixos-ghostrack), whose
nixpkgs this flake follows. The `refresh-lock` workflow takes its newest
commit every day, once all three machines build with it. A deploy names the
full hash of a commit:

```sh
ghost nixos deploy INSTANCE --flake-ref github:GhostRack-io/radicle-ci/REV#radicle-seed
```

| Configuration | What it is |
|---|---|
| `radicle-seed` | The public Radicle seed: `radicle-node`, `radicle-httpd` with the explorer behind nginx, and `radicle-search` with Meilisearch |
| `radicle-ci` | The CI node, with the packages of `overlays.radicle`. The CI app writes the node's key, configs and registration |
| `radicle-artifact` | An artifact node |

The seed's secrets go in `/var/lib/radicle-secrets`: the node's private key as
`radicle` and the Meilisearch master key as `meili-master`. A unit whose
secret is missing stays inactive. `radicle-search` indexes from the running
node's database, so it needs both keys. `radicle-httpd` serves without search
while Meilisearch is down.

## Packages

The flake also provides the packages `ghostrack-artifact-node`,
`ghostrack-ci-source-node` and `ghostrack-ci-adapter`.

## Checks

```sh
cargo fmt -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
# Needs OpenSSH's sftp-server.
cargo test --locked -p ghostrack-artifact-node openssh_ -- --include-ignored
nix flake check
```

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE))
- MIT license ([LICENSE-MIT](LICENSE-MIT))

at your option. The adapter is licensed under the Apache License, Version 2.0
only.

Unless you explicitly state otherwise, any contribution intentionally
submitted for inclusion in the work by you, as defined in the Apache-2.0
license, shall be dual licensed as above, without any additional terms or
conditions.
