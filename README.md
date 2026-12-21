# radicle-ci

The Radicle CI node of the GhostRack CI app: what the app and the node
exchange, the node's source service, the broker adapter, and a NixOS module
that sets the node up.

| Part | What it does |
|---|---|
| `crates/node-wire` (`ghostrack-ci-node-wire`) | The identifiers and refs the app and node check, the source service's messages, the tag inventory, the identity document the node prints, and where the node keeps its programs. `VERSION` holds the node's provision version |
| `crates/ci-source-node` (`ghostrack-ci-source-node`) | The node's source service: bundles a commit the app asks for into a bounded store and serves it to builders that hold a read grant signed by the app |
| `adapter/` (`ghostrack-ci-adapter`) | The adapter the Radicle CI broker runs for each event. See its [README](adapter/README.md) |
| `nix/ci-node.nix` | The NixOS module `nixosModules.ci-node` |

## The NixOS module

```nix
{
  imports = [ radicle-ci.nixosModules.ci-node ];
  services.ghostrack-ci-node.enable = true;
}
```

It runs radicle-node, two CI brokers (`cib` for free and `cib-paid` for paid
repositories) and the source service. radicle-node, radicle-ci-broker and
radicle-artifact come from the configuration's own `pkgs`. nixpkgs marks
radicle-node insecure because traffic between nodes is neither encrypted nor
authenticated, so a configuration permits it explicitly.

The app writes the node's key and configs at runtime. Until they are in place
each unit stays inactive. A switch never restarts the brokers, so it does not
end running jobs.

The flake also provides the packages `ghostrack-ci-source-node` and
`ghostrack-ci-adapter`.

## Checks

```sh
cargo fmt --all -- --check
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo test --locked --workspace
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
