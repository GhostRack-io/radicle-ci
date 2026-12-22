# What every package built from this workspace shares: its sources and the
# hashes of its git dependencies.
{ lib }:
{
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../adapter
      ../crates
      # Cargo.toml's [patch.crates-io] names it: no package loads without it.
      ../vendor
    ];
  };
  cargoLock = {
    lockFile = ../Cargo.lock;
    # One crate per git repository names the repository's hash.
    outputHashes = {
      "ghostrack-client-api-0.1.0" = "sha256-URIlN/Zc/Pazh5HHCGpt+dg/AmqAoeHhozfu92x7+4M=";
      "ghostrack-node-listener-0.1.0" = "sha256-ncWYRtE4zwynUBU8lgggX4G3Vn9g+7uL8naAXvG7xzU=";
    };
  };
}
