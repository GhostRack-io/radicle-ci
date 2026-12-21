# The CI node's source service, built from this workspace.
{
  lib,
  rustPlatform,
  pkg-config,
  aws-lc,
}:
let
  manifest = (lib.importTOML ../crates/ci-source-node/Cargo.toml).package;
in
rustPlatform.buildRustPackage {
  pname = manifest.name;
  inherit (manifest) version;
  src = lib.fileset.toSource {
    root = ../.;
    fileset = lib.fileset.unions [
      ../Cargo.toml
      ../Cargo.lock
      ../adapter
      ../crates
    ];
  };
  cargoLock = {
    lockFile = ../Cargo.lock;
    # One crate per git repository names the repository's hash.
    outputHashes = {
      "ghostrack-client-api-0.1.0" = "sha256-URIlN/Zc/Pazh5HHCGpt+dg/AmqAoeHhozfu92x7+4M=";
      "ghostrack-node-listener-0.1.0" = "sha256-5GUnEKUqIAhZqcb/qfLwr7+KPxdkfxVdyMzd7ktRB8E=";
    };
  };
  cargoBuildFlags = [ "--package=${manifest.name}" ];
  # rustls uses aws-lc-rs; nixpkgs builds it against the packaged AWS-LC.
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [ aws-lc ];
  # The tests run Git and runuser against fixtures; the repository's CI runs
  # them with cargo.
  doCheck = false;
  meta = {
    inherit (manifest) description;
    homepage = "https://github.com/GhostRack-io/radicle-ci";
    license = with lib.licenses; [
      mit
      asl20
    ];
    mainProgram = manifest.name;
    platforms = lib.platforms.linux;
  };
}
