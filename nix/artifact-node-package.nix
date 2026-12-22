# The Radicle Artifact node, built from this workspace.
{
  lib,
  rustPlatform,
  pkg-config,
  aws-lc,
  sqlite,
}:
let
  workspace = import ./workspace.nix { inherit lib; };
  manifest = (lib.importTOML ../crates/artifact-node/Cargo.toml).package;
in
rustPlatform.buildRustPackage {
  pname = manifest.name;
  inherit (manifest) version;
  inherit (workspace) src cargoLock;
  cargoBuildFlags = [ "--package=${manifest.name}" ];
  # rustls, iroh and the SSH client use aws-lc-rs; nixpkgs builds it against
  # the packaged AWS-LC. ring is compiled from its crate. In a Nix build
  # rusqlite links the packaged SQLite through pkg-config.
  nativeBuildInputs = [ pkg-config ];
  buildInputs = [
    aws-lc
    sqlite
  ];
  # The tests bind sockets and run an SFTP server; the repository's CI runs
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
