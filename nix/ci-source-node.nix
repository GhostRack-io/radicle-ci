# The CI node's source service, built from this workspace.
{
  lib,
  rustPlatform,
  pkg-config,
  aws-lc,
}:
let
  workspace = import ./workspace.nix { inherit lib; };
  manifest = (lib.importTOML ../crates/ci-source-node/Cargo.toml).package;
in
rustPlatform.buildRustPackage {
  pname = manifest.name;
  inherit (manifest) version;
  inherit (workspace) src cargoLock;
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
