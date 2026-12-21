# The adapter as the plain script it is, unwrapped, so that `pgrep -f` finds
# a running adapter by its path.
{ lib, runCommand }:
let
  manifest = (lib.importTOML ../adapter/Cargo.toml).package;
in
runCommand "${manifest.name}-${manifest.version}"
  {
    meta = {
      inherit (manifest) description;
      license = lib.licenses.asl20;
      mainProgram = manifest.name;
      platforms = lib.platforms.linux;
    };
  }
  ''
    install -D -m 0755 ${../adapter/ghostrack-ci-adapter} $out/bin/${manifest.name}
  ''
