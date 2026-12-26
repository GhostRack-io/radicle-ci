# What an artifact node's configuration must keep, checked when it is
# evaluated: `nix flake check --no-build` fails if one of these breaks.
{
  lib,
  pkgs,
  config,
}:
let
  unit = config.systemd.services.ghostrack-artifact-node;

  checks = {
    "the unit waits for the operator's settings" =
      lib.toList unit.unitConfig.ConditionPathExists
      == [ "/var/lib/ghostrack-artifact-node/node.toml" ];

    # One configuration serves every node.
    "the configuration names no node" =
      lib.hasSuffix "/bin/ghostrack-artifact-node --config /var/lib/ghostrack-artifact-node/node.toml" unit.serviceConfig.ExecStart;

    "the store holds no secret" = lib.all (
      credential: lib.hasInfix ":/var/lib/ghostrack-artifact-secrets/" credential
    ) unit.serviceConfig.LoadCredential;
  };

  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
if failed == [ ] then
  pkgs.writeText "radicle-artifact-checks" (lib.concatLines (lib.attrNames checks))
else
  throw "radicle-artifact: ${lib.concatStringsSep "; " failed}"
