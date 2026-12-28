# What the Radicle CI node's configuration must keep, checked when it is
# evaluated: `nix flake check --no-build` fails if one of these breaks.
{
  lib,
  pkgs,
  config,
}:
let
  pins = import ../radicle/pins.nix;
  services = config.systemd.services;
  installed = map lib.getName config.environment.systemPackages;

  checks = {
    # A nixpkgs update changes no version the node runs.
    "the Radicle packages are the pinned ones" =
      pkgs.radicle-node.version == pins.radicle-node.version
      && pkgs.radicle-ci-broker.version == pins.radicle-ci-broker.version
      && pkgs.radicle-job.version == pins.radicle-job.version
      && pkgs.radicle-artifact.version == pins.radicle-artifact.version;

    "the units run the pinned packages" =
      lib.hasPrefix "${pkgs.radicle-node}/" services.radicle-node.serviceConfig.ExecStart
      && lib.all (name: lib.hasPrefix "${pkgs.radicle-ci-broker}/" services.${name}.serviceConfig.ExecStart) [
        "cib"
        "cib-paid"
      ];

    "the node has its programs" = lib.all (name: lib.elem name installed) [
      "radicle-node"
      "radicle-artifact"
      "radicle-job"
      "radicle-ci-broker"
      "ghostrack-ci-adapter"
      "git"
      "jq"
    ];
  };

  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
if failed == [ ] then
  pkgs.writeText "radicle-ci-checks" (lib.concatLines (lib.attrNames checks))
else
  throw "radicle-ci: ${lib.concatStringsSep "; " failed}"
