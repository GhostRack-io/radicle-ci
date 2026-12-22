# What the CI node's units must keep, checked when the flake is evaluated:
# `nix flake check --no-build` fails if one of these breaks.
{ nixpkgs, module }:
let
  inherit (nixpkgs) lib;
  node = nixpkgs.lib.nixosSystem {
    system = "x86_64-linux";
    modules = [
      module
      {
        services.ghostrack-ci-node.enable = true;
        boot.isContainer = true;
        nixpkgs.config.allowInsecurePredicate = package: lib.getName package == "radicle-node";
        system.stateVersion = "26.11";
      }
    ];
  };
  inherit (node) config pkgs;
  services = config.systemd.services;
  conditions = name: lib.toList (services.${name}.unitConfig.ConditionPathExists or [ ]);
  key = "/home/radicle/.radicle/keys/radicle";
  brokerConfigs = [
    "/home/radicle/ci.yaml"
    "/home/radicle/ci-paid.yaml"
  ];

  checks = {
    "radicle-node waits for the node's key" = lib.elem key (conditions "radicle-node");

    "the brokers wait for the key and both configs" = lib.all (
      name: lib.all (path: lib.elem path (conditions name)) ([ key ] ++ brokerConfigs)
    ) [ "cib" "cib-paid" ];

    "a switch does not restart the brokers" = lib.all (
      name: !services.${name}.restartIfChanged && !services.${name}.stopIfChanged
    ) [ "cib" "cib-paid" ];

    # The app restarts a unit whose program changed once no adapter runs.
    "a switch restarts no unit of the node" = lib.all (name: !services.${name}.restartIfChanged) [
      "radicle-node"
      "cib"
      "cib-paid"
      "ghostrack-ci-source"
    ];

    # The app's stale-unit check compares a unit's running program with
    # the one its ExecStart names.
    "each unit's ExecStart names its program" = lib.all (
      name: lib.hasPrefix "/nix/store/" services.${name}.serviceConfig.ExecStart
    ) [ "radicle-node" "cib" "cib-paid" "ghostrack-ci-source" ];

    "the node has the programs the app runs" =
      lib.all (package: lib.elem package config.environment.systemPackages) [
        pkgs.bash
        pkgs.curl
        pkgs.util-linux
        pkgs.procps
        pkgs.jq
        pkgs.git
      ]
      && lib.elem "ghostrack-ci-adapter" (map lib.getName config.environment.systemPackages);

    "the app's files have their directory" =
      lib.elem "d /var/lib/ghostrack-ci-source 0700 root root -" config.systemd.tmpfiles.rules;

    "the source service waits for its node ID and read keys" =
      lib.all (path: lib.elem path (conditions "ghostrack-ci-source"))
        [
          "/var/lib/ghostrack-ci-source/node-id"
          "/var/lib/ghostrack-ci-source/read-keys"
        ];

    "node.db lives in RAM" =
      services.radicle-node.serviceConfig.RuntimeDirectory == "radicle-node"
      && lib.any (lib.hasInfix "/run/radicle-node/node.db") services.radicle-node.serviceConfig.ExecStartPre;

    "the adapters' spool lives in RAM" = lib.all (
      directory: lib.elem "d /run/ghostrack-ci${directory} 0700 radicle radicle -" config.systemd.tmpfiles.rules
    ) [ "" "/requests" "/results" ];

    "the node reports its version" =
      config.environment.etc."ghostrack-radicle-ci/version".source == ../crates/node-wire/VERSION;
  };

  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
if failed == [ ] then
  pkgs.writeText "ci-node-checks" (lib.concatLines (lib.attrNames checks))
else
  throw "ci-node: ${lib.concatStringsSep "; " failed}"
