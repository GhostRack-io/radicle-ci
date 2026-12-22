# What the artifact node's unit must keep, checked when the flake is
# evaluated: `nix flake check --no-build` fails if one of these breaks.
{ nixpkgs, module }:
let
  inherit (nixpkgs) lib;
  node = nixpkgs.lib.nixosSystem {
    system = "x86_64-linux";
    modules = [
      module
      {
        services.ghostrack-artifact-node.enable = true;
        boot.isContainer = true;
        system.stateVersion = "26.11";
      }
    ];
  };
  inherit (node) config pkgs;
  unit = config.systemd.services.ghostrack-artifact-node;
  service = unit.serviceConfig;
  state = "/var/lib/ghostrack-artifact-node";
  secrets = "/var/lib/ghostrack-artifact-secrets";
  user = config.users.users.${service.User};
  example = lib.importTOML ../crates/artifact-node/artifact-node.example.toml;
  credentials = "/run/credentials/ghostrack-artifact-node.service";

  checks = {
    "nixpkgs' rustc builds the workspace" =
      lib.versionAtLeast pkgs.rustc.version
        (lib.importTOML ../Cargo.toml).workspace.package.rust-version;

    "the unit waits for the operator's settings" =
      lib.toList unit.unitConfig.ConditionPathExists == [ "${state}/node.toml" ];

    "the settings come from outside the store" =
      lib.hasSuffix "/bin/ghostrack-artifact-node --config ${state}/node.toml" service.ExecStart;

    "every secret is a credential from the root-only directory" =
      lib.all (
        credential: lib.hasInfix ":${secrets}/" credential && !lib.hasInfix builtins.storeDir credential
      ) service.LoadCredential
      && lib.elem "d ${secrets} 0700 root root -" config.systemd.tmpfiles.rules;

    "the store holds no secret" =
      service.SetCredential == [
        "sftp.key:none"
        "s3.toml:none"
      ];

    "the example names the unit's credentials and state" =
      example.token_file == "${credentials}/token"
      && example.backing.credentials_file == "${credentials}/s3.toml"
      && example.node_key_file == "${state}/node.key"
      && example.root == "${state}/data";

    "the unit overrides no log filter" = !(unit.environment ? RUST_LOG);

    "the node has a user of its own and writes its state only" =
      user.isSystemUser
      && service.User != "root"
      && service.StateDirectory == "ghostrack-artifact-node"
      && service.StateDirectoryMode == "0700"
      && service.ProtectSystem == "strict"
      && !(service ? ReadWritePaths)
      && service.CapabilityBoundingSet == ""
      && service.NoNewPrivileges;

    "restarts back off" =
      service.Restart == "always" && service.RestartSteps > 0 && service.RestartMaxDelaySec == "5min";
  };

  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
if failed == [ ] then
  pkgs.writeText "artifact-node-checks" (lib.concatLines (lib.attrNames checks))
else
  throw "artifact-node: ${lib.concatStringsSep "; " failed}"
