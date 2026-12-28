# The Radicle CI node the GhostRack CI app drives: radicle-node, two CI
# brokers (one for free and one for paid repositories) with the GhostRack
# adapter, and the source service.
#
# radicle-node, radicle-ci-broker, radicle-job and radicle-artifact come from
# the caller's pkgs, so the caller decides their versions and patches.
#
# The app writes everything secret or per node at runtime, over its pinned
# link to the node:
#   /home/radicle/.radicle/keys/radicle      the node's key
#   /home/radicle/.radicle/config.json       the node's config
#   /home/radicle/ci.yaml, ci-paid.yaml      the brokers' configs
#   /var/lib/ghostrack-ci-source/node-id     the node's registered UUID
#   /var/lib/ghostrack-ci-source/read-keys   the source read keys
# A unit whose files are missing stays inactive, and the app starts it once
# they are in place.
#
# A switch restarts none of the node's units, so it never ends a running
# job: the app restarts a unit whose program or settings changed once no
# adapter runs.
#
# The paths the app and the source service share with this module are
# crates/node-wire/src/paths.rs's; a test there checks that each is named
# here.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.ghostrack-ci-node;

  home = "/home/radicle";
  radHome = "/home/radicle/.radicle";
  storage = "/home/radicle/.radicle/storage";
  key = "${radHome}/keys/radicle";
  brokers = {
    cib = {
      description = "Radicle CI broker (GhostRack CI)";
      config = "${home}/ci.yaml";
    };
    cib-paid = {
      description = "Radicle CI broker for paid repositories (GhostRack CI)";
      config = "${home}/ci-paid.yaml";
    };
  };
  # The node's provision version, which the app reads.
  versionFile = "/etc/ghostrack-radicle-ci/version";
  sourceState = "/var/lib/ghostrack-ci-source";
  nodeId = "/var/lib/ghostrack-ci-source/node-id";
  readKeys = "/var/lib/ghostrack-ci-source/read-keys";
  control = "/run/ghostrack-ci-source/control.sock";
  # The adapters' spool: a reboot ends every adapter, so it lives in RAM.
  spool = "/run/ghostrack-ci";
  requests = "/run/ghostrack-ci/requests";
  results = "/run/ghostrack-ci/results";

  # Each unit's environment carries a stamp of its settings: a hash of all
  # it is defined with here (its program, arguments, config files,
  # environment and limits). The app tells a unit whose settings a switch
  # changed by its running process's stamp.
  stamp = "GHOSTRACK_CI_UNIT";
  stamped = lib.mapAttrs (
    _: unit:
    lib.recursiveUpdate unit {
      environment.${stamp} = builtins.hashString "sha256" (builtins.toJSON unit);
    }
  );

  sourceNode = pkgs.callPackage ./ci-source-node.nix { };
  adapter = pkgs.callPackage ./adapter.nix { };

  sourceConfig = (pkgs.formats.toml { }).generate "ci-source.toml" {
    node_file = nodeId;
    listen = "0.0.0.0:${toString cfg.sourcePort}";
    inherit control;
    # The store and its tag inventory beside it, apart from the files the
    # app writes.
    root = "${sourceState}/store";
    inherit storage;
    read_keys = [ readKeys ];
    bytes = cfg.sourceBytes;
    entries = 64;
    workers = 2;
    readers = 16;
  };

  broker = name: broker: {
    inherit (broker) description;
    after = [ "radicle-node.service" ];
    wants = [ "radicle-node.service" ];
    wantedBy = [ "multi-user.target" ];
    unitConfig.ConditionPathExists = [
      key
      brokers.cib.config
      brokers.cib-paid.config
    ];
    restartIfChanged = false;
    stopIfChanged = false;
    path = [ pkgs.git ];
    environment = {
      HOME = home;
      RAD_HOME = radHome;
      RAD_PASSPHRASE = "";
      RUST_LOG = "info";
    };
    serviceConfig = {
      User = "radicle";
      Group = "radicle";
      ExecStart = "${lib.getExe' pkgs.radicle-ci-broker "cib"} --config ${broker.config} process-events";
      KillMode = "control-group";
      Restart = "always";
      RestartSec = 5;
    };
  };
in
{
  options.services.ghostrack-ci-node = {
    enable = lib.mkEnableOption "the Radicle CI node of the GhostRack CI app";
    sourcePort = lib.mkOption {
      type = lib.types.port;
      default = 8780;
      description = "The port the source service serves builders on, behind a proxy that terminates HTTPS.";
    };
    sourceBytes = lib.mkOption {
      type = lib.types.ints.positive;
      default = 10 * 1024 * 1024 * 1024;
      description = "The storage the source service keeps sources in, in bytes.";
    };
  };

  config = lib.mkIf cfg.enable {
    users.users.radicle = {
      isSystemUser = true;
      group = "radicle";
      inherit home;
      createHome = true;
    };
    users.groups.radicle = { };

    environment.systemPackages = [
      # rad, radicle-node and git-remote-rad
      pkgs.radicle-node
      pkgs.radicle-artifact
      # rad-job
      pkgs.radicle-job
      # cib and cibtool
      pkgs.radicle-ci-broker
      adapter
      pkgs.git
      pkgs.jq
      # pgrep, for the app's idle check
      pkgs.procps
      # runuser, which the app and the source service run rad with
      pkgs.util-linux
      pkgs.coreutils
      pkgs.bash
      pkgs.curl
    ];

    environment.etc.${lib.removePrefix "/etc/" versionFile}.source = ../crates/node-wire/VERSION;

    systemd.tmpfiles.rules = [
      "d ${radHome} 0700 radicle radicle -"
      "d ${radHome}/keys 0700 radicle radicle -"
      "d ${spool} 0700 radicle radicle -"
      "d ${requests} 0700 radicle radicle -"
      "d ${results} 0700 radicle radicle -"
      # The app writes the source service's node ID and read keys here.
      "d ${sourceState} 0700 root root -"
    ];

    systemd.services = stamped (
      lib.mapAttrs broker brokers
      // {
        radicle-node = {
          description = "Radicle node (GhostRack CI)";
          after = [ "network-online.target" ];
          wants = [ "network-online.target" ];
          wantedBy = [ "multi-user.target" ];
          unitConfig.ConditionPathExists = key;
          restartIfChanged = false;
          path = [ pkgs.git ];
          environment = {
            HOME = home;
            RAD_HOME = radHome;
            RUST_LOG = "info";
          };
          serviceConfig = {
            User = "radicle";
            Group = "radicle";
            # node.db rebuilds from gossip: it and its WAL stay in RAM.
            RuntimeDirectory = "radicle-node";
            RuntimeDirectoryPreserve = "yes";
            ExecStartPre = [
              "${pkgs.coreutils}/bin/mkdir -p ${radHome}/node"
              "${pkgs.coreutils}/bin/ln -sfn /run/radicle-node/node.db ${radHome}/node/node.db"
            ];
            ExecStart = "${lib.getExe' pkgs.radicle-node "radicle-node"} --force";
            KillMode = "process";
            LimitNOFILE = 65536;
            Restart = "always";
            RestartSec = 5;
          };
        };

        ghostrack-ci-source = {
          description = "GhostRack Radicle CI source store";
          after = [ "network-online.target" ];
          wants = [ "network-online.target" ];
          wantedBy = [ "multi-user.target" ];
          unitConfig.ConditionPathExists = [
            nodeId
            readKeys
          ];
          restartIfChanged = false;
          path = [ pkgs.git ];
          serviceConfig = {
            ExecStart = "${lib.getExe sourceNode} --config ${sourceConfig}";
            RuntimeDirectory = "ghostrack-ci-source";
            RuntimeDirectoryMode = "0700";
            StateDirectory = "ghostrack-ci-source";
            StateDirectoryMode = "0700";
            UMask = "0077";
            Restart = "on-failure";
            RestartSec = 5;
            NoNewPrivileges = true;
            PrivateTmp = true;
            ProtectSystem = "strict";
          };
        };
      }
    );
  };
}
