# A Radicle Artifact node: ghostrack-artifact-node behind the platform's HTTP
# proxy, with its forwarded iroh and IPFS ports.
#
# One configuration serves every node: nothing here names one, and nothing
# secret enters the Nix store. The operator puts in place:
#   /var/lib/ghostrack-artifact-node/node.toml     the node's settings, which
#                                                  its user reads (see
#                                                  crates/artifact-node/artifact-node.example.toml)
#   /var/lib/ghostrack-artifact-secrets/token      the node's token
#   /var/lib/ghostrack-artifact-secrets/sftp.key   an SFTP backing store's key
#   /var/lib/ghostrack-artifact-secrets/s3.toml    an S3 one's credentials
# Until node.toml is there the unit stays inactive. The unit reads the
# secrets as systemd credentials, afresh at each start: node.toml names them
# under /run/credentials/ghostrack-artifact-node.service/.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.ghostrack-artifact-node;

  user = "ghostrack-artifact";
  settings = "/var/lib/ghostrack-artifact-node/node.toml";
  secrets = "/var/lib/ghostrack-artifact-secrets";
  node = pkgs.callPackage ./artifact-node-package.nix { };
in
{
  options.services.ghostrack-artifact-node.enable = lib.mkEnableOption "the Radicle Artifact node";

  config = lib.mkIf cfg.enable {
    users.users.${user} = {
      isSystemUser = true;
      group = user;
    };
    users.groups.${user} = { };

    systemd.tmpfiles.rules = [ "d ${secrets} 0700 root root -" ];

    systemd.services.ghostrack-artifact-node = {
      description = "Radicle Artifact node";
      after = [ "network-online.target" ];
      wants = [ "network-online.target" ];
      wantedBy = [ "multi-user.target" ];
      unitConfig.ConditionPathExists = settings;
      serviceConfig = {
        ExecStart = "${lib.getExe node} --config ${settings}";
        User = user;
        Group = user;
        # The settings, the node's keys and its data.
        StateDirectory = "ghostrack-artifact-node";
        StateDirectoryMode = "0700";
        LoadCredential = [
          "token:${secrets}/token"
          "sftp.key:${secrets}/sftp.key"
          "s3.toml:${secrets}/s3.toml"
        ];
        # A node has one backing store or none: a key that is not there does
        # not keep the unit from starting.
        SetCredential = [
          "sftp.key:none"
          "s3.toml:none"
        ];
        LimitNOFILE = 65536;
        # A start that fails, on a secret it cannot read or without the app's
        # answer, is tried again ever later. A backing store that refuses the
        # node's key does not end the node, which waits by itself.
        Restart = "always";
        RestartSec = 5;
        RestartSteps = 6;
        RestartMaxDelaySec = "5min";
        # A stop gives the transfers in flight 75 s, then the store its close.
        TimeoutStopSec = "2min";

        AmbientCapabilities = "";
        CapabilityBoundingSet = "";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectClock = true;
        ProtectControlGroups = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectKernelModules = true;
        ProtectKernelTunables = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        # Netlink: iroh follows the network's changes.
        RestrictAddressFamilies = [
          "AF_INET"
          "AF_INET6"
          "AF_UNIX"
          "AF_NETLINK"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        SystemCallArchitectures = "native";
        SystemCallFilter = [ "@system-service" ];
        UMask = "0077";
      };
    };
  };
}
