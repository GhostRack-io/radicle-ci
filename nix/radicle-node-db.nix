# radicle-node keeps node.db in RAM, so its writes stay off the disks. Once a
# day a consistent copy goes to disk, and a node that starts without node.db
# (after a reboot) begins from that copy instead of an empty database.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.ghostrack-radicle-node-db;
  live = "${cfg.runtimeDirectory}/node.db";
  saved = "${cfg.nodeDirectory}/node.db.saved";

  restore = pkgs.writeShellApplication {
    name = "radicle-node-db-restore";
    runtimeInputs = [ pkgs.coreutils ];
    text = ''
      if [ ! -e ${live} ] && [ -e ${saved} ]; then
        cp ${saved} ${live}.tmp
        mv ${live}.tmp ${live}
      fi
    '';
  };

  save = pkgs.writeShellApplication {
    name = "radicle-node-db-save";
    runtimeInputs = [
      pkgs.coreutils
      (lib.getBin pkgs.sqlite)
    ];
    text = ''
      rm -f ${saved}.tmp
      sqlite3 -cmd '.timeout 60000' ${live} "VACUUM INTO '${saved}.tmp'"
      [ "$(sqlite3 ${saved}.tmp 'PRAGMA quick_check')" = ok ]
      mv ${saved}.tmp ${saved}
    '';
  };
in
{
  options.services.ghostrack-radicle-node-db = {
    enable = lib.mkEnableOption "a daily disk copy of radicle-node's in-memory node.db";
    unit = lib.mkOption {
      type = lib.types.str;
      default = "radicle-node";
      description = "The radicle-node service.";
    };
    user = lib.mkOption {
      type = lib.types.str;
      default = "radicle";
    };
    runtimeDirectory = lib.mkOption {
      type = lib.types.str;
      default = "/run/radicle-node";
      description = "The directory in RAM that holds node.db.";
    };
    nodeDirectory = lib.mkOption {
      type = lib.types.str;
      description = "The node's directory on disk, which gets node.db.saved.";
    };
  };

  config = lib.mkIf cfg.enable {
    systemd.services.${cfg.unit}.serviceConfig.ExecStartPre = [ (lib.getExe restore) ];

    systemd.services.radicle-node-db-save = {
      description = "Copy radicle-node's node.db to disk";
      unitConfig.ConditionPathExists = live;
      serviceConfig = {
        Type = "oneshot";
        User = cfg.user;
        Group = cfg.user;
        ExecStart = lib.getExe save;
        UMask = "0077";
        Nice = 19;
        IOSchedulingClass = "idle";
        PrivateNetwork = true;
        PrivateTmp = true;
        NoNewPrivileges = true;
        ProtectSystem = "strict";
        ReadWritePaths = [
          cfg.runtimeDirectory
          cfg.nodeDirectory
        ];
      };
    };

    systemd.timers.radicle-node-db-save = {
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnCalendar = "daily";
        RandomizedDelaySec = "1h";
        Persistent = true;
      };
    };
  };
}
