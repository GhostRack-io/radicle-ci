# Shared settings for the patched Radicle node on public repositories.
{ config, lib, ... }:
let
  cfg = config.services.ghostrack-radicle-node;
  pins = import ./pins.nix;
in
{
  options.services.ghostrack-radicle-node.enable = lib.mkEnableOption "the GhostRack Radicle node";

  config = lib.mkIf cfg.enable {
    nixpkgs.overlays = [ (import ./packages.nix) ];

    # The protocol advisory applies to private repositories. Seed public ones only.
    nixpkgs.config.permittedInsecurePackages = [ "radicle-node-${pins.radicle-node.version}" ];

    services.radicle = {
      enable = true;
      node.listenAddress = "0.0.0.0";
      settings.node = {
        limits.maxOpenFiles = lib.mkDefault 8192;
        network = "main";
        peers.type = "dynamic";
      };
    };

    systemd.services.radicle-node.serviceConfig = {
      # ssh looks its user up first, and the chroot has no /etc/passwd of its own.
      BindReadOnlyPaths = [ "/etc/passwd" ];
      # Without a kernel route lookup, the node can retry an unreachable IPv6
      # address without pause.
      RestrictAddressFamilies = [ "AF_NETLINK" ];
      # The seccomp filter forbids setrlimit, so the limit is set here.
      LimitNOFILE = config.services.radicle.settings.node.limits.maxOpenFiles;
      RuntimeDirectory = [ "radicle-node" ];
      RuntimeDirectoryPreserve = "yes";
    };
  };
}
