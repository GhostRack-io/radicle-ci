# GhostRack's public Radicle seed, radicle.ghostrack.io.
{
  services.ghostrack-radicle-seed = {
    enable = true;
    # Node ID z6MkswoaBEb7GfeYByWJ6Qjaf1CyB9A8bGJhhCGghv9csYpE
    publicKey = "ssh-ed25519 AAAAC3NzaC1lZDI1NTE5AAAAIMh31z1Qbr25Dpew/4UFjT5y49Zd0XgNc7zhcA/ygjxP";
    # The public port forwards to listenPort.
    externalAddresses = [ "80.47.12.14:2001" ];
    hostName = "radicle.ghostrack.io";
  };

  services.ghostrack-monitor-node.enable = true;

  system.stateVersion = "26.11";
}
