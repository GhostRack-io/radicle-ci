# A Radicle Artifact node of the GhostRack CI app, one configuration for all
# of them. The operator puts each node's settings and secrets in place.
{
  services.ghostrack-artifact-node.enable = true;
  services.ghostrack-monitor-node.enable = true;

  system.stateVersion = "26.11";
}
