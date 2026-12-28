# What the Radicle seed's units must keep, checked when the configuration is
# evaluated: `nix flake check --no-build` fails if one of these breaks.
{
  lib,
  pkgs,
  config,
}:
let
  services = config.systemd.services;
  secrets = "/var/lib/radicle-secrets";
  conditions = name: lib.toList (services.${name}.unitConfig.ConditionPathExists or [ ]);
  hardDeps = name: services.${name}.requires ++ services.${name}.bindsTo ++ services.${name}.requisite;

  inherit (config.services.radicle) settings;
  inherit (settings.node) limits;

  # The body of the nginx location /raw/.
  rawLocation =
    let
      parts = lib.splitString "location /raw/ {" config.services.nginx.httpConfig;
    in
    if lib.length parts == 2 then lib.head (lib.splitString "}" (lib.elemAt parts 1)) else "";

  checks = {
    # radicle-search exits when it cannot open node.db, which exists only once
    # the node has run.
    "radicle-search waits for the node's key and pulls in the node" =
      lib.elem "${secrets}/radicle" (conditions "radicle-search")
      && lib.elem "radicle-node.service" services.radicle-search.wants;

    "radicle-httpd starts and serves without Meilisearch" =
      !(lib.elem "radicle-search-keys.service" (hardDeps "radicle-httpd"))
      && !(lib.elem "meilisearch.service" (hardDeps "radicle-httpd"))
      && !(lib.elem "${secrets}/meili-master" (conditions "radicle-httpd"))
      && lib.all (lib.hasPrefix "-") (lib.toList services.radicle-httpd.serviceConfig.EnvironmentFile);

    # Proxy temporary files live in /run, a RAM file system.
    "nginx streams /raw/ without temporary files" =
      lib.hasInfix "proxy_max_temp_file_size 0;" rawLocation;

    # Without it, a node that announces its inventory every few seconds costs
    # tens of Mbit/s: each one goes to every peer.
    "the node limits how often it relays an inventory" =
      (limits.inventoryRelayInterval or 0) > 0;

    # The node deletes the routes beyond the maximum, however new they are.
    "the node keeps at least 500,000 routes" = (limits.routingMaxSize or 0) >= 500000;

    # iris and rosa only relay announcements, so they are no place to fetch from.
    "the preferred seeds store repositories, and the node connects to them" =
      settings.preferredSeeds != [ ]
      && lib.all (
        seed: !(lib.hasSuffix ".radicle.network:8776" seed) && lib.elem seed settings.node.connect
      ) settings.preferredSeeds;

    # ssh looks its user up there, and the node exits when `ssh -V` fails.
    "the node's chroot has /etc/passwd" =
      lib.elem "/etc/passwd" services.radicle-node.serviceConfig.BindReadOnlyPaths;
    "the node can ask the kernel for a route" =
      lib.elem "AF_NETLINK" services.radicle-node.serviceConfig.RestrictAddressFamilies
      && lib.elem "AF_INET" services.radicle-node.serviceConfig.RestrictAddressFamilies;

    "Meilisearch's indexing memory and threads are bounded" =
      config.services.meilisearch.settings ? max_indexing_memory
      && config.services.meilisearch.settings ? max_indexing_threads;
  };

  failed = lib.attrNames (lib.filterAttrs (_: ok: !ok) checks);
in
if failed == [ ] then
  pkgs.writeText "radicle-seed-checks" (lib.concatLines (lib.attrNames checks))
else
  throw "radicle-seed: ${lib.concatStringsSep "; " failed}"
