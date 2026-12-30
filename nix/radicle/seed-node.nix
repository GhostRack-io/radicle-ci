# A public Radicle seed. The caller provides identity, storage and exposure.
{ config, lib, ... }:
let
  cfg = config.services.ghostrack-radicle-seed-node;

  seeds = [
    "z6MkmMcXpKKc9GvEsoJnxJVrUJXmQ6mjfFk4MvTZoNuvGyqB@seed1.oak.radicle.garden:8776"
    "z6MkrH73xTTzF5MMKrYWyu6rbSs7U6fF5TZKQWmvSab5PHkZ@seed2.oak.radicle.garden:8776"
  ];
  # They have seeded nothing since 2026-12-22, but still relay announcements.
  relays = [
    "z6MkrLMMsiPWUcNPHcRajuMi9mDfYckSoJyPwwnknocNYPm7@iris.radicle.network:8776"
    "z6Mkmqogy2qEM2ummccUthFEaaHvyYmYBYh3dbe9W4ebScxo@rosa.radicle.network:8776"
  ];
in
{
  imports = [ ./node.nix ];

  options.services.ghostrack-radicle-seed-node = {
    enable = lib.mkEnableOption "public Radicle seeding and relay";
    inboundConnections = lib.mkOption {
      type = lib.types.ints.positive;
      default = 128;
      description = "Maximum number of inbound peer connections.";
    };
    workers = lib.mkOption {
      type = lib.types.ints.positive;
      default = 8;
      description = "Number of node worker threads.";
    };
    fetchConcurrency = lib.mkOption {
      type = lib.types.ints.positive;
      default = 2;
      description = "Maximum number of concurrent fetches.";
    };
  };

  config = lib.mkIf cfg.enable {
    services.ghostrack-radicle-node.enable = true;
    services.radicle.settings = {
      preferredSeeds = seeds;
      node = {
        connect = seeds ++ relays;
        log = "INFO";
        relay = "always";
        limits = {
          # Rows, one per repository and node that has it. The node deletes
          # the oldest rows beyond this, however new they are: a maximum below
          # the current number makes it forget who has what. That was 219,000 on
          # 2026-12-27, growing by 17,000 a day. Rows older than routingMaxAge go
          # only above the maximum.
          routingMaxSize = 500000;
          routingMaxAge = 604800;
          gossipMaxAge = 1209600;
          # Seconds between relays of one node's inventory (up to 65 KB per peer).
          inventoryRelayInterval = 300;
          inherit (cfg) fetchConcurrency;
          maxOpenFiles = 65536;
          rate = {
            inbound = {
              fillRate = 5.0;
              capacity = 1024;
            };
            outbound = {
              fillRate = 10.0;
              capacity = 2048;
            };
          };
          connection = {
            inbound = cfg.inboundConnections;
            outbound = 16;
          };
          fetchPackReceive = "500.0 MiB";
          fetchTimeout = 300;
        };
        inherit (cfg) workers;
        seedingPolicy = {
          default = "allow";
          scope = "all";
        };
      };
    };

    systemd.services.radicle-node = {
      environment = {
        RUST_LOG = "info";
        RUST_BACKTRACE = "1";
        # Bursts, such as all peers reconnecting, fill gigabytes, and glibc
        # keeps the freed memory in per-thread arenas. Return it instead.
        MALLOC_ARENA_MAX = "2";
        MALLOC_MMAP_THRESHOLD_ = "131072";
        MALLOC_TRIM_THRESHOLD_ = "131072";
      };
      serviceConfig = {
        Restart = "always";
        RestartSec = lib.mkForce "3";
      };
    };
  };
}
