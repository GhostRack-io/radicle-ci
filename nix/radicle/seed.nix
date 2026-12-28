# A public Radicle seed: radicle-node, radicle-httpd with the explorer behind
# nginx, and radicle-search with Meilisearch.
#
# Secrets are files in /var/lib/radicle-secrets, put on the machine by hand:
#   radicle       the node's private key
#   meili-master  the Meilisearch master key
# A unit that needs a missing secret stays inactive. radicle-search indexes
# from the running node's database, so it needs both keys. radicle-httpd
# serves without search while Meilisearch is down. Conditions are checked
# only when a unit starts, so start the units once their secrets are in place.
{
  config,
  lib,
  pkgs,
  ...
}:
let
  cfg = config.services.ghostrack-radicle-seed;
  pins = import ./pins.nix;

  home = "/var/lib/radicle";
  secrets = "/var/lib/radicle-secrets";
  radicleKey = "${secrets}/radicle";
  meiliKey = "${secrets}/meili-master";
  # node.db and its WAL live in RAM, with a daily copy on disk.
  nodeRuntime = "/run/radicle-node";
  nginxCache = "/run/nginx-cache";
  keysDir = "/run/radicle-search-keys";
  httpdPort = 8080;

  node = config.services.radicle.package;
  httpd = pkgs.radicle-httpd;

  explorer = pkgs.radicle-explorer.overrideAttrs (old: {
    configFile = pkgs.writers.writeJSON "local.json" {
      nodes = {
        fallbackPublicExplorer = "https://${cfg.hostName}/nodes/$host/$rid$path";
        defaultHttpdPort = 443;
        defaultLocalHttpdPort = httpdPort;
        defaultHttpdScheme = "https";
        homepage = "node";
      };
      source.commitsPerPage = 30;
      supportWebsite = "https://radicle.zulipchat.com";
      preferredSeeds = [
        {
          hostname = cfg.hostName;
          port = 443;
          scheme = "https";
        }
      ];
    };
    postInstall = (old.postInstall or "") + ''
      install -m 0644 ${./explorer/node-avatar.svg} $out/node-avatar.svg
      install -m 0644 ${./explorer/node-banner.svg} $out/node-banner.svg
      install -m 0644 ${./explorer/robots.txt} $out/robots.txt
    '';
  });

  seeds = [
    "z6MkmMcXpKKc9GvEsoJnxJVrUJXmQ6mjfFk4MvTZoNuvGyqB@seed1.oak.radicle.garden:8776"
    "z6MkrH73xTTzF5MMKrYWyu6rbSs7U6fF5TZKQWmvSab5PHkZ@seed2.oak.radicle.garden:8776"
  ];
  # They have seeded nothing since 2026-12-22, but still relay announcements.
  relays = [
    "z6MkrLMMsiPWUcNPHcRajuMi9mDfYckSoJyPwwnknocNYPm7@iris.radicle.network:8776"
    "z6Mkmqogy2qEM2ummccUthFEaaHvyYmYBYh3dbe9W4ebScxo@rosa.radicle.network:8776"
  ];

  backfillScript = pkgs.writeShellApplication {
    name = "radicle-backfill";
    runtimeInputs = [
      node
      pkgs.coreutils
      pkgs.findutils
      pkgs.gnused
      pkgs.sqlite
    ];
    # xargs exits 123 when one fetch fails; the run carries on regardless.
    bashOptions = [
      "nounset"
      "pipefail"
    ];
    text = builtins.readFile ./scripts/radicle-backfill.sh;
  };
  cacheWarmScript = pkgs.writeShellApplication {
    name = "radicle-cache-warm";
    runtimeInputs = [
      pkgs.coreutils
      pkgs.curl
      pkgs.jq
    ];
    bashOptions = [
      "nounset"
      "pipefail"
    ];
    text = builtins.readFile ./scripts/radicle-cache-warm.sh;
  };
  searchKeysScript = pkgs.writeShellApplication {
    name = "radicle-search-keys";
    runtimeInputs = [
      pkgs.coreutils
      pkgs.curl
      pkgs.jq
    ];
    text = builtins.readFile ./scripts/radicle-search-keys.sh;
  };

  # Our units that read the node's state run confined like the module's own:
  # the same chroot, the same config.json and public key, and node.db's
  # directory, which SQLite readers write their -shm file into.
  confined =
    {
      packages ? [ ],
      socketBind ? [ ],
    }:
    {
      environment = {
        HOME = home;
        RAD_HOME = home;
        RUST_BACKTRACE = "1";
      };
      path = [ pkgs.gitMinimal ];
      confinement = {
        enable = true;
        mode = "full-apivfs";
        packages = [
          pkgs.gitMinimal
          pkgs.iana-etc
          (lib.getLib pkgs.nss)
          pkgs.tzdata
        ]
        ++ packages;
      };
      serviceConfig = {
        User = "radicle";
        Group = "radicle";
        StateDirectory = "radicle";
        StateDirectoryMode = "0750";
        WorkingDirectory = home;
        BindReadOnlyPaths = [
          "${config.services.radicle.configFile}:${home}/config.json"
          "${pkgs.writeText "radicle.pub" cfg.publicKey}:${home}/keys/radicle.pub"
          "${config.security.pki.caBundle}:/etc/ssl/certs/ca-certificates.crt"
          "-/etc/resolv.conf"
          "/run/systemd"
        ];
        BindPaths = [ nodeRuntime ];
        AmbientCapabilities = "";
        CapabilityBoundingSet = "";
        DeviceAllow = "";
        LockPersonality = true;
        MemoryDenyWriteExecute = true;
        NoNewPrivileges = true;
        PrivateTmp = true;
        ProcSubset = "pid";
        ProtectClock = true;
        ProtectHome = true;
        ProtectHostname = true;
        ProtectKernelLogs = true;
        ProtectProc = "invisible";
        ProtectSystem = "strict";
        RemoveIPC = true;
        RestrictAddressFamilies = [
          "AF_UNIX"
          "AF_INET"
          "AF_INET6"
        ];
        RestrictNamespaces = true;
        RestrictRealtime = true;
        RestrictSUIDSGID = true;
        RuntimeDirectoryMode = "0700";
        SocketBindDeny = [ "any" ];
        SystemCallFilter = [
          "@system-service"
          "~@aio"
          "~@chown"
          "~@keyring"
          "~@memlock"
          "~@privileged"
          "~@resources"
          "~@setuid"
          # git upload-pack and timeout(1) set timers.
          "@timer"
        ];
        SystemCallArchitectures = "native";
        UMask = "0066";
      }
      // lib.optionalAttrs (socketBind != [ ]) { SocketBindAllow = socketBind; };
    };
in
{
  imports = [ ../radicle-node-db.nix ];

  options.services.ghostrack-radicle-seed = {
    enable = lib.mkEnableOption "the GhostRack Radicle seed";
    publicKey = lib.mkOption {
      type = lib.types.str;
      description = "The node's SSH public key, without a comment.";
    };
    externalAddresses = lib.mkOption {
      type = lib.types.listOf lib.types.str;
      description = "Addresses other nodes reach this node at, as HOST:PORT.";
    };
    listenPort = lib.mkOption {
      type = lib.types.port;
      default = 8776;
      description = "The port radicle-node listens on.";
    };
    hostName = lib.mkOption {
      type = lib.types.str;
      description = "The public name of the seed's website.";
    };
  };

  config = lib.mkIf cfg.enable {
    nixpkgs.overlays = [ (import ./packages.nix) ];
    services.ghostrack-radicle-node-db = {
      enable = true;
      runtimeDirectory = nodeRuntime;
      nodeDirectory = "${home}/node";
    };
    # nixpkgs marks radicle-node insecure for private repositories, whose
    # traffic between nodes is neither encrypted nor authenticated. This seed
    # serves public repositories only.
    nixpkgs.config.permittedInsecurePackages = [ "radicle-node-${pins.radicle-node.version}" ];

    environment.systemPackages = [
      node
      pkgs.rsync
      pkgs.sqlite
    ];

    systemd.tmpfiles.rules = [
      "d ${secrets} 0700 root root -"
      # Made at boot, so units that bind it can start before the node.
      "d ${nodeRuntime} 0700 radicle radicle -"
      "d ${nginxCache} 0750 ${config.services.nginx.user} ${config.services.nginx.group} -"
      "d ${nginxCache}/radicle 0700 ${config.services.nginx.user} ${config.services.nginx.group} -"
      "d ${nginxCache}/tmp 0700 ${config.services.nginx.user} ${config.services.nginx.group} -"
    ];

    services.radicle = {
      enable = true;
      inherit (cfg) publicKey;
      privateKey = radicleKey;
      node = {
        listenAddress = "0.0.0.0";
        inherit (cfg) listenPort;
      };
      settings = {
        publicExplorer = "https://${cfg.hostName}/nodes/$host/$rid$path";
        preferredSeeds = seeds;
        cli.hints = false;
        node = {
          alias = "ghostrack";
          peers.type = "dynamic";
          connect = seeds ++ relays;
          inherit (cfg) externalAddresses;
          network = "main";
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
            fetchConcurrency = 4;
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
              inbound = 2048;
              outbound = 16;
            };
            fetchPackReceive = "500.0 MiB";
            fetchTimeout = 300;
          };
          workers = 16;
          seedingPolicy = {
            default = "allow";
            scope = "all";
          };
        };
        web = {
          description = "Public Radicle seed by GhostRack. Seeds every repository on the network.";
          avatarUrl = "https://${cfg.hostName}/node-avatar.svg";
          bannerUrl = "https://${cfg.hostName}/node-banner.svg";
        };
      };
    };

    systemd.services.radicle-node = {
      unitConfig.ConditionPathExists = radicleKey;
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
        # The seccomp filter forbids setrlimit, so the limit is set here.
        LimitNOFILE = 65536;
        RuntimeDirectory = [ "radicle-node" ];
        RuntimeDirectoryPreserve = "yes";
        # The node runs `ssh -V` when it starts and exits if that fails. ssh
        # looks its user up first, and the chroot has no /etc/passwd of its own.
        BindReadOnlyPaths = [ "/etc/passwd" ];
        # The node asks the kernel for a route before it picks an address to
        # dial. Unable to ask, it takes every address for reachable, and an
        # IPv6 one on a host without IPv6 is then dialled again without pause.
        RestrictAddressFamilies = [ "AF_NETLINK" ];
        # Run as the node's user, which owns the state directory.
        ExecStartPre = [
          "${pkgs.coreutils}/bin/mkdir -p ${home}/node"
          "${pkgs.coreutils}/bin/ln -sfn ${nodeRuntime}/node.db ${home}/node/node.db"
        ];
      };
    };

    systemd.services.radicle-httpd = lib.mkMerge [
      (confined {
        packages = [ httpd ];
        socketBind = [ "tcp:${toString httpdPort}" ];
      })
      {
        description = "Radicle HTTP daemon";
        after = [
          "network.target"
          "radicle-node.service"
          "radicle-search-keys.service"
        ];
        # Search is optional: without its keys, httpd serves from storage.
        wants = [
          "radicle-node.service"
          "radicle-search-keys.service"
        ];
        wantedBy = [ "multi-user.target" ];
        unitConfig.ConditionPathExists = radicleKey;
        environment = {
          RUST_LOG = "warn";
          # SQLite spills sorts to temporary files: keep them in RAM.
          SQLITE_TMPDIR = "/run/radicle-httpd";
          # A large commit page fills gigabytes, and glibc keeps the freed
          # memory in per-thread arenas. Return it instead.
          MALLOC_ARENA_MAX = "2";
          MALLOC_MMAP_THRESHOLD_ = "131072";
          MALLOC_TRIM_THRESHOLD_ = "131072";
        };
        serviceConfig = {
          ExecStart = "${lib.getExe' httpd "radicle-httpd"} --listen 127.0.0.1:${toString httpdPort}";
          EnvironmentFile = "-${keysDir}/httpd.env";
          RuntimeDirectory = [ "radicle-httpd" ];
          LimitNOFILE = 65536;
          # One huge diff restarts httpd rather than starving the node.
          MemoryMax = "3G";
          # Only httpd is told to stop: it ends its git processes itself, once
          # the requests they serve are finished. It gets 20 seconds for that.
          KillMode = "mixed";
          TimeoutStopSec = 20;
          Restart = "always";
          RestartSec = 3;
        };
      }
    ];

    systemd.services.radicle-search = lib.mkMerge [
      (confined { packages = [ httpd ]; })
      {
        description = "Radicle search indexer";
        after = [
          "network.target"
          "radicle-node.service"
          "meilisearch.service"
          "radicle-search-keys.service"
        ];
        wants = [ "radicle-node.service" ];
        requires = [ "radicle-search-keys.service" ];
        wantedBy = [ "multi-user.target" ];
        # It reads node.db, which exists only once the node has run.
        unitConfig.ConditionPathExists = [
          radicleKey
          meiliKey
        ];
        environment.RUST_LOG = "info";
        serviceConfig = {
          ExecStart = lib.getExe' httpd "radicle-search";
          EnvironmentFile = "${keysDir}/search.env";
          Restart = "always";
          RestartSec = 5;
        };
      }
    ];

    services.meilisearch = {
      enable = true;
      listenAddress = "127.0.0.1";
      listenPort = 7700;
      masterKeyFile = meiliKey;
      settings = {
        env = "production";
        # Indexing takes two thirds of the RAM and half the CPUs by default.
        max_indexing_memory = "1 GiB";
        max_indexing_threads = 1;
      };
    };
    systemd.services.meilisearch.unitConfig.ConditionPathExists = meiliKey;

    systemd.services.radicle-search-keys = {
      description = "Meilisearch keys for radicle-httpd and radicle-search";
      after = [ "meilisearch.service" ];
      requires = [ "meilisearch.service" ];
      wantedBy = [ "multi-user.target" ];
      unitConfig.ConditionPathExists = meiliKey;
      environment.KEYS_DIR = keysDir;
      serviceConfig = {
        Type = "oneshot";
        RemainAfterExit = true;
        ExecStart = lib.getExe searchKeysScript;
        LoadCredential = [ "meili-master:${meiliKey}" ];
        RuntimeDirectory = "radicle-search-keys";
        RuntimeDirectoryMode = "0700";
        RuntimeDirectoryPreserve = "yes";
        CapabilityBoundingSet = "";
        NoNewPrivileges = true;
        PrivateDevices = true;
        PrivateTmp = true;
        ProtectHome = true;
        ProtectSystem = "strict";
        RestrictAddressFamilies = [
          "AF_UNIX"
          "AF_INET"
          "AF_INET6"
        ];
      };
    };

    systemd.services.radicle-backfill = lib.mkMerge [
      (confined { packages = [ backfillScript ]; })
      {
        description = "Fetch Radicle repositories known but not stored yet";
        after = [ "radicle-node.service" ];
        requires = [ "radicle-node.service" ];
        unitConfig.ConditionPathExists = radicleKey;
        environment = {
          BACKFILL_JOBS = "6";
          BACKFILL_WORK_DIR = "/run/radicle-backfill";
        };
        serviceConfig = {
          Type = "oneshot";
          Nice = 10;
          ExecStart = lib.getExe backfillScript;
          RuntimeDirectory = [ "radicle-backfill" ];
        };
      }
    ];
    systemd.timers.radicle-backfill = {
      description = "Backfill Radicle repositories every 6 hours";
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnBootSec = "15min";
        OnUnitInactiveSec = "6h";
      };
    };

    systemd.services.radicle-cache-warm = {
      description = "Warm the Radicle explorer API cache";
      after = [ "nginx.service" ];
      unitConfig.ConditionPathExists = radicleKey;
      environment.RADICLE_WEB_HOST = cfg.hostName;
      serviceConfig = {
        Type = "oneshot";
        DynamicUser = true;
        ExecStart = lib.getExe cacheWarmScript;
        CapabilityBoundingSet = "";
        NoNewPrivileges = true;
        PrivateDevices = true;
        ProtectHome = true;
        ProtectSystem = "strict";
      };
    };
    systemd.timers.radicle-cache-warm = {
      description = "Warm the Radicle explorer API cache every 5 minutes";
      wantedBy = [ "timers.target" ];
      timerConfig = {
        OnBootSec = "2min";
        OnUnitActiveSec = "5min";
      };
    };

    services.nginx = {
      enable = true;
      eventsConfig = "worker_connections 4096;";
      httpConfig = ''
        sendfile on;
        server_tokens off;
        access_log off;
        gzip on;
        gzip_types text/css application/javascript application/json image/svg+xml;
        # The API cache and proxy buffers stay in RAM, off the disk.
        proxy_cache_path ${nginxCache}/radicle levels=1:2 keys_zone=radicle:50m max_size=512m inactive=7d use_temp_path=off;
        proxy_temp_path ${nginxCache}/tmp;
        # Crawlers that ignore robots.txt and reload every page uncached.
        map $http_user_agent $blocked_crawler { default 0; ~*ExaSearchBot 1; }
        server {
            listen 80 default_server;
            listen [::]:80 default_server;
            server_name ${cfg.hostName} _;
            root ${explorer};
            if ($blocked_crawler) { return 403; }
            location /api/ {
                proxy_pass http://127.0.0.1:${toString httpdPort};
                proxy_set_header Host $host;
                proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
                proxy_set_header X-Forwarded-Proto https;
                proxy_read_timeout 300s;
                proxy_cache radicle;
                proxy_cache_valid 200 60s;
                proxy_cache_use_stale error timeout updating http_500 http_502 http_503 http_504;
                proxy_cache_background_update on;
                proxy_cache_lock on;
                proxy_cache_lock_timeout 30s;
                add_header X-Cache $upstream_cache_status;
            }
            # git clone over HTTPS: /<rid>.git/info/refs, /<rid>.git/git-upload-pack
            location ~ ^/[^/]+\.git(/|$) {
                proxy_pass http://127.0.0.1:${toString httpdPort};
                proxy_set_header Host $host;
                proxy_buffering off;
                proxy_request_buffering off;
                proxy_read_timeout 600s;
                client_max_body_size 64m;
            }
            # Blobs go out at the client's pace, never spooled into /run.
            location /raw/ {
                proxy_pass http://127.0.0.1:${toString httpdPort};
                proxy_set_header Host $host;
                proxy_max_temp_file_size 0;
            }
            location /assets/ { expires 30d; add_header Cache-Control "public, immutable"; }
            location = /index.html { add_header Cache-Control "no-cache"; }
            location / { try_files $uri $uri/ /index.html; add_header Cache-Control "no-cache"; }
        }
      '';
    };
    systemd.services.nginx.serviceConfig.ReadWritePaths = [ nginxCache ];
  };
}
