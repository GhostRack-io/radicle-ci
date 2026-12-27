# The Radicle packages, at the versions in ./pins.nix and with our patches.
# Builds on the nixpkgs packages and changes only what differs.
final: prev:
let
  pins = import ./pins.nix;
  explorerRepo = pins.radicle-explorer-repo;
in
{
  radicle-node =
    (prev.radicle-node.override {
      inherit (pins.radicle-node) version srcHash cargoHash;
    }).overrideAttrs
      (old: {
        patches = (old.patches or [ ]) ++ [
          # Refuse a fetch whose remote sent no canonical rad/id instead of
          # panicking the worker.
          ./patches/heartwood-missing-rad-id.patch
          # Upstream 2f930e3561: terminate transports whose socket is dead.
          ./patches/heartwood-dead-socket.patch
          # Keep the action queue, the peers' write buffers and the relay map
          # bounded (GBs held after peers subscribed to a busy seed).
          ./patches/heartwood-bounded-queues.patch
          # Remember which repositories are public instead of opening each one for
          # every announcement a subscribing peer is sent (minutes at a time on
          # a busy seed).
          ./patches/heartwood-public-repos.patch
          # Limit how often one node's inventory is relayed, and our own sent:
          # limits.inventoryRelayInterval, off by default.
          ./patches/heartwood-inventory-relay-interval.patch
          # Read at most 4 GB of signed refs history per fetch, and block a
          # repository that cannot be cloned within that.
          ./patches/heartwood-signed-refs-history-limit.patch
          # Repositories whose founder never published `rad/root` can be stored
          # and pulled again. In 1.11.0.
          ./patches/heartwood-founder-identity-root.patch
        ];
      });

  # The build of this workspace also installs radicle-search.
  radicle-httpd = prev.radicle-httpd.overrideAttrs (old: {
    inherit (pins.radicle-httpd) version cargoHash;
    src = old.src.override {
      tag = null;
      inherit (explorerRepo) rev;
      inherit (pins.radicle-httpd) hash;
    };
    # The source root is explorer/, the patch paths start above it.
    patches = (old.patches or [ ]) ++ [
      ./patches/radicle-httpd-sort-by-id.patch
      # Refuse commits and diffs over 10 MiB of file content: one took
      # httpd to 7.5 GB.
      ./patches/radicle-httpd-diff-limit.patch
    ];
    patchFlags = [ "-p2" ];
  });

  radicle-explorer = prev.radicle-explorer.overrideAttrs (
    finalAttrs: old: {
      version = "0-unstable-${explorerRepo.date}";
      src = old.src.override {
        inherit (explorerRepo) rev;
        inherit (pins.radicle-explorer) hash;
      };
      # buildNpmPackage takes its dependencies from its own arguments, so they
      # are fetched again from the new source here.
      npmDeps = final.fetchNpmDeps {
        name = "${finalAttrs.pname}-${finalAttrs.version}-npm-deps";
        inherit (finalAttrs) src;
        hash = pins.radicle-explorer.npmDepsHash;
      };
      patches = (old.patches or [ ]) ++ [
        ./patches/radicle-explorer-sort-all-by-activity.patch
        # Say that a commit or diff is too large where radicle-httpd refuses it
        # (radicle-httpd-diff-limit.patch), and keep such a patch's page.
        ./patches/radicle-explorer-diff-too-large.patch
      ];
      doCheck = true;
      checkPhase = ''
        runHook preCheck
        pushd explorer
        npx tsc --noEmit
        npx svelte-check --tsconfig tsconfig.json --config ./vite.config.ts \
          --compiler-warnings options_missing_custom_element:ignore
        # The tests expect the default configuration; the build has ours already.
        rm -f config/local.json
        npm run test:unit
        popd
        runHook postCheck
      '';
    }
  );

  radicle-ci-broker = prev.radicle-ci-broker.overrideAttrs (old: {
    inherit (pins.radicle-ci-broker) version cargoHash;
    src = old.src.override {
      tag = "v${pins.radicle-ci-broker.version}";
      inherit (pins.radicle-ci-broker) hash;
    };
    patches = (old.patches or [ ]) ++ [
      # A delegate's first fetch on this node (a clone) is history: it
      # queues no CI event for the refs it brings.
      ./patches/radicle-ci-broker-first-fetch.patch
      # Wait for events instead of spinning while every queued one is for a
      # repository with a run in progress.
      ./patches/radicle-ci-broker-wait-when-blocked.patch
    ];
  });

  radicle-artifact = prev.radicle-artifact.overrideAttrs (old: {
    inherit (pins.radicle-artifact) version cargoHash;
    src = old.src.override {
      inherit (pins.radicle-artifact) seed hash;
      tag = "releases/${pins.radicle-artifact.version}";
    };
  });

  meilisearch = prev.meilisearch.overrideAttrs (old: {
    inherit (pins.meilisearch) version cargoHash;
    src = old.src.override {
      tag = null;
      inherit (pins.meilisearch) rev hash;
    };
  });
}
