# The Radicle packages, at the versions in ./pins.nix and with our patches.
# Builds on the nixpkgs packages and changes only what differs.
final: prev:
let
  pins = import ./pins.nix;
  explorerRepo = pins.radicle-explorer-repo;

  # The node, radicle-httpd and rad-artifact need libgit2 2.0, and nixpkgs has
  # 1.9. Their libgit2-sys crate carries a copy, which nixpkgs' cargo hook
  # forbids for every package; this runs after the hook. Remove it, and the
  # buildInputs that leave libgit2 out, once the locked nixpkgs has libgit2 2.0.
  useBundledLibgit2 = ''
    export LIBGIT2_NO_VENDOR=0
  '';
in
{
  radicle-node =
    (prev.radicle-node.override {
      inherit (pins.radicle-node) version srcHash cargoHash;
    }).overrideAttrs
      (old: {
        buildInputs = [ ];
        preBuild = old.preBuild + useBundledLibgit2;
        nativeCheckInputs = old.nativeCheckInputs ++ [ final.openssh ];
        # Our patches have tests in these two as well.
        cargoTestFlags = old.cargoTestFlags ++ [
          "--package=radicle-fetch"
          "--package=radicle-protocol"
        ];
        # nixpkgs skips it by its name before 1.11.0.
        checkFlags = old.checkFlags ++ [
          "--skip=service::message::tests::node_announcement_validate"
        ];
        patches = (old.patches or [ ]) ++ [
          # Keep the action queue, the peers' write buffers and the relay map
          # bounded (GBs held after peers subscribed to a busy seed).
          ./patches/heartwood-bounded-queues.patch
          # Remember which repositories are public instead of opening each one
          # again and again for the announcements peers are sent (minutes at a
          # time on a busy seed).
          ./patches/heartwood-public-repos.patch
          # Limit how often one node's inventory is relayed, and our own sent:
          # limits.inventoryRelayInterval, off by default.
          ./patches/heartwood-inventory-relay-interval.patch
          # Read at most 4 GB of signed refs history per fetch, and block a
          # repository that cannot be cloned within that.
          ./patches/heartwood-signed-refs-history-limit.patch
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
    buildInputs = [ final.zstd ];
    preBuild = (old.preBuild or "") + useBundledLibgit2;
    # A test calls ps.
    nativeCheckInputs = old.nativeCheckInputs ++ [ final.procps ];
    # The source root is explorer/, the patch paths start above it.
    patches = (old.patches or [ ]) ++ [
      ./patches/radicle-httpd-sort-by-id.patch
      ./patches/radicle-httpd-search-by-rid.patch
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
      # Write a run's result to the job it was added to, not to another
      # node's job for the same commit, and give a tag's run its commit's job.
      ./patches/radicle-ci-broker-own-job.patch
    ];
  });

  radicle-job = prev.radicle-job.overrideAttrs (old: {
    inherit (pins.radicle-job) version cargoHash;
    src = old.src.override {
      tag = "releases/v${pins.radicle-job.version}";
      inherit (pins.radicle-job) hash;
    };
  });

  radicle-artifact = prev.radicle-artifact.overrideAttrs (old: {
    inherit (pins.radicle-artifact) version cargoHash;
    src = old.src.override {
      inherit (pins.radicle-artifact) seed hash;
      tag = "releases/${pins.radicle-artifact.version}";
    };
    # aws-lc-rs, which it uses since 0.25.0, links the packaged AWS-LC.
    buildInputs = [ final.aws-lc ];
    preBuild = (old.preBuild or "") + useBundledLibgit2;
  });

  meilisearch = prev.meilisearch.overrideAttrs (old: {
    inherit (pins.meilisearch) version cargoHash;
    src = old.src.override {
      tag = null;
      inherit (pins.meilisearch) rev hash;
    };
  });
}
