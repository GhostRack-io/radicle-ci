{
  description = "GhostRack's Radicle CI, its nodes and its public Radicle seed";

  inputs = {
    # The guest module every GhostRack container runs, and the nixpkgs it is
    # tested with.
    nixos-ghostrack.url = "github:GhostRack-io/nixos-ghostrack";
    nixpkgs.follows = "nixos-ghostrack/nixpkgs";
  };

  outputs =
    {
      self,
      nixpkgs,
      nixos-ghostrack,
    }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};

      # A GhostRack container that runs one of the machines below.
      machine =
        modules:
        nixpkgs.lib.nixosSystem {
          inherit system;
          modules = [ nixos-ghostrack.nixosModules.ghostrack ] ++ modules;
        };

      # What a machine's configuration must keep.
      machineCheck =
        test: name:
        import test {
          inherit (self.nixosConfigurations.${name}) config pkgs;
          inherit (nixpkgs) lib;
        };
    in
    {
      packages.${system} = {
        ghostrack-artifact-node = pkgs.callPackage ./nix/artifact-node-package.nix { };
        ghostrack-ci-source-node = pkgs.callPackage ./nix/ci-source-node.nix { };
        ghostrack-ci-adapter = pkgs.callPackage ./nix/adapter.nix { };
      };

      # The Radicle packages at pinned versions, with our patches.
      overlays.radicle = import ./nix/radicle/packages.nix;

      # The node's units. radicle-node, radicle-ci-broker, radicle-job and
      # radicle-artifact come from the caller's pkgs.
      nixosModules.ci-node = ./nix/ci-node.nix;

      # A Radicle Artifact node's unit.
      nixosModules.artifact-node = ./nix/artifact-node.nix;

      # Radicle nodes for public repositories, with selective or full seeding.
      nixosModules.radicle-node = ./nix/radicle/node.nix;
      nixosModules.radicle-seed-node = ./nix/radicle/seed-node.nix;
      nixosModules.radicle-node-db = ./nix/radicle-node-db.nix;

      # A public Radicle seed with its website and search.
      nixosModules.radicle-seed = ./nix/radicle/seed.nix;

      nixosConfigurations = {
        radicle-seed = machine [
          self.nixosModules.radicle-seed
          ./nix/machines/radicle-seed.nix
        ];

        # The Radicle CI node of the GhostRack CI app.
        radicle-ci = machine [
          { nixpkgs.overlays = [ self.overlays.radicle ]; }
          self.nixosModules.ci-node
          ./nix/machines/radicle-ci.nix
        ];

        # A Radicle Artifact node of the GhostRack CI app.
        radicle-artifact = machine [
          self.nixosModules.artifact-node
          ./nix/machines/radicle-artifact.nix
        ];
      };

      checks.${system} = {
        ci-node = import ./nix/checks.nix {
          inherit nixpkgs;
          module = self.nixosModules.ci-node;
        };
        artifact-node = import ./nix/artifact-node-checks.nix {
          inherit nixpkgs;
          module = self.nixosModules.artifact-node;
        };
        radicle-seed = machineCheck ./nix/tests/radicle-seed.nix "radicle-seed";
        radicle-ci = machineCheck ./nix/tests/radicle-ci.nix "radicle-ci";
        radicle-artifact = machineCheck ./nix/tests/radicle-artifact.nix "radicle-artifact";
      };
    };
}
