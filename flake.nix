{
  description = "The Radicle CI and Artifact nodes of the GhostRack CI app";

  inputs.nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.11";

  outputs =
    { self, nixpkgs }:
    let
      system = "x86_64-linux";
      pkgs = nixpkgs.legacyPackages.${system};
    in
    {
      packages.${system} = {
        ghostrack-artifact-node = pkgs.callPackage ./nix/artifact-node-package.nix { };
        ghostrack-ci-source-node = pkgs.callPackage ./nix/ci-source-node.nix { };
        ghostrack-ci-adapter = pkgs.callPackage ./nix/adapter.nix { };
      };

      # The node's units. radicle-node, radicle-ci-broker and
      # radicle-artifact come from the caller's pkgs.
      nixosModules.ci-node = ./nix/ci-node.nix;

      # A Radicle Artifact node's unit.
      nixosModules.artifact-node = ./nix/artifact-node.nix;

      checks.${system} = {
        ci-node = import ./nix/checks.nix {
          inherit nixpkgs;
          module = self.nixosModules.ci-node;
        };
        artifact-node = import ./nix/artifact-node-checks.nix {
          inherit nixpkgs;
          module = self.nixosModules.artifact-node;
        };
      };
    };
}
