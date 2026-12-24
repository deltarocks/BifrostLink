{
  description = "Bifrostlink";
  inputs = {
    nixpkgs.url = "github:nixos/nixpkgs/release-26.11";
    flake-parts = {
      url = "github:hercules-ci/flake-parts";
      inputs.nixpkgs-lib.follows = "nixpkgs";
    };
    rust-overlay = {
      url = "github:oxalica/rust-overlay";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    crane.url = "github:ipetkov/crane";
    shelly.url = "github:CertainLach/shelly";
  };
  outputs =
    inputs:
    inputs.flake-parts.lib.mkFlake { inherit inputs; } {
      imports = [ inputs.shelly.flakeModule ];
      systems = inputs.nixpkgs.lib.systems.flakeExposed;
      perSystem =
        {
          system,
          pkgs,
          lib,
          ...
        }:
        let
          rust = pkgs.rust-bin.fromRustupToolchainFile ./rust-toolchain.toml;
          craneLib = (inputs.crane.mkLib pkgs).overrideToolchain rust;
        in
        {
          _module.args.pkgs = import inputs.nixpkgs {
            inherit system;
            overlays = [ inputs.rust-overlay.overlays.default ];
          };
          packages =
            let
              bifrostlink-pds2 = craneLib.buildPackage {
                inherit
                  (craneLib.crateNameFromCargoToml { cargoToml = ./crates/bifrostlink-pds2/Cargo.toml; })
                  pname
                  version
                  ;
                src = lib.cleanSourceWith {
                  src = ./.;
                  filter =
                    path: type: craneLib.filterCargoSources path type || lib.hasSuffix ".pds" path;
                  name = "source";
                };
                cargoExtraArgs = "--locked -p bifrostlink-pds2";
                strictDeps = true;
                meta.mainProgram = "bifrostlink-pds2";
              };
            in
            {
              inherit bifrostlink-pds2;
              default = bifrostlink-pds2;
            };
          shelly.shells.default = {
            factory = craneLib.devShell;
            packages = with pkgs; [
              rust
              cargo-edit
              cargo-outdated
              lld
              hyperfine
              valgrind
              graphviz
              cargo-release
              rustPlatform.bindgenHook
              pam
              lean4
            ];
          };
        };
    };
}
