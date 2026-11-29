{
  description = "Meridian Agent builds and development environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-26.05";
    fenix = {
      url = "github:nix-community/fenix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
    git-hooks = {
      url = "github:cachix/git-hooks.nix";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs =
    {
      nixpkgs,
      fenix,
      git-hooks,
      ...
    }:
    let
      ciSystem = "x86_64-linux";
      developmentSystems = [
        "aarch64-darwin"
        "aarch64-linux"
        "x86_64-linux"
      ];
      forAllDevelopmentSystems = nixpkgs.lib.genAttrs developmentSystems;
      workspaceManifest = fromTOML (builtins.readFile ./Cargo.toml);
      version = workspaceManifest.workspace.package.version;

      pkgsFor = system: import nixpkgs { inherit system; };
      rustToolchainFor =
        system:
        fenix.packages.${system}.stable.withComponents [
          "cargo"
          "clippy"
          "rust-src"
          "rustc"
        ];
      rustfmtFor = system: fenix.packages.${system}.complete.withComponents [ "rustfmt" ];
      hooksFor =
        system:
        let
          pkgs = pkgsFor system;
          rustToolchain = rustToolchainFor system;
          clippy = pkgs.writeScriptBin "meridian-clippy" ''
            #!${pkgs.nushell}/bin/nu
            $env.PATH = ($env.PATH | prepend "${rustToolchain}/bin" | prepend "${pkgs.stdenv.cc}/bin")
            $env.CLIPPY_CONF_DIR = $env.PWD
            ^${rustToolchain}/bin/cargo clippy --locked --workspace --all-targets --all-features -- -D warnings
          '';
        in
        git-hooks.lib.${system}.run {
          src = ./.;
          hooks = {
            rustfmt = {
              enable = true;
              packageOverrides = {
                cargo = rustToolchain;
                rustfmt = rustfmtFor system;
              };
            };
            clippy = {
              enable = true;
              package = clippy;
              entry = "${clippy}/bin/meridian-clippy";
              files = "\\.rs$|(^|/)(Cargo\\.(toml|lock)|clippy\\.toml|rust-toolchain\\.toml)$";
            };
            nixfmt.enable = true;
            statix.enable = true;
            taplo = {
              enable = true;
              args = [
                "--config"
                "taplo.toml"
              ];
            };
            sqlfluff = {
              enable = true;
              name = "SQLFluff";
              package = pkgs.sqlfluff;
              entry = "${pkgs.sqlfluff}/bin/sqlfluff fix";
              files = "^crates/.*\\.sql$";
              excludes = [ "^crates/meridian-store/migrations/" ];
            };
            actionlint.enable = true;
          };
        };
      rustPlatformFor =
        system:
        let
          pkgs = pkgsFor system;
          rustToolchain = rustToolchainFor system;
        in
        pkgs.makeRustPlatform {
          cargo = rustToolchain;
          rustc = rustToolchain;
        };
      rustSource =
        let
          inherit (pkgsFor ciSystem) lib;
        in
        lib.fileset.toSource {
          root = ./.;
          fileset = lib.fileset.unions [
            ./Cargo.lock
            ./Cargo.toml
            ./sample
            ./crates/meridian-store/migrations
            (lib.fileset.fileFilter (
              file: file.hasExt "rs" || file.hasExt "sql" || file.name == "Cargo.toml"
            ) ./crates)
          ];
        };

      meridianAgent =
        let
          pkgs = pkgsFor ciSystem;
          rustPlatform = rustPlatformFor ciSystem;
        in
        rustPlatform.buildRustPackage {
          pname = "meridian-agent";
          inherit version;

          src = rustSource;
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [
            "--workspace"
            "--all-features"
          ];
          cargoTestFlags = [
            "--workspace"
            "--all-features"
          ];
          preCheck = ''
            export SSL_CERT_FILE="${pkgs.cacert}/etc/ssl/certs/ca-bundle.crt"
          '';
          strictDeps = true;

          meta = {
            description = "Customer-controlled Meridian Agent runtime";
            homepage = "https://github.com/fallcreekforge/meridian-agent";
            license = pkgs.lib.licenses.asl20;
            mainProgram = "meridian";
          };
        };

      meridianAgentWindowsX86_64 =
        let
          crossPkgs = import nixpkgs {
            localSystem = ciSystem;
            crossSystem = nixpkgs.lib.systems.examples.mingwW64;
          };
          target = crossPkgs.stdenv.hostPlatform.rust.rustcTarget;
          rustToolchain =
            with fenix.packages.${ciSystem};
            combine [
              stable.cargo
              stable.rustc
              targets.${target}.stable.rust-std
            ];
          rustPlatform = crossPkgs.makeRustPlatform {
            cargo = rustToolchain;
            rustc = rustToolchain;
          };
        in
        rustPlatform.buildRustPackage {
          pname = "meridian-agent-windows";
          inherit version;

          src = rustSource;
          cargoLock.lockFile = ./Cargo.lock;
          cargoBuildFlags = [
            "--workspace"
            "--all-features"
          ];
          doCheck = false;
          strictDeps = true;

          meta = {
            description = "Windows x86-64 GNU portability build for Meridian Agent";
            homepage = "https://github.com/fallcreekforge/meridian-agent";
            license = crossPkgs.lib.licenses.asl20;
            mainProgram = "meridian";
          };
        };

      repositoryQuality =
        let
          pkgs = pkgsFor ciSystem;
          rustPlatform = rustPlatformFor ciSystem;
          rustToolchain = rustToolchainFor ciSystem;
          rustfmt = rustfmtFor ciSystem;
          hooks = hooksFor ciSystem;
        in
        pkgs.stdenv.mkDerivation {
          pname = "meridian-agent-repository-quality";
          inherit version;

          src = ./.;
          cargoDeps = rustPlatform.importCargoLock {
            lockFile = ./Cargo.lock;
          };
          nativeBuildInputs = hooks.enabledPackages ++ [
            pkgs.git
            hooks.config.package
            rustPlatform.cargoSetupHook
            rustToolchain
            rustfmt
          ];
          strictDeps = true;
          dontConfigure = true;
          dontUsePytestCheck = true;

          buildPhase = ''
            runHook preBuild

            export CLIPPY_CONF_DIR="$PWD"
            export RUSTFMT="${rustfmt}/bin/rustfmt"
            export TAPLO_CONFIG="$PWD/taplo.toml"
            export PRE_COMMIT_HOME="$TMPDIR/pre-commit"
            git init --quiet
            git add .
            pre-commit run --all-files --config ${hooks.config.configFile}

            runHook postBuild
          '';

          installPhase = ''
            runHook preInstall
            touch "$out"
            runHook postInstall
          '';
        };
    in
    {
      packages.${ciSystem} = {
        default = meridianAgent;
        meridian-agent = meridianAgent;
        meridian-agent-windows-x86_64 = meridianAgentWindowsX86_64;
        # Compatibility aliases for existing package selectors.
        meridian-client = meridianAgent;
        meridian-client-windows-x86_64 = meridianAgentWindowsX86_64;
      };

      checks.${ciSystem} = {
        meridian-agent = meridianAgent;
        repository-quality = repositoryQuality;
        meridian-agent-windows-x86_64 = meridianAgentWindowsX86_64;
        migration-workflow =
          let
            pkgs = pkgsFor ciSystem;
          in
          pkgs.runCommand "meridian-agent-migration-workflow"
            {
              nativeBuildInputs = [
                pkgs.atlas
                pkgs.git
                pkgs.nushell
                pkgs.sqlite
              ];
            }
            ''
              nu ${./tests/migrations.nu} ${./scripts/database-migrations.nu}
              touch "$out"
            '';
      };

      devShells = forAllDevelopmentSystems (
        system:
        let
          pkgs = pkgsFor system;
          rustToolchain = rustToolchainFor system;
          rustfmt = rustfmtFor system;
          hooks = hooksFor system;
          clippyConfDir = pkgs.linkFarm "meridian-clippy-configuration" {
            "clippy.toml" = ./clippy.toml;
          };
        in
        {
          migrations = pkgs.mkShell {
            packages = [
              pkgs.atlas
              pkgs.git
              pkgs.just
              pkgs.nushell
              pkgs.sqlite
            ];
          };

          default = pkgs.mkShell {
            packages = [
              pkgs.bacon
              rustToolchain
              rustfmt
              fenix.packages.${system}.rust-analyzer
              pkgs.actionlint
              pkgs.nushell
              pkgs.git
              pkgs.just
              pkgs.atlas
              pkgs.sqlite
              pkgs.nixfmt
              pkgs.sqlfluff
              pkgs.stdenv.cc
              pkgs.statix
              pkgs.cargo-deny
              pkgs.cargo-expand
              pkgs.cargo-fuzz
              pkgs.cargo-nextest
              pkgs.evcxr
              pkgs.taplo
            ]
            ++ hooks.enabledPackages
            ++ [ hooks.config.package ];

            CARGO_NET_GIT_FETCH_WITH_CLI = "true";
            CLIPPY_CONF_DIR = "${clippyConfDir}";
            RUSTFMT = "${rustfmt}/bin/rustfmt";
            TAPLO_CONFIG = "${./taplo.toml}";

            shellHook = ''
              ${hooks.shellHook}

              # Make an interactive development shell Nushell by default. The
              # TTY check preserves `nix develop -c <command>` for automation.
              if [ -t 0 ] && [ -z "''${NU_VERSION:-}" ]; then
                exec nu
              fi
            '';
          };
        }
      );

      formatter = forAllDevelopmentSystems (system: (pkgsFor system).nixfmt);

      herculesCI.ciSystems = [ ciSystem ];
    };
}
