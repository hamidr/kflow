{
  description = "kflow: lazy, pull-based, back-pressured async streams for C++20";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixpkgs-unstable";
    flake-parts.url = "github:hercules-ci/flake-parts";
  };

  outputs = inputs@{ flake-parts, ... }:
    flake-parts.lib.mkFlake { inherit inputs; } {
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "aarch64-darwin"
        "x86_64-darwin"
      ];

      perSystem = { pkgs, ... }:
        let
          stdenv =
            if pkgs.stdenv.hostPlatform.isDarwin
            then pkgs.llvmPackages_22.stdenv
            else pkgs.stdenv;

          kflow = stdenv.mkDerivation {
            pname = "kflow";
            version = "0.1.0";
            src = ./.;
            nativeBuildInputs = [
              pkgs.cmake
            ];
            cmakeFlags = [
              "-DKFLOW_BUILD_TESTS=ON"
            ];
            doCheck = true;
            checkPhase = ''
              ctest --output-on-failure
            '';
          };
        in
        {
          packages = {
            inherit kflow;
            default = kflow;
          };

          devShells.default = (pkgs.mkShell.override { inherit stdenv; }) {
            packages = [
              pkgs.cmake
              pkgs.pkg-config
            ];
          };
        };
    };
}
