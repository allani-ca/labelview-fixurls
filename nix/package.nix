{
  systems = ["x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin"];
  perSystem = {
    pkgs,
    config,
    ...
  }: let
    labelviewWeb = pkgs.buildNpmPackage {
      pname = "labelview-web";
      version = "0-unstable";
      src = pkgs.lib.fileset.toSource {
        root = ../web;
        fileset = pkgs.lib.fileset.unions [
          ../web/package.json
          ../web/package-lock.json
          ../web/tsconfig.json
          ../web/vite.config.ts
          ../web/index.html
          ../web/src
        ];
      };
      npmDepsHash = "sha256-ZiOtLGFUb5+6q5cE75a509mpudbYFsmefRT4gkD4pH8=";
      installPhase = ''
        runHook preInstall
        cp -r dist $out
        runHook postInstall
      '';
    };
  in {
    packages.labelview = pkgs.buildGoModule {
      pname = "labelview";
      version = "0-unstable";
      src = pkgs.lib.fileset.toSource {
        root = ../.;
        fileset = pkgs.lib.fileset.unions [../go.mod ../go.sum ../cmd ../internal ../lexicon];
      };
      vendorHash = "sha256-AoxxQy4uiseCE5R0iK2n66mDfRVgIASc4AVGmS2H87c=";
      env.CGO_ENABLED = 0;
      subPackages = ["cmd/labelview"];
      preBuild = ''
        rm -rf internal/httpapi/ui
        cp -r ${labelviewWeb} internal/httpapi/ui
      '';
      checkPhase = ''
        runHook preCheck
        go test ./...
        runHook postCheck
      '';
      meta = {
        description = "Lightweight AT Protocol mini-AppView and SQLite index for labels";
        homepage = "https://github.com/alyraffauf/labelview";
        license = pkgs.lib.licenses.mit;
        mainProgram = "labelview";
      };
    };
    packages.default = config.packages.labelview;
    checks.labelview = config.packages.labelview;
    devShells.default = pkgs.mkShell {packages = [pkgs.go pkgs.nodejs_22 config.treefmt.build.wrapper];};
  };
}
