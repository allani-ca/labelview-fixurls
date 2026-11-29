{
  systems = ["x86_64-linux" "aarch64-linux" "aarch64-darwin" "x86_64-darwin"];
  perSystem = {
    pkgs,
    config,
    ...
  }: {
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
    devShells.default = pkgs.mkShell {packages = [pkgs.go config.treefmt.build.wrapper];};
  };
}
