{inputs, ...}: {
  imports = [inputs.treefmt-nix.flakeModule];
  perSystem.treefmt = {
    projectRootFile = "flake.nix";
    programs.alejandra.enable = true;
    programs.gofmt.enable = true;
    programs.prettier = {
      enable = true;
      includes = ["*.md" "*.json" "*.yml" "*.yaml"];
      excludes = ["web/package-lock.json"];
    };
  };
}
