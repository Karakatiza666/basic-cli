# Temporary supplement until roc-overlay records these nightlies: that of the pinned
# release (`compiler` in release.json) and that of the development shell. Reuse its
# installation and wrapping recipe, with the official archives and digests.
final: prev: {
  rocpkgs =
    prev.rocpkgs
    // builtins.mapAttrs (
      tag:
      { commit, sources }:
      let
        source = sources.${prev.stdenv.hostPlatform.system};
      in
      prev.rocpkgs.default.overrideAttrs (old: {
        version = tag;
        src = final.fetchurl source;
        passthru = old.passthru // {
          inherit tag source;
          compilerVersion = tag;
          compilerCommit = commit;
        };
        meta = old.meta // {
          changelog = "https://github.com/roc-lang/nightlies/releases/tag/${tag}";
        };
      })
    ) (builtins.fromJSON (builtins.readFile ./roc-nightly-sources.json));
}
