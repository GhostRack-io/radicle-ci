# Every Radicle package version the machines run. A nixpkgs update changes
# none of them: each package takes its version, source and vendor hashes from
# here rather than from nixpkgs. A source fetched by tag is still pinned by its
# hash: a moved tag fails the fetch instead of changing the build.
{
  radicle-node = {
    version = "1.10.3";
    srcHash = "sha256-xbVu+s4TQMc6fA8iUNq01y5lDxfC76Pwe6Z2rqA6C5Q=";
    cargoHash = "sha256-zQ6XnDJt3pek0WzC0J8PY111LGuzZeSCZ1QxwYAhPWw=";
  };

  # radicle-httpd, radicle-search and the explorer come from one repository,
  # built from the same commit.
  radicle-explorer-repo = {
    rev = "442e58780f5b2d704aa63f0887c0b177a39391be";
    date = "2026-11-17";
  };
  radicle-httpd = {
    version = "0.30.0";
    hash = "sha256-JFTa2kA5iyNcBK+JOMDy4EOEaj5XukhODjBjprCssz4=";
    cargoHash = "sha256-GDnQzjp4Ov5jvNGiGOO0pdJi2gcPQFlKIcs69xOLgmc=";
  };
  radicle-explorer = {
    hash = "sha256-dinJ4dMUEUpVnNslFAFMyFCFKM7c2oD7eHg5nFbOcSo=";
    npmDepsHash = "sha256-g1XfCGZiCxExMLlpqlDV0OLViyGtrb0eQSCJCceOer8=";
  };

  radicle-ci-broker = {
    version = "0.32.1";
    hash = "sha256-+NPlpDGrHjCB1ny81wbaM3f/b3wLFaH5ldINeTuV5hI=";
    cargoHash = "sha256-o0s6za+IxeJQkwHKuMPJk+uDcMp7VRq+mMqpX3bcWVY=";
  };

  radicle-artifact = {
    version = "0.23.3";
    # The seed nixpkgs names does not always answer.
    seed = "iris.radicle.network";
    hash = "sha256-FB2VxpKXd/ZG4Ffk0IOWEi0GaURTvLGqjIQ0ipsNT84=";
    cargoHash = "sha256-Kk5yKuNOEf3gu7XNzsQJ54tsCExg2uRzmp8LcVDAn0E=";
  };

  meilisearch = {
    version = "1.58.0";
    rev = "36dabf361a17c223e91cadc8ecf0378e90affc4b";
    hash = "sha256-Tkdrlm7JqRVcYpmNsbCw4esSqkbWVCSe6PwgevXzWK8=";
    cargoHash = "sha256-Wua43qaoKmGwYm58vA+r20hftdmF7rj5TDMZW+d8dNg=";
  };
}
