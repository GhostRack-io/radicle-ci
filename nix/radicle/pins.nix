# Every Radicle package version the machines run. A nixpkgs update changes
# none of them: each package takes its version, source and vendor hashes from
# here rather than from nixpkgs. A source fetched by tag is still pinned by its
# hash: a moved tag fails the fetch instead of changing the build.
{
  radicle-node = {
    version = "1.11.0";
    srcHash = "sha256-HhhCCUqmgrqnEyHB9JNr4tJsMTaTTVIYuLWLrNl1n0Q=";
    cargoHash = "sha256-GepbFRGdaIR9YQjJzq0Toguds0VVu0MUTZ0H7V1oPak=";
  };

  # radicle-httpd, radicle-search and the explorer come from one repository,
  # built from the same commit.
  radicle-explorer-repo = {
    rev = "4b1b4b043a7089aac1fe08bc88142228fb48b7e9";
    date = "2026-12-24";
  };
  radicle-httpd = {
    version = "0.32.0";
    hash = "sha256-Z/U7W6cpjjR/ajlGrUaf0zraO2Ed78o11A8M5uC0LoM=";
    cargoHash = "sha256-3qwEvMM6afREqZTe4/YISTIw0V9zpnp7GYiU4Mzacco=";
  };
  radicle-explorer = {
    hash = "sha256-Tz4K3izNDh/04NQ32R2AognnMR5UMh7hOqGlxDINCiE=";
    npmDepsHash = "sha256-XjLqOWF+ZCOG+s7VuPXZwHyy9RYhIYo2/K64rJ8gM3o=";
  };

  radicle-ci-broker = {
    version = "0.32.1";
    hash = "sha256-+NPlpDGrHjCB1ny81wbaM3f/b3wLFaH5ldINeTuV5hI=";
    cargoHash = "sha256-o0s6za+IxeJQkwHKuMPJk+uDcMp7VRq+mMqpX3bcWVY=";
  };

  # rad-job, which writes the runs started by hand to a commit's job. The broker
  # writes the same jobs with this package's library: a broker update moves this
  # to the version its Cargo.lock names.
  radicle-job = {
    version = "0.6.0";
    hash = "sha256-RZDItJq42yewct1kYnDLpr6Oun0AmHK9jMoQDORHkWc=";
    cargoHash = "sha256-kXgJEEvEAJTV9lok3f26WkEPHFHFopdqxSii49xwK+A=";
  };

  radicle-artifact = {
    version = "0.23.3";
    # The seed nixpkgs names does not always answer.
    seed = "oak.radicle.garden";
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
