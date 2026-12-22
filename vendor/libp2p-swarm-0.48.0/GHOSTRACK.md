# libp2p-swarm with the wasm pin lifted

Exact crates.io package `libp2p-swarm-0.48.0`, archive SHA256
`57ccbe1baeaef036ffde4b265871e11c64d29464036bba635378f356bcdca854`.
`UPSTREAM-SHA256SUMS` records every archive file. No source file is changed.

The only change is one line of the normalized `Cargo.toml`: the
`cfg(target_family="wasm")` dependency `wasm-bindgen-futures`, pinned to
`=0.4.58` upstream, is the caret requirement `0.4.58`. Cargo resolves
target-specific dependencies for every target, and the workspace locks
wasm-bindgen-futures 0.4.80 (`russh-sftp` needs ^0.4.80), so the exact pin
kept libp2p 0.57 from resolving. Nothing here builds for WebAssembly, so the
requirement is never compiled. Verify with `sha256sum -c
UPSTREAM-SHA256SUMS`: only `Cargo.toml` differs.

The package keeps its name and version: libp2p's own crates depend on it by
name, through `[patch.crates-io]` in radicle-ci's `Cargo.toml`. The artifact
node's IPFS host is its only user.

Drop it once a published libp2p-swarm 0.48.x lifts the pin.
