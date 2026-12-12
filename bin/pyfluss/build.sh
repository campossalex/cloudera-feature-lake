#!/usr/bin/env bash
# Build pyfluss 1.0.0 with two changes to Fluss's Rust client (lookup-batch-timeout.patch):
#  - lookup.batch-timeout-ms and lookup.max-batch-size can be set from Python;
#  - the lookup queue waits for a lookup without waking up, and the batch timeout runs from
#    the first lookup: a zero timeout sends each lookup at once, with whatever came with it.
# Stock pyfluss holds every lookup up to 100 ms for others to share its request. The
# Lookup API and the inference service set 0 (FLUSS_LOOKUP_BATCH_TIMEOUT_MS).
#
#   bin/pyfluss/build.sh            → bin/pyfluss/dist/pyfluss-1.0.0-cp311-...-manylinux2014_x86_64.whl
#
# Runs anywhere with Docker (also on an arm64 Mac: maturin cross-compiles with zig). The
# wheel is for the cluster's Python 3.11 on x86_64; bin/services.sh setup installs it.
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
git -C "$work" init -q
git -C "$work" remote add origin https://github.com/apache/fluss.git
git -C "$work" sparse-checkout set fluss-rust
git -C "$work" fetch -q --depth 1 origin tag v1.0.0
git -C "$work" checkout -q v1.0.0
git -C "$work" apply "$here/lookup-batch-timeout.patch"
mkdir -p "$here/dist" "$here/.cargo-cache"
docker run --rm -v "$work:/src" -v "$here/dist:/wheels" -v "$here/.cargo-cache:/usr/local/cargo/registry" \
  rust:1-bookworm sh -euc '
    apt-get update -qq && apt-get install -y -qq python3-pip python3-venv >/dev/null
    python3 -m venv /opt/mv && /opt/mv/bin/pip install -q "maturin>=1.9,<2.0" ziglang
    export PATH=/opt/mv/bin:$PATH   # maturin finds zig as `python3 -m ziglang`
    cd /src/fluss-rust
    # The patched lookup queue'"'"'s tests, on this machine'"'"'s own architecture.
    # (No debug info: linking the test binary with it needs more memory than Docker'"'"'s VM.)
    CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0 \
      cargo test -q -p fluss-rs --lib client::lookup::lookup_queue
    cd bindings/python
    # Here, so the target goes to the toolchain rust-toolchain.toml picks.
    rustup target add x86_64-unknown-linux-gnu >/dev/null
    /opt/mv/bin/maturin build --release --target x86_64-unknown-linux-gnu --zig \
      --compatibility manylinux2014 -i python3.11 --out /wheels'
ls -l "$here/dist"
