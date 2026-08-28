#!/usr/bin/env bash
set -euo pipefail

version="0.9.133"
target="x86_64-unknown-linux-gnu"
asset="cargo-nextest-${version}-${target}.tar.gz"
digest="a9f992321e8759818400d93abb9477b4b11422d18d216e8d208505bd73454103"
url="https://github.com/nextest-rs/nextest/releases/download/cargo-nextest-${version}/${asset}"

temporary="$(mktemp -d)"
trap 'rm -rf "$temporary"' EXIT

curl --fail --silent --show-error --location "$url" --output "$temporary/$asset"
printf '%s  %s\n' "$digest" "$temporary/$asset" | sha256sum --check

tar -xzf "$temporary/$asset" -C "$temporary"
install -d "${CARGO_HOME:-$HOME/.cargo}/bin"
install -m 0755 "$temporary/cargo-nextest" "${CARGO_HOME:-$HOME/.cargo}/bin/cargo-nextest"
cargo nextest --version
