#!/usr/bin/env bash
# Collect the licenses of the Rust libraries inside the packages of a release into
# native/licenses. It needs cargo-about.
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
mkdir -p native/licenses
for crate in ffi node python; do
    cargo about generate --config scripts/licenses/about.toml \
        --manifest-path "crates/tradersdk-$crate/Cargo.toml" \
        --output-file "native/licenses/$crate.txt" scripts/licenses/about.hbs
done
