#!/usr/bin/env bash
# Write the files that come from the Rust types: the JSON schemas, the contract of
# the bindings and the types and calls of every language package.
#
# Usage:
#   ./scripts/generate_types.sh
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

cargo run -p tradersdk-schema-export -- schemas
cargo run -p tradersdk-bindgen
