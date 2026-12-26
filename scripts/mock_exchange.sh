#!/usr/bin/env bash
# Run a command against the mock exchange:
#
#   scripts/mock_exchange.sh COMMAND [ARGUMENT...]
#
# The command runs in the current directory and gets the addresses in
# MOCK_HTTP_HOST and MOCK_WS_HOST. No real exchange is contacted.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}"
cargo build --quiet --manifest-path "$root/Cargo.toml" -p tradersdk-bindings --example mock_exchange
exec "$target/debug/examples/mock_exchange" "$@"
