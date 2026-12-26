#!/usr/bin/env bash
# Build the C library, compile crates/tradersdk-ffi/tests/trade.c with its header
# and run it on the mock exchange. No real exchange is contacted.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}"
crate="$root/crates/tradersdk-ffi"
cargo build --quiet --manifest-path "$root/Cargo.toml" -p tradersdk-ffi

program="$(mktemp -d)/trade"
trap 'rm -rf "$(dirname "$program")"' EXIT
"${CC:-cc}" -std=c99 -Wall -Wextra -Werror -pedantic -I "$crate/include" \
    "$crate/tests/trade.c" -L "$target/debug" -ltradersdk \
    -Wl,-rpath,"$target/debug" -o "$program"
"$root/scripts/mock_exchange.sh" "$program"