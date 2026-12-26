#!/usr/bin/env bash
# Test the Java package on the mock exchange. No real exchange is contacted.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}"
cargo build --quiet --manifest-path "$root/Cargo.toml" -p tradersdk-ffi
case "$(uname -s)" in
    Darwin) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.dylib" ;;
    *) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.so" ;;
esac

cd "$root/bindings/java"
mock="$root/scripts/mock_exchange.sh"
# MAVEN_ARGS is read by Maven.
"$mock" mvn --batch-mode --no-transfer-progress clean verify
EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
    "$mock" java --enable-native-access=ALL-UNNAMED --class-path target/classes examples/Trade.java
