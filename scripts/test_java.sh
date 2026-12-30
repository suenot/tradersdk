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
# Wait longer on transient 429/503 responses from Maven Central (Resolver 1.9 and 2.x).
maven_retry=(
    -Daether.connector.http.retryHandler.count=6
    -Daether.connector.http.retryHandler.interval=10000
    -Daether.transport.http.retryHandler.count=6
    -Daether.transport.http.retryHandler.interval=10000
)
# MAVEN_ARGS is read by Maven.
"$mock" mvn --batch-mode --no-transfer-progress "${maven_retry[@]}" clean verify
EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
    "$mock" java --enable-native-access=ALL-UNNAMED --class-path target/classes examples/Trade.java
