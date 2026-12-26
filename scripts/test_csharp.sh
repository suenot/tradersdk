#!/usr/bin/env bash
# Test the C# package on the mock exchange. No real exchange is contacted.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}"
cargo build --quiet --manifest-path "$root/Cargo.toml" -p tradersdk-ffi
case "$(uname -s)" in
    Darwin) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.dylib" ;;
    *) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.so" ;;
esac

cd "$root/bindings/csharp"
mock="$root/scripts/mock_exchange.sh"
dotnet build --verbosity quiet
dotnet format --no-restore --verify-no-changes
"$mock" dotnet test --no-build
EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
    "$mock" dotnet run --no-build --project examples/Trade
