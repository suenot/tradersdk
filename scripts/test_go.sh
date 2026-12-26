#!/usr/bin/env bash
# Test the Go module on the mock exchange, with a C compiler and the race
# detector, and without them. No real exchange is contacted.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
target="${CARGO_TARGET_DIR:-$root/target}"
cargo build --quiet --manifest-path "$root/Cargo.toml" -p tradersdk-ffi
case "$(uname -s)" in
    Darwin) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.dylib" ;;
    *) export TRADERSDK_LIBRARY="$target/debug/libtradersdk.so" ;;
esac

cd "$root/bindings/go"
mock="$root/scripts/mock_exchange.sh"
unformatted="$(gofmt -l .)"
if [ -n "$unformatted" ]; then
    echo "run gofmt -w on: $unformatted" >&2
    exit 1
fi
go vet ./...
GOOS=windows go vet .
"$mock" env CGO_ENABLED=1 go test -race -count 1 ./...
"$mock" env CGO_ENABLED=0 go test -count 1 ./...
EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
    "$mock" env CGO_ENABLED=0 go run ./examples/trade
