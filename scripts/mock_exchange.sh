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

pipes="$(mktemp -d)"
mkfifo "$pipes/input"
"$target/debug/examples/mock_exchange" <"$pipes/input" >"$pipes/output" &
# The mock exchange works until its input is closed, which is when this script ends.
exec 3>"$pipes/input"
trap 'exec 3>&-; rm -rf "$pipes"' EXIT
for _ in $(seq 100); do
    [ -s "$pipes/output" ] && break
    sleep 0.1
done
hosts="$(head -n 1 "$pipes/output")"
if [ -z "$hosts" ]; then
    echo "the mock exchange did not start" >&2
    exit 1
fi

address() { sed -E "s/.*\"$1\": *\"([^\"]*)\".*/\1/" <<<"$hosts"; }
MOCK_HTTP_HOST="$(address http_host)" MOCK_WS_HOST="$(address ws_host)" "$@" 3>&-
