#!/usr/bin/env bash
# Test the npm package on the mock exchange, in every runtime of $RUNTIMES
# (node bun). No real exchange is contacted. Prepare it first:
#
#   cd bindings/node && bun install && bun run build:native --dev
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root/bindings/node"
rm -rf dist build
node_modules/.bin/tsc
node_modules/.bin/tsc -p tsconfig.test.json
mock="$root/scripts/mock_exchange.sh"
for runtime in ${RUNTIMES:-node bun}; do
    echo "== $runtime $("$runtime" --version)"
    case "$runtime" in
        bun) "$mock" bun test ./build/tests/ ;;
        *) "$mock" "$runtime" --test build/tests/exchange.test.mjs ;;
    esac
    EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
        "$mock" "$runtime" build/examples/trade.mjs
done
