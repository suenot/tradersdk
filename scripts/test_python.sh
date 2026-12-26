#!/usr/bin/env bash
# Test the Python package that is installed for $PYTHON (python3) on the mock
# exchange. No real exchange is contacted. Install it first:
#
#   pip install ./bindings/python mypy
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
python="${PYTHON:-python3}"
# Not from bindings/python: the source folder has no native module.
cd "$root"
scripts/mock_exchange.sh "$python" -m unittest discover -s bindings/python/tests
EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret \
    scripts/mock_exchange.sh "$python" bindings/python/examples/trade.py
