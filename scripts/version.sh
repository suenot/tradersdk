#!/usr/bin/env bash
# Print the version of the workspace, or set it everywhere:
#
#   scripts/version.sh
#   scripts/version.sh 1.2.3
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."
version="$(sed -n '/^\[workspace.package\]/,/^version/s/^version = "\(.*\)"$/\1/p' Cargo.toml)"
if [ $# = 0 ]; then
    echo "$version"
    exit
fi
OLD="$version" NEW="$1" perl -pi -e 's/\Q$ENV{OLD}\E/$ENV{NEW}/g' \
    Cargo.toml bindings/node/package.json bindings/java/pom.xml \
    README.md crates/tradersdk-ffi/README.md bindings/*/README.md
cargo run --quiet -p tradersdk-bindgen
git diff --stat
