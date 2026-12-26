#!/usr/bin/env bash
# Build what the packages of a release contain for one platform: the C library and the
# native module for Node.js in native/PLATFORM, and the Python wheel in dist.
#
#   scripts/build_native.sh PLATFORM
#
# PLATFORM is linux-x64, linux-arm64, osx-arm64, osx-x64 or win-x64, the names that .NET
# uses. It needs Rust for that platform and pipx. native/licenses must be there: see scripts/licenses.sh.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
platform="$1"
case "$platform" in
    linux-x64) target=x86_64-unknown-linux-gnu ;;
    linux-arm64) target=aarch64-unknown-linux-gnu ;;
    osx-arm64) target=aarch64-apple-darwin ;;
    osx-x64) target=x86_64-apple-darwin ;;
    win-x64) target=x86_64-pc-windows-msvc ;;
    *) echo "unknown platform: $platform" >&2 && exit 1 ;;
esac
case "$platform" in
    linux-*) files=(release/libtradersdk.so) node=libtradersdk_node.so program=mock_exchange ;;
    osx-*) files=(release/libtradersdk.dylib) node=libtradersdk_node.dylib program=mock_exchange ;;
    win-*) files=(release/tradersdk.dll release/tradersdk.dll.lib) node=tradersdk_node.dll program=mock_exchange.exe ;;
esac
export CARGO_PROFILE_RELEASE_STRIP=symbols
export MACOSX_DEPLOYMENT_TARGET=11.0
if [ "$platform" = win-x64 ]; then
    # The library then works on a Windows without the Visual C++ runtime.
    export RUSTFLAGS="-C target-feature=+crt-static"
fi

cargo build --release --target "$target" -p tradersdk-ffi -p tradersdk-node
# For scripts/test_packages.sh
cargo build --target "$target" -p tradersdk-bindings --example mock_exchange

built="${CARGO_TARGET_DIR:-target}/$target"
mkdir -p "native/$platform"
cp "${files[@]/#/$built/}" "$built/debug/examples/$program" "native/$platform/"
cp "$built/release/$node" "native/$platform/tradersdk.node"

cp LICENSE bindings/python/LICENSE
cp native/licenses/python.txt bindings/python/LICENSE-THIRD-PARTY.txt
cd bindings/python
pipx run "maturin==1.17.1" build --release --target "$target" --out "$root/dist"
