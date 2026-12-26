#!/usr/bin/env bash
# Install every package of dist in an empty folder, as a user does, and run its example
# on the mock exchange. No real exchange is contacted, and Rust is not needed.
#
#   scripts/test_packages.sh PLATFORM
#
# PLATFORM is the one of this machine: see scripts/build_native.sh. It needs Python, Node.js,
# Go, .NET, Java and a C compiler.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
platform="$1"
version="$("$root/scripts/version.sh")"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT
mock="$root/native/$platform/mock_exchange"
export EXCHANGE=bybit API_KEY=test-key API_SECRET=test-secret
unset TRADERSDK_LIBRARY

echo "== Python"
python="${PYTHON:-python}"
"$python" -m pip install --quiet --disable-pip-version-check --no-index --find-links "$root/dist" \
    --target "$work/python" "tradersdk==$version"
PYTHONPATH="$work/python" "$mock" "$python" "$root/bindings/python/examples/trade.py"

echo "== Node.js"
mkdir "$work/node"
cd "$work/node"
npm init --yes >/dev/null
npm install --silent "$root/dist/tradersdk-$version.tgz"
cp "$root/bindings/node/examples/trade.mts" .
"$mock" node trade.mts

echo "== C"
cd "$work"
archive="tradersdk-c-$version-$platform"
case "$platform" in
    win-*)
        unzip -q "$root/dist/$archive.zip"
        library="$work/$archive/lib/tradersdk.dll"
        link=("$library")
        ;;
    *)
        tar -xzf "$root/dist/$archive.tar.gz"
        library="$(echo "$work/$archive/lib/"*)"
        link=(-L "$archive/lib" -ltradersdk "-Wl,-rpath,$work/$archive/lib")
        ;;
esac
"${CC:-gcc}" -I "$archive/include" "$root/crates/tradersdk-ffi/tests/trade.c" "${link[@]}" -o trade
PATH="$work/$archive/lib:$PATH" "$mock" ./trade

echo "== Go"
cd "$root/bindings/go"
TRADERSDK_LIBRARY="$library" CGO_ENABLED=0 "$mock" go run ./examples/trade

echo "== C#"
export DOTNET_CLI_TELEMETRY_OPTOUT=1 DOTNET_NOLOGO=1 NUGET_PACKAGES="$work/nuget"
dotnet new console --output "$work/csharp" >/dev/null
cd "$work/csharp"
dotnet add package TraderSdk --version "$version" --source "$root/dist" >/dev/null
cp "$root/bindings/csharp/examples/Trade/Program.cs" Program.cs
"$mock" dotnet run --no-restore

echo "== Java"
cd "$work"
"$mock" java --enable-native-access=ALL-UNNAMED --class-path "$root/dist/tradersdk-$version.jar" \
    "$root/bindings/java/examples/Trade.java"
