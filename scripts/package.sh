#!/usr/bin/env bash
# Put the libraries of native/ into the packages of a release, in dist: the npm archive,
# the NuGet package, the jar and one archive with the C library for each platform.
# scripts/build_native.sh fills native/ and makes the Python wheels.
set -euo pipefail

root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$root"
version="$(scripts/version.sh)"
mkdir -p dist

for library in native/*/tradersdk.node; do
    folder="$(dirname "$library")"
    platform="$(basename "$folder")"

    # Node.js has names of its own.
    name="${platform/#osx-/darwin-}"
    mkdir -p bindings/node/native
    cp "$library" "bindings/node/native/${name/#win-/win32-}.node"

    archive="tradersdk-c-$version-$platform"
    stage="$(mktemp -d)"
    mkdir -p "$stage/$archive/include" "$stage/$archive/lib"
    cp crates/tradersdk-ffi/include/tradersdk.h "$stage/$archive/include/"
    find "$folder" -name "*tradersdk.*" ! -name "*.node" -exec cp {} "$stage/$archive/lib/" ";"
    cp crates/tradersdk-ffi/README.md bindings/contract.json LICENSE "$stage/$archive/"
    cp native/licenses/ffi.txt "$stage/$archive/LICENSE-THIRD-PARTY.txt"
    case "$platform" in
        win-*) (cd "$stage" && zip --quiet --recurse-paths "$root/dist/$archive.zip" "$archive") ;;
        *) tar -czf "dist/$archive.tar.gz" -C "$stage" "$archive" ;;
    esac
    rm -r "$stage"
done

cp LICENSE bindings/node/LICENSE
cp native/licenses/node.txt bindings/node/LICENSE-THIRD-PARTY.txt
(
    cd bindings/node
    rm -rf dist
    bun install --frozen-lockfile
    bun run build
    npm pack --pack-destination "$root/dist"
)
(
    cd bindings/csharp
    dotnet pack src/TraderSdk --configuration Release --output "$root/dist"
)
# Wait longer on transient 429/503 responses from Maven Central (Resolver 1.9 and 2.x).
maven_retry=(
    -Daether.connector.http.retryHandler.count=6
    -Daether.connector.http.retryHandler.interval=10000
    -Daether.transport.http.retryHandler.count=6
    -Daether.transport.http.retryHandler.interval=10000
)
mvn --file bindings/java/pom.xml --batch-mode --no-transfer-progress \
    "${maven_retry[@]}" clean package -Dmaven.test.skip=true
cp "bindings/java/target/tradersdk-$version.jar" dist/
ls -l dist
