# Packages for other languages

One Rust core does the work; every package is a thin layer over it.

```text
tradersdk-core, tradersdk-<exchange>     the exchanges
        |
tradersdk-bindings                       every call and stream, JSON in and out
        |                  |                |
tradersdk-python   tradersdk-node   tradersdk-ffi         native modules, C library
        |                  |                |
bindings/python    bindings/node    bindings/go           types, calls and errors
                                    bindings/csharp
                                    bindings/java
```

## What is written by hand and what is not

`tradersdk-bindgen` reads the Rust types and the list of calls and writes:

- `bindings/contract.json`: every call, stream and type as JSON Schema, with its text
- the types, readers and calls of every language package

```bash
cargo run -p tradersdk-bindgen            # write the files
cargo run -p tradersdk-bindgen -- --check # fail when one of them is old
```

By hand is what the generator cannot know: how the language waits, how it cancels, how it
closes, and how its errors look.

## A new call

1. Add it to the trait `Exchange` in `tradersdk-core`.
2. Add it to the list in `crates/tradersdk-bindings/src/methods.rs`. The parameters are a
   struct in `params.rs`; its fields, in their order, become the arguments.
3. Let the mock exchange in `crates/tradersdk-bindings/examples/mock_exchange` answer it,
   and call it in `crates/tradersdk-bindings/tests/calls.rs`.
4. Run the generator. Every package has the call now.

## Rules every package keeps

- **Amounts are exact.** They are text in JSON and the exact decimal type of the language.
  A binary floating point number is refused where the language can tell.
- **Times are microseconds**, in fields that end in `_us`.
- **An order is never lost without a word.** A call that places, changes or cancels an
  order is under way as soon as it is made, and it is sent to its end even when the caller
  stops waiting or closes the exchange. When the answer is lost, the error has the kind
  `outcome_unknown`, and it names the client order id if the order has one. So the examples
  give each order an id of their own: with it the order can always be looked up.
- **Secrets are not shown.** Keys do not appear in printed settings or in errors.
- **Closing wakes readers.** A closed stream ends for the one who waits for it.
- **Types are complete.** The strictest type check of the language passes on the package
  and its example.

## Tests

`scripts/mock_exchange.sh COMMAND` starts a mock exchange on this machine, runs the
command with `MOCK_HTTP_HOST` and `MOCK_WS_HOST` and stops the exchange. The tests of
every language use it, so they all see the same answers. No real exchange is contacted.

| Package | Test |
|---|---|
| `tradersdk-bindings` | `cargo test -p tradersdk-bindings` |
| `tradersdk-ffi` | `cargo test -p tradersdk-ffi` and `./scripts/test_c.sh` |
| Python | `pip install ./bindings/python mypy` and `./scripts/test_python.sh` |
| JavaScript, TypeScript | `bun install && bun run build:native --dev` in `bindings/node` and `./scripts/test_node.sh` |
| Go | `./scripts/test_go.sh` |
| C# | `./scripts/test_csharp.sh` |
| Java | `./scripts/test_java.sh` |

## Build from the repository

A release has files for Linux with glibc 2.28 or newer (x86-64, arm64), macOS 11 or newer
and Windows (x86-64). Everywhere else, Alpine Linux included, [Rust](https://rustup.rs)
builds the native part:

```bash
git clone https://github.com/suenot/tradersdk && cd tradersdk
cargo build --release -p tradersdk-ffi     # Go, C#, Java and C: target/release
export TRADERSDK_LIBRARY="$PWD/target/release/libtradersdk.so"

pip install ./bindings/python              # Python
cd bindings/node && bun install && bun run build:native && bun run build    # Node.js, Bun
```

C# then takes `bindings/csharp/src/TraderSdk` as a project reference, Java the result of
`mvn -f bindings/java/pom.xml install -DskipTests`, and Node.js the folder
`bindings/node`.

## A release

`scripts/version.sh 1.2.3` sets the version everywhere. The tag `v1.2.3` starts
`.github/workflows/release.yml`:

1. `scripts/licenses.sh` collects the licenses of the Rust libraries in the packages.
2. `scripts/build_native.sh` builds the native part and the Python wheel on each platform.
3. `scripts/package.sh` puts the libraries into the npm, NuGet, Java and C packages.
4. `scripts/test_packages.sh` installs every package in an empty folder on each platform,
   without Rust, and trades on the mock exchange.
5. The files go to the GitHub release with their checksums and a signed statement of the
   build, which `gh attestation verify FILE --repo suenot/tradersdk` checks. The Go module
   gets its tag `bindings/go/v1.2.3`.

A pull request that touches these scripts runs steps 1 to 4.

## A new language

1. Start from the C library, unless the language has a better way to call Rust. The Go
   module shows how: one callback for all calls, and a number for each call under way.
2. Add a file to `crates/tradersdk-bindgen/src` that writes the types and calls, and list
   it in `main.rs`.
3. Write the layer that waits, cancels, closes and turns errors into those of the language.
4. Test it on the mock exchange with the same cases as `bindings/python/tests`.
5. Add an example, a README, a row to the tables here and in the main README, a job to
   `.github/workflows/ci.yml`, and the package to `scripts/package.sh` and
   `scripts/test_packages.sh`.
