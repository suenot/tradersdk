// Compile the Rust part for this machine into native/.
//
//   node scripts/native.mjs          optimized, takes some minutes
//   node scripts/native.mjs --dev    fast to compile, for tests
import { execFileSync } from "node:child_process";
import { copyFileSync, mkdirSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = join(dirname(fileURLToPath(import.meta.url)), "..");
const release = !process.argv.includes("--dev");
const manifest = join(here, "../../crates/tradersdk-node/Cargo.toml");
const cargo = (args, stdio) =>
  execFileSync("cargo", [...args, "--manifest-path", manifest], { stdio, maxBuffer: 1 << 28 });

cargo(["build", ...(release ? ["--release"] : [])], "inherit");
const metadata = JSON.parse(cargo(["metadata", "--no-deps", "--format-version", "1"], "pipe"));
const library =
  { darwin: "libtradersdk_node.dylib", win32: "tradersdk_node.dll" }[process.platform] ??
  "libtradersdk_node.so";
const target = join(here, "native", `${process.platform}-${process.arch}.node`);
mkdirSync(dirname(target), { recursive: true });
// macOS refuses a changed library in the place of one that it has checked.
rmSync(target, { force: true });
copyFileSync(join(metadata.target_directory, release ? "release" : "debug", library), target);
