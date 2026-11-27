// Embeds every specs/*.json and captures/*.json into the library at compile time.
use std::{env, fs, path::PathBuf};

fn json_files(dir: &PathBuf) -> Vec<PathBuf> {
    let mut files: Vec<PathBuf> = fs::read_dir(dir)
        .map(|rd| {
            rd.filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "json"))
                .collect()
        })
        .unwrap_or_default();
    files.sort();
    files
}

fn table(name: &str, files: &[PathBuf]) -> String {
    let mut out = format!("pub(crate) static {name}: &[(&str, &str)] = &[\n");
    for p in files {
        let file = p
            .file_name()
            .and_then(|n| n.to_str())
            .expect("utf-8 file name");
        out.push_str(&format!(
            "    ({:?}, include_str!({:?})),\n",
            file,
            p.display().to_string()
        ));
    }
    out.push_str("];\n");
    out
}

fn main() {
    let manifest = PathBuf::from(env::var("CARGO_MANIFEST_DIR").expect("CARGO_MANIFEST_DIR"));
    let specs = manifest.join("specs");
    let captures = manifest.join("captures");
    println!("cargo:rerun-if-changed=specs");
    println!("cargo:rerun-if-changed=captures");
    println!("cargo:rerun-if-changed=build.rs");

    let out_dir = PathBuf::from(env::var("OUT_DIR").expect("OUT_DIR"));
    fs::write(
        out_dir.join("builtin_specs.rs"),
        table("BUILTIN_FILES", &json_files(&specs)),
    )
    .expect("write builtin_specs.rs");
    fs::write(
        out_dir.join("builtin_captures.rs"),
        table("BUILTIN_CAPTURE_FILES", &json_files(&captures)),
    )
    .expect("write builtin_captures.rs");
}
