//! Writes everything of the packages that follows from the library: the contract,
//! the types and the calls.
//!
//!     cargo run -p tradersdk-bindgen             # write the files
//!     cargo run -p tradersdk-bindgen -- --check  # fail when one is out of date

mod csharp;
mod go;
mod java;
mod model;
mod python;
mod text;
mod typescript;

use anyhow::{bail, Context, Result};
use model::Api;
use std::path::Path;

/// Path from the root of the repository, and content.
type File = (String, String);

fn files() -> Result<Vec<File>> {
    let contract = tradersdk_bindings::contract::contract();
    let api = Api::read(&contract)?;
    let mut files = vec![(
        "bindings/contract.json".into(),
        serde_json::to_string_pretty(&contract)? + "\n",
    )];
    files.extend(python::files(&api));
    files.extend(typescript::files(&api));
    files.extend(go::files(&api));
    files.extend(csharp::files(&api));
    files.extend(java::files(&api));
    Ok(files)
}

/// Java has a file for each type. These are of types that the library no longer has.
fn left(root: &Path, files: &[File]) -> Result<Vec<String>> {
    let mut left = Vec::new();
    let Ok(folder) = std::fs::read_dir(root.join(java::FOLDER)) else {
        return Ok(left);
    };
    for entry in folder {
        let entry = entry?;
        let name = format!("{}/{}", java::FOLDER, entry.file_name().to_string_lossy());
        let written = std::fs::read_to_string(entry.path())?.starts_with(java::FIRST_LINE);
        if written && !files.iter().any(|(known, _)| *known == name) {
            left.push(name);
        }
    }
    Ok(left)
}

fn main() -> Result<()> {
    let check = match std::env::args().nth(1).as_deref() {
        None => false,
        Some("--check") => true,
        Some(other) => bail!("unknown argument {other}: the only one is --check"),
    };
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let files = files()?;
    let mut stale = left(&root, &files)?;
    if !check {
        for name in &stale {
            std::fs::remove_file(root.join(name))?;
            println!("removed {name}");
        }
    }
    for (name, content) in files {
        let path = root.join(&name);
        // Git may have changed the line ends.
        let present = std::fs::read_to_string(&path).map(|text| text.replace("\r\n", "\n"));
        if present.is_ok_and(|present| present == content) {
            continue;
        }
        if !check {
            let folder = path.parent().context("a file is in a folder")?;
            std::fs::create_dir_all(folder)?;
            std::fs::write(&path, content).with_context(|| format!("cannot write {name}"))?;
            println!("wrote {name}");
        }
        stale.push(name);
    }
    if check && !stale.is_empty() {
        bail!(
            "out of date: {}. Run `cargo run -p tradersdk-bindgen`",
            stale.join(", ")
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_same_library_gives_the_same_files() {
        assert_eq!(files().unwrap(), files().unwrap());
    }

    #[test]
    fn no_file_has_loose_ends() {
        for (name, content) in files().unwrap() {
            assert!(
                content.ends_with('\n') && !content.ends_with("\n\n"),
                "{name}"
            );
            for line in content.lines() {
                assert_eq!(line, line.trim_end(), "{name}");
            }
        }
    }
}
