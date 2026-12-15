use std::env;
use std::error::Error;
use std::fs;
use std::io::Write;
use std::path::Path;

use flate2::{Compression, GzBuilder};

fn main() -> Result<(), Box<dyn Error>> {
    let manifest_dir = env::var_os("CARGO_MANIFEST_DIR").ok_or("missing CARGO_MANIFEST_DIR")?;
    let out_dir = env::var_os("OUT_DIR").ok_or("missing OUT_DIR")?;
    let assets_dir = Path::new(&manifest_dir).join("assets");
    let out_path = Path::new(&out_dir);

    for name in ["index.html", "app.css", "app.js"] {
        let src = assets_dir.join(name);
        println!("cargo:rerun-if-changed={}", src.display());
        let raw = fs::read(&src)?;
        let normalized = normalize_crlf(&raw);
        let gz_path = out_path.join(format!("{name}.gz"));
        let mut out = Vec::new();
        {
            let mut encoder = GzBuilder::new()
                .mtime(0)
                .operating_system(255)
                .write(&mut out, Compression::best());
            encoder.write_all(&normalized)?;
            encoder.finish()?;
        }
        fs::write(gz_path, out)?;
    }

    Ok(())
}

fn normalize_crlf(input: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(input.len());
    let mut i = 0;
    while i < input.len() {
        if input[i] == b'\r' && input.get(i + 1) == Some(&b'\n') {
            out.push(b'\n');
            i += 2;
        } else {
            out.push(input[i]);
            i += 1;
        }
    }
    out
}
