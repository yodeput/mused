use std::env;
use std::fs;
use std::path::PathBuf;

use prost::Message;
use prost_types::{FileDescriptorProto, FileDescriptorSet};

fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=assets/desc0.bin");
    println!("cargo:rerun-if-changed=assets/desc1.bin");
    println!("cargo:rerun-if-changed=assets/routes.json");

    let target = env::var("TARGET").unwrap_or_else(|_| "unknown".to_string());
    println!("cargo:rustc-env=MUSED_TARGET_TRIPLE={target}");

    let manifest_dir = PathBuf::from(env::var("CARGO_MANIFEST_DIR")?);
    let desc0_bytes = fs::read(manifest_dir.join("assets/desc0.bin"))?;
    let desc1_bytes = fs::read(manifest_dir.join("assets/desc1.bin"))?;

    let fd0 = FileDescriptorProto::decode(desc0_bytes.as_slice())?;
    let fd1 = FileDescriptorProto::decode(desc1_bytes.as_slice())?;

    let fds = FileDescriptorSet {
        file: vec![fd0, fd1],
    };

    prost_build::Config::new().compile_fds(fds)?;
    Ok(())
}
