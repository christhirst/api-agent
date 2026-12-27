use std::path::PathBuf;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let protoc = protoc_bin_vendored::protoc_bin_path()?;
    // SAFETY: build.rs is single-threaded at this point and tonic-prost-build reads PROTOC.
    unsafe {
        std::env::set_var("PROTOC", protoc);
    }

    let out_dir = PathBuf::from(std::env::var("OUT_DIR")?);
    let include_path = protoc_bin_vendored::include_path()?;
    let include_str = include_path
        .to_str()
        .ok_or("protoc vendored include path is not valid UTF-8")?;

    tonic_prost_build::configure()
        .file_descriptor_set_path(out_dir.join("api_agent_descriptor.bin"))
        .compile_protos(&["proto/api_agent.proto"], &["proto", include_str])?;

    println!("cargo:rerun-if-changed=proto/api_agent.proto");
    println!("cargo:rerun-if-changed=build.rs");
    Ok(())
}
