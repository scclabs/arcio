fn main() -> Result<(), Box<dyn std::error::Error>> {
    println!("cargo:rerun-if-changed=../../proto/csi.proto");
    println!("cargo:rerun-if-changed=../../proto/arcio.proto");
    tonic_build::configure()
        .build_server(true)
        .build_client(true)
        .compile_protos(
            &["../../proto/csi.proto", "../../proto/arcio.proto"],
            &["../../proto"],
        )?;
    Ok(())
}
