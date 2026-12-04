fn main() {
    println!("cargo:rerun-if-changed=build.rs");
    println!("cargo:rerun-if-changed=schema/engine.fbs");
    flatc_rs_build::Builder::new()
        .schema("schema/engine.fbs")
        .include_dir("schema")
        .gen_all()
        .compile()
        .unwrap_or_else(|error| panic!("flatc-rs-build failed on schema/engine.fbs: {error}"));
}
