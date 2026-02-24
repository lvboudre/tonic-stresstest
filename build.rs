fn main() {
    println!("cargo:rerun-if-changed=proto/traffic.proto");
    tonic_prost_build::compile_protos("proto/traffic.proto").expect("failed to compile protos");
}
