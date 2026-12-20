fn main() {
    println!("cargo:rerun-if-changed=schemas/linear.graphql");
    cynic_codegen::register_schema("linear")
        .from_sdl_file("schemas/linear.graphql")
        .expect("read schemas/linear.graphql")
        .as_default()
        .expect("register the linear schema");
}
