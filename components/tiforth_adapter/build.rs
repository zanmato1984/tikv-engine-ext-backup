use std::env;

fn main() {
    println!("cargo:rerun-if-env-changed=TIFORTH_FFI_C_LIB_DIR");
    println!("cargo:rerun-if-env-changed=TIFORTH_FFI_C_LIB_NAME");

    if env::var_os("CARGO_FEATURE_LINKED_HOST_V2").is_some() {
        let lib_dir = env::var("TIFORTH_FFI_C_LIB_DIR").expect(
            "TIFORTH_FFI_C_LIB_DIR must be set when building tiforth_adapter with \
             --features linked-host-v2",
        );
        let lib_name =
            env::var("TIFORTH_FFI_C_LIB_NAME").unwrap_or_else(|_| "tiforth_ffi_c".to_string());

        println!("cargo:rustc-link-search=native={}", lib_dir);
        println!("cargo:rustc-link-lib=dylib={}", lib_name);
    }
}
