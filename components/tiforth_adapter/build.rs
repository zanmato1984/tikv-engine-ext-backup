use std::env;
use std::path::Path;

fn main() {
    println!("cargo:rerun-if-env-changed=TIFORTH_FFI_C_LIB_DIR");
    println!("cargo:rerun-if-env-changed=TIFORTH_FFI_C_LIB_NAME");
    println!("cargo:rerun-if-env-changed=TIFORTH_FFI_C_LIBRARY");

    if env::var_os("CARGO_FEATURE_LINKED_HOST_V2").is_some() {
        let (lib_dir, lib_name) = match env::var("TIFORTH_FFI_C_LIBRARY") {
            Ok(lib_path) => linked_library_from_path(&lib_path),
            Err(_) => {
                let lib_dir = env::var("TIFORTH_FFI_C_LIB_DIR").expect(
                    "linked-host-v2 requires either TIFORTH_FFI_C_LIBRARY=/abs/path/to/libtiforth_ffi_c.<so|dylib> \
                     or TIFORTH_FFI_C_LIB_DIR=/abs/path/to/libdir",
                );
                let lib_name = env::var("TIFORTH_FFI_C_LIB_NAME")
                    .unwrap_or_else(|_| "tiforth_ffi_c".to_string());
                (lib_dir, lib_name)
            }
        };

        println!("cargo:rustc-link-search=native={}", lib_dir);
        println!("cargo:rustc-link-lib=dylib={}", lib_name);
    }
}

fn linked_library_from_path(raw_path: &str) -> (String, String) {
    let path = Path::new(raw_path);
    if !path.exists() {
        panic!("TIFORTH_FFI_C_LIBRARY does not exist: {}", raw_path);
    }

    let parent = path.parent().and_then(Path::to_str).filter(|value| !value.is_empty()).unwrap_or_else(|| {
        panic!(
            "TIFORTH_FFI_C_LIBRARY must include a parent directory: {}",
            raw_path
        )
    });

    let file_name = path.file_name().and_then(|name| name.to_str()).unwrap_or_else(|| {
        panic!(
            "TIFORTH_FFI_C_LIBRARY must end with a shared library filename: {}",
            raw_path
        )
    });

    let lib_name = file_name
        .strip_prefix("lib")
        .and_then(|name| name.strip_suffix(".dylib").or_else(|| name.strip_suffix(".so")))
        .unwrap_or_else(|| {
            panic!(
                "TIFORTH_FFI_C_LIBRARY must be named like lib<name>.dylib or lib<name>.so: {}",
                raw_path
            )
        });

    (parent.to_string(), lib_name.to_string())
}
