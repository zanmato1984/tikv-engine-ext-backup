# TiForth Adapter (Rust-direct proving path)

This adapter keeps the Gate D proving path on Rust-native TiForth dependencies.

## Execution path rules

- CAST proving execution uses `tiforth_kernel::functions::ScalarFunctionPlan`.
- Inner-hash-join proving execution uses `tiforth_kernel::operators::InnerHashJoinPlan`.
- Runtime dynamic host-v2 dispatch is not part of the proving path (`TIFORTH_FFI_C_DYLIB` is ignored).

## Donor-native validation

Run the proving-path parity tests in serial and parallel mode with:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p tiforth_adapter
```

Targeted runtime-dylib-independence checks:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p tiforth_adapter rust_direct_cast_ignores_runtime_dylib_env_serial_and_parallel
RUSTUP_TOOLCHAIN=stable cargo test -p tiforth_adapter rust_direct_inner_hash_join_ignores_runtime_dylib_env_serial_and_parallel
```
