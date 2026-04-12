# TiForth Adapter (Rust-direct proving path)

This adapter keeps the Gate D proving path on Rust-native TiForth dependencies.

## Execution path rules

- CAST proving execution uses `tiforth_kernel::functions::ScalarFunctionPlan`.
- Inner-hash-join proving execution uses `tiforth_kernel::operators::InnerHashJoinPlan`.
- Runtime dynamic loading and C-FFI fallback are not used on this proving path.

## Proving-path mapping

| Test entry | Donor adapter path | Host-v2 contract path | TiForth execution call |
| --- | --- | --- | --- |
| `rust_direct_cast_serial_parallel_parity` | `run_adapter_cast` / `run_adapter_cast_parallel` | not used on proving path | `ScalarFunctionPlan::execute` |
| `rust_direct_cast_high_partition_serial_parallel_parity` | `run_adapter_cast` / `run_adapter_cast_parallel` | not used on proving path | `ScalarFunctionPlan::execute` |
| `rust_direct_inner_hash_join_serial_parallel_parity` | `run_adapter_inner_hash_join` | not used on proving path | `InnerHashJoinPlan::execution` + `drive_input_batch` / `drive_end_of_input` |
| `rust_direct_inner_hash_join_high_partition_serial_parallel_parity` | `run_adapter_inner_hash_join` | not used on proving path | `InnerHashJoinPlan::execution` + `drive_input_batch` / `drive_end_of_input` |
| `rust_direct_inner_hash_join_split_probe_output_parity` | `run_adapter_inner_hash_join_with_probe_output_row_limit` | not used on proving path | `InnerHashJoinPlan::with_probe_output_row_limit` + `continue_output` |

## Donor-native validation

Run the proving-path parity tests in serial and parallel mode with:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p tiforth_adapter
```
