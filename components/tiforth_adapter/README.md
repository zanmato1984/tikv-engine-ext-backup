# TiForth Adapter (Rust-direct proving path)

This adapter keeps the Gate D proving path on Rust-native TiForth dependencies.

## Execution path rules

- CAST proving execution uses `tiforth_kernel::functions::ScalarFunctionPlan`.
- Inner-hash-join proving execution uses `tiforth_kernel::operators::InnerHashJoinPlan`.
- Runtime dynamic loading and C-FFI fallback are not used on this proving path.

## Proving-path mapping

| Test entry symbol | Donor executor runtime entry symbol | Donor adapter mapping symbol(s) | Host runtime contract API symbol(s) | TiForth execution symbol(s) |
| --- | --- | --- | --- | --- |
| `components/tidb_query_executors/tests/tiforth_adapter_proving_entry.rs::tiforth_adapter_cast_donor_executor_runtime_serial_parallel_parity` | `components/tidb_query_executors/src/tiforth_proving_entry.rs::build_cast_donor_executor_runtime_request` -> `run_tiforth_donor_executor_runtime_request` | `components/tidb_query_executors/src/tiforth_proving_entry.rs::map_cast_runtime_request_to_host_runtime_request` (maps input + partitioning + runtime context: deadline/max warning count) | `components/tiforth_adapter/src/lib.rs::run_host_runtime_cast` + `HostRuntimeCastSurface`/`HostRuntimeCastStatus` trace + context enforcement on mapped deadline/warning budget | `ScalarFunctionPlan::execute` |
| `components/tidb_query_executors/tests/tiforth_adapter_proving_entry.rs::tiforth_adapter_inner_hash_join_donor_executor_runtime_serial_parallel_parity` | `components/tidb_query_executors/src/tiforth_proving_entry.rs::build_inner_hash_join_donor_executor_runtime_request` -> `run_tiforth_donor_executor_runtime_request` / `run_tiforth_inner_hash_join_donor_executor_runtime_parallel_workers` | `components/tidb_query_executors/src/tiforth_proving_entry.rs::map_inner_hash_join_runtime_request_to_host_runtime_request` (maps partitioning/row limit + runtime context: deadline/max warning count) | `components/tiforth_adapter/src/lib.rs::run_host_runtime_inner_hash_join` + `HostRuntimeJoinSurface`/`HostRuntimeJoinStatus` trace (explicit `pipe`/`drain`/`continue`/terminal statuses) + context enforcement on mapped deadline/warning budget | `InnerHashJoinPlan::execution` + `drive_input_batch` / `drive_end_of_input` / `continue_output` |
| `components/tiforth_adapter/src/lib.rs::tests::*` (adapter-local regression suite) | not used | adapter convenience APIs (`run_adapter_cast*`, `run_adapter_inner_hash_join*`) call host-runtime APIs above | `run_host_runtime_cast` / `run_host_runtime_inner_hash_join` | same Rust-direct plan execution calls as above |

## Donor-native validation

Run the proving-path parity tests in serial and parallel mode with:

```bash
RUSTUP_TOOLCHAIN=stable cargo test -p tiforth_adapter
PROTOC=/usr/bin/protoc RUSTC_BOOTSTRAP=1 RUSTUP_TOOLCHAIN=stable cargo test -p tidb_query_executors --features tidb_query_executors/tiforth-proving-entry --test tiforth_adapter_proving_entry
```

The GitHub check `.github/workflows/tiforth-donor-proving-entry.yml` runs the same proving commands for pull requests targeting `tiforth`.

The `tidb_query_executors` proving entry and its `tiforth_adapter` dependency stay feature-gated behind `tiforth-proving-entry` so default production builds are not widened by proving-only wiring.

Negative-proof rule for Gate D closure:

- `components/tidb_query_executors/tests/tiforth_adapter_proving_entry.rs` does not import `tiforth_adapter::run_adapter_*` directly.
- proving runtime entry maps requests through `map_*_runtime_request_to_host_runtime_request` and executes host-runtime APIs (`run_host_runtime_cast` / `run_host_runtime_inner_hash_join`), not wrapper-only forwarding helpers.
