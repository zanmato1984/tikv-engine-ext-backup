// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::cmp;
use std::thread;

pub use tiforth_adapter::{AdapterRunResult, JoinAdapterRunResult, JoinOutputRow};
use tiforth_adapter::{
    run_adapter_cast, run_adapter_cast_parallel, run_adapter_inner_hash_join,
    run_adapter_inner_hash_join_with_probe_output_row_limit,
};

/// Donor-native CAST proving entry on the executor side.
pub fn run_tiforth_cast_proving_entry(
    input: &[Option<&str>],
    partitions: usize,
    parallel: bool,
) -> Result<AdapterRunResult, String> {
    if parallel {
        run_adapter_cast_parallel(input, partitions)
    } else {
        run_adapter_cast(input, partitions)
    }
}

/// Donor-native inner-hash-join proving entry on the executor side.
pub fn run_tiforth_inner_hash_join_proving_entry(
    partitions: usize,
    probe_output_row_limit: Option<usize>,
) -> Result<JoinAdapterRunResult, String> {
    match probe_output_row_limit {
        Some(limit) => {
            run_adapter_inner_hash_join_with_probe_output_row_limit(partitions, Some(limit))
        }
        None => run_adapter_inner_hash_join(partitions),
    }
}

/// Executes the donor-native hash-join proving entry on parallel worker threads.
pub fn run_tiforth_inner_hash_join_proving_entry_parallel_workers(
    partitions: usize,
    worker_count: usize,
) -> Result<Vec<JoinAdapterRunResult>, String> {
    let workers = cmp::max(1, worker_count);
    let mut handles = Vec::with_capacity(workers);
    for _ in 0..workers {
        handles.push(thread::spawn(move || {
            run_tiforth_inner_hash_join_proving_entry(partitions, None)
        }));
    }

    let mut output = Vec::with_capacity(workers);
    for handle in handles {
        let joined = handle
            .join()
            .map_err(|_| "parallel donor-native inner-hash-join worker panicked".to_string())?;
        output.push(joined?);
    }
    Ok(output)
}
