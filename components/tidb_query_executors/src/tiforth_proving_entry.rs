// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::Arc;
use std::thread;
use std::time::Duration;

use tidb_query_datatype::expr::{EvalConfig, EvalContext};
use tikv_util::deadline::Deadline;
use tipb::{DagRequest, ExecType, Executor};

pub use tiforth_adapter::{AdapterRunResult, JoinAdapterRunResult, JoinOutputRow};
use tiforth_adapter::{
    run_adapter_cast, run_adapter_cast_parallel, run_adapter_inner_hash_join,
    run_adapter_inner_hash_join_with_probe_output_row_limit,
};

#[derive(Clone, Debug)]
pub struct DonorExecutorProvingRequest {
    dag_request: DagRequest,
    partitions: usize,
    entry: DonorExecutorProvingEntry,
}

#[derive(Clone, Debug)]
enum DonorExecutorProvingEntry {
    Cast {
        input: Vec<Option<String>>,
        parallel: bool,
    },
    InnerHashJoin {
        probe_output_row_limit: Option<usize>,
    },
}

pub enum DonorExecutorProvingResult {
    Cast(AdapterRunResult),
    InnerHashJoin(JoinAdapterRunResult),
}

impl DonorExecutorProvingResult {
    pub fn into_cast(self) -> Result<AdapterRunResult, String> {
        match self {
            Self::Cast(result) => Ok(result),
            Self::InnerHashJoin(_) => {
                Err("runtime request returned inner hash join result, expected cast".to_string())
            }
        }
    }

    pub fn into_inner_hash_join(self) -> Result<JoinAdapterRunResult, String> {
        match self {
            Self::InnerHashJoin(result) => Ok(result),
            Self::Cast(_) => {
                Err("runtime request returned cast result, expected inner hash join".to_string())
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum ProvingEntryKind {
    Cast,
    InnerHashJoin,
}

#[derive(Clone)]
struct DonorExecutorRuntimeContext {
    deadline: Deadline,
    eval_config: Arc<EvalConfig>,
    entry_kind: ProvingEntryKind,
}

fn ensure_positive_partitions(partitions: usize) -> Result<(), String> {
    if partitions == 0 {
        return Err("partitions must be >= 1 on donor executor runtime entry".to_string());
    }
    Ok(())
}

fn executor_type_for_entry_kind(entry_kind: ProvingEntryKind) -> ExecType {
    match entry_kind {
        ProvingEntryKind::Cast => ExecType::TypeSelection,
        ProvingEntryKind::InnerHashJoin => ExecType::TypeJoin,
    }
}

fn runtime_request_for_entry_kind(entry_kind: ProvingEntryKind) -> DagRequest {
    let mut dag_request = DagRequest::default();
    dag_request.set_time_zone_offset(0);
    dag_request.set_collect_execution_summaries(true);

    let mut executor = Executor::default();
    executor.set_tp(executor_type_for_entry_kind(entry_kind));
    dag_request.mut_executors().push(executor);

    dag_request
}

fn request_entry_kind(dag_request: &DagRequest) -> Result<ProvingEntryKind, String> {
    let executors = dag_request.get_executors();
    if executors.len() != 1 {
        return Err(format!(
            "donor executor runtime request must contain exactly one proving executor, got {}",
            executors.len()
        ));
    }

    match executors[0].get_tp() {
        ExecType::TypeSelection => Ok(ProvingEntryKind::Cast),
        ExecType::TypeJoin => Ok(ProvingEntryKind::InnerHashJoin),
        unexpected => Err(format!(
            "unsupported proving executor type in donor runtime request: {unexpected:?}"
        )),
    }
}

fn build_donor_executor_runtime_context(
    dag_request: &DagRequest,
) -> Result<DonorExecutorRuntimeContext, String> {
    let entry_kind = request_entry_kind(dag_request)?;
    let eval_config = EvalConfig::from_request(dag_request).map_err(|error| {
        format!("failed to build eval config from donor runtime request: {error}")
    })?;

    Ok(DonorExecutorRuntimeContext {
        deadline: Deadline::from_now(Duration::from_secs(10)),
        eval_config: Arc::new(eval_config),
        entry_kind,
    })
}

fn ensure_runtime_entry_kind(
    runtime_context: &DonorExecutorRuntimeContext,
    expected: ProvingEntryKind,
) -> Result<(), String> {
    if runtime_context.entry_kind != expected {
        return Err(format!(
            "runtime request executor type mismatch: expected {:?}, got {:?}",
            executor_type_for_entry_kind(expected),
            executor_type_for_entry_kind(runtime_context.entry_kind)
        ));
    }
    Ok(())
}

fn enforce_runtime_context(
    runtime_context: &DonorExecutorRuntimeContext,
    warning_count: u32,
) -> Result<(), String> {
    runtime_context
        .deadline
        .check()
        .map_err(|_| "donor executor runtime request deadline exceeded".to_string())?;

    let eval_context = EvalContext::new(runtime_context.eval_config.clone());
    if warning_count as usize > eval_context.cfg.max_warning_cnt {
        return Err(format!(
            "warning count {} exceeds donor runtime max_warning_count {}",
            warning_count, eval_context.cfg.max_warning_cnt
        ));
    }

    Ok(())
}

fn borrow_cast_input(input: &[Option<String>]) -> Vec<Option<&str>> {
    input.iter().map(|value| value.as_deref()).collect()
}

pub fn build_cast_donor_executor_runtime_request(
    input: &[Option<&str>],
    partitions: usize,
    parallel: bool,
) -> Result<DonorExecutorProvingRequest, String> {
    ensure_positive_partitions(partitions)?;

    Ok(DonorExecutorProvingRequest {
        dag_request: runtime_request_for_entry_kind(ProvingEntryKind::Cast),
        partitions,
        entry: DonorExecutorProvingEntry::Cast {
            input: input.iter().map(|value| value.map(str::to_owned)).collect(),
            parallel,
        },
    })
}

pub fn build_inner_hash_join_donor_executor_runtime_request(
    partitions: usize,
    probe_output_row_limit: Option<usize>,
) -> Result<DonorExecutorProvingRequest, String> {
    ensure_positive_partitions(partitions)?;

    Ok(DonorExecutorProvingRequest {
        dag_request: runtime_request_for_entry_kind(ProvingEntryKind::InnerHashJoin),
        partitions,
        entry: DonorExecutorProvingEntry::InnerHashJoin {
            probe_output_row_limit,
        },
    })
}

pub fn run_tiforth_donor_executor_runtime_request(
    request: &DonorExecutorProvingRequest,
) -> Result<DonorExecutorProvingResult, String> {
    ensure_positive_partitions(request.partitions)?;
    let runtime_context = build_donor_executor_runtime_context(&request.dag_request)?;

    match &request.entry {
        DonorExecutorProvingEntry::Cast { input, parallel } => {
            ensure_runtime_entry_kind(&runtime_context, ProvingEntryKind::Cast)?;
            let borrowed_input = borrow_cast_input(input);

            let run_result = if *parallel {
                run_adapter_cast_parallel(&borrowed_input, request.partitions)
            } else {
                run_adapter_cast(&borrowed_input, request.partitions)
            }?;

            enforce_runtime_context(&runtime_context, run_result.warning_count)?;
            Ok(DonorExecutorProvingResult::Cast(run_result))
        }
        DonorExecutorProvingEntry::InnerHashJoin {
            probe_output_row_limit,
        } => {
            ensure_runtime_entry_kind(&runtime_context, ProvingEntryKind::InnerHashJoin)?;

            let run_result = match probe_output_row_limit {
                Some(limit) => run_adapter_inner_hash_join_with_probe_output_row_limit(
                    request.partitions,
                    Some(*limit),
                ),
                None => run_adapter_inner_hash_join(request.partitions),
            }?;

            enforce_runtime_context(&runtime_context, run_result.warning_count)?;
            Ok(DonorExecutorProvingResult::InnerHashJoin(run_result))
        }
    }
}

/// Donor-native CAST proving entry on the executor runtime request/context surface.
pub fn run_tiforth_cast_proving_entry(
    input: &[Option<&str>],
    partitions: usize,
    parallel: bool,
) -> Result<AdapterRunResult, String> {
    let request = build_cast_donor_executor_runtime_request(input, partitions, parallel)?;
    run_tiforth_donor_executor_runtime_request(&request)?.into_cast()
}

/// Donor-native inner-hash-join proving entry on the executor runtime request/context surface.
pub fn run_tiforth_inner_hash_join_proving_entry(
    partitions: usize,
    probe_output_row_limit: Option<usize>,
) -> Result<JoinAdapterRunResult, String> {
    let request =
        build_inner_hash_join_donor_executor_runtime_request(partitions, probe_output_row_limit)?;
    run_tiforth_donor_executor_runtime_request(&request)?.into_inner_hash_join()
}

/// Executes donor-native hash-join proving entries on parallel worker threads.
pub fn run_tiforth_inner_hash_join_donor_executor_runtime_parallel_workers(
    partitions: usize,
    worker_count: usize,
) -> Result<Vec<JoinAdapterRunResult>, String> {
    ensure_positive_partitions(partitions)?;
    if worker_count == 0 {
        return Err("worker_count must be >= 1 on donor executor runtime entry".to_string());
    }

    let request = build_inner_hash_join_donor_executor_runtime_request(partitions, None)?;

    let mut handles = Vec::with_capacity(worker_count);
    for _ in 0..worker_count {
        let worker_request = request.clone();
        handles.push(thread::spawn(move || {
            run_tiforth_donor_executor_runtime_request(&worker_request)?.into_inner_hash_join()
        }));
    }

    let mut output = Vec::with_capacity(worker_count);
    for handle in handles {
        let joined = handle
            .join()
            .map_err(|_| "parallel donor-native inner-hash-join worker panicked".to_string())?;
        output.push(joined?);
    }
    Ok(output)
}

/// Backward-compatible alias for existing proving tests.
pub fn run_tiforth_inner_hash_join_proving_entry_parallel_workers(
    partitions: usize,
    worker_count: usize,
) -> Result<Vec<JoinAdapterRunResult>, String> {
    run_tiforth_inner_hash_join_donor_executor_runtime_parallel_workers(partitions, worker_count)
}
