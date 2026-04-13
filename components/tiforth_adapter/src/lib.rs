// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![cfg_attr(not(test), allow(dead_code))]

use std::cmp;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

use arrow_array::{Array, ArrayRef, Decimal128Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use broken_pipeline::OpOutput;
use tiforth_kernel::functions::{
    CastMetadata, CastTarget, DecimalCastPolicy, ScalarExpr, ScalarFuncMetadata,
    ScalarFunctionPlan, TipbScalarFuncSig,
};
use tiforth_kernel::operators::{InnerHashJoinExecution, InnerHashJoinPlan};
use tiforth_kernel::{BindEnvironment, SessionCharset, SessionCollation, SqlMode};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AdapterRunResult {
    pub output: Vec<Option<String>>,
    pub warning_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JoinInputRow {
    join_key: Option<String>,
    payload: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinOutputRow {
    pub build_payload: Option<i64>,
    pub probe_payload: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JoinAdapterRunResult {
    pub rows: Vec<JoinOutputRow>,
    pub warning_count: u32,
}

#[derive(Debug, Clone, Copy)]
pub struct HostRuntimeRequestContext {
    pub deadline: Instant,
    pub max_warning_count: usize,
}

#[derive(Debug, Clone)]
pub struct HostRuntimeCastRequest {
    pub input: Vec<Option<String>>,
    pub partitions: usize,
    pub parallel: bool,
    pub runtime_context: HostRuntimeRequestContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostRuntimeCastSurface {
    PipeInputBatch,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostRuntimeCastStatus {
    Completed {
        rows: usize,
        warning_count: u32,
        parallel: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRuntimeCastTraceEntry {
    pub surface: HostRuntimeCastSurface,
    pub status: HostRuntimeCastStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRuntimeCastRunResult {
    pub output: Vec<Option<String>>,
    pub warning_count: u32,
    pub trace: Vec<HostRuntimeCastTraceEntry>,
}

#[derive(Debug, Clone)]
pub struct HostRuntimeJoinRequest {
    pub partitions: usize,
    pub probe_output_row_limit: Option<usize>,
    pub runtime_context: HostRuntimeRequestContext,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HostRuntimeJoinSurface {
    SinkBuildInput,
    DrainBuildInput,
    PipeProbeInput,
    DrainProbeInput,
    ContinueProbeOutput,
    FinishSuccess,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostRuntimeJoinStatus {
    PipeSinkNeedsMore,
    SourcePipeHasMore { row_count: usize },
    PipeEven { row_count: usize },
    FinishedNone,
    FinishedWithRows { row_count: usize },
    TerminalSuccess,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRuntimeJoinTraceEntry {
    pub surface: HostRuntimeJoinSurface,
    pub status: HostRuntimeJoinStatus,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostRuntimeJoinRunResult {
    pub rows: Vec<JoinOutputRow>,
    pub warning_count: u32,
    pub trace: Vec<HostRuntimeJoinTraceEntry>,
}

fn cast_input_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "source",
        DataType::Utf8,
        true,
    )]))
}

fn cast_output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![Field::new(
        "as_decimal",
        DataType::Decimal128(10, 2),
        true,
    )]))
}

fn cast_expression() -> ScalarExpr {
    ScalarExpr::scalar_func_with_metadata(
        TipbScalarFuncSig::CAST_STRING_AS_DECIMAL,
        vec![ScalarExpr::column_ref(0)],
        ScalarFuncMetadata::Cast(CastMetadata {
            target: CastTarget::Decimal {
                precision: Some(10),
                scale: Some(2),
                policy: DecimalCastPolicy::RoundHalfUpWarnOnScaleLossErrorOnOverflow,
            },
            explicit_collation: None,
        }),
    )
}

fn cast_bind_environment() -> BindEnvironment {
    BindEnvironment::default().with_sql_mode(SqlMode::TruncateAsWarning)
}

fn build_cast_plan() -> Result<ScalarFunctionPlan, String> {
    ScalarFunctionPlan::try_new(
        1,
        cast_input_schema(),
        cast_expression(),
        cast_output_schema(),
        cast_bind_environment(),
    )
    .map_err(|error| format!("cast plan build failed: {error:?}"))
}

fn format_decimal128(value: i128, scale: i8) -> String {
    if scale == 0 {
        return value.to_string();
    }

    let negative = value.is_negative();
    let mut digits = value.unsigned_abs().to_string();
    let scale = scale as usize;
    if digits.len() <= scale {
        digits = format!("{}{}", "0".repeat(scale + 1 - digits.len()), digits);
    }
    let split_at = digits.len() - scale;
    let whole = &digits[..split_at];
    let fractional = &digits[split_at..];

    if negative {
        format!("-{whole}.{fractional}")
    } else {
        format!("{whole}.{fractional}")
    }
}

fn decode_decimal_output_strings(
    batch: &RecordBatch,
    index: usize,
) -> Result<Vec<Option<String>>, String> {
    let scale = match batch.schema().fields()[index].data_type() {
        DataType::Decimal128(_, scale) => *scale,
        actual => {
            return Err(format!(
                "expected decimal128 output field at index {index}, got {actual:?}"
            ));
        }
    };

    let array = batch
        .column(index)
        .as_any()
        .downcast_ref::<Decimal128Array>()
        .ok_or_else(|| "decimal output column is not Decimal128Array".to_string())?;

    let mut values = Vec::with_capacity(array.len());
    for offset in 0..array.len() {
        if array.is_null(offset) {
            values.push(None);
        } else {
            values.push(Some(format_decimal128(array.value(offset), scale)));
        }
    }

    Ok(values)
}

fn ensure_positive_partitions(partitions: usize, caller: &str) -> Result<(), String> {
    if partitions == 0 {
        return Err(format!("{caller} requires partitions >= 1"));
    }
    Ok(())
}

fn run_adapter_cast_chunk(
    plan: &ScalarFunctionPlan,
    rows: &[Option<String>],
) -> Result<AdapterRunResult, String> {
    let input_column = Arc::new(StringArray::from(rows.to_vec()));
    let batch = RecordBatch::try_new(cast_input_schema(), vec![input_column])
        .map_err(|error| format!("cast input batch build failed: {error}"))?;

    let run = plan
        .execute(&batch)
        .map_err(|error| format!("cast run failed: {error:?}"))?;

    if run.warnings.len() > u32::MAX as usize {
        return Err("cast warning_count does not fit into u32".to_string());
    }
    let warning_count = run.warnings.len() as u32;

    Ok(AdapterRunResult {
        output: decode_decimal_output_strings(&run.output, 0)?,
        warning_count,
    })
}

fn enforce_runtime_context_before_execution(
    runtime_context: HostRuntimeRequestContext,
    caller: &str,
) -> Result<(), String> {
    if Instant::now() >= runtime_context.deadline {
        return Err(format!("{caller} deadline exceeded before host execution"));
    }
    Ok(())
}

fn enforce_runtime_context_after_execution(
    runtime_context: HostRuntimeRequestContext,
    warning_count: u32,
    caller: &str,
) -> Result<(), String> {
    if warning_count as usize > runtime_context.max_warning_count {
        return Err(format!(
            "{caller} warning count {warning_count} exceeds host max_warning_count {}",
            runtime_context.max_warning_count
        ));
    }
    if Instant::now() >= runtime_context.deadline {
        return Err(format!("{caller} deadline exceeded after host execution"));
    }
    Ok(())
}

fn default_adapter_runtime_context() -> HostRuntimeRequestContext {
    HostRuntimeRequestContext {
        deadline: Instant::now() + Duration::from_secs(60),
        max_warning_count: usize::MAX,
    }
}

fn run_cast_on_owned_input_serial(
    owned_input: &[Option<String>],
    partitions: usize,
) -> Result<AdapterRunResult, String> {
    if owned_input.is_empty() {
        return run_adapter_cast_chunk(&build_cast_plan()?, owned_input);
    }

    let partition_count = cmp::max(1, partitions);
    let chunk_size = cmp::max(
        1,
        (owned_input.len() + partition_count - 1) / partition_count,
    );
    let plan = build_cast_plan()?;

    let mut merged = AdapterRunResult {
        output: Vec::new(),
        warning_count: 0,
    };

    for start in (0..owned_input.len()).step_by(chunk_size) {
        let end = cmp::min(owned_input.len(), start + chunk_size);
        let chunk = &owned_input[start..end];
        let chunk_result = run_adapter_cast_chunk(&plan, chunk)?;
        merged.warning_count += chunk_result.warning_count;
        merged.output.extend(chunk_result.output);
    }

    Ok(merged)
}

fn run_cast_on_owned_input_parallel(
    owned_input: &[Option<String>],
    partitions: usize,
) -> Result<AdapterRunResult, String> {
    if owned_input.is_empty() {
        return run_adapter_cast_chunk(&build_cast_plan()?, owned_input);
    }

    let partition_count = cmp::max(1, partitions);
    let chunk_size = cmp::max(
        1,
        (owned_input.len() + partition_count - 1) / partition_count,
    );

    let mut handles = Vec::new();
    for (partition_index, start) in (0..owned_input.len()).step_by(chunk_size).enumerate() {
        let end = cmp::min(owned_input.len(), start + chunk_size);
        let chunk = owned_input[start..end].to_vec();
        handles.push(thread::spawn(
            move || -> Result<(usize, AdapterRunResult), String> {
                let plan = build_cast_plan()?;
                let result = run_adapter_cast_chunk(&plan, &chunk)?;
                Ok((partition_index, result))
            },
        ));
    }

    let mut partition_results: Vec<Option<AdapterRunResult>> = Vec::with_capacity(handles.len());
    partition_results.resize_with(handles.len(), || None);

    for handle in handles {
        let joined = handle
            .join()
            .map_err(|_| "parallel CAST worker panicked".to_string())?;
        let (partition_index, result) = joined?;
        partition_results[partition_index] = Some(result);
    }

    let mut merged = AdapterRunResult {
        output: Vec::new(),
        warning_count: 0,
    };

    for partition_result in partition_results {
        let partition_result =
            partition_result.ok_or_else(|| "missing parallel CAST partition result".to_string())?;
        merged.warning_count += partition_result.warning_count;
        merged.output.extend(partition_result.output);
    }

    Ok(merged)
}

fn run_host_runtime_cast_pipeline(
    owned_input: &[Option<String>],
    partitions: usize,
    parallel: bool,
) -> Result<AdapterRunResult, String> {
    if parallel {
        run_cast_on_owned_input_parallel(owned_input, partitions)
    } else {
        run_cast_on_owned_input_serial(owned_input, partitions)
    }
}

pub fn run_adapter_cast(
    input: &[Option<&str>],
    partitions: usize,
) -> Result<AdapterRunResult, String> {
    let owned_input: Vec<Option<String>> =
        input.iter().map(|value| value.map(str::to_owned)).collect();
    run_cast_on_owned_input_serial(&owned_input, partitions)
}

pub fn run_adapter_cast_parallel(
    input: &[Option<&str>],
    partitions: usize,
) -> Result<AdapterRunResult, String> {
    let owned_input: Vec<Option<String>> =
        input.iter().map(|value| value.map(str::to_owned)).collect();
    run_cast_on_owned_input_parallel(&owned_input, partitions)
}

pub fn run_host_runtime_cast(
    request: &HostRuntimeCastRequest,
) -> Result<HostRuntimeCastRunResult, String> {
    ensure_positive_partitions(request.partitions, "run_host_runtime_cast")?;
    enforce_runtime_context_before_execution(request.runtime_context, "run_host_runtime_cast")?;

    let result =
        run_host_runtime_cast_pipeline(&request.input, request.partitions, request.parallel)?;

    enforce_runtime_context_after_execution(
        request.runtime_context,
        result.warning_count,
        "run_host_runtime_cast",
    )?;

    Ok(HostRuntimeCastRunResult {
        output: result.output,
        warning_count: result.warning_count,
        trace: vec![HostRuntimeCastTraceEntry {
            surface: HostRuntimeCastSurface::PipeInputBatch,
            status: HostRuntimeCastStatus::Completed {
                rows: request.input.len(),
                warning_count: result.warning_count,
                parallel: request.parallel,
            },
        }],
    })
}

fn join_build_input_rows() -> Vec<JoinInputRow> {
    vec![
        JoinInputRow {
            join_key: Some("k".to_string()),
            payload: Some(10),
        },
        JoinInputRow {
            join_key: Some("k".to_string()),
            payload: Some(20),
        },
        JoinInputRow {
            join_key: Some("x".to_string()),
            payload: Some(30),
        },
        JoinInputRow {
            join_key: None,
            payload: Some(40),
        },
    ]
}

fn join_probe_input_rows() -> Vec<JoinInputRow> {
    vec![
        JoinInputRow {
            join_key: Some("k".to_string()),
            payload: Some(100),
        },
        JoinInputRow {
            join_key: Some("x".to_string()),
            payload: Some(200),
        },
        JoinInputRow {
            join_key: Some("z".to_string()),
            payload: Some(300),
        },
        JoinInputRow {
            join_key: None,
            payload: Some(400),
        },
    ]
}

fn compare_option_i64(lhs: Option<i64>, rhs: Option<i64>) -> cmp::Ordering {
    match (lhs, rhs) {
        (None, None) => cmp::Ordering::Equal,
        (None, Some(_)) => cmp::Ordering::Less,
        (Some(_), None) => cmp::Ordering::Greater,
        (Some(lv), Some(rv)) => lv.cmp(&rv),
    }
}

fn canonicalize_join_rows(mut rows: Vec<JoinOutputRow>) -> Vec<JoinOutputRow> {
    rows.sort_by(|lhs, rhs| {
        let build_cmp = compare_option_i64(lhs.build_payload, rhs.build_payload);
        if build_cmp != cmp::Ordering::Equal {
            return build_cmp;
        }
        compare_option_i64(lhs.probe_payload, rhs.probe_payload)
    });
    rows
}

fn build_join_schema(prefix: &str) -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new(format!("{prefix}_key"), DataType::Utf8, true),
        Field::new(format!("{prefix}_payload"), DataType::Int64, true),
    ]))
}

fn join_output_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("build_payload", DataType::Int64, true),
        Field::new("probe_payload", DataType::Int64, true),
    ]))
}

fn join_bind_environment() -> BindEnvironment {
    BindEnvironment::default()
        .with_text_collation(SessionCharset::Utf8mb4, SessionCollation::Utf8mb4Bin)
}

fn build_join_plan(probe_output_row_limit: Option<usize>) -> Result<InnerHashJoinPlan, String> {
    let plan = InnerHashJoinPlan::try_new(
        2,
        build_join_schema("build"),
        build_join_schema("probe"),
        0,
        0,
        vec![1],
        vec![1],
        join_output_schema(),
        join_bind_environment(),
    )
    .map_err(|error| format!("join plan build failed: {error:?}"))?;

    Ok(match probe_output_row_limit {
        Some(row_limit) => plan.with_probe_output_row_limit(row_limit),
        None => plan,
    })
}

fn join_input_batch(schema: SchemaRef, rows: &[JoinInputRow]) -> Result<RecordBatch, String> {
    let key_values: Vec<Option<String>> = rows.iter().map(|row| row.join_key.clone()).collect();
    let payload_values: Vec<Option<i64>> = rows.iter().map(|row| row.payload).collect();

    let key_array: ArrayRef = Arc::new(StringArray::from(key_values));
    let payload_array: ArrayRef = Arc::new(Int64Array::from(payload_values));

    RecordBatch::try_new(schema, vec![key_array, payload_array])
        .map_err(|error| format!("join input batch build failed: {error}"))
}

fn host_runtime_join_status_from_output(
    step: &str,
    output: OpOutput<RecordBatch>,
    rows: &mut Vec<JoinOutputRow>,
) -> Result<HostRuntimeJoinStatus, String> {
    match output {
        OpOutput::PipeSinkNeedsMore => Ok(HostRuntimeJoinStatus::PipeSinkNeedsMore),
        OpOutput::SourcePipeHasMore(batch) => {
            let row_count = batch.num_rows();
            append_join_output_rows(&batch, rows)?;
            Ok(HostRuntimeJoinStatus::SourcePipeHasMore { row_count })
        }
        OpOutput::PipeEven(batch) => {
            let row_count = batch.num_rows();
            append_join_output_rows(&batch, rows)?;
            Ok(HostRuntimeJoinStatus::PipeEven { row_count })
        }
        OpOutput::Finished(None) => Ok(HostRuntimeJoinStatus::FinishedNone),
        OpOutput::Finished(Some(batch)) => {
            let row_count = batch.num_rows();
            append_join_output_rows(&batch, rows)?;
            Ok(HostRuntimeJoinStatus::FinishedWithRows { row_count })
        }
        OpOutput::Blocked(_) => Err(format!(
            "{step} returned Blocked, expected explicit host-runtime status"
        )),
        OpOutput::PipeYield => Err(format!(
            "{step} returned PipeYield, expected explicit host-runtime status"
        )),
        OpOutput::PipeYieldBack => Err(format!(
            "{step} returned PipeYieldBack, expected explicit host-runtime status"
        )),
        OpOutput::Cancelled => Err(format!(
            "{step} returned Cancelled, expected explicit host-runtime status"
        )),
    }
}

fn record_host_runtime_join_trace(
    trace: &mut Vec<HostRuntimeJoinTraceEntry>,
    surface: HostRuntimeJoinSurface,
    status: HostRuntimeJoinStatus,
) {
    trace.push(HostRuntimeJoinTraceEntry { surface, status });
}

fn ensure_build_sink_status(status: &HostRuntimeJoinStatus, step: &str) -> Result<(), String> {
    if matches!(status, HostRuntimeJoinStatus::PipeSinkNeedsMore) {
        return Ok(());
    }
    Err(format!(
        "{step} returned {status:?}, expected PipeSinkNeedsMore"
    ))
}

fn ensure_build_drain_status(status: &HostRuntimeJoinStatus, step: &str) -> Result<(), String> {
    if matches!(status, HostRuntimeJoinStatus::FinishedNone) {
        return Ok(());
    }
    Err(format!("{step} returned {status:?}, expected FinishedNone"))
}

fn collect_probe_surface_status(
    execution: &InnerHashJoinExecution,
    first_step: &str,
    first_surface: HostRuntimeJoinSurface,
    first_output: OpOutput<RecordBatch>,
    rows: &mut Vec<JoinOutputRow>,
    trace: &mut Vec<HostRuntimeJoinTraceEntry>,
) -> Result<(), String> {
    let mut status = host_runtime_join_status_from_output(first_step, first_output, rows)?;
    let mut needs_continue = matches!(status, HostRuntimeJoinStatus::SourcePipeHasMore { .. });
    record_host_runtime_join_trace(trace, first_surface, status.clone());

    while needs_continue {
        let continued_output = execution
            .continue_output()
            .map_err(|error| format!("continue_output(probe) failed: {error:?}"))?;
        status =
            host_runtime_join_status_from_output("continue_output(probe)", continued_output, rows)?;
        needs_continue = matches!(status, HostRuntimeJoinStatus::SourcePipeHasMore { .. });
        record_host_runtime_join_trace(
            trace,
            HostRuntimeJoinSurface::ContinueProbeOutput,
            status.clone(),
        );
    }
    Ok(())
}

fn append_join_output_rows(
    batch: &RecordBatch,
    rows: &mut Vec<JoinOutputRow>,
) -> Result<(), String> {
    if batch.num_columns() != 2 {
        return Err(format!(
            "join output column_count={} expected 2",
            batch.num_columns()
        ));
    }

    let build = batch
        .column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| "join build output column is not Int64Array".to_string())?;
    let probe = batch
        .column(1)
        .as_any()
        .downcast_ref::<Int64Array>()
        .ok_or_else(|| "join probe output column is not Int64Array".to_string())?;

    for row in 0..batch.num_rows() {
        let build_payload = if build.is_null(row) {
            None
        } else {
            Some(build.value(row))
        };
        let probe_payload = if probe.is_null(row) {
            None
        } else {
            Some(probe.value(row))
        };
        rows.push(JoinOutputRow {
            build_payload,
            probe_payload,
        });
    }

    Ok(())
}

pub fn run_adapter_inner_hash_join(partitions: usize) -> Result<JoinAdapterRunResult, String> {
    run_adapter_inner_hash_join_with_probe_output_row_limit(partitions, None)
}

pub fn run_host_runtime_inner_hash_join(
    request: &HostRuntimeJoinRequest,
) -> Result<HostRuntimeJoinRunResult, String> {
    ensure_positive_partitions(request.partitions, "run_host_runtime_inner_hash_join")?;
    enforce_runtime_context_before_execution(
        request.runtime_context,
        "run_host_runtime_inner_hash_join",
    )?;

    let plan = build_join_plan(request.probe_output_row_limit)?;
    let execution = plan.execution();

    let build_rows = join_build_input_rows();
    let probe_rows = join_probe_input_rows();
    let partition_count = request.partitions;

    let mut rows = Vec::new();
    let mut trace = Vec::new();

    if !build_rows.is_empty() {
        let build_chunk_size = cmp::max(1, build_rows.len().div_ceil(partition_count));
        for start in (0..build_rows.len()).step_by(build_chunk_size) {
            let end = cmp::min(build_rows.len(), start + build_chunk_size);
            let batch = join_input_batch(build_join_schema("build"), &build_rows[start..end])?;
            let output = execution
                .drive_input_batch(0, Some(batch))
                .map_err(|error| format!("drive_input_batch(build) failed: {error:?}"))?;
            let status = host_runtime_join_status_from_output(
                "drive_input_batch(build)",
                output,
                &mut rows,
            )?;
            ensure_build_sink_status(&status, "drive_input_batch(build)")?;
            record_host_runtime_join_trace(
                &mut trace,
                HostRuntimeJoinSurface::SinkBuildInput,
                status,
            );
        }
    }

    let build_end_output = execution
        .drive_end_of_input(0)
        .map_err(|error| format!("drive_end_of_input(build) failed: {error:?}"))?;
    let build_end_status = host_runtime_join_status_from_output(
        "drive_end_of_input(build)",
        build_end_output,
        &mut rows,
    )?;
    ensure_build_drain_status(&build_end_status, "drive_end_of_input(build)")?;
    record_host_runtime_join_trace(
        &mut trace,
        HostRuntimeJoinSurface::DrainBuildInput,
        build_end_status,
    );

    if !probe_rows.is_empty() {
        let probe_chunk_size = cmp::max(1, probe_rows.len().div_ceil(partition_count));
        for start in (0..probe_rows.len()).step_by(probe_chunk_size) {
            let end = cmp::min(probe_rows.len(), start + probe_chunk_size);
            let batch = join_input_batch(build_join_schema("probe"), &probe_rows[start..end])?;
            let output = execution
                .drive_input_batch(1, Some(batch))
                .map_err(|error| format!("drive_input_batch(probe) failed: {error:?}"))?;
            collect_probe_surface_status(
                &execution,
                "drive_input_batch(probe)",
                HostRuntimeJoinSurface::PipeProbeInput,
                output,
                &mut rows,
                &mut trace,
            )?;
        }
    }

    let probe_end_output = execution
        .drive_end_of_input(1)
        .map_err(|error| format!("drive_end_of_input(probe) failed: {error:?}"))?;
    collect_probe_surface_status(
        &execution,
        "drive_end_of_input(probe)",
        HostRuntimeJoinSurface::DrainProbeInput,
        probe_end_output,
        &mut rows,
        &mut trace,
    )?;

    execution.finish_success();
    record_host_runtime_join_trace(
        &mut trace,
        HostRuntimeJoinSurface::FinishSuccess,
        HostRuntimeJoinStatus::TerminalSuccess,
    );

    enforce_runtime_context_after_execution(
        request.runtime_context,
        0,
        "run_host_runtime_inner_hash_join",
    )?;

    Ok(HostRuntimeJoinRunResult {
        rows: canonicalize_join_rows(rows),
        warning_count: 0,
        trace,
    })
}

pub fn run_adapter_inner_hash_join_with_probe_output_row_limit(
    partitions: usize,
    probe_output_row_limit: Option<usize>,
) -> Result<JoinAdapterRunResult, String> {
    let runtime_result = run_host_runtime_inner_hash_join(&HostRuntimeJoinRequest {
        partitions,
        probe_output_row_limit,
        runtime_context: default_adapter_runtime_context(),
    })?;

    Ok(JoinAdapterRunResult {
        rows: runtime_result.rows,
        warning_count: runtime_result.warning_count,
    })
}

fn donor_native_inner_hash_join_reference() -> (Vec<JoinOutputRow>, u32) {
    let build_rows = join_build_input_rows();
    let probe_rows = join_probe_input_rows();

    let mut output = Vec::new();
    for probe_row in &probe_rows {
        let probe_key = match probe_row.join_key.as_ref() {
            Some(key) => key,
            None => continue,
        };
        for build_row in &build_rows {
            let build_key = match build_row.join_key.as_ref() {
                Some(key) => key,
                None => continue,
            };
            if build_key != probe_key {
                continue;
            }
            output.push(JoinOutputRow {
                build_payload: build_row.payload,
                probe_payload: probe_row.payload,
            });
        }
    }

    (canonicalize_join_rows(output), 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn donor_native_cast_reference(input: &[Option<&str>]) -> (Vec<Option<String>>, u32) {
        let mut output = Vec::with_capacity(input.len());
        let warning_count = 0;
        for row in input {
            match row {
                None => output.push(None),
                Some("bad") => {
                    output.push(Some("0.00".to_string()));
                }
                Some("5.20") => output.push(Some("5.20".to_string())),
                Some(unexpected) => panic!("unexpected donor CAST fixture value: {}", unexpected),
            }
        }
        (output, warning_count)
    }

    fn assert_cast_serial_parallel_parity(input: &[Option<&str>], partitions: usize) {
        let (expected_rows, expected_warning_count) = donor_native_cast_reference(input);
        assert_eq!(expected_warning_count, 0);

        let serial =
            run_adapter_cast(input, 1).expect("serial Rust-direct CAST run should succeed");
        let partitioned = run_adapter_cast(input, partitions)
            .expect("partitioned Rust-direct CAST run should succeed");
        let parallel = run_adapter_cast_parallel(input, partitions)
            .expect("parallel Rust-direct CAST run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(parallel.warning_count, expected_warning_count);

        assert_eq!(serial.output, expected_rows);
        assert_eq!(partitioned.output, expected_rows);
        assert_eq!(parallel.output, expected_rows);
    }

    fn assert_inner_hash_join_serial_parallel_parity(partitions: usize) {
        let (expected_rows, expected_warning_count) = donor_native_inner_hash_join_reference();
        assert_eq!(
            expected_rows,
            vec![
                JoinOutputRow {
                    build_payload: Some(10),
                    probe_payload: Some(100),
                },
                JoinOutputRow {
                    build_payload: Some(20),
                    probe_payload: Some(100),
                },
                JoinOutputRow {
                    build_payload: Some(30),
                    probe_payload: Some(200),
                },
            ]
        );
        assert_eq!(expected_warning_count, 0);

        let serial = run_adapter_inner_hash_join(1)
            .expect("serial Rust-direct inner hash join run should succeed");
        let partitioned = run_adapter_inner_hash_join(partitions)
            .expect("partitioned Rust-direct inner hash join run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(serial.rows, expected_rows);
        assert_eq!(partitioned.rows, expected_rows);

        let mut handles = Vec::new();
        for _ in 0..2 {
            handles.push(thread::spawn(
                move || -> Result<JoinAdapterRunResult, String> {
                    run_adapter_inner_hash_join(partitions)
                },
            ));
        }

        for handle in handles {
            let result = handle
                .join()
                .expect("parallel Rust-direct join worker should not panic")
                .expect("parallel Rust-direct join worker should succeed");
            assert_eq!(result.warning_count, expected_warning_count);
            assert_eq!(result.rows, expected_rows);
        }
    }

    #[test]
    fn rust_direct_cast_serial_parallel_parity() {
        let input = vec![Some("bad"), Some("5.20"), None];
        assert_cast_serial_parallel_parity(&input, 2);
    }

    #[test]
    fn rust_direct_cast_high_partition_serial_parallel_parity() {
        let input = vec![Some("bad"), Some("5.20"), None];
        assert_cast_serial_parallel_parity(&input, 8);
    }

    #[test]
    fn rust_direct_inner_hash_join_serial_parallel_parity() {
        assert_inner_hash_join_serial_parallel_parity(2);
    }

    #[test]
    fn rust_direct_inner_hash_join_high_partition_serial_parallel_parity() {
        assert_inner_hash_join_serial_parallel_parity(8);
    }

    #[test]
    fn rust_direct_inner_hash_join_split_probe_output_parity() {
        let (expected_rows, expected_warning_count) = donor_native_inner_hash_join_reference();
        let split_output = run_adapter_inner_hash_join_with_probe_output_row_limit(1, Some(1))
            .expect("split-output Rust-direct inner hash join run should succeed");

        assert_eq!(split_output.warning_count, expected_warning_count);
        assert_eq!(split_output.rows, expected_rows);
    }

    #[test]
    fn host_runtime_cast_trace_is_explicit() {
        let request = HostRuntimeCastRequest {
            input: vec![Some("bad".to_string()), Some("5.20".to_string()), None],
            partitions: 2,
            parallel: false,
            runtime_context: default_adapter_runtime_context(),
        };
        let result =
            run_host_runtime_cast(&request).expect("host-runtime cast request should execute");
        assert_eq!(
            result.trace,
            vec![HostRuntimeCastTraceEntry {
                surface: HostRuntimeCastSurface::PipeInputBatch,
                status: HostRuntimeCastStatus::Completed {
                    rows: 3,
                    warning_count: 0,
                    parallel: false,
                },
            }]
        );
    }

    #[test]
    fn host_runtime_inner_hash_join_trace_is_explicit() {
        let result = run_host_runtime_inner_hash_join(&HostRuntimeJoinRequest {
            partitions: 1,
            probe_output_row_limit: Some(1),
            runtime_context: default_adapter_runtime_context(),
        })
        .expect("host-runtime join request should execute");

        assert!(
            result.trace.iter().any(|entry| {
                entry.surface == HostRuntimeJoinSurface::PipeProbeInput
                    && matches!(
                        entry.status,
                        HostRuntimeJoinStatus::SourcePipeHasMore { .. }
                            | HostRuntimeJoinStatus::PipeEven { .. }
                    )
            }),
            "expected probe pipe trace with explicit output status: {:?}",
            result.trace
        );
        let saw_source_pipe = result.trace.iter().any(|entry| {
            matches!(
                entry.status,
                HostRuntimeJoinStatus::SourcePipeHasMore { .. }
            )
        });
        if saw_source_pipe {
            assert!(
                result
                    .trace
                    .iter()
                    .any(|entry| entry.surface == HostRuntimeJoinSurface::ContinueProbeOutput),
                "expected continue_output trace after SourcePipeHasMore: {:?}",
                result.trace
            );
        } else {
            assert!(
                result
                    .trace
                    .iter()
                    .all(|entry| { entry.surface != HostRuntimeJoinSurface::ContinueProbeOutput }),
                "unexpected continue_output trace without SourcePipeHasMore: {:?}",
                result.trace
            );
        }
        assert!(
            result.trace.iter().any(|entry| {
                entry.surface == HostRuntimeJoinSurface::DrainProbeInput
                    && matches!(
                        entry.status,
                        HostRuntimeJoinStatus::PipeSinkNeedsMore
                            | HostRuntimeJoinStatus::FinishedNone
                            | HostRuntimeJoinStatus::FinishedWithRows { .. }
                    )
            }),
            "expected explicit drain trace: {:?}",
            result.trace
        );
        assert!(
            result.trace.iter().any(|entry| {
                entry.surface == HostRuntimeJoinSurface::FinishSuccess
                    && entry.status == HostRuntimeJoinStatus::TerminalSuccess
            }),
            "expected explicit terminal trace: {:?}",
            result.trace
        );
    }

    #[test]
    fn host_runtime_paths_reject_zero_partitions() {
        let cast_err = run_host_runtime_cast(&HostRuntimeCastRequest {
            input: vec![None],
            partitions: 0,
            parallel: false,
            runtime_context: default_adapter_runtime_context(),
        })
        .expect_err("host-runtime cast must fail closed for partitions=0");
        assert!(
            cast_err.contains("partitions >= 1"),
            "unexpected cast error: {}",
            cast_err
        );

        let join_err = run_host_runtime_inner_hash_join(&HostRuntimeJoinRequest {
            partitions: 0,
            probe_output_row_limit: None,
            runtime_context: default_adapter_runtime_context(),
        })
        .expect_err("host-runtime join must fail closed for partitions=0");
        assert!(
            join_err.contains("partitions >= 1"),
            "unexpected join error: {}",
            join_err
        );
    }

    #[test]
    fn host_runtime_paths_reject_elapsed_deadline() {
        let elapsed_context = HostRuntimeRequestContext {
            deadline: Instant::now(),
            max_warning_count: usize::MAX,
        };

        let cast_err = run_host_runtime_cast(&HostRuntimeCastRequest {
            input: vec![Some("bad".to_string())],
            partitions: 1,
            parallel: false,
            runtime_context: elapsed_context,
        })
        .expect_err("host-runtime cast must fail when mapped deadline is already elapsed");
        assert!(
            cast_err.contains("deadline exceeded"),
            "unexpected cast deadline error: {}",
            cast_err
        );

        let join_err = run_host_runtime_inner_hash_join(&HostRuntimeJoinRequest {
            partitions: 1,
            probe_output_row_limit: None,
            runtime_context: elapsed_context,
        })
        .expect_err("host-runtime join must fail when mapped deadline is already elapsed");
        assert!(
            join_err.contains("deadline exceeded"),
            "unexpected join deadline error: {}",
            join_err
        );
    }
}
