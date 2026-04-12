// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![cfg_attr(not(test), allow(dead_code))]

use std::cmp;
use std::sync::Arc;
use std::thread;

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
struct AdapterRunResult {
    output: Vec<Option<String>>,
    warning_count: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JoinInputRow {
    join_key: Option<String>,
    payload: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JoinOutputRow {
    build_payload: Option<i64>,
    probe_payload: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct JoinAdapterRunResult {
    rows: Vec<JoinOutputRow>,
    warning_count: u32,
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

fn run_adapter_cast(input: &[Option<&str>], partitions: usize) -> Result<AdapterRunResult, String> {
    let owned_input: Vec<Option<String>> =
        input.iter().map(|value| value.map(str::to_owned)).collect();

    if owned_input.is_empty() {
        return run_adapter_cast_chunk(&build_cast_plan()?, &owned_input);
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

fn run_adapter_cast_parallel(
    input: &[Option<&str>],
    partitions: usize,
) -> Result<AdapterRunResult, String> {
    let owned_input: Vec<Option<String>> =
        input.iter().map(|value| value.map(str::to_owned)).collect();

    if owned_input.is_empty() {
        return run_adapter_cast_chunk(&build_cast_plan()?, &owned_input);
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

fn expect_pipe_sink_needs_more(step: &str, output: OpOutput<RecordBatch>) -> Result<(), String> {
    match output {
        OpOutput::PipeSinkNeedsMore => Ok(()),
        OpOutput::SourcePipeHasMore(_) => Err(format!(
            "{step} returned SourcePipeHasMore, expected PipeSinkNeedsMore"
        )),
        OpOutput::PipeEven(_) => Err(format!(
            "{step} returned PipeEven, expected PipeSinkNeedsMore"
        )),
        OpOutput::Finished(_) => Err(format!(
            "{step} returned Finished, expected PipeSinkNeedsMore"
        )),
        OpOutput::Blocked(_) => Err(format!(
            "{step} returned Blocked, expected PipeSinkNeedsMore"
        )),
        OpOutput::PipeYield => Err(format!(
            "{step} returned PipeYield, expected PipeSinkNeedsMore"
        )),
        OpOutput::PipeYieldBack => Err(format!(
            "{step} returned PipeYieldBack, expected PipeSinkNeedsMore"
        )),
        OpOutput::Cancelled => Err(format!(
            "{step} returned Cancelled, expected PipeSinkNeedsMore"
        )),
    }
}

fn expect_finished_none(step: &str, output: OpOutput<RecordBatch>) -> Result<(), String> {
    match output {
        OpOutput::Finished(None) => Ok(()),
        OpOutput::Finished(Some(_)) => Err(format!(
            "{step} returned Finished(Some), expected Finished(None)"
        )),
        OpOutput::SourcePipeHasMore(_) => Err(format!(
            "{step} returned SourcePipeHasMore, expected Finished(None)"
        )),
        OpOutput::PipeSinkNeedsMore => Err(format!(
            "{step} returned PipeSinkNeedsMore, expected Finished(None)"
        )),
        OpOutput::PipeEven(_) => Err(format!("{step} returned PipeEven, expected Finished(None)")),
        OpOutput::Blocked(_) => Err(format!("{step} returned Blocked, expected Finished(None)")),
        OpOutput::PipeYield => Err(format!(
            "{step} returned PipeYield, expected Finished(None)"
        )),
        OpOutput::PipeYieldBack => Err(format!(
            "{step} returned PipeYieldBack, expected Finished(None)"
        )),
        OpOutput::Cancelled => Err(format!(
            "{step} returned Cancelled, expected Finished(None)"
        )),
    }
}

fn append_probe_output_rows(
    step: &str,
    output: OpOutput<RecordBatch>,
    rows: &mut Vec<JoinOutputRow>,
) -> Result<bool, String> {
    match output {
        OpOutput::PipeSinkNeedsMore | OpOutput::Finished(None) => Ok(false),
        OpOutput::PipeEven(batch) | OpOutput::Finished(Some(batch)) => {
            append_join_output_rows(&batch, rows)?;
            Ok(false)
        }
        OpOutput::SourcePipeHasMore(batch) => {
            append_join_output_rows(&batch, rows)?;
            Ok(true)
        }
        OpOutput::Blocked(_) => Err(format!(
            "{step} returned Blocked, expected probe output or terminal status"
        )),
        OpOutput::PipeYield => Err(format!(
            "{step} returned PipeYield, expected probe output or terminal status"
        )),
        OpOutput::PipeYieldBack => Err(format!(
            "{step} returned PipeYieldBack, expected probe output or terminal status"
        )),
        OpOutput::Cancelled => Err(format!(
            "{step} returned Cancelled, expected probe output or terminal status"
        )),
    }
}

fn drain_probe_output_continuation(
    execution: &InnerHashJoinExecution,
    step: &str,
    output: OpOutput<RecordBatch>,
    rows: &mut Vec<JoinOutputRow>,
) -> Result<(), String> {
    let mut needs_continue_output = append_probe_output_rows(step, output, rows)?;
    while needs_continue_output {
        let continued_output = execution
            .continue_output()
            .map_err(|error| format!("continue_output(probe) failed: {error:?}"))?;
        needs_continue_output =
            append_probe_output_rows("continue_output(probe)", continued_output, rows)?;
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

fn run_adapter_inner_hash_join(partitions: usize) -> Result<JoinAdapterRunResult, String> {
    run_adapter_inner_hash_join_with_probe_output_row_limit(partitions, None)
}

fn run_adapter_inner_hash_join_with_probe_output_row_limit(
    partitions: usize,
    probe_output_row_limit: Option<usize>,
) -> Result<JoinAdapterRunResult, String> {
    let plan = build_join_plan(probe_output_row_limit)?;
    let execution = plan.execution();

    let build_rows = join_build_input_rows();
    let probe_rows = join_probe_input_rows();
    let partition_count = cmp::max(1, partitions);

    let mut result = JoinAdapterRunResult {
        rows: Vec::new(),
        warning_count: 0,
    };

    if !build_rows.is_empty() {
        let build_chunk_size = cmp::max(
            1,
            (build_rows.len() + partition_count - 1) / partition_count,
        );
        for start in (0..build_rows.len()).step_by(build_chunk_size) {
            let end = cmp::min(build_rows.len(), start + build_chunk_size);
            let batch = join_input_batch(build_join_schema("build"), &build_rows[start..end])?;
            let output = execution
                .drive_input_batch(0, Some(batch))
                .map_err(|error| format!("drive_input_batch(build) failed: {error:?}"))?;
            expect_pipe_sink_needs_more("drive_input_batch(build)", output)?;
        }
    }

    let build_end_output = execution
        .drive_end_of_input(0)
        .map_err(|error| format!("drive_end_of_input(build) failed: {error:?}"))?;
    expect_finished_none("drive_end_of_input(build)", build_end_output)?;

    if !probe_rows.is_empty() {
        let probe_chunk_size = cmp::max(
            1,
            (probe_rows.len() + partition_count - 1) / partition_count,
        );
        for start in (0..probe_rows.len()).step_by(probe_chunk_size) {
            let end = cmp::min(probe_rows.len(), start + probe_chunk_size);
            let batch = join_input_batch(build_join_schema("probe"), &probe_rows[start..end])?;
            let output = execution
                .drive_input_batch(1, Some(batch))
                .map_err(|error| format!("drive_input_batch(probe) failed: {error:?}"))?;
            drain_probe_output_continuation(
                &execution,
                "drive_input_batch(probe)",
                output,
                &mut result.rows,
            )?;
        }
    }

    let probe_end_output = execution
        .drive_end_of_input(1)
        .map_err(|error| format!("drive_end_of_input(probe) failed: {error:?}"))?;
    drain_probe_output_continuation(
        &execution,
        "drive_end_of_input(probe)",
        probe_end_output,
        &mut result.rows,
    )?;

    execution.finish_success();
    result.rows = canonicalize_join_rows(result.rows);
    Ok(result)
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
    use std::ffi::OsString;

    struct EnvVarGuard {
        key: &'static str,
        prior: Option<OsString>,
    }

    impl EnvVarGuard {
        fn set(key: &'static str, value: &str) -> Self {
            let prior = std::env::var_os(key);
            std::env::set_var(key, value);
            Self { key, prior }
        }
    }

    impl Drop for EnvVarGuard {
        fn drop(&mut self) {
            if let Some(value) = self.prior.as_ref() {
                std::env::set_var(self.key, value);
            } else {
                std::env::remove_var(self.key);
            }
        }
    }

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

    #[test]
    fn rust_direct_cast_serial_parallel_parity() {
        let input = vec![Some("bad"), Some("5.20"), None];
        let (expected_rows, expected_warning_count) = donor_native_cast_reference(&input);
        assert_eq!(expected_warning_count, 0);

        let serial =
            run_adapter_cast(&input, 1).expect("serial Rust-direct CAST run should succeed");
        let partitioned =
            run_adapter_cast(&input, 2).expect("partitioned Rust-direct CAST run should succeed");
        let parallel = run_adapter_cast_parallel(&input, 2)
            .expect("parallel Rust-direct CAST run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(parallel.warning_count, expected_warning_count);

        assert_eq!(serial.output, expected_rows);
        assert_eq!(partitioned.output, expected_rows);
        assert_eq!(parallel.output, expected_rows);
    }

    #[test]
    fn rust_direct_cast_ignores_runtime_dylib_env_serial_and_parallel() {
        let _env_guard = EnvVarGuard::set(
            "TIFORTH_FFI_C_DYLIB",
            "/tmp/tiforth-missing-r263/libtiforth_ffi_c.dylib",
        );

        let input = vec![Some("bad"), Some("5.20"), None];
        let (expected_rows, expected_warning_count) = donor_native_cast_reference(&input);
        let serial =
            run_adapter_cast(&input, 1).expect("serial Rust-direct CAST run should succeed");
        let partitioned =
            run_adapter_cast(&input, 2).expect("partitioned Rust-direct CAST run should succeed");
        let parallel = run_adapter_cast_parallel(&input, 2)
            .expect("parallel Rust-direct CAST run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(parallel.warning_count, expected_warning_count);

        assert_eq!(serial.output, expected_rows);
        assert_eq!(partitioned.output, expected_rows);
        assert_eq!(parallel.output, expected_rows);
    }

    #[test]
    fn rust_direct_inner_hash_join_serial_parallel_parity() {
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
        let partitioned = run_adapter_inner_hash_join(2)
            .expect("partitioned Rust-direct inner hash join run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(serial.rows, expected_rows);
        assert_eq!(partitioned.rows, expected_rows);

        let mut handles = Vec::new();
        for _ in 0..2 {
            handles.push(thread::spawn(
                move || -> Result<JoinAdapterRunResult, String> { run_adapter_inner_hash_join(2) },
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
    fn rust_direct_inner_hash_join_ignores_runtime_dylib_env_serial_and_parallel() {
        let _env_guard = EnvVarGuard::set(
            "TIFORTH_FFI_C_DYLIB",
            "/tmp/tiforth-missing-r263/libtiforth_ffi_c.dylib",
        );

        let (expected_rows, expected_warning_count) = donor_native_inner_hash_join_reference();
        let serial = run_adapter_inner_hash_join(1)
            .expect("serial Rust-direct inner hash join run should succeed");
        let partitioned = run_adapter_inner_hash_join(2)
            .expect("partitioned Rust-direct inner hash join run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(partitioned.warning_count, expected_warning_count);
        assert_eq!(serial.rows, expected_rows);
        assert_eq!(partitioned.rows, expected_rows);

        let mut handles = Vec::new();
        for _ in 0..2 {
            handles.push(thread::spawn(
                move || -> Result<JoinAdapterRunResult, String> { run_adapter_inner_hash_join(2) },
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
    fn rust_direct_inner_hash_join_split_probe_output_parity() {
        let (expected_rows, expected_warning_count) = donor_native_inner_hash_join_reference();
        let split_output = run_adapter_inner_hash_join_with_probe_output_row_limit(1, Some(1))
            .expect("split-output Rust-direct inner hash join run should succeed");

        assert_eq!(split_output.warning_count, expected_warning_count);
        assert_eq!(split_output.rows, expected_rows);
    }
}
