// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use libloading::Library;
use std::cmp;
use std::os::raw::c_char;
use std::path::{Path, PathBuf};
use std::ptr;
use std::thread;

const EXECUTION_HOST_V2_ABI_VERSION: u32 = 4;
const PLAN_KIND_CAST_UTF8_TO_DECIMAL: u32 = 1;
const PLAN_KIND_INNER_HASH_JOIN_UTF8_KEY_INT64_PAYLOAD: u32 = 2;
const INPUT_ID_SCALAR: u32 = 0;
const INPUT_ID_BUILD: u32 = 0;
const INPUT_ID_PROBE: u32 = 1;
const STATUS_KIND_OK: u32 = 0;
const STATUS_KIND_PROTOCOL_ERROR: u32 = 5;
const STATUS_CODE_NONE: u32 = 0;
const STATUS_CODE_INSTANCE_FINISH_ONLY: u32 = 13;
const STATUS_CODE_MORE_OUTPUT_AVAILABLE: u32 = 29;
const PHYSICAL_TYPE_INT64: u32 = 1;
const PHYSICAL_TYPE_UTF8: u32 = 2;
const PHYSICAL_TYPE_DECIMAL128: u32 = 4;
const BATCH_OWNERSHIP_BORROW_WITHIN_CALL: u32 = 1;
const BATCH_OWNERSHIP_FOREIGN_RETAINABLE: u32 = 2;
const AMBIENT_REQUIREMENT_SQL_MODE: u32 = 1u32 << 0;
const AMBIENT_REQUIREMENT_CHARSET: u32 = 1u32 << 2;
const AMBIENT_REQUIREMENT_DEFAULT_COLLATION: u32 = 1u32 << 3;
const SQL_MODE_TRUNCATE_AS_WARNING: u32 = 2;
const SESSION_CHARSET_UTF8MB4: u32 = 1;
const DEFAULT_COLLATION_UTF8MB4_BIN: u32 = 1;
const STATUS_MESSAGE_CAPACITY: usize = 256;

#[repr(C)]
#[derive(Clone, Copy)]
struct TiforthExecutionBuildRequestV2 {
    abi_version: u32,
    plan_kind: u32,
    ambient_requirement_mask: u32,
    sql_mode: u32,
    session_charset: u32,
    default_collation: u32,
    decimal_precision_is_set: bool,
    decimal_precision: u8,
    decimal_scale_is_set: bool,
    decimal_scale: i8,
    max_block_size: u32,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct TiforthExecutionColumnViewV2 {
    physical_type: u32,
    null_bitmap: *const u8,
    null_bitmap_bit_offset: u32,
    row_offset: u32,
    values: *const i64,
    offsets: *const i32,
    data: *const u8,
    decimal128_words: *const std::ffi::c_void,
    decimal_precision_is_set: bool,
    decimal_precision: u8,
    decimal_scale_is_set: bool,
    decimal_scale: i8,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct TiforthBatchViewV2 {
    abi_version: u32,
    ownership_mode: u32,
    column_count: u32,
    row_count: u32,
    columns: *const TiforthExecutionColumnViewV2,
}

#[repr(C)]
#[derive(Clone, Copy)]
struct TiforthStatusV2 {
    abi_version: u32,
    kind: u32,
    code: u32,
    warning_count: u32,
    message: [c_char; STATUS_MESSAGE_CAPACITY],
}

impl TiforthStatusV2 {
    fn new() -> Self {
        Self {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            kind: 0,
            code: 0,
            warning_count: 0,
            message: [0; STATUS_MESSAGE_CAPACITY],
        }
    }

    fn message_string(&self) -> String {
        let bytes = unsafe {
            std::slice::from_raw_parts(self.message.as_ptr() as *const u8, STATUS_MESSAGE_CAPACITY)
        };
        let end = bytes
            .iter()
            .position(|byte| *byte == 0)
            .unwrap_or(bytes.len());
        String::from_utf8_lossy(&bytes[..end]).to_string()
    }
}

#[repr(C)]
struct TiforthExecutionExecutableHandleV2 {
    _private: [u8; 0],
}

#[repr(C)]
struct TiforthExecutionInstanceHandleV2 {
    _private: [u8; 0],
}

type BuildFn = unsafe extern "C" fn(
    *const TiforthExecutionBuildRequestV2,
    *mut TiforthStatusV2,
    *mut *mut TiforthExecutionExecutableHandleV2,
);
type OpenFn = unsafe extern "C" fn(
    *const TiforthExecutionExecutableHandleV2,
    *mut TiforthStatusV2,
    *mut *mut TiforthExecutionInstanceHandleV2,
);
type DriveInputBatchFn = unsafe extern "C" fn(
    *mut TiforthExecutionInstanceHandleV2,
    u32,
    *const TiforthBatchViewV2,
    *mut TiforthStatusV2,
    *mut TiforthBatchViewV2,
);
type DriveEndOfInputFn =
    unsafe extern "C" fn(*mut TiforthExecutionInstanceHandleV2, u32, *mut TiforthStatusV2);
type ContinueOutputFn = unsafe extern "C" fn(
    *mut TiforthExecutionInstanceHandleV2,
    *mut TiforthStatusV2,
    *mut TiforthBatchViewV2,
);
type FinishFn = unsafe extern "C" fn(*mut TiforthExecutionInstanceHandleV2, *mut TiforthStatusV2);
type ReleaseExecutableFn = unsafe extern "C" fn(*mut TiforthExecutionExecutableHandleV2);
type ReleaseInstanceFn = unsafe extern "C" fn(*mut TiforthExecutionInstanceHandleV2);

struct TiforthExecutionHostV2Api {
    _library: Library,
    build: BuildFn,
    open: OpenFn,
    drive_input_batch: DriveInputBatchFn,
    drive_end_of_input: DriveEndOfInputFn,
    continue_output: ContinueOutputFn,
    finish: FinishFn,
    release_executable: ReleaseExecutableFn,
    release_instance: ReleaseInstanceFn,
}

impl TiforthExecutionHostV2Api {
    fn load(library_path: &PathBuf) -> Result<Self, String> {
        let library = unsafe { Library::new(library_path) }
            .map_err(|error| format!("failed to open {}: {error}", library_path.display()))?;

        unsafe {
            let build = *library
                .get::<BuildFn>(b"tiforth_execution_host_v2_build\0")
                .map_err(|error| format!("failed to load build symbol: {error}"))?;
            let open = *library
                .get::<OpenFn>(b"tiforth_execution_host_v2_open\0")
                .map_err(|error| format!("failed to load open symbol: {error}"))?;
            let drive_input_batch = *library
                .get::<DriveInputBatchFn>(b"tiforth_execution_host_v2_drive_input_batch\0")
                .map_err(|error| format!("failed to load drive_input_batch symbol: {error}"))?;
            let drive_end_of_input = *library
                .get::<DriveEndOfInputFn>(b"tiforth_execution_host_v2_drive_end_of_input\0")
                .map_err(|error| format!("failed to load drive_end_of_input symbol: {error}"))?;
            let continue_output = *library
                .get::<ContinueOutputFn>(b"tiforth_execution_host_v2_continue_output\0")
                .map_err(|error| format!("failed to load continue_output symbol: {error}"))?;
            let finish = *library
                .get::<FinishFn>(b"tiforth_execution_host_v2_finish\0")
                .map_err(|error| format!("failed to load finish symbol: {error}"))?;
            let release_executable = *library
                .get::<ReleaseExecutableFn>(b"tiforth_execution_host_v2_release_executable\0")
                .map_err(|error| format!("failed to load release_executable symbol: {error}"))?;
            let release_instance = *library
                .get::<ReleaseInstanceFn>(b"tiforth_execution_host_v2_release_instance\0")
                .map_err(|error| format!("failed to load release_instance symbol: {error}"))?;

            Ok(Self {
                _library: library,
                build,
                open,
                drive_input_batch,
                drive_end_of_input,
                continue_output,
                finish,
                release_executable,
                release_instance,
            })
        }
    }
}

struct Utf8BatchOwned {
    null_bitmap: Vec<u8>,
    offsets: Vec<i32>,
    data: Vec<u8>,
    column: TiforthExecutionColumnViewV2,
    row_count: u32,
}

impl Utf8BatchOwned {
    fn new(rows: &[Option<&str>]) -> Self {
        let mut null_bitmap = vec![0u8; (rows.len() + 7) / 8];
        let mut offsets = Vec::with_capacity(rows.len() + 1);
        let mut data = Vec::new();

        offsets.push(0);
        for (index, value) in rows.iter().enumerate() {
            if let Some(value) = value {
                null_bitmap[index / 8] |= 1u8 << (index % 8);
                data.extend_from_slice(value.as_bytes());
            }
            offsets.push(data.len() as i32);
        }

        Self {
            null_bitmap,
            offsets,
            data,
            column: TiforthExecutionColumnViewV2 {
                physical_type: PHYSICAL_TYPE_UTF8,
                null_bitmap: ptr::null(),
                null_bitmap_bit_offset: 0,
                row_offset: 0,
                values: ptr::null(),
                offsets: ptr::null(),
                data: ptr::null(),
                decimal128_words: ptr::null(),
                decimal_precision_is_set: false,
                decimal_precision: 0,
                decimal_scale_is_set: false,
                decimal_scale: 0,
            },
            row_count: rows.len() as u32,
        }
    }

    fn as_batch_view(&mut self, ownership_mode: u32) -> TiforthBatchViewV2 {
        self.column.null_bitmap = if self.null_bitmap.is_empty() {
            ptr::null()
        } else {
            self.null_bitmap.as_ptr()
        };
        self.column.offsets = self.offsets.as_ptr();
        self.column.data = if self.data.is_empty() {
            ptr::null()
        } else {
            self.data.as_ptr()
        };

        TiforthBatchViewV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            ownership_mode,
            column_count: 1,
            row_count: self.row_count,
            columns: &self.column,
        }
    }
}

struct JoinBatchOwned {
    key_null_bitmap: Vec<u8>,
    key_offsets: Vec<i32>,
    key_data: Vec<u8>,
    payload_values: Vec<i64>,
    payload_null_bitmap: Vec<u8>,
    columns: [TiforthExecutionColumnViewV2; 2],
    row_count: u32,
}

impl JoinBatchOwned {
    fn new(rows: &[JoinInputRow]) -> Self {
        let mut key_null_bitmap = vec![0u8; (rows.len() + 7) / 8];
        let mut key_offsets = Vec::with_capacity(rows.len() + 1);
        let mut key_data = Vec::new();
        key_offsets.push(0);

        let mut payload_values = Vec::with_capacity(rows.len());
        let mut payload_null_bitmap = vec![0u8; (rows.len() + 7) / 8];

        for (index, row) in rows.iter().enumerate() {
            if let Some(join_key) = &row.join_key {
                key_null_bitmap[index / 8] |= 1u8 << (index % 8);
                key_data.extend_from_slice(join_key.as_bytes());
            }
            key_offsets.push(key_data.len() as i32);

            if let Some(payload) = row.payload {
                payload_null_bitmap[index / 8] |= 1u8 << (index % 8);
                payload_values.push(payload);
            } else {
                payload_values.push(0);
            }
        }

        let columns = [
            TiforthExecutionColumnViewV2 {
                physical_type: PHYSICAL_TYPE_UTF8,
                null_bitmap: ptr::null(),
                null_bitmap_bit_offset: 0,
                row_offset: 0,
                values: ptr::null(),
                offsets: ptr::null(),
                data: ptr::null(),
                decimal128_words: ptr::null(),
                decimal_precision_is_set: false,
                decimal_precision: 0,
                decimal_scale_is_set: false,
                decimal_scale: 0,
            },
            TiforthExecutionColumnViewV2 {
                physical_type: PHYSICAL_TYPE_INT64,
                null_bitmap: ptr::null(),
                null_bitmap_bit_offset: 0,
                row_offset: 0,
                values: ptr::null(),
                offsets: ptr::null(),
                data: ptr::null(),
                decimal128_words: ptr::null(),
                decimal_precision_is_set: false,
                decimal_precision: 0,
                decimal_scale_is_set: false,
                decimal_scale: 0,
            },
        ];

        Self {
            key_null_bitmap,
            key_offsets,
            key_data,
            payload_values,
            payload_null_bitmap,
            columns,
            row_count: rows.len() as u32,
        }
    }

    fn as_batch_view(&mut self, ownership_mode: u32) -> TiforthBatchViewV2 {
        self.columns[0].null_bitmap = if self.key_null_bitmap.is_empty() {
            ptr::null()
        } else {
            self.key_null_bitmap.as_ptr()
        };
        self.columns[0].offsets = self.key_offsets.as_ptr();
        self.columns[0].data = if self.key_data.is_empty() {
            ptr::null()
        } else {
            self.key_data.as_ptr()
        };

        self.columns[1].null_bitmap = if self.payload_null_bitmap.is_empty() {
            ptr::null()
        } else {
            self.payload_null_bitmap.as_ptr()
        };
        self.columns[1].values = if self.payload_values.is_empty() {
            ptr::null()
        } else {
            self.payload_values.as_ptr()
        };

        TiforthBatchViewV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            ownership_mode,
            column_count: 2,
            row_count: self.row_count,
            columns: self.columns.as_ptr(),
        }
    }
}

#[derive(Debug, PartialEq)]
struct AdapterRunResult {
    output: Vec<Option<String>>,
    warning_count: u32,
}

#[derive(Clone)]
struct JoinInputRow {
    join_key: Option<String>,
    payload: Option<i64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct JoinOutputRow {
    build_payload: Option<i64>,
    probe_payload: Option<i64>,
}

#[derive(Debug, PartialEq, Eq)]
struct JoinAdapterRunResult {
    rows: Vec<JoinOutputRow>,
    warning_count: u32,
}

fn ensure_ok(step: &str, status: &TiforthStatusV2) -> Result<(), String> {
    if status.kind == STATUS_KIND_OK {
        return Ok(());
    }

    Err(format!(
        "{step} failed: kind={} code={} warning_count={} message={}",
        status.kind,
        status.code,
        status.warning_count,
        status.message_string()
    ))
}

fn bitmap_is_valid(bitmap: *const u8, bit_offset: u32, row_count: usize, row: usize) -> bool {
    if bitmap.is_null() || row_count == 0 {
        return true;
    }
    let total_bits = bit_offset as usize + row_count;
    let bytes = unsafe { std::slice::from_raw_parts(bitmap, (total_bits + 7) / 8) };
    let bit_index = bit_offset as usize + row;
    (bytes[bit_index / 8] & (1u8 << (bit_index % 8))) != 0
}

fn format_decimal_i128(value: i128, scale: i8) -> String {
    let scale = if scale <= 0 { 0usize } else { scale as usize };
    let negative = value < 0;
    let magnitude = if negative {
        value.wrapping_neg() as u128
    } else {
        value as u128
    };

    let mut digits = magnitude.to_string();
    if scale == 0 {
        return if negative {
            format!("-{digits}")
        } else {
            digits
        };
    }

    if digits.len() <= scale {
        let padding = scale - digits.len() + 1;
        digits = "0".repeat(padding) + &digits;
    }

    let split = digits.len() - scale;
    if negative {
        format!("-{}.{}", &digits[..split], &digits[split..])
    } else {
        format!("{}.{}", &digits[..split], &digits[split..])
    }
}

fn decode_output_rows(
    column: &TiforthExecutionColumnViewV2,
    row_count: usize,
) -> Result<Vec<Option<String>>, String> {
    if column.physical_type != PHYSICAL_TYPE_DECIMAL128 {
        return Err(format!(
            "output column type {} is not Decimal128",
            column.physical_type
        ));
    }
    if column.decimal128_words.is_null() {
        return Err("output decimal128_words is null".to_string());
    }

    let row_offset = column.row_offset as usize;
    let bytes = unsafe {
        std::slice::from_raw_parts(
            column.decimal128_words as *const u8,
            (row_offset + row_count) * std::mem::size_of::<i128>(),
        )
    };

    let mut rows = Vec::with_capacity(row_count);
    for row in 0..row_count {
        if !bitmap_is_valid(
            column.null_bitmap,
            column.null_bitmap_bit_offset,
            row_count,
            row,
        ) {
            rows.push(None);
            continue;
        }

        let index = row_offset + row;
        let start = index * std::mem::size_of::<i128>();
        let end = start + std::mem::size_of::<i128>();
        let mut word = [0u8; 16];
        word.copy_from_slice(&bytes[start..end]);
        let raw = i128::from_le_bytes(word);
        rows.push(Some(format_decimal_i128(raw, column.decimal_scale)));
    }

    Ok(rows)
}

fn run_adapter_cast(
    api: &TiforthExecutionHostV2Api,
    input: &[Option<&str>],
    partitions: usize,
    ownership_mode: u32,
) -> Result<AdapterRunResult, String> {
    let mut executable: *mut TiforthExecutionExecutableHandleV2 = ptr::null_mut();
    let mut instance: *mut TiforthExecutionInstanceHandleV2 = ptr::null_mut();

    let execution_result = (|| -> Result<AdapterRunResult, String> {
        let request = TiforthExecutionBuildRequestV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            plan_kind: PLAN_KIND_CAST_UTF8_TO_DECIMAL,
            ambient_requirement_mask: AMBIENT_REQUIREMENT_SQL_MODE,
            sql_mode: SQL_MODE_TRUNCATE_AS_WARNING,
            session_charset: 0,
            default_collation: 0,
            decimal_precision_is_set: true,
            decimal_precision: 10,
            decimal_scale_is_set: true,
            decimal_scale: 2,
            max_block_size: 0,
        };

        let mut build_status = TiforthStatusV2::new();
        unsafe {
            (api.build)(&request, &mut build_status, &mut executable);
        }
        ensure_ok("build", &build_status)?;
        if executable.is_null() {
            return Err("build returned null executable".to_string());
        }

        let mut open_status = TiforthStatusV2::new();
        unsafe {
            (api.open)(executable, &mut open_status, &mut instance);
        }
        ensure_ok("open", &open_status)?;
        if instance.is_null() {
            return Err("open returned null instance".to_string());
        }

        let mut result = AdapterRunResult {
            output: Vec::new(),
            warning_count: 0,
        };

        let partition_count = cmp::max(1, partitions);
        let chunk_size = cmp::max(1, (input.len() + partition_count - 1) / partition_count);
        let mut retained_batches = Vec::new();

        for start in (0..input.len()).step_by(chunk_size) {
            let end = cmp::min(input.len(), start + chunk_size);
            let rows = &input[start..end];

            let mut output_batch = TiforthBatchViewV2 {
                abi_version: EXECUTION_HOST_V2_ABI_VERSION,
                ownership_mode: 0,
                column_count: 0,
                row_count: 0,
                columns: ptr::null(),
            };

            if ownership_mode == BATCH_OWNERSHIP_FOREIGN_RETAINABLE {
                retained_batches.push(Utf8BatchOwned::new(rows));
                let batch = retained_batches
                    .last_mut()
                    .ok_or_else(|| "missing retained batch".to_string())?;
                let input_batch = batch.as_batch_view(ownership_mode);

                let mut drive_status = TiforthStatusV2::new();
                unsafe {
                    (api.drive_input_batch)(
                        instance,
                        INPUT_ID_SCALAR,
                        &input_batch,
                        &mut drive_status,
                        &mut output_batch,
                    );
                }
                ensure_ok("drive_input_batch", &drive_status)?;
                result.warning_count += drive_status.warning_count;
            } else {
                let mut batch = Utf8BatchOwned::new(rows);
                let input_batch = batch.as_batch_view(ownership_mode);

                let mut drive_status = TiforthStatusV2::new();
                unsafe {
                    (api.drive_input_batch)(
                        instance,
                        INPUT_ID_SCALAR,
                        &input_batch,
                        &mut drive_status,
                        &mut output_batch,
                    );
                }
                ensure_ok("drive_input_batch", &drive_status)?;
                result.warning_count += drive_status.warning_count;
            }

            if output_batch.row_count == 0 {
                continue;
            }
            if output_batch.column_count != 1 {
                return Err(format!(
                    "drive_input_batch output column_count={} expected 1",
                    output_batch.column_count
                ));
            }
            if output_batch.columns.is_null() {
                return Err("drive_input_batch output columns is null".to_string());
            }

            let rows = decode_output_rows(
                unsafe { &*output_batch.columns },
                output_batch.row_count as usize,
            )?;
            result.output.extend(rows);
        }

        let mut end_status = TiforthStatusV2::new();
        unsafe {
            (api.drive_end_of_input)(instance, INPUT_ID_SCALAR, &mut end_status);
        }
        ensure_ok("drive_end_of_input", &end_status)?;

        let mut continue_status = TiforthStatusV2::new();
        let mut continue_output = TiforthBatchViewV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            ownership_mode: 0,
            column_count: 0,
            row_count: 0,
            columns: ptr::null(),
        };
        unsafe {
            (api.continue_output)(instance, &mut continue_status, &mut continue_output);
        }
        if !(continue_status.kind == STATUS_KIND_PROTOCOL_ERROR
            && continue_status.code == STATUS_CODE_INSTANCE_FINISH_ONLY)
        {
            return Err(format!(
                "continue_output failed unexpectedly: kind={} code={} message={}",
                continue_status.kind,
                continue_status.code,
                continue_status.message_string()
            ));
        }
        if continue_output.row_count != 0 || continue_output.column_count != 0 {
            return Err(
                "continue_output returned rows for scalar CAST protocol error, expected empty output"
                    .to_string(),
            );
        }

        let mut finish_status = TiforthStatusV2::new();
        unsafe {
            (api.finish)(instance, &mut finish_status);
        }
        ensure_ok("finish", &finish_status)?;

        Ok(result)
    })();

    if !instance.is_null() {
        unsafe { (api.release_instance)(instance) };
    }
    if !executable.is_null() {
        unsafe { (api.release_executable)(executable) };
    }

    execution_result
}

fn resolve_library_path() -> Result<PathBuf, String> {
    let raw = std::env::var_os("TIFORTH_FFI_C_DYLIB")
        .ok_or_else(|| "TIFORTH_FFI_C_DYLIB is not set".to_string())?;
    let path = PathBuf::from(raw);
    if path.exists() {
        Ok(path)
    } else {
        Err(format!("{} does not exist", path.display()))
    }
}

fn run_adapter_cast_parallel(
    library_path: &Path,
    input: &[Option<&str>],
    partitions: usize,
    ownership_mode: u32,
) -> Result<AdapterRunResult, String> {
    if input.is_empty() {
        let api = TiforthExecutionHostV2Api::load(&library_path.to_path_buf())?;
        return run_adapter_cast(&api, input, 1, ownership_mode);
    }

    let partition_count = cmp::max(1, partitions);
    let chunk_size = cmp::max(1, (input.len() + partition_count - 1) / partition_count);
    let mut handles = Vec::new();

    for (partition_index, start) in (0..input.len()).step_by(chunk_size).enumerate() {
        let end = cmp::min(input.len(), start + chunk_size);
        let chunk: Vec<Option<String>> = input[start..end]
            .iter()
            .map(|value| value.map(str::to_owned))
            .collect();
        let library_path = library_path.to_path_buf();

        handles.push(thread::spawn(
            move || -> Result<(usize, AdapterRunResult), String> {
                let api = TiforthExecutionHostV2Api::load(&library_path)?;
                let borrowed: Vec<Option<&str>> =
                    chunk.iter().map(|value| value.as_deref()).collect();
                let result = run_adapter_cast(&api, &borrowed, 1, ownership_mode)?;
                Ok((partition_index, result))
            },
        ));
    }

    let mut partition_results: Vec<Option<AdapterRunResult>> = Vec::with_capacity(handles.len());
    partition_results.resize_with(handles.len(), || None);
    for handle in handles {
        let joined = handle
            .join()
            .map_err(|_| "parallel adapter worker panicked".to_string())?;
        let (partition_index, result) = joined?;
        partition_results[partition_index] = Some(result);
    }

    let mut merged = AdapterRunResult {
        output: Vec::new(),
        warning_count: 0,
    };
    for partition_result in partition_results {
        let partition_result = partition_result
            .ok_or_else(|| "missing parallel adapter partition result".to_string())?;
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

fn append_join_rows(
    output_batch: &TiforthBatchViewV2,
    rows: &mut Vec<JoinOutputRow>,
) -> Result<(), String> {
    if output_batch.row_count == 0 {
        return Ok(());
    }
    if output_batch.column_count != 2 {
        return Err(format!(
            "join output column_count={} expected 2",
            output_batch.column_count
        ));
    }
    if output_batch.columns.is_null() {
        return Err("join output columns is null".to_string());
    }

    let columns = unsafe {
        std::slice::from_raw_parts(output_batch.columns, output_batch.column_count as usize)
    };
    let build_column = &columns[0];
    let probe_column = &columns[1];

    if build_column.physical_type != PHYSICAL_TYPE_INT64 {
        return Err(format!(
            "build output physical_type={} expected {}",
            build_column.physical_type, PHYSICAL_TYPE_INT64
        ));
    }
    if probe_column.physical_type != PHYSICAL_TYPE_INT64 {
        return Err(format!(
            "probe output physical_type={} expected {}",
            probe_column.physical_type, PHYSICAL_TYPE_INT64
        ));
    }
    if build_column.values.is_null() || probe_column.values.is_null() {
        return Err("join output values pointer is null".to_string());
    }

    let row_count = output_batch.row_count as usize;
    let build_row_offset = build_column.row_offset as usize;
    let probe_row_offset = probe_column.row_offset as usize;

    let build_values =
        unsafe { std::slice::from_raw_parts(build_column.values, build_row_offset + row_count) };
    let probe_values =
        unsafe { std::slice::from_raw_parts(probe_column.values, probe_row_offset + row_count) };

    for row in 0..row_count {
        let build_payload = if bitmap_is_valid(
            build_column.null_bitmap,
            build_column.null_bitmap_bit_offset,
            row_count,
            row,
        ) {
            Some(build_values[build_row_offset + row])
        } else {
            None
        };
        let probe_payload = if bitmap_is_valid(
            probe_column.null_bitmap,
            probe_column.null_bitmap_bit_offset,
            row_count,
            row,
        ) {
            Some(probe_values[probe_row_offset + row])
        } else {
            None
        };
        rows.push(JoinOutputRow {
            build_payload,
            probe_payload,
        });
    }

    Ok(())
}

fn drain_join_continue_output(
    api: &TiforthExecutionHostV2Api,
    instance: *mut TiforthExecutionInstanceHandleV2,
    status: &mut TiforthStatusV2,
    result: &mut JoinAdapterRunResult,
) -> Result<(), String> {
    while status.kind == STATUS_KIND_OK && status.code == STATUS_CODE_MORE_OUTPUT_AVAILABLE {
        let mut continued_output = TiforthBatchViewV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            ownership_mode: 0,
            column_count: 0,
            row_count: 0,
            columns: ptr::null(),
        };
        unsafe {
            (api.continue_output)(instance, status, &mut continued_output);
        }
        ensure_ok("continue_output", status)?;
        result.warning_count += status.warning_count;
        append_join_rows(&continued_output, &mut result.rows)?;
    }

    if status.code != STATUS_CODE_NONE {
        return Err(format!(
            "unexpected status code after continue_output drain: {}",
            status.code
        ));
    }

    Ok(())
}

fn run_adapter_inner_hash_join(
    api: &TiforthExecutionHostV2Api,
    partitions: usize,
    ownership_mode: u32,
) -> Result<JoinAdapterRunResult, String> {
    let mut executable: *mut TiforthExecutionExecutableHandleV2 = ptr::null_mut();
    let mut instance: *mut TiforthExecutionInstanceHandleV2 = ptr::null_mut();

    let execution_result = (|| -> Result<JoinAdapterRunResult, String> {
        let request = TiforthExecutionBuildRequestV2 {
            abi_version: EXECUTION_HOST_V2_ABI_VERSION,
            plan_kind: PLAN_KIND_INNER_HASH_JOIN_UTF8_KEY_INT64_PAYLOAD,
            ambient_requirement_mask: AMBIENT_REQUIREMENT_CHARSET
                | AMBIENT_REQUIREMENT_DEFAULT_COLLATION,
            sql_mode: 0,
            session_charset: SESSION_CHARSET_UTF8MB4,
            default_collation: DEFAULT_COLLATION_UTF8MB4_BIN,
            decimal_precision_is_set: false,
            decimal_precision: 0,
            decimal_scale_is_set: false,
            decimal_scale: 0,
            max_block_size: 1,
        };

        let mut build_status = TiforthStatusV2::new();
        unsafe {
            (api.build)(&request, &mut build_status, &mut executable);
        }
        ensure_ok("build", &build_status)?;
        if executable.is_null() {
            return Err("build returned null executable".to_string());
        }

        let mut open_status = TiforthStatusV2::new();
        unsafe {
            (api.open)(executable, &mut open_status, &mut instance);
        }
        ensure_ok("open", &open_status)?;
        if instance.is_null() {
            return Err("open returned null instance".to_string());
        }

        let mut result = JoinAdapterRunResult {
            rows: Vec::new(),
            warning_count: 0,
        };

        let partition_count = cmp::max(1, partitions);
        let mut retained_batches = Vec::new();
        let mut drive_rows = |rows: &[JoinInputRow], input_id: u32| -> Result<(), String> {
            if rows.is_empty() {
                return Ok(());
            }
            let chunk_size = cmp::max(1, (rows.len() + partition_count - 1) / partition_count);
            for start in (0..rows.len()).step_by(chunk_size) {
                let end = cmp::min(rows.len(), start + chunk_size);
                let mut output_batch = TiforthBatchViewV2 {
                    abi_version: EXECUTION_HOST_V2_ABI_VERSION,
                    ownership_mode: 0,
                    column_count: 0,
                    row_count: 0,
                    columns: ptr::null(),
                };

                if ownership_mode == BATCH_OWNERSHIP_FOREIGN_RETAINABLE {
                    retained_batches.push(JoinBatchOwned::new(&rows[start..end]));
                    let batch = retained_batches
                        .last_mut()
                        .ok_or_else(|| "missing retained join batch".to_string())?;
                    let input_batch = batch.as_batch_view(ownership_mode);
                    let mut drive_status = TiforthStatusV2::new();
                    unsafe {
                        (api.drive_input_batch)(
                            instance,
                            input_id,
                            &input_batch,
                            &mut drive_status,
                            &mut output_batch,
                        );
                    }
                    ensure_ok("drive_input_batch", &drive_status)?;
                    result.warning_count += drive_status.warning_count;
                    append_join_rows(&output_batch, &mut result.rows)?;
                    drain_join_continue_output(api, instance, &mut drive_status, &mut result)?;
                } else {
                    let mut batch = JoinBatchOwned::new(&rows[start..end]);
                    let input_batch = batch.as_batch_view(ownership_mode);
                    let mut drive_status = TiforthStatusV2::new();
                    unsafe {
                        (api.drive_input_batch)(
                            instance,
                            input_id,
                            &input_batch,
                            &mut drive_status,
                            &mut output_batch,
                        );
                    }
                    ensure_ok("drive_input_batch", &drive_status)?;
                    result.warning_count += drive_status.warning_count;
                    append_join_rows(&output_batch, &mut result.rows)?;
                    drain_join_continue_output(api, instance, &mut drive_status, &mut result)?;
                }
            }
            Ok(())
        };

        let build_rows = join_build_input_rows();
        let probe_rows = join_probe_input_rows();

        drive_rows(&build_rows, INPUT_ID_BUILD)?;
        let mut build_end_status = TiforthStatusV2::new();
        unsafe {
            (api.drive_end_of_input)(instance, INPUT_ID_BUILD, &mut build_end_status);
        }
        ensure_ok("drive_end_of_input(build)", &build_end_status)?;
        drain_join_continue_output(api, instance, &mut build_end_status, &mut result)?;

        drive_rows(&probe_rows, INPUT_ID_PROBE)?;
        let mut probe_end_status = TiforthStatusV2::new();
        unsafe {
            (api.drive_end_of_input)(instance, INPUT_ID_PROBE, &mut probe_end_status);
        }
        ensure_ok("drive_end_of_input(probe)", &probe_end_status)?;
        drain_join_continue_output(api, instance, &mut probe_end_status, &mut result)?;

        let mut finish_status = TiforthStatusV2::new();
        unsafe {
            (api.finish)(instance, &mut finish_status);
        }
        ensure_ok("finish", &finish_status)?;

        result.rows = canonicalize_join_rows(result.rows);
        Ok(result)
    })();

    if !instance.is_null() {
        unsafe { (api.release_instance)(instance) };
    }
    if !executable.is_null() {
        unsafe { (api.release_executable)(executable) };
    }

    execution_result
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
    use std::sync::Arc;
    use tidb_query_datatype::codec::convert::{produce_dec_with_specified_tp, ConvertTo};
    use tidb_query_datatype::codec::mysql::Decimal;
    use tidb_query_datatype::expr::{EvalConfig, EvalContext, Flag};
    use tidb_query_datatype::{FieldTypeAccessor, FieldTypeTp};

    fn donor_native_cast_reference(input: &[Option<&str>]) -> (Vec<Option<String>>, u32) {
        let cfg = Arc::new(EvalConfig::from_flag(Flag::TRUNCATE_AS_WARNING));
        let mut ctx = EvalContext::new(cfg);
        let mut ret_field_type = FieldTypeTp::NewDecimal.into();
        {
            let accessor = ret_field_type.as_mut_accessor();
            accessor.set_flen(10);
            accessor.set_decimal(2);
        }

        let mut output = Vec::with_capacity(input.len());
        for row in input {
            match row {
                None => output.push(None),
                Some(raw) => {
                    let decimal: Decimal = raw.as_bytes().convert(&mut ctx).unwrap();
                    let decimal =
                        produce_dec_with_specified_tp(&mut ctx, decimal, &ret_field_type).unwrap();
                    output.push(Some(decimal.to_string()));
                }
            }
        }
        (output, ctx.warnings.warning_cnt as u32)
    }

    #[test]
    fn host_v2_cast_serial_parallel_parity() {
        let library_path = resolve_library_path().unwrap_or_else(|reason| {
            panic!(
                "Role: Addresser-R1: set TIFORTH_FFI_C_DYLIB to a built tiforth ffi/c shared library so parity assertions execute ({reason})"
            )
        });

        let api = match TiforthExecutionHostV2Api::load(&library_path) {
            Ok(api) => api,
            Err(reason) => {
                panic!("failed to load host-v2 API: {reason}");
            }
        };

        let input = vec![Some("bad"), Some("5.20"), None];
        let (expected_rows, expected_warning_count) = donor_native_cast_reference(&input);
        assert_eq!(expected_warning_count, 1);

        let serial = run_adapter_cast(&api, &input, 1, BATCH_OWNERSHIP_BORROW_WITHIN_CALL)
            .expect("serial adapter run should succeed");
        let parallel_borrow =
            run_adapter_cast_parallel(&library_path, &input, 2, BATCH_OWNERSHIP_BORROW_WITHIN_CALL)
                .expect("parallel borrow adapter run should succeed");
        let parallel_foreign =
            run_adapter_cast_parallel(&library_path, &input, 2, BATCH_OWNERSHIP_FOREIGN_RETAINABLE)
                .expect("parallel foreign-retainable adapter run should succeed");

        assert_eq!(serial.warning_count, expected_warning_count);
        assert_eq!(parallel_borrow.warning_count, expected_warning_count);
        assert_eq!(parallel_foreign.warning_count, expected_warning_count);

        assert_eq!(serial.output, expected_rows);
        assert_eq!(parallel_borrow.output, expected_rows);
        assert_eq!(parallel_foreign.output, expected_rows);
    }

    #[test]
    fn host_v2_inner_hash_join_serial_parallel_parity() {
        let library_path = resolve_library_path().unwrap_or_else(|reason| {
            panic!(
                "Role: Coder-R145: set TIFORTH_FFI_C_DYLIB to a built tiforth ffi/c shared library so join parity assertions execute ({reason})"
            )
        });

        let api = match TiforthExecutionHostV2Api::load(&library_path) {
            Ok(api) => api,
            Err(reason) => {
                panic!("failed to load host-v2 API: {reason}");
            }
        };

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

        let serial_borrow =
            run_adapter_inner_hash_join(&api, 1, BATCH_OWNERSHIP_BORROW_WITHIN_CALL)
                .expect("serial borrow join run should succeed");
        let serial_foreign =
            run_adapter_inner_hash_join(&api, 1, BATCH_OWNERSHIP_FOREIGN_RETAINABLE)
                .expect("serial foreign-retainable join run should succeed");

        assert_eq!(serial_borrow.warning_count, expected_warning_count);
        assert_eq!(serial_foreign.warning_count, expected_warning_count);
        assert_eq!(serial_borrow.rows, expected_rows);
        assert_eq!(serial_foreign.rows, expected_rows);

        let mut handles = Vec::new();
        for worker in 0..2 {
            let library_path = library_path.clone();
            handles.push(thread::spawn(
                move || -> Result<JoinAdapterRunResult, String> {
                    let api = TiforthExecutionHostV2Api::load(&library_path)?;
                    let ownership_mode = if worker % 2 == 0 {
                        BATCH_OWNERSHIP_BORROW_WITHIN_CALL
                    } else {
                        BATCH_OWNERSHIP_FOREIGN_RETAINABLE
                    };
                    run_adapter_inner_hash_join(&api, 2, ownership_mode)
                },
            ));
        }

        for handle in handles {
            let result = handle
                .join()
                .expect("parallel join worker should not panic")
                .expect("parallel join worker should succeed");
            assert_eq!(result.warning_count, expected_warning_count);
            assert_eq!(result.rows, expected_rows);
        }
    }
}
