// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
#![cfg(feature = "tiforth-proving-entry")]

use tidb_query_executors::tiforth_proving_entry::{
    JoinOutputRow, run_tiforth_cast_proving_entry, run_tiforth_inner_hash_join_proving_entry,
    run_tiforth_inner_hash_join_proving_entry_parallel_workers,
};

fn cast_fixture_input() -> Vec<Option<&'static str>> {
    vec![Some("bad"), Some("5.20"), None]
}

fn cast_fixture_expected_output() -> Vec<Option<String>> {
    vec![Some("0.00".to_string()), Some("5.20".to_string()), None]
}

fn expected_join_rows() -> Vec<JoinOutputRow> {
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
}

#[test]
fn tiforth_adapter_cast_donor_native_entry_serial_parallel_parity() {
    let input = cast_fixture_input();
    let expected_output = cast_fixture_expected_output();

    let serial = run_tiforth_cast_proving_entry(&input, 1, false)
        .expect("serial CAST proving entry should succeed");
    let partitioned = run_tiforth_cast_proving_entry(&input, 8, false)
        .expect("partitioned CAST proving entry should succeed");
    let parallel = run_tiforth_cast_proving_entry(&input, 8, true)
        .expect("parallel CAST proving entry should succeed");

    assert_eq!(serial.warning_count, 0);
    assert_eq!(partitioned.warning_count, 0);
    assert_eq!(parallel.warning_count, 0);

    assert_eq!(serial.output, expected_output);
    assert_eq!(partitioned.output, expected_output);
    assert_eq!(parallel.output, expected_output);
}

#[test]
fn tiforth_adapter_inner_hash_join_donor_native_entry_serial_parallel_parity() {
    let expected_rows = expected_join_rows();

    let serial = run_tiforth_inner_hash_join_proving_entry(1, None)
        .expect("serial inner-hash-join proving entry should work");
    let partitioned = run_tiforth_inner_hash_join_proving_entry(8, None)
        .expect("high-partition inner-hash-join proving entry should work");
    let split_output = run_tiforth_inner_hash_join_proving_entry(1, Some(1))
        .expect("split-output inner-hash-join proving entry should work");

    assert_eq!(serial.warning_count, 0);
    assert_eq!(partitioned.warning_count, 0);
    assert_eq!(split_output.warning_count, 0);

    assert_eq!(serial.rows, expected_rows);
    assert_eq!(partitioned.rows, expected_rows);
    assert_eq!(split_output.rows, expected_rows);

    let parallel_workers = run_tiforth_inner_hash_join_proving_entry_parallel_workers(8, 2)
        .expect("parallel join proving workers should succeed");
    for joined in parallel_workers {
        assert_eq!(joined.warning_count, 0);
        assert_eq!(joined.rows, expected_rows);
    }
}

#[test]
fn tiforth_adapter_inner_hash_join_donor_native_entry_rejects_zero_worker_count() {
    let err = run_tiforth_inner_hash_join_proving_entry_parallel_workers(8, 0)
        .expect_err("worker_count=0 must fail closed on donor-native proving entry");
    assert!(
        err.contains("worker_count must be >= 1"),
        "unexpected error for worker_count=0: {err}"
    );
}

#[test]
fn tiforth_adapter_cast_donor_native_entry_rejects_zero_partitions() {
    let input = cast_fixture_input();
    let err = run_tiforth_cast_proving_entry(&input, 0, false)
        .expect_err("partitions=0 must fail closed on donor-native proving entry");
    assert!(
        err.contains("partitions must be >= 1"),
        "unexpected error for partitions=0: {err}"
    );
}

#[test]
fn tiforth_adapter_inner_hash_join_donor_native_entry_rejects_zero_partitions() {
    let err = run_tiforth_inner_hash_join_proving_entry(0, None)
        .expect_err("partitions=0 must fail closed on donor-native proving entry");
    assert!(
        err.contains("partitions must be >= 1"),
        "unexpected error for partitions=0: {err}"
    );
}
