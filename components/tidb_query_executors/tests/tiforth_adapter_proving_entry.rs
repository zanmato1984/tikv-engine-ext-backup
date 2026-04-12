// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::thread;

use tiforth_adapter::{
    JoinOutputRow, run_adapter_cast, run_adapter_cast_parallel, run_adapter_inner_hash_join,
    run_adapter_inner_hash_join_with_probe_output_row_limit,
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

    let serial = run_adapter_cast(&input, 1).expect("serial CAST proving entry should succeed");
    let partitioned =
        run_adapter_cast(&input, 8).expect("partitioned CAST proving entry should succeed");
    let parallel =
        run_adapter_cast_parallel(&input, 8).expect("parallel CAST proving entry should succeed");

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

    let serial =
        run_adapter_inner_hash_join(1).expect("serial inner-hash-join proving entry should work");
    let partitioned = run_adapter_inner_hash_join(8)
        .expect("high-partition inner-hash-join proving entry should work");
    let split_output = run_adapter_inner_hash_join_with_probe_output_row_limit(1, Some(1))
        .expect("split-output inner-hash-join proving entry should work");

    assert_eq!(serial.warning_count, 0);
    assert_eq!(partitioned.warning_count, 0);
    assert_eq!(split_output.warning_count, 0);

    assert_eq!(serial.rows, expected_rows);
    assert_eq!(partitioned.rows, expected_rows);
    assert_eq!(split_output.rows, expected_rows);

    let mut handles = Vec::new();
    for _ in 0..2 {
        handles.push(thread::spawn(move || run_adapter_inner_hash_join(8)));
    }
    for handle in handles {
        let joined = handle
            .join()
            .expect("parallel join proving worker must not panic")
            .expect("parallel join proving worker should succeed");
        assert_eq!(joined.warning_count, 0);
        assert_eq!(joined.rows, expected_rows);
    }
}
