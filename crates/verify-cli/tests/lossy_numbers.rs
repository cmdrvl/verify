//! bd-1t5: a number from JSON, JSON Lines or a Parquet `DECIMAL` that loading cannot keep
//! gets no PASS (`E_UNRELIABLE_COLUMN`), as for CSV. Until numbers are loaded exactly
//! (bd-7tt), different numbers could otherwise compare equal.

use std::{
    fs,
    path::{Path, PathBuf},
    process::Command,
};

use duckdb::Connection;
use serde_json::{Value, json};
use tempfile::tempdir;

const REFUSED: &str = "E_UNRELIABLE_COLUMN";

/// A binding file with columns `id` and `v`, one row per cell, each cell as written.
fn text_file(directory: &Path, name: &str, extension: &str, cells: &[&str]) -> PathBuf {
    let rows: Vec<String> = cells
        .iter()
        .enumerate()
        .map(|(row, cell)| format!("{{\"id\":\"r{row}\",\"v\":{cell}}}"))
        .collect();
    let text = if extension == "jsonl" {
        rows.join("\n") + "\n"
    } else {
        format!("[\n  {}\n]\n", rows.join(",\n  "))
    };
    let path = directory.join(format!("{name}.{extension}"));
    fs::write(&path, text).expect("binding written");
    path
}

fn parquet_file(directory: &Path, name: &str, sql_type: &str, cells: &[&str]) -> PathBuf {
    let path = directory.join(format!("{name}.parquet"));
    let rows: Vec<String> = cells
        .iter()
        .enumerate()
        .map(|(row, cell)| format!("('r{row}', CAST('{cell}' AS {sql_type}))"))
        .collect();
    Connection::open_in_memory()
        .expect("DuckDB")
        .execute_batch(&format!(
            "CREATE TABLE t (id VARCHAR, v {sql_type}); INSERT INTO t VALUES {}; \
             COPY t TO '{}' (FORMAT PARQUET);",
            rows.join(", "),
            path.display()
        ))
        .expect("parquet written");
    path
}

/// The outcome or refusal code of one rule over the named binding files.
fn verdict(directory: &Path, tables: &[(&str, &Path)], portability: &str, check: &Value) -> String {
    let bindings: Vec<Value> = tables
        .iter()
        .map(|(name, _)| json!({ "name": name, "kind": "relation", "key_fields": ["id"] }))
        .collect();
    let compiled = directory.join("constraints.verify.json");
    let constraints = json!({ "version": "verify.constraint.v1",
        "constraint_set_id": "tests.lossy_numbers", "bindings": bindings,
        "rules": [{ "id": "R", "severity": "error", "portability": portability,
            "check": check }] });
    fs::write(&compiled, constraints.to_string()).expect("constraints written");
    let mut command = Command::new(env!("CARGO_BIN_EXE_verify")); // ubs:ignore — test binary path.
    command.arg("run").arg(&compiled);
    for (name, path) in tables {
        command
            .arg("--bind")
            .arg(format!("{name}={}", path.display()));
    }
    let output = command
        .args(["--json", "--no-witness"])
        .output()
        .expect("verify runs");
    let report: Value = serde_json::from_slice(&output.stdout).unwrap_or(Value::Null);
    report["refusal"]["code"]
        .as_str()
        .or_else(|| report["outcome"].as_str())
        .map_or_else(|| format!("no report: {:?}", output.status), str::to_owned)
}

fn predicate(operator: &str, literal: Value) -> Value {
    json!({ "op": "predicate", "binding": "input",
        "expr": { operator: [{ "column": "v" }, literal] } })
}

fn foreign_key() -> Value {
    json!({ "op": "foreign_key", "binding": "input", "columns": ["v"],
        "ref_binding": "parent", "ref_columns": ["v"] })
}

fn assert_all(cases: Vec<(String, String, &str)>) {
    let wrong: Vec<String> = cases
        .iter()
        .filter(|(_, got, want)| got != want)
        .map(|(name, got, want)| format!("{name}: {got}, not {want}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

#[test]
fn json_numbers_that_loading_rounds_get_no_pass() {
    let mut cases = Vec::new();
    for extension in ["json", "jsonl"] {
        let directory = tempdir().expect("scratch");
        let directory = directory.path();
        let one = |cells: &[&str], check: Value| {
            let input = text_file(directory, "input", extension, cells);
            verdict(directory, &[("input", &input)], "portable", &check)
        };
        let long = ["0.1000000000000000000001"];
        cases.extend([
            (
                format!("{extension} 23 digits eq 0.1"),
                one(&long, predicate("eq", json!(0.1))),
                REFUSED,
            ),
            (
                format!("{extension} an integer past u64"),
                one(&["18446744073709551617"], predicate("gt", json!(0))),
                REFUSED,
            ),
            (
                format!("{extension} a wide integer beside a fraction"),
                one(&["9007199254740993", "0.5"], predicate("gt", json!(0))),
                REFUSED,
            ),
            (
                format!("{extension} unique"),
                one(
                    &["0.1000000000000000000001", "0.2"],
                    json!({ "op": "unique", "binding": "input", "columns": ["v"] }),
                ),
                REFUSED,
            ),
            // A FAIL stands.
            (
                format!("{extension} a rule that fails anyway"),
                one(&long, predicate("gt", json!(1))),
                "FAIL",
            ),
            // A rule that does not read the column is not affected.
            (
                format!("{extension} another column"),
                one(
                    &long,
                    json!({ "op": "not_null", "binding": "input", "columns": ["id"] }),
                ),
                "PASS",
            ),
        ]);
        // Numbers a report prints back as written, however they are spelled.
        let kept = [
            "0.1",
            "1.50",
            "100.25",
            "1e2",
            "-0.0",
            "5E-3",
            "985085759598861.9",
            "9007199254740991",
            "null",
        ];
        cases.push((
            format!("{extension} kept numbers"),
            one(
                &kept,
                json!({ "op": "row_count", "binding": "input", "compare": { "eq": 9 } }),
            ),
            "PASS",
        ));
        cases.push((
            format!("{extension} kept numbers read"),
            one(&kept[..8], predicate("lt", json!(1e16))),
            "PASS",
        ));

        let child = text_file(directory, "input", extension, &["12345678901234567.88"]);
        let parent = text_file(directory, "parent", extension, &["12345678901234567.89"]);
        cases.push((
            format!("{extension} foreign key between two rounded decimals"),
            verdict(
                directory,
                &[("input", &child), ("parent", &parent)],
                "portable",
                &foreign_key(),
            ),
            REFUSED,
        ));
        let input = text_file(directory, "input", extension, &long);
        cases.push((
            format!("{extension} a query"),
            verdict(
                directory,
                &[("input", &input)],
                "batch_only",
                &json!({ "op": "query_zero_rows", "bindings": ["input"],
                    "query": "SELECT id AS key__id FROM input WHERE v > 0.1" }),
            ),
            REFUSED,
        ));
    }
    assert_all(cases);
}

#[test]
fn parquet_decimals_that_loading_rounds_get_no_pass() {
    let directory = tempdir().expect("scratch");
    let directory = directory.path();
    let one = |sql_type: &str, cells: &[&str], check: Value| {
        let input = parquet_file(directory, "input", sql_type, cells);
        verdict(directory, &[("input", &input)], "portable", &check)
    };
    let mut cases = vec![
        (
            "a long decimal".to_owned(),
            one(
                "DECIMAL(38,22)",
                &["0.1000000000000000000001"],
                predicate("eq", json!(0.1)),
            ),
            REFUSED,
        ),
        (
            "trailing zeros are kept".to_owned(),
            one(
                "DECIMAL(38,10)",
                &["0.1", "100.25"],
                predicate("gt", json!(0)),
            ),
            "PASS",
        ),
        (
            "a double is binary at source".to_owned(),
            one("DOUBLE", &["0.1"], predicate("eq", json!(0.1))),
            "PASS",
        ),
    ];
    let child = parquet_file(
        directory,
        "input",
        "DECIMAL(38,10)",
        &["12345678901234567.88"],
    );
    let parent = parquet_file(
        directory,
        "parent",
        "DECIMAL(38,10)",
        &["12345678901234567.89"],
    );
    cases.push((
        "foreign key between two rounded decimals".to_owned(),
        verdict(
            directory,
            &[("input", &child), ("parent", &parent)],
            "portable",
            &foreign_key(),
        ),
        REFUSED,
    ));
    assert_all(cases);
}
