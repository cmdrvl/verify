//! bd-1t5: a received number is compared exactly, never through `f64`. Until numbers are loaded
//! exactly, an integer against a fraction-form number of magnitude 2^53 or more that it
//! rounds to refuses, because that number may already have been rounded.

use std::{fs, process::Command};

use serde_json::{Value, json};
use tempfile::tempdir;

/// The outcome, or the refusal code, of one portable rule over a JSONL or JSON binding `input`
/// with columns `id` and `v`. Each cell is the number's JSON text.
fn verdict(extension: &str, cells: &[&str], check: &Value) -> String {
    let directory = tempdir().expect("scratch");
    let rows: Vec<String> = cells
        .iter()
        .enumerate()
        .map(|(row, cell)| format!("{{\"id\":\"r{row}\",\"v\":{cell}}}"))
        .collect();
    let text = if extension == "jsonl" {
        rows.join("\n") + "\n"
    } else {
        format!("[{}]", rows.join(","))
    };
    let data = directory.path().join(format!("input.{extension}"));
    fs::write(&data, text).expect("data written");
    let compiled = directory.path().join("constraints.verify.json");
    let constraints = json!({ "version": "verify.constraint.v1",
        "constraint_set_id": "tests.exact_compare",
        "bindings": [{ "name": "input", "kind": "relation", "key_fields": ["id"] }],
        "rules": [{ "id": "R", "severity": "error", "portability": "portable",
            "check": check }] });
    fs::write(&compiled, constraints.to_string()).expect("constraints written");
    let output = Command::new(env!("CARGO_BIN_EXE_verify")) // ubs:ignore — test binary path.
        .arg("run")
        .arg(&compiled)
        .arg("--bind")
        .arg(format!("input={}", data.display()))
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

fn aggregate(function: &str, compare: Value) -> Value {
    json!({ "op": "aggregate_compare", "binding": "input",
        "aggregate": { function: "v" }, "compare": compare })
}

fn assert_all(cases: &[(&str, &[&str], Value, &str)]) {
    let mut wrong = Vec::new();
    for extension in ["json", "jsonl"] {
        for (name, cells, check, expected) in cases {
            let got = verdict(extension, cells, check);
            if got != *expected {
                wrong.push(format!("{extension} {name}: {got}, not {expected}"));
            }
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// 2^53 and the integer after it, and the two around 2^63 and `u64::MAX`: each pair is one
/// `f64`.
#[test]
fn neighbouring_integers_are_different_numbers() {
    let mut cases: Vec<(&str, &[&str], Value, &str)> = Vec::new();
    for (cell, below) in [
        (&["9007199254740993"], 9_007_199_254_740_992_u64),
        (&["9223372036854775809"], 9_223_372_036_854_775_808),
        (&["18446744073709551615"], 18_446_744_073_709_551_614),
    ] {
        cases.extend([
            ("eq below", &cell[..], predicate("eq", json!(below)), "FAIL"),
            ("ne below", &cell[..], predicate("ne", json!(below)), "PASS"),
            ("gt below", &cell[..], predicate("gt", json!(below)), "PASS"),
            (
                "lte below",
                &cell[..],
                predicate("lte", json!(below)),
                "FAIL",
            ),
            (
                "in a set of the one below",
                &cell[..],
                json!({ "op": "predicate", "binding": "input",
                    "expr": { "in": [{ "column": "v" }, [below]] } }),
                "FAIL",
            ),
            (
                "max eq below",
                &cell[..],
                aggregate("max", json!({ "eq": below })),
                "FAIL",
            ),
            (
                "min gt below",
                &cell[..],
                aggregate("min", json!({ "gt": below })),
                "PASS",
            ),
        ]);
    }
    cases.push((
        "max within a tolerance of nothing",
        &["9223372036854775809"],
        aggregate(
            "max",
            json!({ "eq": 9_223_372_036_854_775_808_u64, "tolerance": 0.0 }),
        ),
        "FAIL",
    ));
    cases.push((
        "max within a tolerance of one",
        &["9223372036854775809"],
        aggregate(
            "max",
            json!({ "eq": 9_223_372_036_854_775_808_u64, "tolerance": 1.0 }),
        ),
        "PASS",
    ));
    assert_all(&cases);
}

/// A tolerance is applied to the numbers as written, not to their `f64` difference.
#[test]
fn a_tolerance_is_exact() {
    assert_all(&[
        (
            "0.3 - 0.2 is within 0.1",
            &["0.3"],
            aggregate("max", json!({ "eq": 0.2, "tolerance": 0.1 })),
            "PASS",
        ),
        (
            "0.30000000000000004 - 0.2 is not within 0.1",
            &["0.30000000000000004"],
            aggregate("max", json!({ "eq": 0.2, "tolerance": 0.1 })),
            "FAIL",
        ),
    ]);
}

/// A fraction-form number from 2^53 up may stand for a different integer in the file.
#[test]
fn an_integer_against_a_wide_fraction_refuses() {
    assert_all(&[
        (
            "wide fraction cell, integer rule",
            &["9007199254740993.0"],
            predicate("eq", json!(9_007_199_254_740_992_u64)),
            "E_BAD_EXPR",
        ),
        (
            "integer cell, wide fraction rule",
            &["9007199254740993"],
            predicate("eq", json!(9_007_199_254_740_992.0)),
            "E_BAD_EXPR",
        ),
        // An integer that rounds elsewhere is on the same side of the number as written.
        (
            "an integer far from a wide fraction cell",
            &["1e300"],
            predicate("gt", json!(0)),
            "PASS",
        ),
        // A cell that loading keeps: the rounded `9007199254740993.0` gets no PASS at all.
        (
            "the next f64 above a wide fraction cell",
            &["9007199254740992.0"],
            predicate("lt", json!(9_007_199_254_740_994_u64)),
            "PASS",
        ),
        (
            "wide fraction cell, integer threshold",
            &["9007199254740993.0"],
            aggregate("max", json!({ "eq": 9_007_199_254_740_992_u64 })),
            "E_BAD_CONSTRAINTS",
        ),
        // Two fraction-form numbers compare as received, as before.
        (
            "wide fraction against wide fraction",
            &["1e300"],
            predicate("gt", json!(1e299)),
            "PASS",
        ),
        (
            "narrow fraction against an integer",
            &["1.5"],
            predicate("gt", json!(1)),
            "PASS",
        ),
    ]);
}
