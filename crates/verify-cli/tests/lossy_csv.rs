//! TRIAL for bd-qgt, not merged: a PASS that depends on a CSV column whose typed values may
//! lose what the file says becomes a refusal. FAILs and refusals are never changed.

use std::{fs, process::Command};

use serde_json::{Value, json};
use tempfile::tempdir;

/// `(binding, CSV text)`.
type Tables<'a> = &'a [(&'a str, &'a str)];

fn report(tables: Tables<'_>, rules: &[(&str, Value)]) -> Value {
    let directory = tempdir().expect("scratch");
    let bindings: Vec<Value> = tables
        .iter()
        .map(|(name, _)| json!({ "name": name, "kind": "relation", "key_fields": ["id"] }))
        .collect();
    let rules: Vec<Value> = rules
        .iter()
        .enumerate()
        .map(|(index, (portability, check))| {
            json!({ "id": format!("R{index}"), "severity": "error", "portability": portability,
                "check": check })
        })
        .collect();
    let compiled = directory.path().join("constraints.verify.json");
    let constraints = json!({ "version": "verify.constraint.v1",
        "constraint_set_id": "tests.lossy_csv", "bindings": bindings, "rules": rules });
    fs::write(&compiled, constraints.to_string()).expect("constraints written");
    let mut command = Command::new(env!("CARGO_BIN_EXE_verify")); // ubs:ignore — test binary path.
    command.arg("run").arg(&compiled);
    for (name, text) in tables {
        let path = directory.path().join(format!("{name}.csv"));
        fs::write(&path, text).expect("csv written");
        command
            .arg("--bind")
            .arg(format!("{name}={}", path.display()));
    }
    let output = command
        .args(["--json", "--explicit", "--no-witness"])
        .output()
        .expect("verify runs");
    let report = serde_json::from_slice::<Value>(&output.stdout);
    assert!(
        report.is_ok(),
        "no JSON report ({report:?}); stderr: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    report.expect("checked above")
}

fn essence(report: &Value) -> String {
    match report["refusal"]["code"].as_str() {
        Some(code) if report["refusal"]["detail"]["reason"] == "lossy_csv_column" => {
            format!("{code} lossy")
        }
        Some(code) => code.to_owned(),
        None => report["outcome"].as_str().expect("outcome").to_owned(),
    }
}

fn verdict(tables: Tables<'_>, portability: &str, check: Value) -> String {
    essence(&report(tables, &[(portability, check)]))
}

fn row(binding: &str, expression: Value) -> Value {
    json!({ "op": "predicate", "binding": binding, "expr": expression })
}

fn query(bindings: &[&str], sql: &str) -> Value {
    json!({ "op": "query_zero_rows", "bindings": bindings, "query": sql })
}

fn across_eq() -> Value {
    row(
        "input",
        json!({ "eq": [{ "column": "v" }, { "binding": "prior", "column": "v" }] }),
    )
}

fn assert_all(cases: Vec<(&str, String, &str)>) {
    let wrong: Vec<String> = cases
        .iter()
        .filter(|(_, got, want)| got != want)
        .map(|(name, got, want)| format!("{name}: {got}, not {want}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const REFUSED: &str = "E_BAD_EXPR lossy";

/// The released wrong PASSes of the bead's assessment.
#[test]
fn a_pass_that_depends_on_a_lossy_column_refuses() {
    let late = "SELECT id AS key__id FROM input WHERE v > DATE '2024-03-31'";
    assert_all(vec![
        (
            "integers beyond a double",
            verdict(
                &[
                    ("input", "id,v\na,12345678901234567890\n"),
                    ("prior", "id,v\na,12345678901234567891\n"),
                ],
                "batch_only",
                across_eq(),
            ),
            REFUSED,
        ),
        (
            "month/day/year read as day/month/year",
            verdict(
                &[("input", "id,v\na,10/01/2024\nb,11/01/2024\n")],
                "batch_only",
                query(&["input"], late),
            ),
            REFUSED,
        ),
        (
            "Infinity and infinity",
            verdict(
                &[
                    ("input", "id,v\na,Infinity\n"),
                    ("prior", "id,v\na,infinity\n"),
                ],
                "batch_only",
                across_eq(),
            ),
            REFUSED,
        ),
        (
            "not_null reads the column",
            verdict(
                &[("input", "id,v\na,0.1000000000000000001\n")],
                "portable",
                json!({ "op": "not_null", "binding": "input", "columns": ["v"] }),
            ),
            REFUSED,
        ),
        (
            "a lossy key is read",
            verdict(
                &[("input", "id,v\n12345678901234567890,1\n")],
                "portable",
                row("input", json!({ "eq": [{ "column": "v" }, 1] })),
            ),
            REFUSED,
        ),
    ]);
}

/// A date that does not start with the year is refused even when it was read correctly: the
/// trial does not tell the two apart.
#[test]
fn a_correctly_read_month_day_year_column_also_refuses() {
    let rows = "id,d\na,10/15/2024\nb,11/20/2024\n";
    assert_all(vec![(
        "read as month/day",
        verdict(
            &[("input", rows)],
            "portable",
            json!({ "op": "not_null", "binding": "input", "columns": ["d"] }),
        ),
        REFUSED,
    )]);
}

#[test]
fn only_a_column_a_rule_reads_counts_for_predicate_and_portable_rules() {
    let rows = "id,d,n\na,10/01/2024,5\n";
    let tables: Tables<'_> = &[("input", rows)];
    assert_all(vec![
        (
            "predicate on another column",
            verdict(
                tables,
                "portable",
                row("input", json!({ "gt": [{ "column": "n" }, 1] })),
            ),
            "PASS",
        ),
        (
            "row_count reads no column",
            verdict(
                tables,
                "portable",
                json!({ "op": "row_count", "binding": "input", "compare": { "eq": 1 } }),
            ),
            "PASS",
        ),
        // SQL can read any loaded table, so any flagged column counts.
        (
            "a query on another column",
            verdict(
                tables,
                "batch_only",
                query(&["input"], "SELECT id AS key__id FROM input WHERE n < 1"),
            ),
            REFUSED,
        ),
    ]);
}

#[test]
fn failures_and_refusals_are_never_changed() {
    let rows = "id,d,n\na,10/01/2024,5\n";
    let tables: Tables<'_> = &[("input", rows)];
    let failing_query = query(&["input"], "SELECT id AS key__id FROM input WHERE n > 1");
    let reads_flagged = (
        "portable",
        json!({ "op": "not_null", "binding": "input", "columns": ["d"] }),
    );
    let fails_elsewhere = (
        "portable",
        row("input", json!({ "lt": [{ "column": "n" }, 1] })),
    );
    assert_all(vec![
        (
            "a failing query",
            verdict(tables, "batch_only", failing_query),
            "FAIL",
        ),
        (
            "a refusal",
            verdict(
                tables,
                "batch_only",
                query(&["input"], "SELECT missing FROM input"),
            ),
            "E_SQL_ERROR",
        ),
        // A run that fails anyway stays a FAIL, not a refusal.
        (
            "a run with a failure",
            essence(&report(tables, &[reads_flagged, fails_elsewhere])),
            "FAIL",
        ),
    ]);
}

/// Other spellings of one typed value stay equal in CSV (operator answer, question 2).
#[test]
fn one_typed_value_written_two_ways_stays_equal() {
    let cases = [
        ("1.50", "1.5"),
        ("TRUE", "true"),
        ("2024-1-5", "2024-01-05"),
    ];
    let wrong: Vec<String> = cases
        .iter()
        .filter_map(|(left, right)| {
            let (current, prior) = (format!("id,v\na,{left}\n"), format!("id,v\na,{right}\n"));
            let got = verdict(
                &[("input", current.as_str()), ("prior", prior.as_str())],
                "batch_only",
                across_eq(),
            );
            (got != "PASS").then(|| format!("{left} / {right}: {got}"))
        })
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}
