//! JSON strings the reader takes for another type (bd-yty).
//!
//! DuckDB's JSON reader loads date-, time- and UUID-like strings as those types. A rule may
//! PASS only if the typed reading passes and, where the rule is about the text, the string
//! reading finds no violation either. Ordering, extrema, presence checks and keys keep the
//! typed reading.

use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};
use tempfile::tempdir;

/// `(binding, JSON object lines)`.
type Tables<'a> = &'a [(&'a str, &'a str)];

fn constraints(declared: &[&str], portability: &str, check: Value) -> Value {
    let bindings: Vec<Value> = declared
        .iter()
        .map(|name| json!({ "name": name, "kind": "relation", "key_fields": ["id"] }))
        .collect();
    json!({
        "version": "verify.constraint.v1",
        "constraint_set_id": "tests.json_string_reading",
        "bindings": bindings,
        "rules": [{ "id": "RULE", "severity": "error", "portability": portability, "check": check }],
    })
}

/// The report of one `verify run`, with every table bound as `<name>.jsonl`.
fn report(directory: &Path, constraints: &Value, tables: Tables<'_>) -> Value {
    let compiled = directory.join("constraints.verify.json");
    fs::write(&compiled, constraints.to_string()).expect("constraints written");
    let mut command = Command::new(env!("CARGO_BIN_EXE_verify")); // ubs:ignore — test binary path.
    command.arg("run").arg(&compiled);
    for (name, lines) in tables {
        let path = directory.join(format!("{name}.jsonl"));
        fs::write(&path, lines).expect("jsonl written");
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

fn verdict(constraints: &Value, tables: Tables<'_>) -> String {
    let directory = tempdir().expect("scratch");
    let report = report(directory.path(), constraints, tables);
    match report["refusal"]["code"].as_str() {
        Some(code) => code.to_owned(),
        None => report["outcome"].as_str().expect("outcome").to_owned(),
    }
}

/// A query rule declaring every table.
fn query(tables: Tables<'_>, sql: &str) -> String {
    let names: Vec<&str> = tables.iter().map(|(name, _)| *name).collect();
    let check = json!({ "op": "query_zero_rows", "bindings": names, "query": sql });
    verdict(&constraints(&names, "batch_only", check), tables)
}

fn across(tables: Tables<'_>, expression: Value) -> String {
    let check = json!({ "op": "predicate", "binding": "input", "expr": expression });
    verdict(
        &constraints(&["input", "twin"], "batch_only", check),
        tables,
    )
}

fn portable(tables: Tables<'_>, check: Value) -> String {
    verdict(&constraints(&["input"], "portable", check), tables)
}

fn assert_all(cases: Vec<(&str, String, &str)>) {
    let wrong: Vec<String> = cases
        .iter()
        .filter(|(_, got, want)| got != want)
        .map(|(name, got, want)| format!("{name}: {got}, not {want}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

const JOIN: &str = "SELECT a.id AS key__id FROM input a JOIN twin b ON a.id = b.id WHERE ";

/// What only the string reading can see: the typed reading finds these strings equal.
#[test]
fn a_query_rule_fails_when_only_the_string_reading_finds_a_violation() {
    let differ = format!("{JOIN}a.v <> b.v");
    assert_all(vec![
        (
            "Infinity and infinity",
            query(
                &[
                    ("input", "{\"id\":\"r0\",\"v\":\"Infinity\"}\n"),
                    ("twin", "{\"id\":\"r0\",\"v\":\"infinity\"}\n"),
                ],
                &differ,
            ),
            "FAIL",
        ),
        (
            "trailing space across tables",
            query(
                &[
                    ("input", "{\"id\":\"r0\",\"v\":\"2024-01-31\"}\n"),
                    ("twin", "{\"id\":\"r0\",\"v\":\"2024-01-31 \"}\n"),
                ],
                &differ,
            ),
            "FAIL",
        ),
        (
            "trailing space against a literal",
            query(
                &[("input", "{\"id\":\"r0\",\"v\":\"2024-01-31 \"}\n")],
                "SELECT id AS key__id FROM input WHERE v <> '2024-01-31'",
            ),
            "FAIL",
        ),
    ]);
}

/// The typed reading keeps every violation it found, whatever the text says.
#[test]
fn a_query_rule_never_passes_where_the_typed_reading_does_not() {
    let unpadded: Tables<'_> = &[("input", "{\"id\":\"r0\",\"d\":\"2024-1-5\"}\n")];
    let padded: Tables<'_> = &[("input", "{\"id\":\"r0\",\"d\":\"2024-01-05\"}\n")];
    // Passes as text only if the typed run's error were ignored.
    let typed_error = "SELECT id AS key__id FROM input WHERE d = 'abc'";
    assert_all(vec![
        (
            "unpadded date before a literal",
            query(
                unpadded,
                "SELECT id AS key__id FROM input WHERE d < '2024-01-31'",
            ),
            "FAIL",
        ),
        (
            "unpadded date equals a literal",
            query(
                unpadded,
                "SELECT id AS key__id FROM input WHERE d = '2024-01-05'",
            ),
            "FAIL",
        ),
        (
            "typed run refuses",
            query(padded, typed_error),
            "E_SQL_ERROR",
        ),
        (
            "date function, string run refuses, violation",
            query(
                padded,
                "SELECT id AS key__id FROM input WHERE date_diff('day', d, DATE '2024-01-31') > 0",
            ),
            "FAIL",
        ),
        (
            "date function, string run refuses, no violation",
            query(
                padded,
                "SELECT id AS key__id FROM input WHERE date_diff('day', d, DATE '2024-01-31') > 99",
            ),
            "PASS",
        ),
        (
            "neither reading finds a violation",
            query(
                padded,
                "SELECT id AS key__id FROM input WHERE d > '2024-01-31'",
            ),
            "PASS",
        ),
    ]);
}

/// A row that is not an object has no key to declare as text. A typed PASS then has no string
/// reading to confirm it; a typed violation needs none.
#[test]
fn a_query_pass_over_rows_that_are_not_objects_refuses() {
    let tables: Tables<'_> = &[("input", "\"2024-01-31\"\n")];
    assert_all(vec![
        (
            "typed pass",
            query(tables, "SELECT 'r0' AS key__id FROM input WHERE false"),
            "E_FORMAT_DETECT",
        ),
        (
            "typed violation",
            query(tables, "SELECT 'r0' AS key__id FROM input"),
            "FAIL",
        ),
    ]);
}

/// A query is not confined to the bindings its rule declares.
#[test]
fn a_query_rule_gets_both_readings_of_a_table_it_does_not_declare() {
    let tables: Tables<'_> = &[
        ("input", "{\"id\":\"r0\",\"v\":\"2024-01-31 \"}\n"),
        ("plain", "{\"id\":\"r0\",\"x\":\"a\"}\n"),
    ];
    let check = json!({ "op": "query_zero_rows", "bindings": ["plain"],
        "query": "SELECT id AS key__id FROM input WHERE v <> '2024-01-31'" });
    assert_all(vec![(
        "undeclared table read as text",
        verdict(
            &constraints(&["input", "plain"], "batch_only", check),
            tables,
        ),
        "FAIL",
    )]);
}

/// The second reading must not be visible in the catalog the first one is run against.
#[test]
fn a_catalog_query_sees_only_the_bound_tables() {
    let tables: Tables<'_> = &[("input", "{\"id\":\"r0\",\"v\":\"2024-01-31\"}\n")];
    assert_all(vec![
        (
            "fewer than two tables is the violation",
            query(
                tables,
                "SELECT 'r0' AS key__id FROM duckdb_tables() HAVING count(*) < 2",
            ),
            "FAIL",
        ),
        (
            "any table but the binding is the violation",
            query(
                tables,
                "SELECT table_name AS key__id FROM duckdb_tables() WHERE table_name <> 'input'",
            ),
            "PASS",
        ),
    ]);
}

/// A rule that also orders an affected column keeps the typed reading as a whole. Reading its
/// equality as text and its ordering as dates would let two spellings of one date be both
/// "not before" and "different".
#[test]
fn a_predicate_that_orders_a_lookalike_column_keeps_the_typed_reading() {
    let spellings: Tables<'_> = &[
        ("input", "{\"id\":\"r0\",\"v\":\"2024-1-5\"}\n"),
        ("twin", "{\"id\":\"r0\",\"v\":\"2024-01-05\"}\n"),
    ];
    let here = json!({ "column": "v" });
    let there = json!({ "binding": "twin", "column": "v" });
    let earlier: Tables<'_> = &[
        ("input", "{\"id\":\"r0\",\"v\":\"2024-9-30\"}\n"),
        ("twin", "{\"id\":\"r0\",\"v\":\"2024-10-01\"}\n"),
    ];
    assert_all(vec![
        (
            "strictly after, written as not-before and different",
            across(
                spellings,
                json!({ "and": [{ "gte": [here, there] }, { "ne": [here, there] }] }),
            ),
            "FAIL",
        ),
        (
            "ordering across bindings",
            across(earlier, json!({ "gte": [here, there] })),
            "FAIL",
        ),
        (
            "ordering within one row refuses as before",
            portable(
                &[(
                    "input",
                    "{\"id\":\"r0\",\"a\":\"2024-10-01\",\"b\":\"2024-9-30\"}\n",
                )],
                json!({ "op": "predicate", "binding": "input",
                    "expr": { "lte": [{ "column": "a" }, { "column": "b" }] } }),
            ),
            "E_SQL_ERROR",
        ),
        (
            "extremum refuses as before",
            portable(
                &[("input", "{\"id\":\"r0\",\"v\":\"2024-10-01\"}\n")],
                json!({ "op": "aggregate_compare", "binding": "input",
                    "aggregate": { "max": "v" }, "compare": { "lte": "2024-9-30" } }),
            ),
            "E_SQL_ERROR",
        ),
    ]);
}

/// Ordering an ordinary column does not stop another column's strings being compared as text.
#[test]
fn ordering_an_ordinary_column_does_not_switch_off_string_equality() {
    let tables: Tables<'_> = &[("input", "{\"id\":\"r0\",\"v\":\"Infinity\",\"n\":2}\n")];
    let check = json!({ "op": "predicate", "binding": "input", "expr": { "and": [
        { "eq": [{ "column": "v" }, "Infinity"] },
        { "gt": [{ "column": "n" }, 1] },
    ] } });
    assert_all(vec![(
        "eq on the string, gt on the number",
        portable(tables, check),
        "PASS",
    )]);
}

/// Keys keep the typed reading, which refuses a UUID key; comparing other columns as strings
/// does not change what a key may be.
#[test]
fn keys_keep_the_typed_reading() {
    let tables: Tables<'_> = &[
        (
            "input",
            "{\"id\":\"123E4567-E89B-12D3-A456-426614174000\",\"v\":\"Infinity\"}\n",
        ),
        (
            "twin",
            "{\"id\":\"123e4567-e89b-12d3-a456-426614174000\",\"v\":\"infinity\"}\n",
        ),
    ];
    let equal = json!({ "eq": [{ "column": "v" }, { "binding": "twin", "column": "v" }] });
    assert_all(vec![(
        "uuid keys across case",
        across(tables, equal),
        "E_KEY_INVALID",
    )]);
}

/// Two different strings are unequal and distinct: the four verdicts the operator accepted.
#[test]
fn different_strings_are_unequal_and_distinct() {
    let two = "{\"id\":\"r0\",\"t\":\"10:00:00\"}\n{\"id\":\"r1\",\"t\":\"10:00:00.000\"}\n";
    assert_all(vec![
        (
            "unique",
            portable(
                &[("input", two)],
                json!({ "op": "unique", "binding": "input", "columns": ["t"] }),
            ),
            "PASS",
        ),
        (
            "ne a literal",
            portable(
                &[("input", "{\"id\":\"r0\",\"d\":\"2024-1-5\"}\n")],
                json!({ "op": "predicate", "binding": "input",
                    "expr": { "ne": [{ "column": "d" }, "2024-01-05"] } }),
            ),
            "PASS",
        ),
        (
            "foreign key to another spelling",
            verdict(
                &constraints(
                    &["input", "twin"],
                    "portable",
                    json!({ "op": "foreign_key", "binding": "input", "columns": ["v"],
                        "ref_binding": "twin", "ref_columns": ["v"] }),
                ),
                &[
                    ("input", "{\"id\":\"r0\",\"v\":\"2024-1-5\"}\n"),
                    ("twin", "{\"id\":\"r0\",\"v\":\"2024-01-05\"}\n"),
                ],
            ),
            "FAIL",
        ),
    ]);
}
