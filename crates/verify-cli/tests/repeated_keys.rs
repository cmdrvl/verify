//! A key written twice in portable authoring is refused, never silently reduced to one value
//! (bd-9nu).
//!
//! Released 0.7.6 compiled the first four of these and kept only the last value. It already
//! refused a repeated key in `compare` and a repeated rule field. The error must name the
//! repeated key and say where it is.

use std::{fs, process::Command};

use tempfile::TempDir;

fn compile(source: &str) -> (Option<i32>, String, String) {
    let work = TempDir::new().expect("temporary directory");
    fs::write(work.path().join("rules.yaml"), source).expect("authoring");
    let output = Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(work.path())
        .args(["compile", "rules.yaml"])
        .output()
        .expect("verify runs");
    (
        output.status.code(),
        String::from_utf8(output.stdout).expect("UTF-8 output"),
        String::from_utf8(output.stderr).expect("UTF-8 errors"),
    )
}

/// YAML authoring with one rule over the binding `input`.
fn authoring(bindings: &str, rule: &str) -> String {
    format!(
        "constraint_set_id: tests.repeated\nbindings:\n{bindings}rules:\n  - {{id: RULE, severity: error, binding: input, {rule}}}\n"
    )
}

const ONE_BINDING: &str = "  input: {key_fields: [id]}\n";

fn assert_refused(source: &str, location: &str, names_the_key: &str) {
    let (code, stdout, stderr) = compile(source);
    assert_eq!(code, Some(2), "{source}\n{stdout}{stderr}");
    assert!(stdout.is_empty(), "nothing is compiled: {stdout}");
    for expected in ["E_BAD_AUTHORING", location, names_the_key, " at line "] {
        assert!(
            stderr.contains(expected),
            "missing {expected:?} in {stderr}"
        );
    }
}

#[test]
fn a_dataset_name_declared_twice_in_yaml_is_refused() {
    let source = authoring(
        "  input: {key_fields: [id]}\n  input: {key_fields: [v]}\n",
        "op: not_null, columns: [id]",
    );
    assert_refused(&source, "bindings:", "duplicate entry with key \"input\"");
}

#[test]
fn a_dataset_name_declared_twice_in_json_is_refused() {
    let source = r#"{"constraint_set_id":"tests.repeated","bindings":{"input":{"key_fields":["id"]},"input":{"key_fields":["v"]}},"rules":[{"id":"RULE","severity":"error","binding":"input","op":"not_null","columns":["id"]}]}"#;
    assert_refused(source, "bindings:", "duplicate entry with key \"input\"");
}

#[test]
fn an_operator_written_twice_in_an_expression_is_refused() {
    let source = authoring(
        ONE_BINDING,
        "op: predicate, expr: {gt: [{column: v}, 0], gt: [{column: v}, 100]}",
    );
    assert_refused(&source, "rules[0].expr:", "duplicate entry with key \"gt\"");
}

#[test]
fn a_column_written_twice_in_a_reference_is_refused() {
    let source = authoring(
        ONE_BINDING,
        "op: predicate, expr: {gt: [{column: balance, column: amount}, 0]}",
    );
    assert_refused(
        &source,
        "rules[0].expr.gt[0]:",
        "duplicate entry with key \"column\"",
    );
}

#[test]
fn a_comparison_written_twice_is_refused() {
    let source = authoring(ONE_BINDING, "op: row_count, compare: {eq: 1, eq: 2}");
    assert_refused(&source, "rules[0].compare:", "duplicate field `eq`");
}

#[test]
fn a_rule_field_written_twice_is_refused() {
    let source = authoring(ONE_BINDING, "op: not_null, columns: [id], columns: [v]");
    assert_refused(&source, "rules[0]:", "duplicate field `columns`");
}

#[test]
fn authoring_without_a_repeated_key_still_compiles() {
    let source = authoring(
        ONE_BINDING,
        "op: predicate, expr: {gt: [{column: amount}, 100]}",
    );
    let (code, stdout, stderr) = compile(&source);
    assert_eq!(code, Some(0), "{stderr}");
    assert!(stdout.contains("verify.constraint.v1"), "{stdout}");
}
