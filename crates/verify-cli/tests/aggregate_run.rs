//! What `verify run` reports for exact `sum` and `avg` (bd-vhs).

use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};
use tempfile::TempDir;

fn verify(work: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_verify"))
        .current_dir(work)
        .env("HOME", work)
        .env_remove("VERIFY_REDACTION_KEY")
        .args(args)
        .output()
        .expect("verify runs")
}

/// Run one `aggregate_compare` rule over a CSV column `v`.
fn run(rows: &[&str], aggregate: &str, compare: &str) -> Value {
    let work = TempDir::new().expect("temporary directory");
    let work = work.path();
    let data: String = rows
        .iter()
        .enumerate()
        .map(|(index, value)| format!("{index},{value}\n"))
        .collect();
    fs::write(work.join("input.csv"), format!("id,v\n{data}")).expect("input");
    fs::write(
        work.join("rules.yaml"),
        format!(
            "constraint_set_id: tests.sum\nbindings:\n  input:\n    key_fields: [id]\nrules:\n  - id: RULE\n    severity: error\n    binding: input\n    op: aggregate_compare\n    aggregate: {{ {aggregate}: v }}\n    compare: {compare}\n"
        ),
    )
    .expect("rules");
    let compiled = verify(work, &["compile", "rules.yaml", "--out", "c.json"]);
    assert!(compiled.status.success(), "{compiled:?}");
    let output = verify(
        work,
        &[
            "run",
            "c.json",
            "--bind",
            "input=input.csv",
            "--json",
            "--no-witness",
        ],
    );
    serde_json::from_slice(&output.stdout).unwrap_or_else(|error| panic!("{error}: {output:?}"))
}

#[test]
fn row_order_cannot_change_a_decimal_sum() {
    for rows in [
        ["100.10", "200.20", "300.30"],
        ["300.30", "200.20", "100.10"],
    ] {
        let report = run(&rows, "sum", "{ eq: 600.6 }");
        assert_eq!(report["outcome"], "PASS", "{rows:?}: {report}");
    }
}

#[test]
fn run_reports_a_wide_fraction_form_number_as_bad_constraints() {
    let cases = [
        // A threshold, a tolerance and a summed value that may already be rounded.
        (["1", "2"], "{ eq: 9007199254740992.0 }"),
        (["1", "2"], "{ eq: 3, tolerance: 9007199254740992.0 }"),
        (["12345678901234567.89", "1.5"], "{ gt: 0 }"),
    ];
    for function in ["sum", "avg"] {
        for (rows, compare) in cases {
            let report = run(&rows, function, compare);
            assert_eq!(
                report["refusal"]["code"],
                json!("E_BAD_CONSTRAINTS"),
                "{function} {rows:?} {compare}: {report}"
            );
            assert_eq!(report["refusal"]["detail"]["rule_id"], "RULE", "{report}");
        }
    }
}
