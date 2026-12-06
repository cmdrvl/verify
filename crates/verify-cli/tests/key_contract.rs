use std::{fs, process::Command};

use serde_json::Value;
use tempfile::TempDir;

const RULES: &str = "constraint_set_id: tests.key_contract\nbindings:\n  input: {key_fields: [id, absent]}\nrules:\n  - {id: POSITIVE, severity: error, binding: input, op: predicate, expr: {gt: [{column: amount}, 0]}}\n";

#[test]
fn authored_keys_must_name_existing_columns_in_shortcut_and_compiled_runs() {
    let work = TempDir::new().unwrap();
    fs::write(work.path().join("rules.yaml"), RULES).unwrap();
    let run = |args: &[&str]| {
        Command::new(env!("CARGO_BIN_EXE_verify"))
            .current_dir(work.path())
            .env("HOME", work.path())
            .env_remove("VERIFY_REDACTION_KEY")
            .args(args)
            .output()
            .unwrap()
    };
    let compiled = run(&["compile", "rules.yaml", "--out", "rules.json"]);
    assert!(compiled.status.success(), "{compiled:?}");

    let shortcut = [
        "input.csv",
        "--rules",
        "rules.yaml",
        "--no-witness",
        "--json",
    ];
    let batch = [
        "run",
        "rules.json",
        "--bind",
        "input=input.csv",
        "--no-witness",
        "--json",
    ];
    fs::write(work.path().join("input.csv"), "id,amount\n1,90\n").unwrap();
    for args in [&shortcut[..], &batch[..]] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["outcome"], "REFUSAL");
        assert_eq!(report["refusal"]["code"], "E_FIELD_NOT_FOUND");
        assert_eq!(report["refusal"]["detail"]["binding"], "input");
        assert_eq!(report["refusal"]["detail"]["key_field"], "absent");
    }

    fs::write(work.path().join("input.csv"), "id,amount\n1,-90\n").unwrap();
    for args in [&shortcut[..], &batch[..]] {
        let output = run(args);
        assert_eq!(output.status.code(), Some(1), "{output:?}");
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["outcome"], "FAIL");
    }

    fs::write(work.path().join("input.csv"), "id,absent,amount\n1,a,90\n").unwrap();
    for args in [&shortcut[..], &batch[..]] {
        let output = run(args);
        assert!(output.status.success(), "{output:?}");
        let report: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(report["outcome"], "PASS");
    }
}
