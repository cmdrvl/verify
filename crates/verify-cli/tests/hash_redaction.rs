//! A default report carries no unkeyed hash of content (bd-zfv): with few possible values,
//! anyone holding the report can try them until a hash matches.
//!
//! Without `--explicit`, a hash of a bound file, of a locked version or of a `ground` claims
//! file is omitted, or shown as `redacted:hmac-sha256:<32 hex>` when `VERIFY_REDACTION_KEY`
//! is set. `--explicit` keeps the plain hash. A `run` report's `constraint_hash`, which names
//! the compiled constraints, does not change. Expected markers are computed here from
//! SHA-256 alone, not by the code under test.

use std::{fs, path::Path, process::Command};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const KEY: &str = "0123456789abcdef";
const LOANS: &str = "id,amount\nr0,48213\n";
const LOCKED_LOANS: &str = "id,amount\nr0,11111\n";
const DOC: &str = "The amount was 48213.\n";
const LOCKED_DOC: &str = "The amount was 11111.\n";
const CLAIMS: &str = "{\"claim_id\":\"c1\",\"source\":\"doc\",\"quote\":\"The amount was 48213.\",\"value\":48213,\"scale\":\"units\"}\n";
const WRONG_CLAIMS: &str = "{\"claim_id\":\"c1\",\"source\":\"doc\",\"quote\":\"The amount was 48213.\",\"value\":99999,\"scale\":\"units\"}\n";
const BLAKE3_OTHER: &str =
    "blake3:1111111111111111111111111111111111111111111111111111111111111111";

fn hex(bytes: &[u8]) -> String {
    bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn sha256(text: &str) -> String {
    format!("sha256:{}", hex(&Sha256::digest(text.as_bytes())))
}

/// HMAC-SHA256 (RFC 2104) from SHA-256 alone.
fn hmac_sha256(key: &[u8], message: &[u8]) -> Vec<u8> {
    let mut block = [0_u8; 64];
    block[..key.len()].copy_from_slice(key);
    let pad = |with: u8| block.iter().map(|byte| byte ^ with).collect::<Vec<u8>>();
    let inner = Sha256::digest([pad(0x36), message.to_vec()].concat());
    Sha256::digest([pad(0x5c), inner.to_vec()].concat()).to_vec()
}

/// The keyed form of a hash: HMAC over its canonical JSON text, cut to 32 hex digits.
fn marker(hash: &str) -> String {
    let canonical = serde_json::to_string(hash).expect("a string serializes");
    let mac = hex(&hmac_sha256(KEY.as_bytes(), canonical.as_bytes()));
    format!("redacted:hmac-sha256:{}", &mac[..32])
}

struct Ran {
    exit: Option<i32>,
    stdout: String,
    stderr: String,
}

impl Ran {
    fn json(&self) -> Value {
        serde_json::from_str(&self.stdout)
            .unwrap_or_else(|error| panic!("{error}: {}{}", self.stdout, self.stderr))
    }

    /// No output holds the digest of any of these texts, with or without its prefix.
    fn assert_hides(&self, texts: &[&str]) {
        for text in texts {
            let digest = sha256(text);
            let bare = digest.trim_start_matches("sha256:");
            let all = format!("{}{}", self.stdout, self.stderr);
            assert!(!all.contains(bare), "holds the hash of {text:?}: {all}");
        }
    }
}

struct Work(TempDir);

impl Work {
    fn new() -> Self {
        let work = Self(TempDir::new().expect("temporary directory"));
        work.write("loans.csv", LOANS);
        work.write("doc.txt", DOC);
        work.write("claims.jsonl", CLAIMS);
        work.write("wrong.jsonl", WRONG_CLAIMS);
        work.write(
            "rules.yaml",
            "constraint_set_id: tests.hashes\nbindings:\n  input: {key_fields: [id]}\nrules:\n  - {id: NEGATIVE, severity: error, binding: input, op: predicate, expr: {lt: [{column: amount}, 0]}}\n",
        );
        work.write(
            "pass.yaml",
            "constraint_set_id: tests.hashes\nbindings:\n  input: {key_fields: [id]}\nrules:\n  - {id: PRESENT, severity: error, binding: input, op: not_null, columns: [amount]}\n",
        );
        work.lock("good.lock", "loans.csv", &sha256(LOANS));
        work.lock("other.lock", "loans.csv", &sha256(LOCKED_LOANS));
        work.lock("blake3.lock", "loans.csv", BLAKE3_OTHER);
        work.lock("doc.lock", "doc.txt", &sha256(DOC));
        work.lock("otherdoc.lock", "doc.txt", &sha256(LOCKED_DOC));
        for (rules, out) in [("rules.yaml", "fail.json"), ("pass.yaml", "pass.json")] {
            let compiled = work.run(None, &["compile", rules, "--out", out]);
            assert_eq!(compiled.exit, Some(0), "{}", compiled.stderr);
        }
        work
    }

    fn path(&self) -> &Path {
        self.0.path()
    }

    fn write(&self, name: &str, text: &str) {
        fs::write(self.path().join(name), text).expect("test file");
    }

    fn lock(&self, name: &str, member: &str, hash: &str) {
        let lock = json!({"version": "lock.v0", "members": [{"path": member, "bytes_hash": hash}]});
        self.write(name, &lock.to_string());
    }

    fn constraint_hash(&self, compiled: &str) -> String {
        sha256(&fs::read_to_string(self.path().join(compiled)).expect("compiled"))
    }

    fn run(&self, key: Option<&str>, args: &[&str]) -> Ran {
        let mut command = Command::new(env!("CARGO_BIN_EXE_verify"));
        command
            .current_dir(self.path())
            .env("HOME", self.path())
            .env_remove("VERIFY_REDACTION_KEY")
            .args(args);
        if let Some(key) = key {
            command.env("VERIFY_REDACTION_KEY", key);
        }
        let output = command.output().expect("verify runs");
        Ran {
            exit: output.status.code(),
            stdout: String::from_utf8(output.stdout).expect("UTF-8"),
            stderr: String::from_utf8(output.stderr).expect("UTF-8"),
        }
    }
}

fn run_args<'a>(compiled: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec!["run", compiled, "--bind", "input=loans.csv", "--no-witness"];
    args.extend_from_slice(extra);
    args
}

fn ground_args<'a>(claims: &'a str, lock: &'a str, extra: &[&'a str]) -> Vec<&'a str> {
    let mut args = vec![
        "ground",
        claims,
        "--bind",
        "doc=doc.txt",
        "--lock",
        lock,
        "--no-witness",
    ];
    args.extend_from_slice(extra);
    args
}

fn has_field(value: &Value, field: &str) -> bool {
    value.as_object().expect("object").contains_key(field)
}

/// Every report surface that names a bound file, as `(arguments, outcome)`.
fn run_surfaces() -> Vec<(Vec<&'static str>, &'static str)> {
    vec![
        (run_args("pass.json", &["--json"]), "PASS"),
        (run_args("fail.json", &["--json"]), "FAIL"),
        (
            run_args("pass.json", &["--json", "--lock", "good.lock"]),
            "PASS",
        ),
        (
            vec![
                "loans.csv",
                "--rules",
                "pass.yaml",
                "--json",
                "--no-witness",
            ],
            "PASS",
        ),
    ]
}

#[test]
fn without_a_key_run_reports_omit_the_content_hash() {
    let work = Work::new();
    for (args, outcome) in run_surfaces() {
        let ran = work.run(None, &args);
        let report = ran.json();
        assert_eq!(report["outcome"], outcome, "{args:?}: {report}");
        let binding = &report["bindings"]["input"];
        assert_eq!(binding["source"], "loans.csv", "{report}");
        assert!(!has_field(binding, "content_hash"), "{args:?}: {report}");
        ran.assert_hides(&[LOANS]);
    }
}

#[test]
fn with_a_key_run_reports_show_a_keyed_content_hash() {
    let work = Work::new();
    for (args, outcome) in run_surfaces() {
        let ran = work.run(Some(KEY), &args);
        let report = ran.json();
        assert_eq!(report["outcome"], outcome, "{args:?}: {report}");
        assert_eq!(
            report["bindings"]["input"]["content_hash"],
            marker(&sha256(LOANS)),
            "{args:?}"
        );
        ran.assert_hides(&[LOANS]);
    }
}

#[test]
fn a_run_constraint_hash_is_unchanged() {
    let work = Work::new();
    for key in [None, Some(KEY)] {
        for compiled in ["pass.json", "fail.json"] {
            let report = work.run(key, &run_args(compiled, &["--json"])).json();
            assert_eq!(report["constraint_hash"], work.constraint_hash(compiled));
        }
    }
}

#[test]
fn explicit_keeps_every_plain_hash() {
    let work = Work::new();
    for key in [None, Some(KEY)] {
        let report = work
            .run(key, &run_args("fail.json", &["--json", "--explicit"]))
            .json();
        assert_eq!(report["bindings"]["input"]["content_hash"], sha256(LOANS));

        let report = work
            .run(
                key,
                &run_args(
                    "pass.json",
                    &["--json", "--explicit", "--lock", "other.lock"],
                ),
            )
            .json();
        let (expected, observed) = (sha256(LOCKED_LOANS), sha256(LOANS));
        assert_eq!(
            report["refusal"]["detail"],
            json!({"binding": "input", "path": "loans.csv",
                   "expected_hash": expected, "observed_hash": observed})
        );
        assert_eq!(
            report["refusal"]["message"],
            format!("binding input content hash drifted: expected {expected}, observed {observed}")
        );

        let report = work
            .run(
                key,
                &ground_args("claims.jsonl", "doc.lock", &["--json", "--explicit"]),
            )
            .json();
        assert_eq!(report["constraint_hash"], sha256(CLAIMS));
        assert_eq!(report["bindings"]["doc"]["content_hash"], sha256(DOC));

        let report = work
            .run(
                key,
                &ground_args("claims.jsonl", "otherdoc.lock", &["--json", "--explicit"]),
            )
            .json();
        assert_eq!(report["constraint_hash"], sha256(CLAIMS));
        assert_eq!(
            report["refusal"]["detail"],
            json!({"path": "doc.txt", "expected_hash": sha256(LOCKED_DOC),
                   "observed_hashes": [sha256(DOC)]})
        );
    }
}

#[test]
fn without_a_key_run_drift_prints_neither_hash() {
    let work = Work::new();
    for extra in [
        &["--lock", "other.lock", "--json"][..],
        &["--lock", "other.lock"],
    ] {
        let ran = work.run(None, &run_args("pass.json", extra));
        assert_eq!(ran.exit, Some(2), "{}{}", ran.stdout, ran.stderr);
        ran.assert_hides(&[LOANS, LOCKED_LOANS]);
        let all = format!("{}{}", ran.stdout, ran.stderr);
        assert!(all.contains("binding input content hash drifted"), "{all}");
        assert!(!all.contains("hmac"), "{all}");
        if extra.contains(&"--json") {
            let report = ran.json();
            assert_eq!(report["refusal"]["code"], "E_INPUT_DRIFT");
            assert_eq!(
                report["refusal"]["message"],
                "binding input content hash drifted"
            );
            assert_eq!(
                report["refusal"]["detail"],
                json!({"binding": "input", "path": "loans.csv"})
            );
        }
    }
}

#[test]
fn with_a_key_run_drift_shows_both_hashes_keyed() {
    let work = Work::new();
    let (expected, observed) = (marker(&sha256(LOCKED_LOANS)), marker(&sha256(LOANS)));
    let message =
        format!("binding input content hash drifted: expected {expected}, observed {observed}");
    for extra in [
        &["--lock", "other.lock", "--json"][..],
        &["--lock", "other.lock"],
    ] {
        let ran = work.run(Some(KEY), &run_args("pass.json", extra));
        ran.assert_hides(&[LOANS, LOCKED_LOANS]);
        assert!(
            format!("{}{}", ran.stdout, ran.stderr).contains(&message),
            "{}{}",
            ran.stdout,
            ran.stderr
        );
        if extra.contains(&"--json") {
            assert_eq!(
                ran.json()["refusal"]["detail"],
                json!({"binding": "input", "path": "loans.csv",
                       "expected_hash": expected, "observed_hash": observed})
            );
        }
    }
}

#[test]
fn a_blake3_drift_prints_no_digest_without_a_key() {
    let work = Work::new();
    for extra in [
        &["--lock", "blake3.lock", "--json"][..],
        &["--lock", "blake3.lock"],
    ] {
        let ran = work.run(None, &run_args("pass.json", extra));
        assert_eq!(ran.exit, Some(2));
        let all = format!("{}{}", ran.stdout, ran.stderr);
        assert!(!all.contains("blake3:"), "{all}");
        ran.assert_hides(&[LOANS]);
    }
}

#[test]
fn without_a_key_ground_reports_carry_no_content_hash() {
    let work = Work::new();
    for (claims, outcome) in [("claims.jsonl", "PASS"), ("wrong.jsonl", "FAIL")] {
        let ran = work.run(None, &ground_args(claims, "doc.lock", &["--json"]));
        let report = ran.json();
        assert_eq!(report["outcome"], outcome, "{report}");
        assert!(!has_field(&report, "constraint_hash"), "{report}");
        assert!(
            !has_field(&report["bindings"]["doc"], "content_hash"),
            "{report}"
        );
        ran.assert_hides(&[CLAIMS, WRONG_CLAIMS, DOC]);
    }
}

#[test]
fn with_a_key_ground_reports_show_keyed_hashes() {
    let work = Work::new();
    for (claims, text) in [("claims.jsonl", CLAIMS), ("wrong.jsonl", WRONG_CLAIMS)] {
        let ran = work.run(Some(KEY), &ground_args(claims, "doc.lock", &["--json"]));
        let report = ran.json();
        assert_eq!(report["constraint_hash"], marker(&sha256(text)), "{report}");
        assert_eq!(
            report["bindings"]["doc"]["content_hash"],
            marker(&sha256(DOC))
        );
        ran.assert_hides(&[text, DOC]);
    }
}

#[test]
fn ground_drift_prints_no_plain_hash() {
    let work = Work::new();
    for key in [None, Some(KEY)] {
        for extra in [&["--json"][..], &[]] {
            let ran = work.run(key, &ground_args("claims.jsonl", "otherdoc.lock", extra));
            assert_eq!(ran.exit, Some(2));
            ran.assert_hides(&[CLAIMS, DOC, LOCKED_DOC]);
            if extra.is_empty() {
                continue;
            }
            let report = ran.json();
            assert_eq!(report["refusal"]["code"], "E_INPUT_DRIFT");
            match key {
                None => {
                    assert!(!has_field(&report, "constraint_hash"), "{report}");
                    assert_eq!(report["refusal"]["detail"], json!({"path": "doc.txt"}));
                }
                Some(_) => {
                    assert_eq!(report["constraint_hash"], marker(&sha256(CLAIMS)));
                    assert_eq!(
                        report["refusal"]["detail"],
                        json!({"path": "doc.txt", "expected_hash": marker(&sha256(LOCKED_DOC)),
                               "observed_hashes": [marker(&sha256(DOC))]})
                    );
                }
            }
        }
    }
}

#[test]
fn a_ground_refusal_before_the_claims_parse_hides_their_hash() {
    let work = Work::new();
    let broken = "{\"claim_id\":\"c1\",\"value\":48213}\n";
    work.write("broken.jsonl", broken);
    let ran = work.run(None, &ground_args("broken.jsonl", "doc.lock", &["--json"]));
    assert_eq!(ran.json()["refusal"]["code"], "E_BAD_AUTHORING");
    assert!(!has_field(&ran.json(), "constraint_hash"));
    ran.assert_hides(&[broken]);
    let ran = work.run(
        Some(KEY),
        &ground_args("broken.jsonl", "doc.lock", &["--json"]),
    );
    assert_eq!(ran.json()["constraint_hash"], marker(&sha256(broken)));
    ran.assert_hides(&[broken]);
}

#[test]
fn a_refusal_that_carries_bindings_hides_their_hashes() {
    let work = Work::new();
    let twin = "id,amount\nr9,1\n";
    work.write("twin.csv", twin);
    work.write(
        "cross.yaml",
        "constraint_set_id: tests.hashes\nbindings:\n  input: {key_fields: [id]}\n  twin: {key_fields: [id]}\nrules:\n  - {id: SAME, severity: error, binding: input, op: predicate, expr: {eq: [{column: amount}, {binding: twin, column: amount}]}}\n",
    );
    let compiled = work.run(None, &["compile", "cross.yaml", "--out", "cross.json"]);
    assert_eq!(compiled.exit, Some(0), "{}", compiled.stderr);
    let args = [
        "run",
        "cross.json",
        "--bind",
        "input=loans.csv",
        "--bind",
        "twin=twin.csv",
        "--json",
        "--no-witness",
    ];
    let ran = work.run(None, &args);
    let report = ran.json();
    assert_eq!(report["refusal"]["code"], "E_KEY_UNMATCHED", "{report}");
    for name in ["input", "twin"] {
        assert!(
            !has_field(&report["bindings"][name], "content_hash"),
            "{report}"
        );
    }
    ran.assert_hides(&[LOANS, twin]);
}

#[test]
fn an_unusable_key_still_refuses_and_prints_no_hash() {
    let work = Work::new();
    for key in ["", "short"] {
        for args in [
            run_args("pass.json", &["--json", "--lock", "other.lock"]),
            ground_args("claims.jsonl", "otherdoc.lock", &["--json"]),
        ] {
            let ran = work.run(Some(key), &args);
            assert_eq!(ran.json()["refusal"]["code"], "E_REDACTION_KEY", "{key:?}");
            ran.assert_hides(&[LOANS, LOCKED_LOANS, CLAIMS, DOC, LOCKED_DOC]);
        }
    }
}

#[test]
fn the_report_schema_allows_what_default_output_prints() {
    let schema: Value = serde_json::from_str(include_str!(
        "../../../schemas/verify.report.v1.schema.json"
    ))
    .expect("schema is JSON");
    let names = |value: &Value| -> Vec<String> {
        value
            .as_array()
            .expect("array")
            .iter()
            .map(|item| item.as_str().expect("string").to_owned())
            .collect()
    };
    assert!(!names(&schema["required"]).contains(&"constraint_hash".to_owned()));
    let binding = &schema["$defs"]["binding_report"];
    assert!(!names(&binding["required"]).contains(&"content_hash".to_owned()));
    for pattern in [
        &schema["properties"]["constraint_hash"]["pattern"],
        &binding["properties"]["content_hash"]["pattern"],
    ] {
        assert!(
            pattern
                .as_str()
                .expect("pattern")
                .contains("redacted:hmac-sha256:[0-9a-f]{32}"),
            "{pattern}"
        );
    }
    // Every report but a `ground` one still needs a plain `constraint_hash`.
    let rule = schema["allOf"]
        .as_array()
        .expect("allOf")
        .iter()
        .find(|rule| rule["if"]["properties"]["constraint_set_id"]["const"] == "grounding.v1")
        .expect("a rule for ground reports");
    assert_eq!(names(&rule["else"]["required"]), ["constraint_hash"]);
    assert_eq!(
        rule["else"]["properties"]["constraint_hash"]["pattern"],
        "^sha256:"
    );
}
