//! Grounding CLI coverage using a real SEC ABS-EE XML fixture.
//!
//! The document excerpt is copied byte-for-byte from `exh_102.xml`, the asset data exhibit
//! of a public ABS-EE filing.

use std::{
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const WORKSPACE_ROOT: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../..");
const FIXTURE: &str = "fixtures/grounding/abs_ee_exh_102_excerpt.xml";
const HTML_FIXTURE: &str = "fixtures/grounding/sec_8k_ex99_1_excerpt.html";

fn fixture_path() -> PathBuf {
    Path::new(WORKSPACE_ROOT).join(FIXTURE)
}

fn html_fixture_path() -> PathBuf {
    Path::new(WORKSPACE_ROOT).join(HTML_FIXTURE)
}

fn run_ground(claims: &Path, document: &Path, lock: &Path, explicit: bool) -> Output {
    let mut command = Command::new(env!("CARGO_BIN_EXE_verify"));
    command
        .args(["ground"])
        .arg(claims)
        .args(["--bind", &format!("filing={}", document.display())])
        .args(["--lock"])
        .arg(lock)
        .args(["--json", "--no-witness"]);
    if explicit {
        command.arg("--explicit");
    }
    command.output().expect("ground command should execute")
}

fn span(bytes: &[u8], needle: &[u8]) -> (usize, usize) {
    let start = bytes
        .windows(needle.len())
        .position(|window| window == needle)
        .expect("fixture contains requested span");
    (start, start + needle.len())
}

fn claims_file(dir: &TempDir, name: &str, claims: &[Value]) -> PathBuf {
    let path = dir.path().join(name);
    let contents = claims
        .iter()
        .map(|claim| serde_json::to_string(claim).expect("claim serializes"))
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(&path, contents).expect("claims file writes");
    path
}

fn lock_file(dir: &TempDir, document: &Path, hash: String) -> PathBuf {
    let path = dir.path().join("filing.lock.json");
    let lock = json!({
        "version": "lock.v0",
        "members": [{
            "path": document.file_name().expect("document filename").to_string_lossy(),
            "bytes_hash": hash
        }]
    });
    fs::write(&path, serde_json::to_vec(&lock).expect("lock serializes"))
        .expect("lock file writes");
    path
}

fn sha256(bytes: &[u8]) -> String {
    format!("sha256:{:x}", Sha256::digest(bytes))
}

fn report(output: &Output) -> Value {
    serde_json::from_slice(&output.stdout).expect("ground JSON report")
}

fn assert_unit_is_not_established(dir: &TempDir, document: &Path, lock: &Path, claim: &Value) {
    let claims = claims_file(dir, "unstated-unit.jsonl", std::slice::from_ref(claim));
    let output = run_ground(&claims, document, lock, false);
    assert_eq!(output.status.code(), Some(1));
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("E_UNIT_NOT_ESTABLISHED"), "{stdout}");
}

/// bd-xas, end to end: a figure in billions passes in any equivalent scale and not in
/// another one.
#[test]
fn a_figure_in_billions_grounds_in_equivalent_scales_only() {
    let dir = TempDir::new().expect("scratch directory");
    let bytes = b"AUM was $1.3 billion and fees were minor.\n".to_vec();
    let document = dir.path().join("aum.txt");
    fs::write(&document, &bytes).expect("document writes");
    let lock = lock_file(&dir, &document, sha256(&bytes));
    let claim = |value: u32, scale: &str| {
        json!({
            "claim_id": "aum", "source": "filing", "quote": "$1.3 billion",
            "value": value, "scale": scale, "unit": "$"
        })
    };

    let passing = claims_file(&dir, "millions.jsonl", &[claim(1300, "millions")]);
    let output = run_ground(&passing, &document, &lock, false);
    assert_eq!(output.status.code(), Some(0), "{}", report(&output));

    let failing = claims_file(&dir, "thousands.jsonl", &[claim(1300, "thousands")]);
    let output = run_ground(&failing, &document, &lock, false);
    assert_eq!(output.status.code(), Some(1));
    assert!(report(&output).to_string().contains("E_SCALE_MISMATCH"));
}

#[test]
fn lock_is_required_for_grounding() {
    let output = Command::new(env!("CARGO_BIN_EXE_verify"))
        .args([
            "ground",
            "claims.jsonl",
            "--bind",
            "filing=document.xml",
            "--json",
            "--no-witness",
        ])
        .output()
        .expect("ground command should execute");
    assert_eq!(output.status.code(), Some(2));
    assert!(
        String::from_utf8_lossy(&output.stderr).contains("--lock <LOCKFILE>"),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn real_fixture_passes_locked_quote_whitespace_and_numeric_scale_checks() {
    let dir = TempDir::new().expect("scratch directory");
    let source = fixture_path();
    let bytes = fs::read(&source).expect("real fixture reads");
    let document = dir.path().join("exh_102.xml");
    fs::write(&document, &bytes).expect("document writes");

    let (quote_start, quote_end) = span(&bytes, b"95 Morton Street");
    let (number_start, number_end) = span(&bytes, b"95000000.00000000");
    let claims = claims_file(
        &dir,
        "claims.jsonl",
        &[
            json!({
                "claim_id": "quote-whitespace",
                "source": "filing",
                "quote": "95   Morton Street",
                "byte_span": {"start": quote_start, "end": quote_end}
            }),
            json!({
                "claim_id": "loan-millions",
                "source": "filing",
                "quote": "95000000.00000000",
                "byte_span": {"start": number_start, "end": number_end},
                "value": 95,
                "scale": "millions"
            }),
        ],
    );
    let lock = lock_file(&dir, &document, sha256(&bytes));
    // The XML states no currency, so claiming one does not pass (bd-w2p).
    assert_unit_is_not_established(
        &dir,
        &document,
        &lock,
        &json!({
            "claim_id": "unstated-unit",
            "source": "filing",
            "quote": "95000000.00000000",
            "byte_span": {"start": number_start, "end": number_end},
            "value": 95,
            "scale": "millions",
            "unit": "USD"
        }),
    );

    let first = run_ground(&claims, &document, &lock, false);
    assert_eq!(first.status.code(), Some(0));
    let first_report = report(&first);
    assert_eq!(first_report["version"], "verify.report.v1");
    assert_eq!(first_report["constraint_set_id"], "grounding.v1");
    assert_eq!(first_report["outcome"], "PASS");
    assert_eq!(
        first_report["bindings"]["filing"]["input_verification"]["status"],
        "VERIFIED"
    );
    assert_eq!(first_report["summary"]["total_rules"], 3);
    assert_eq!(
        first.stdout,
        run_ground(&claims, &document, &lock, false).stdout
    );
}

#[test]
fn planted_quote_span_scale_and_redaction_negatives_are_real_failures() {
    let dir = TempDir::new().expect("scratch directory");
    let source = fixture_path();
    let bytes = fs::read(&source).expect("real fixture reads");
    let document = dir.path().join("exh_102.xml");
    fs::write(&document, &bytes).expect("document writes");
    let (quote_start, quote_end) = span(&bytes, b"95 Morton Street");
    let (number_start, number_end) = span(&bytes, b"95000000.00000000");
    let claims = claims_file(
        &dir,
        "negative-claims.jsonl",
        &[
            json!({
                "claim_id": "one-byte-off",
                "source": "filing",
                "quote": "95 Morton Street",
                "byte_span": {"start": quote_start + 1, "end": quote_end + 1}
            }),
            json!({
                "claim_id": "fabricated-quote",
                "source": "filing",
                "quote": "77 Fabricated Street",
                "byte_span": {"start": quote_start, "end": quote_end}
            }),
            json!({
                "claim_id": "wrong-thousands-scale",
                "source": "filing",
                "quote": "95000000.00000000",
                "byte_span": {"start": number_start, "end": number_end},
                "value": 95,
                "scale": "thousands",
                "unit": "USD"
            }),
        ],
    );
    let lock = lock_file(&dir, &document, sha256(&bytes));

    let redacted = run_ground(&claims, &document, &lock, false);
    assert_eq!(redacted.status.code(), Some(1));
    let output = String::from_utf8_lossy(&redacted.stdout);
    assert!(output.contains("E_SPAN_MISMATCH"), "{output}");
    assert!(output.contains("E_QUOTE_NOT_FOUND"), "{output}");
    assert!(output.contains("E_SCALE_MISMATCH"), "{output}");
    assert!(output.contains("redacted:ref:"), "{output}");
    assert!(
        !output.contains("95 Morton Street"),
        "raw quote leaked: {output}"
    );
    assert!(
        !output.contains("95000000.00000000"),
        "raw number leaked: {output}"
    );

    let explicit = run_ground(&claims, &document, &lock, true);
    assert_eq!(explicit.status.code(), Some(1));
    let explicit_output = String::from_utf8_lossy(&explicit.stdout);
    assert!(
        explicit_output.contains("95 Morton Street"),
        "{explicit_output}"
    );
    assert!(
        explicit_output.contains("95000000.00000000"),
        "{explicit_output}"
    );
}

#[test]
fn lock_drift_is_a_reported_refusal() {
    let dir = TempDir::new().expect("scratch directory");
    let source = fixture_path();
    let original = fs::read(&source).expect("real fixture reads");
    let document = dir.path().join("exh_102.xml");
    let mut changed = original.clone();
    changed.push(b'\n');
    fs::write(&document, &changed).expect("changed document writes");
    let (start, end) = span(&original, b"CREFI");
    let claims = claims_file(
        &dir,
        "claims.jsonl",
        &[json!({
            "claim_id": "locked-quote",
            "source": "filing",
            "quote": "CREFI",
            "byte_span": {"start": start, "end": end}
        })],
    );
    let lock = lock_file(&dir, &document, sha256(&original));

    let output = run_ground(&claims, &document, &lock, false);
    assert_eq!(output.status.code(), Some(2));
    let value = report(&output);
    assert_eq!(value["outcome"], "REFUSAL");
    assert_eq!(value["refusal"]["code"], "E_INPUT_DRIFT");
}

#[test]
fn real_sec_html_fixture_resolves_entities_tags_and_numeric_scale() {
    let dir = TempDir::new().expect("scratch directory");
    let bytes = fs::read(html_fixture_path()).expect("real HTML fixture reads");
    let document = dir.path().join("exh99_1-crefimlpa.htm");
    fs::write(&document, &bytes).expect("document writes");
    let (amount_start, amount_end) = span(&bytes, b"50,000,000.00");
    let claims = claims_file(
        &dir,
        "html-claims.jsonl",
        &[
            json!({
                "claim_id": "entity-ampersand",
                "source": "filing",
                "quote": "Orrick, Herrington & Sutcliffe LLP"
            }),
            json!({
                "claim_id": "entity-nbsp",
                "source": "filing",
                "quote": "Exhibit B Mortgage Loan Representations and Warranties"
            }),
            json!({
                "claim_id": "loan-millions",
                "source": "filing",
                "quote": "50,000,000.00",
                "byte_span": {"start": amount_start, "end": amount_end},
                "value": 50,
                "scale": "millions"
            }),
        ],
    );
    let lock = lock_file(&dir, &document, sha256(&bytes));
    // The table cell is a bare amount, so claiming a currency does not pass (bd-w2p).
    assert_unit_is_not_established(
        &dir,
        &document,
        &lock,
        &json!({
            "claim_id": "unstated-unit",
            "source": "filing",
            "quote": "50,000,000.00",
            "byte_span": {"start": amount_start, "end": amount_end},
            "value": 50,
            "unit": "USD",
            "scale": "millions"
        }),
    );

    let output = run_ground(&claims, &document, &lock, false);
    assert_eq!(output.status.code(), Some(0));
    let value = report(&output);
    assert_eq!(value["outcome"], "PASS");
    assert_eq!(value["summary"]["total_rules"], 4);
}

#[test]
fn omitted_span_ambiguity_is_a_typed_refusal_with_match_count() {
    let dir = TempDir::new().expect("scratch directory");
    let bytes = fs::read(html_fixture_path()).expect("real HTML fixture reads");
    let document = dir.path().join("exh99_1-crefimlpa.htm");
    fs::write(&document, &bytes).expect("document writes");
    let claims = claims_file(
        &dir,
        "ambiguous.jsonl",
        &[json!({
            "claim_id": "duplicate-header",
            "source": "filing",
            "quote": "CREFI Mortgage Loan Purchase Agreement"
        })],
    );
    let lock = lock_file(&dir, &document, sha256(&bytes));

    let output = run_ground(&claims, &document, &lock, false);
    assert_eq!(output.status.code(), Some(2));
    let value = report(&output);
    assert_eq!(value["outcome"], "REFUSAL");
    assert_eq!(value["refusal"]["code"], "E_BAD_AUTHORING");
    assert_eq!(value["refusal"]["detail"]["code"], "E_QUOTE_AMBIGUOUS");
    assert_eq!(value["refusal"]["detail"]["match_count"], 2);
}

#[test]
fn planted_html_negatives_cover_fabrication_span_scale_and_hidden_text() {
    let dir = TempDir::new().expect("scratch directory");
    let bytes = fs::read(html_fixture_path()).expect("real HTML fixture reads");
    let document = dir.path().join("exh99_1-crefimlpa.htm");
    fs::write(&document, &bytes).expect("document writes");
    let (crefi_start, crefi_end) = span(&bytes, b"CREFI");
    let (amount_start, amount_end) = span(&bytes, b"50,000,000.00");
    let claims = claims_file(
        &dir,
        "negative-html.jsonl",
        &[
            json!({
                "claim_id": "one-byte-off",
                "source": "filing",
                "quote": "CREFI",
                "byte_span": {"start": crefi_start + 1, "end": crefi_end + 1}
            }),
            json!({
                "claim_id": "fabricated-quote",
                "source": "filing",
                "quote": "Fabricated Street"
            }),
            json!({
                "claim_id": "wrong-thousands-scale",
                "source": "filing",
                "quote": "50,000,000.00",
                "byte_span": {"start": amount_start, "end": amount_end},
                "value": 50,
                "unit": "USD",
                "scale": "thousands"
            }),
            json!({
                "claim_id": "comment-text",
                "source": "filing",
                "quote": "Field: Rule-Page"
            }),
            json!({
                "claim_id": "script-text",
                "source": "filing",
                "quote": "M01OIG1RMA"
            }),
        ],
    );
    let lock = lock_file(&dir, &document, sha256(&bytes));

    let redacted = run_ground(&claims, &document, &lock, false);
    assert_eq!(redacted.status.code(), Some(1));
    let output = String::from_utf8_lossy(&redacted.stdout);
    assert!(output.contains("E_SPAN_MISMATCH"), "{output}");
    assert!(output.contains("E_QUOTE_NOT_FOUND"), "{output}");
    assert!(output.contains("E_SCALE_MISMATCH"), "{output}");
    assert!(!output.contains("CREFI"), "raw HTML text leaked: {output}");
    assert!(
        !output.contains("50,000,000.00"),
        "raw numeric text leaked: {output}"
    );
    assert!(
        !output.contains("M01OIG1RMA"),
        "script text leaked: {output}"
    );

    let explicit = run_ground(&claims, &document, &lock, true);
    assert_eq!(explicit.status.code(), Some(1));
    let explicit_output = String::from_utf8_lossy(&explicit.stdout);
    assert!(explicit_output.contains("CREFI"), "{explicit_output}");
    assert!(
        explicit_output.contains("50,000,000.00"),
        "{explicit_output}"
    );
}

/// bd-vza: the document is read once, not once for each claim. The bound is on how the time
/// grows, so it does not depend on the machine: 40 claims must cost well under the 40 times
/// one claim that reading the document again for each would.
#[test]
fn forty_claims_do_not_read_the_document_forty_times() {
    use std::{collections::BTreeMap, time::Instant};
    use verify_engine::grounding::{GroundingDocument, evaluate, parse_claims_jsonl};

    let rows: String = (0..4000)
        .map(|row| {
            format!(
                "<tr><td>Asset {row}A</td><td>${},{:03}.25</td></tr>\n",
                row + 1,
                row % 1000
            )
        })
        .collect();
    let html = format!("<p>Marker alpha holds 7 sites.</p><table>{rows}</table>");
    let documents = BTreeMap::from([(
        "filing".to_owned(),
        GroundingDocument::new("filing.html", html.into_bytes()),
    )]);
    let fastest = |count: usize| {
        let lines = (0..count)
            .map(|index| {
                json!({ "claim_id": format!("c{index}"), "source": "filing",
                    "quote": "Marker alpha holds 7 sites",
                    "value": 7, "scale": "units" })
                .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");
        let claims = parse_claims_jsonl(lines.as_bytes()).expect("claims");
        (0..3)
            .map(|_| {
                let started = Instant::now();
                let result = evaluate(&claims, &documents, "sha256:0", None).expect("report");
                let took = started.elapsed();
                assert_eq!(result.summary.failed_rules, 0);
                assert_eq!(result.results.len(), 2 * count);
                took
            })
            .min()
            .expect("three runs")
    };

    let one = fastest(1);
    let forty = fastest(40);
    assert!(
        forty < one * 10,
        "1 claim took {one:?}, 40 claims took {forty:?}"
    );
}

/// bd-vza: reading a document takes time in proportion to its size. Four times the document
/// must cost well under the sixteen times that checking every number against every tag would.
#[test]
fn four_times_the_document_does_not_cost_sixteen_times_as_much() {
    use std::{collections::BTreeMap, time::Instant};
    use verify_engine::grounding::{GroundingDocument, evaluate, parse_claims_jsonl};

    let claim = json!({ "claim_id": "c", "source": "filing",
        "quote": "Marker alpha holds 7 sites", "value": 7, "scale": "units" });
    let claims = parse_claims_jsonl(claim.to_string().as_bytes()).expect("claim");
    let fastest = |cells: usize| {
        // Many tags and many numbers, with little text around them.
        let html = format!(
            "<p>Marker alpha holds 7 sites.</p><table>{}</table>",
            "<tr><td>1</td><td>2</td></tr>".repeat(cells)
        );
        let documents = BTreeMap::from([(
            "filing".to_owned(),
            GroundingDocument::new("filing.html", html.into_bytes()),
        )]);
        (0..3)
            .map(|_| {
                let started = Instant::now();
                let result = evaluate(&claims, &documents, "sha256:0", None).expect("report");
                let took = started.elapsed();
                assert_eq!(result.summary.failed_rules, 0);
                took
            })
            .min()
            .expect("three runs")
    };

    let small = fastest(4_000);
    let large = fastest(16_000);
    assert!(
        large < small * 9,
        "4,000 rows took {small:?}, 16,000 rows took {large:?}"
    );
}

/// bd-s8a: a document that states one sentence once and another twice.
struct Batch {
    dir: TempDir,
    document: PathBuf,
    lock: PathBuf,
}

const BATCH_DOCUMENT: &str = "Cash totaled $41.2 million.\nFees were $5 million.\n\
                              Later, fees were $5 million.\n";

impl Batch {
    fn new() -> Self {
        let dir = TempDir::new().expect("scratch directory");
        let document = dir.path().join("batch.txt");
        fs::write(&document, BATCH_DOCUMENT).expect("document writes");
        let lock = lock_file(&dir, &document, sha256(BATCH_DOCUMENT.as_bytes()));
        Self {
            dir,
            document,
            lock,
        }
    }

    /// `verify ground <flags> <claims>`, with `stdin` written to the process.
    fn ground(&self, claims: &str, flags: &[&str], stdin: &str) -> Output {
        use std::{io::Write, process::Stdio};
        let mut child = Command::new(env!("CARGO_BIN_EXE_verify"))
            .arg("ground")
            .arg(claims)
            .args(["--bind", &format!("filing={}", self.document.display())])
            .arg("--lock")
            .arg(&self.lock)
            .args(flags)
            .env("EPISTEMIC_WITNESS", self.dir.path().join("witness.jsonl"))
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("ground starts");
        // A run that refuses its arguments may not read what it is sent.
        let _ = child
            .stdin
            .take()
            .expect("stdin")
            .write_all(stdin.as_bytes());
        child.wait_with_output().expect("ground ends")
    }

    fn file(&self, claims: &str) -> String {
        let path = self.dir.path().join("claims.jsonl");
        fs::write(&path, claims).expect("claims write");
        path.display().to_string()
    }
}

const GOOD: &str = r#"{"claim_id":"c1","source":"filing","quote":"Cash totaled $41.2 million","value":41.2,"scale":"millions"}"#;
const TWICE: &str =
    r#"{"claim_id":"c2","source":"filing","quote":"$5 million","value":5,"scale":"millions"}"#;
const OUTSIDE: &str =
    r#"{"claim_id":"c3","source":"filing","quote":"Cash","byte_span":{"start":5000,"end":5004}}"#;
const MACHINE: [&str; 3] = ["--json", "--no-witness", "--explicit"];

fn rules(report: &Value) -> Vec<(String, String)> {
    let mut rules: Vec<(String, String)> = report["results"]
        .as_array()
        .expect("results")
        .iter()
        .map(|result| {
            let text = |key: &str| result[key].as_str().expect(key).to_owned();
            (text("rule_id"), text("status"))
        })
        .collect();
    rules.sort();
    rules
}

#[test]
fn claims_on_standard_input_give_the_report_a_file_gives() {
    let batch = Batch::new();
    let claims = format!("{GOOD}\n");
    for flags in [&MACHINE[..], &["--no-witness"][..]] {
        let from_file = batch.ground(&batch.file(&claims), flags, "");
        let from_stdin = batch.ground("-", flags, &claims);
        assert_eq!(from_file.status.code(), Some(0), "{from_file:?}");
        assert_eq!(from_stdin.status.code(), Some(0), "{from_stdin:?}");
        assert_eq!(
            String::from_utf8_lossy(&from_stdin.stdout),
            String::from_utf8_lossy(&from_file.stdout)
        );
    }
    let empty = batch.ground("-", &MACHINE, "");
    assert_eq!(empty.status.code(), Some(2), "{empty:?}");
}

#[test]
fn a_witness_records_the_hash_of_claims_read_from_standard_input() {
    let batch = Batch::new();
    let claims = format!("{GOOD}\n");
    let output = batch.ground("-", &["--json"], &claims);
    assert_eq!(output.status.code(), Some(0), "{output:?}");
    let ledger = fs::read_to_string(batch.dir.path().join("witness.jsonl")).expect("ledger");
    let record: Value = serde_json::from_str(ledger.trim()).expect("one record");
    assert_eq!(record["inputs"][0]["path"], "-", "{record}");
    assert_eq!(record["inputs"][0]["hash"], sha256(claims.as_bytes()));
    assert_eq!(record["inputs"][0]["bytes"], claims.len());
}

#[test]
fn without_isolation_one_unusable_claim_still_refuses_the_batch() {
    let batch = Batch::new();
    for (bad, code) in [(TWICE, "E_QUOTE_AMBIGUOUS"), (OUTSIDE, "invalid byte span")] {
        let output = batch.ground("-", &MACHINE, &format!("{GOOD}\n{bad}\n"));
        assert_eq!(output.status.code(), Some(2), "{output:?}");
        let report = report(&output);
        assert_eq!(report["outcome"], "REFUSAL");
        assert!(report["refusal"].to_string().contains(code), "{report}");
    }
}

#[test]
fn isolation_fails_the_unusable_claims_and_judges_the_rest() {
    let batch = Batch::new();
    let claims = batch.file(&format!("{GOOD}\n{TWICE}\n{OUTSIDE}\n"));
    let flags = ["--json", "--no-witness", "--explicit", "--isolate-claims"];
    let output = batch.ground(&claims, &flags, "");
    assert_eq!(output.status.code(), Some(1), "{output:?}");
    let report = report(&output);
    assert_eq!(report["outcome"], "FAIL");
    let expected: Vec<(String, String)> = [
        ("grounding.c1.numeric", "pass"),
        ("grounding.c1.quote", "pass"),
        ("grounding.c2.E_NUMBER_NOT_IN_SPAN", "fail"),
        ("grounding.c2.E_QUOTE_AMBIGUOUS", "fail"),
        ("grounding.c3.E_INVALID_SPAN", "fail"),
    ]
    .map(|(rule, status)| (rule.to_owned(), status.to_owned()))
    .to_vec();
    assert_eq!(rules(&report), expected, "{report}");
    assert!(report.to_string().contains("\"match_count\":2"), "{report}");

    // The default output of an isolated failure shows no quote.
    let hidden = batch.ground(&claims, &["--json", "--no-witness", "--isolate-claims"], "");
    assert!(!String::from_utf8_lossy(&hidden.stdout).contains("$5 million"));

    let all_good = batch.ground("-", &flags, &format!("{GOOD}\n"));
    assert_eq!(all_good.status.code(), Some(0), "{all_good:?}");
}

#[test]
fn isolation_does_not_soften_errors_of_the_whole_batch() {
    let batch = Batch::new();
    let flags = ["--json", "--no-witness", "--isolate-claims"];
    let unbound = GOOD.replace("\"filing\"", "\"other\"");
    for (name, claims) in [
        ("unbound source", format!("{TWICE}\n{unbound}\n")),
        ("repeated claim_id", format!("{GOOD}\n{GOOD}\n")),
        ("malformed line", format!("{GOOD}\nnot json\n")),
        ("empty input", String::new()),
    ] {
        let output = batch.ground("-", &flags, &claims);
        assert_eq!(output.status.code(), Some(2), "{name}: {output:?}");
    }
    // The document changes after it was locked.
    fs::write(&batch.document, "Cash totaled $41.2 million. Changed.").expect("rewrite");
    let drifted = batch.ground("-", &flags, &format!("{GOOD}\n"));
    assert_eq!(drifted.status.code(), Some(2), "{drifted:?}");
    assert!(String::from_utf8_lossy(&drifted.stdout).contains("E_INPUT_DRIFT"));
}

#[test]
fn help_and_contracts_document_stdin_and_isolation() {
    for arguments in [
        &["ground", "--help"][..],
        &["robot-docs", "guide"][..],
        &["--describe"][..],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_verify"))
            .args(arguments)
            .output()
            .expect("verify runs");
        let said = String::from_utf8_lossy(&output.stdout);
        assert!(said.contains("--isolate-claims"), "{arguments:?}: {said}");
        assert!(said.contains("standard input"), "{arguments:?}: {said}");
    }
}

/// bd-s8a: one prepared document serves many batches, with the report `evaluate` gives.
#[test]
fn a_prepared_document_serves_several_batches() {
    use std::collections::BTreeMap;
    use verify_engine::grounding::{
        EvaluateOptions, GroundingDocument, PreparedDocument, evaluate, evaluate_prepared,
        parse_claims_jsonl,
    };

    let document = GroundingDocument::new("batch.txt", BATCH_DOCUMENT.as_bytes().to_vec());
    let documents = BTreeMap::from([("filing".to_owned(), document.clone())]);
    let prepared = BTreeMap::from([("filing".to_owned(), PreparedDocument::new(&document))]);
    assert_eq!(prepared["filing"].document(), &document);

    let wrong = GOOD.replace("41.2,", "42,");
    for lines in [GOOD, wrong.as_str(), GOOD] {
        let claims = parse_claims_jsonl(lines.as_bytes()).expect("claims");
        assert_eq!(
            evaluate_prepared(
                &claims,
                &prepared,
                "sha256:0",
                None,
                EvaluateOptions::default()
            ),
            evaluate(&claims, &documents, "sha256:0", None)
        );
    }

    let claims = parse_claims_jsonl(format!("{GOOD}\n{TWICE}").as_bytes()).expect("claims");
    let strict = evaluate_prepared(&claims, &prepared, "h", None, EvaluateOptions::default());
    assert!(strict.is_err(), "{strict:?}");
    let mut options = EvaluateOptions::default();
    options.isolate_claims = true;
    let isolated = evaluate_prepared(&claims, &prepared, "h", None, options).expect("report");
    assert_eq!(isolated.summary.failed_rules, 2);
    assert_eq!(isolated.summary.passed_rules, 2);
}
