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
