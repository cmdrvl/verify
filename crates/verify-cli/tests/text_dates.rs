//! bd-bap: a CSV column the reader keeps as text is compared character by character. A PASS
//! that depends on such a column becomes an `E_UNRELIABLE_COLUMN` refusal where the column
//! looks like dates (any use, any query), or where a rule orders it. A column whose non-empty
//! cells all share one fixed-width year-first shape is exempt from both. FAILs and other
//! refusals are never changed.

use std::{fs, process::Command};

use serde_json::{Value, json};
use tempfile::tempdir;

const REFUSED: &str = "E_UNRELIABLE_COLUMN";

#[test]
fn fail_on_error_changes_only_the_exit_status_for_advisory_failures() {
    let directory = tempdir().unwrap();
    let csv = directory.path().join("input.csv");
    fs::write(&csv, "id,d\na,value\n").unwrap();
    let path = directory.path().join("constraints.json");
    for (severity, advisory_exit, band) in [("warn", 0, "WARN_ONLY"), ("error", 1, "ERROR_PRESENT")]
    {
        fs::write(
            &path,
            json!({
                "version":"verify.constraint.v1", "constraint_set_id":"advisory",
                "bindings":[{"name":"input","kind":"relation","key_fields":["id"]}],
                "rules":[{"id":"r","severity":severity,"portability":"portable","check":{
                    "op":"predicate","binding":"input","expr":{"eq":[d(),"different"]}
                }}]
            })
            .to_string(),
        )
        .unwrap();
        let run = |flags: &[&str]| {
            Command::new(env!("CARGO_BIN_EXE_verify"))
                .arg("run")
                .arg(&path)
                .args([
                    "--bind",
                    &format!("input={}", csv.display()),
                    "--json",
                    "--no-witness",
                ])
                .args(flags)
                .env_remove("VERIFY_REDACTION_KEY")
                .output()
                .unwrap()
        };
        let strict = run(&[]);
        let advisory = run(&["--fail-on", "error"]);
        assert_eq!(
            strict.status.code(),
            Some(1),
            "{}",
            String::from_utf8_lossy(&strict.stdout)
        );
        assert_eq!(advisory.status.code(), Some(advisory_exit));
        assert_eq!(strict.stdout, advisory.stdout);
        let report: Value = serde_json::from_slice(&advisory.stdout).unwrap();
        assert_eq!(report["outcome"], "FAIL");
        assert_eq!(report["policy_signals"]["severity_band"], band);
        assert_eq!(report["results"][0]["status"], "fail");
    }
}

/// `(binding, CSV text)`.
type Tables<'a> = &'a [(&'a str, &'a str)];

fn report_shown(tables: Tables<'_>, rules: &[(&str, Value)], shown: &[&str]) -> Value {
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
        "constraint_set_id": "tests.text_dates", "bindings": bindings, "rules": rules });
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
        .args(["--json", "--no-witness"])
        .args(shown)
        .env_remove("VERIFY_REDACTION_KEY")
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

fn report(tables: Tables<'_>, rules: &[(&str, Value)]) -> Value {
    report_shown(tables, rules, &["--explicit"])
}

fn essence(report: &Value) -> String {
    match report["refusal"]["code"].as_str() {
        Some(code) => code.to_owned(),
        None => report["outcome"].as_str().expect("outcome").to_owned(),
    }
}

fn verdict(tables: Tables<'_>, rule: &(&str, Value)) -> String {
    essence(&report(tables, std::slice::from_ref(rule)))
}

fn assert_all(cases: Vec<(String, String, &str)>) {
    let wrong: Vec<String> = cases
        .iter()
        .filter(|(_, got, want)| got != want)
        .map(|(name, got, want)| format!("{name}: {got}, not {want}"))
        .collect();
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// A one-column file: `id,d`.
fn column(values: &[&str]) -> String {
    let rows: String = values
        .iter()
        .enumerate()
        .map(|(row, value)| {
            if value.contains(',') {
                format!("r{row},\"{value}\"\n")
            } else {
                format!("r{row},{value}\n")
            }
        })
        .collect();
    format!("id,d\n{rows}")
}

fn d() -> Value {
    json!({ "column": "d" })
}

fn pred(expression: Value) -> (&'static str, Value) {
    (
        "portable",
        json!({ "op": "predicate", "binding": "input", "expr": expression }),
    )
}

fn ne(value: &str) -> (&'static str, Value) {
    pred(json!({ "ne": [d(), value] }))
}

fn aggregate(function: &str, operator: &str, value: &str) -> (&'static str, Value) {
    (
        "portable",
        json!({ "op": "aggregate_compare", "binding": "input",
            "aggregate": { function: "d" }, "compare": { operator: value } }),
    )
}

fn unique() -> (&'static str, Value) {
    (
        "portable",
        json!({ "op": "unique", "binding": "input", "columns": ["d"] }),
    )
}

fn not_null() -> (&'static str, Value) {
    (
        "portable",
        json!({ "op": "not_null", "binding": "input", "columns": ["d"] }),
    )
}

fn sql(text: &str) -> (&'static str, Value) {
    (
        "batch_only",
        json!({ "op": "query_zero_rows", "bindings": ["input"], "query": text }),
    )
}

fn none_where(condition: &str) -> (&'static str, Value) {
    sql(&format!(
        "SELECT id AS key__id FROM input WHERE {condition}"
    ))
}

/// The shapes that load as text. Each rule is false of the dates meant, and passed before.
#[test]
fn a_pass_over_date_like_text_refuses_whatever_the_rule() {
    let causes: &[(&str, &[&str])] = &[
        ("one empty cell", &["01/15/2025", ""]),
        ("N/A", &["01/15/2025", "N/A"]),
        ("impossible date", &["01/15/2025", "02/30/2024"]),
        ("timestamps without seconds", &["01/15/2025 10:00"]),
        ("slash timestamps with seconds", &["01/15/2025 10:00:00"]),
        ("AM/PM", &["01/15/2025 2:05 PM"]),
        ("month name", &["Apr 15 2025"]),
        ("day-Mon-year", &["05-Jan-2025"]),
        ("long month name", &["April 15, 2025"]),
        ("zone name", &["01/15/2025 EST"]),
        ("footnote mark", &["01/15/2025*"]),
        ("unpadded year first with an empty cell", &["2024-10-5", ""]),
    ];
    let mut cases = Vec::new();
    for (name, values) in causes {
        let text = column(values);
        let tables: Tables<'_> = &[("input", &text)];
        cases.push((
            format!("{name}: ne"),
            verdict(tables, &ne("2025-01-15")),
            REFUSED,
        ));
        cases.push((
            format!("{name}: a query"),
            verdict(tables, &none_where("d = '2025-01-15'")),
            REFUSED,
        ));
    }
    assert_all(cases);
}

/// Each rule kind that reached a wrong PASS.
#[test]
fn every_rule_kind_that_reads_date_like_text_refuses() {
    let gap = column(&["01/15/2025", ""]);
    let spellings = column(&["01/15/2025", "1/15/2025", ""]);
    let placeholder = column(&["01/15/2025", "N/A"]);
    let us = "id,d\nr0,01/02/2025\nr1,\n";
    let across = (
        "batch_only",
        json!({ "op": "predicate", "binding": "input",
            "expr": { "eq": [{ "column": "d" }, { "binding": "other", "column": "d" }] } }),
    );
    let foreign = (
        "portable",
        json!({ "op": "foreign_key", "binding": "input", "columns": ["d"],
            "ref_binding": "other", "ref_columns": ["d"] }),
    );
    let late = "SELECT id AS key__id FROM input WHERE d > '12/31/2024'";
    let cast = "TRY_CAST(d AS DATE) > DATE '2024-12-31'";
    let one = |text: &str, rule: (&str, Value)| verdict(&[("input", text)], &rule);
    let both = |rule: (&str, Value)| verdict(&[("input", us), ("other", us)], &rule);
    assert_all(vec![
        (
            "predicate <=".into(),
            one(&gap, pred(json!({ "lte": [d(), "12/31/2024"] }))),
            REFUSED,
        ),
        (
            "max".into(),
            one(&gap, aggregate("max", "lte", "12/31/2024")),
            REFUSED,
        ),
        (
            "not in".into(),
            one(
                &gap,
                pred(json!({ "not": { "in": [d(), ["2025-01-15"]] } })),
            ),
            REFUSED,
        ),
        ("unique".into(), one(&spellings, unique()), REFUSED),
        (
            "not_null over N/A".into(),
            one(&placeholder, not_null()),
            REFUSED,
        ),
        ("eq across files".into(), both(across), REFUSED),
        ("foreign_key".into(), both(foreign), REFUSED),
        ("query comparing text".into(), one(&gap, sql(late)), REFUSED),
        ("query casting".into(), one(&gap, none_where(cast)), REFUSED),
    ]);
}

/// One fixed-width year-first shape in every non-empty cell: text order is date order, and an
/// optional date column must not be refused.
#[test]
fn a_fixed_width_year_first_column_is_exempt() {
    let shapes: &[(&str, &str, &str, &str)] = &[
        // (name, earlier, later, a cutoff after both in the same shape)
        ("YYYY-MM-DD", "2024-03-13", "2025-01-15", "2030-01-01"),
        ("YYYY/MM/DD", "2024/03/13", "2025/01/15", "2030/01/01"),
        ("YYYYMMDD", "20240313", "20250115", "20300101"),
        ("YYYY-MM", "2024-03", "2025-01", "2030-01"),
        (
            "to the minute",
            "2024-03-13 11:00",
            "2025-01-15 10:00",
            "2030-01-01 00:00",
        ),
        (
            "to the second",
            "2024-03-13 11:00:00",
            "2025-01-15 10:00:00",
            "2030-01-01 00:00:00",
        ),
        (
            "T and Z",
            "2024-03-13T11:00:00Z",
            "2025-01-15T10:00:00Z",
            "2030-01-01T00:00:00Z",
        ),
    ];
    let mut cases = Vec::new();
    for (name, earlier, later, cutoff) in shapes {
        let text = column(&[earlier, later, ""]);
        let tables: Tables<'_> = &[("input", &text)];
        for (kind, rule) in [
            ("ordering", pred(json!({ "lte": [d(), cutoff] }))),
            ("max", aggregate("max", "lte", cutoff)),
            ("unique", unique()),
            ("a query", none_where("d = 'never'")),
        ] {
            cases.push((format!("{name}: {kind}"), verdict(tables, &rule), "PASS"));
        }
    }
    assert_all(cases);
}

/// What looks close to the exempt shape and is not: text order may differ from date order.
#[test]
fn near_year_first_columns_are_not_exempt() {
    let columns: &[(&str, &[&str])] = &[
        ("unpadded", &["2024-10-5", "2024-9-15", ""]),
        ("two widths", &["2024-03-13", "2025-01-15 10:00", ""]),
        ("two separators", &["2024-03-13", "2025/01/15", ""]),
        ("day before month", &["2025-31-01", "2024-13-03", ""]),
        (
            "offsets",
            &["2025-01-15T10:00:00+01:00", "2025-01-15T09:30:00-05:00", ""],
        ),
        ("a placeholder", &["2024-03-13", "TBD", ""]),
        ("leading space", &[" 2025-01-15", "2024-03-13", ""]),
    ];
    let cases = columns
        .iter()
        .map(|(name, values)| {
            let text = column(values);
            (
                (*name).to_owned(),
                verdict(&[("input", &text)], &none_where("d = 'never'")),
                REFUSED,
            )
        })
        .collect();
    assert_all(cases);
}

/// H: ordering any other text column is refused, whether or not it looks like dates.
#[test]
fn ordering_a_text_column_refuses() {
    let codes = "id,d,e\nr0,A010,A9\nr1,A011,A9\n";
    let tables: Tables<'_> = &[("input", codes)];
    let rules = [
        ("lt", pred(json!({ "lt": [d(), "A9"] }))),
        ("lte", pred(json!({ "lte": [d(), "A9"] }))),
        ("gt", pred(json!({ "gt": [d(), "A0"] }))),
        ("gte", pred(json!({ "gte": [d(), "A0"] }))),
        ("under not", pred(json!({ "not": { "gt": [d(), "A9"] } }))),
        (
            "column to column",
            pred(json!({ "lt": [d(), { "column": "e" }] })),
        ),
        ("literal first", pred(json!({ "gte": ["A9", d()] }))),
        (
            "inside and",
            pred(json!({ "and": [{ "ne": [d(), "x"] }, { "lt": [d(), "A9"] }] })),
        ),
        ("min", aggregate("min", "gte", "A0")),
        ("max", aggregate("max", "lte", "A9")),
    ];
    let mut cases: Vec<(String, String, &str)> = rules
        .iter()
        .map(|(name, rule)| ((*name).to_owned(), verdict(tables, rule), REFUSED))
        .collect();
    // A number column with one empty cell is text too: "9" sorts after "100".
    let numbers = column(&["9", "10", ""]);
    cases.push((
        "numbers held as text".into(),
        verdict(&[("input", &numbers)], &pred(json!({ "lte": [d(), "99"] }))),
        REFUSED,
    ));
    let said = report(tables, &[aggregate("max", "lte", "A9")]);
    cases.push((
        "reason".into(),
        said["refusal"]["detail"]["columns"][0]["reason"]
            .as_str()
            .unwrap_or("none")
            .to_owned(),
        "text_order",
    ));
    assert_all(cases);
}

/// H reaches only ordering: other rules over text that is not dates keep their verdicts, and
/// so does ordering a column the reader typed.
#[test]
fn what_does_not_order_text_still_passes() {
    let codes = "id,d,n\nr0,A010,5\nr1,A011,6\n";
    let tables: Tables<'_> = &[("input", codes)];
    let rules = [
        ("eq", pred(json!({ "ne": [d(), "B"] }))),
        ("in", pred(json!({ "in": [d(), ["A010", "A011"]] }))),
        ("unique", unique()),
        ("not_null", not_null()),
        ("a query, even one that orders", none_where("d > 'B'")),
        (
            "ordering a number column",
            pred(json!({ "gt": [{ "column": "n" }, 1] })),
        ),
        (
            "row_count",
            (
                "portable",
                json!({ "op": "row_count", "binding": "input", "compare": { "eq": 2 } }),
            ),
        ),
    ];
    assert_all(
        rules
            .iter()
            .map(|(name, rule)| ((*name).to_owned(), verdict(tables, rule), "PASS"))
            .collect(),
    );
}

#[test]
fn failures_and_other_refusals_stand() {
    let gap = column(&["01/15/2025", ""]);
    let tables: Tables<'_> = &[("input", &gap)];
    let reads = none_where("d = 'never'");
    let fails = none_where("d = '01/15/2025'");
    assert_all(vec![
        ("a failing query".into(), verdict(tables, &fails), "FAIL"),
        (
            "a refusal".into(),
            verdict(tables, &none_where("d > DATE '2024-12-31'")),
            "E_SQL_ERROR",
        ),
        (
            "a failing rule beside one that would be refused".into(),
            essence(&report(tables, &[reads, fails.clone()])),
            "FAIL",
        ),
    ]);
}

/// The message names each column once, says why and what to do, and shows no cell.
#[test]
fn the_refusal_says_why_and_what_to_do_without_showing_cells() {
    let text = "id,when,code\nr0,01/15/2025,Z77\nr1,,Z78\n";
    let rules = [
        pred(json!({ "ne": [{ "column": "when" }, "x"] })),
        pred(json!({ "lt": [{ "column": "code" }, "ZZ"] })),
    ];
    let said = report_shown(&[("input", text)], &rules, &[]);
    assert_eq!(said["refusal"]["code"], REFUSED, "{said}");
    let message = said["refusal"]["message"].as_str().expect("a message");
    for part in [
        "column input.when is held as text and has values that look like dates",
        "write every date as YYYY-MM-DD",
        "leave a missing one empty",
        "column input.code is held as text, so ordering it compares characters",
    ] {
        assert!(message.contains(part), "missing {part:?} in {message}");
    }
    for cell in ["01/15/2025", "Z77", "Z78"] {
        assert!(!said.to_string().contains(cell), "{cell} shown: {said}");
    }
    let reasons: Vec<(&str, &str)> = said["refusal"]["detail"]["columns"]
        .as_array()
        .expect("columns")
        .iter()
        .map(|entry| {
            (
                entry["column"].as_str().expect("column"),
                entry["reason"].as_str().expect("reason"),
            )
        })
        .collect();
    assert_eq!(
        reasons,
        [("when", "text_date"), ("code", "text_order")],
        "{said}"
    );
}

/// The advice in the message leads to a PASS, and the same advice finds a late date.
#[test]
fn what_the_message_says_to_do_works() {
    let before = column(&["01/15/2025", ""]);
    let after = column(&["2025-01-15", ""]);
    let rule = pred(json!({ "lte": [d(), "2025-12-31"] }));
    let strict = pred(json!({ "lte": [d(), "2024-12-31"] }));
    assert_all(vec![
        (
            "as written".into(),
            verdict(&[("input", &before)], &rule),
            REFUSED,
        ),
        (
            "rewritten".into(),
            verdict(&[("input", &after)], &rule),
            "PASS",
        ),
        (
            "a late date".into(),
            verdict(&[("input", &after)], &strict),
            "FAIL",
        ),
        // The same advice for times of day, which do not sort as text with AM and PM.
        (
            "AM and PM times".into(),
            verdict(
                &[("input", &column(&["2:05 PM", "9:30 AM", ""]))],
                &unique(),
            ),
            REFUSED,
        ),
        (
            "24-hour times".into(),
            verdict(
                &[("input", &column(&["14:05:00", "09:30:00", ""]))],
                &unique(),
            ),
            "PASS",
        ),
    ]);
}

/// Which text the reader keeps is taken to look like dates. One file with one column per
/// shape; a last row of N/A keeps every column text and none exempt.
#[test]
fn date_shapes_are_recognised_and_other_text_is_not() {
    const DATES: &[&str] = &[
        // numbers
        "01/15/2025",
        "1/5/25",
        "15.01.2025",
        "15.01.25",
        "01-15-2025",
        "2025.1.5",
        "01 / 15 / 2025",
        "01 15 2025",
        "2025-01-15",
        "20250115",
        "20250115103000",
        "2025-01-15T10:00:00Z",
        "20250115T103000Z",
        "01/15/2025 2:05:07 PM EST",
        "01/15/2025 10:00:00 +01:00",
        "01/15/2025*",
        "00/00/0000",
        "99991231",
        // month and year, periods, weeks
        "01/2025",
        "1-2025",
        "2025-01",
        "2025/1",
        "Q1 2025",
        "2025Q1",
        "2025-Q1",
        "Q1-25",
        "1Q25",
        "FY2025",
        "FY 25",
        "H1 2025",
        "2025-W03",
        "2025-W03-3",
        // month names
        "Jan 15 2025",
        "15 Jan 2025",
        "15-Jan-25",
        "15/Jan/2025",
        "Jan-15-2025",
        "2025-Jan-15",
        "15th January 2025",
        "January 15, 2025",
        "Wed Jan 15 2025",
        "Wednesday, January 15, 2025",
        "Jan 2025",
        "January-2025",
        "Jan-25",
        "Jan '25",
        "15 Jan",
        "Jan 15",
        "15JAN2025",
        "2025 January",
        "Sept. 5, 2025",
        "15. Januar 2025",
        "15 janvier 2025",
        "15 février 2025",
        "15 de enero de 2025",
        "15 gennaio 2025",
        "15 maart 2025",
        "15 de janeiro de 2025",
        "3 März 2025",
        // other scripts and leading words
        "2025年1月15日",
        "2025년 1월 15일",
        "as of 01/15/2025",
        "due: 01/15/2025",
        "Date of issue: 15 Jan 2025",
        "(01/15/2025)",
        // found missed on an independent list of shapes
        "2024W101",
        "2024M03",
        "+012024-03-04",
        "03042024",
        "04032024",
        "12:30 PM",
        "12:30:00 PM",
        "12:30:00-05:00",
        "Q1 FY2024",
        "H1 FY2024",
        "Period 03 FY2024",
        "FY2023/24",
        "2024-03-01–2024-03-31",
        "2024-03-04/2024-03-10",
        "04-MAR-2024 12.30.00 -05:00",
    ];
    const OTHERS: &[&str] = &[
        "1.2.3",
        "10.4.1",
        "1-5",
        "1/2",
        "3/4",
        "555-12-1234",
        "800-555-1234",
        "LOAN-2025-01-15",
        "INV-2025-001",
        "2025-001",
        "12.10.2024.7",
        "192.168.10.12",
        "TBD",
        "LN-000001",
        "06825",
        "$1,234.50",
        "paid",
        "May",
        "March",
        "Marketing 2025",
        "Janet 15",
        "Decimal 12",
        "Set 12",
        "Q5 2025",
        "Unit 5",
        "99999999",
        "12345678",
        "2024.05",
        "2024-25",
        "550e8400-e29b-41d4-a716-446655440000",
        "Apt 4B",
        "5 May contain nuts and other listed things",
        "see the note dated 01/15/2025 for the full history",
        // Left out on purpose: they cannot be told from ordinary numbers, codes or
        // citations. Two-digit 24-hour times also sort as text in time order.
        "12:30:00",
        "12:30:00.123",
        "12:34",
        "16:9",
        "1230",
        "123000",
        "040324",
        "2024-064",
        "2024064",
        "2024.03",
    ];
    let shapes: Vec<&str> = DATES.iter().chain(OTHERS).copied().collect();
    let quote = |value: &str| format!("\"{}\"", value.replace('"', "\"\""));
    let header: Vec<String> = (0..shapes.len()).map(|n| format!("c{n}")).collect();
    let first: Vec<String> = shapes.iter().map(|value| quote(value)).collect();
    let last = vec!["N/A"; shapes.len()];
    let text = format!(
        "id,{}\nr0,{}\nr1,{}\n",
        header.join(","),
        first.join(","),
        last.join(",")
    );
    let reads_all = (
        "portable",
        json!({ "op": "not_null", "binding": "input", "columns": header }),
    );
    let said = report(&[("input", &text)], &[reads_all]);
    let flagged: Vec<&str> = said["refusal"]["detail"]["columns"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .filter_map(|entry| entry["column"].as_str())
                .collect()
        })
        .unwrap_or_default();
    let wrong: Vec<String> = shapes
        .iter()
        .enumerate()
        .filter_map(|(n, shape)| {
            let found = flagged.contains(&format!("c{n}").as_str());
            let wanted = n < DATES.len();
            (found != wanted).then(|| {
                format!(
                    "{shape:?}: {}",
                    if wanted { "missed" } else { "wrongly taken" }
                )
            })
        })
        .collect();
    assert!(
        wrong.is_empty(),
        "{} wrong of {} shapes:\n{}",
        wrong.len(),
        shapes.len(),
        wrong.join("\n")
    );
}

// The year-first exemption holds for ordering only against the same shape: text order is date
// order between two values written alike, and says nothing about a value written otherwise.

/// ISO dates and one empty cell: an exempt column. It holds 15 January 2025.
const ISO_GAP: &str = "id,d\nr0,2025-01-15\nr1,\n";

fn ordered(operator: &str, left: Value, right: Value) -> (&'static str, Value) {
    pred(json!({ operator: [left, right] }))
}

#[test]
fn an_exempt_column_ordered_against_another_shape_refuses() {
    let months = column(&["2024-03", "2025-06"]);
    let mut cases = Vec::new();
    for written in ["31/12/2024", "Dec 31 2024"] {
        for (kind, rule) in [
            ("predicate", ordered("lte", d(), json!(written))),
            ("max", aggregate("max", "lte", written)),
        ] {
            cases.push((
                format!("ISO {kind} <= {written}"),
                verdict(&[("input", ISO_GAP)], &rule),
                REFUSED,
            ));
        }
    }
    for (kind, rule) in [
        ("predicate", ordered("gte", d(), json!("01/2025"))),
        ("min", aggregate("min", "gte", "01/2025")),
    ] {
        cases.push((
            format!("YYYY-MM {kind} >= 01/2025"),
            verdict(&[("input", &months)], &rule),
            REFUSED,
        ));
    }
    // Every other spelling, close ones too. Each of these passed.
    for (name, rule) in [
        ("slashes", ordered("lte", d(), json!("2030/01/01"))),
        ("a word", ordered("lt", d(), json!("a"))),
        (
            "to the minute",
            ordered("lte", d(), json!("2030-01-01 00:00")),
        ),
        ("unpadded", ordered("lte", d(), json!("2030-1-1"))),
        (
            "month out of range",
            ordered("lte", d(), json!("2030-13-01")),
        ),
        ("trailing space", ordered("lte", d(), json!("2030-01-01 "))),
        ("empty string", ordered("gte", d(), json!(""))),
        ("literal first", ordered("gte", json!("31/12/2024"), d())),
        (
            "under not",
            pred(json!({ "not": { "gt": [d(), "31/12/2024"] } })),
        ),
        (
            "beside a same-shape bound",
            pred(json!({ "and": [{ "lte": [d(), "2030-01-01"] },
                { "lte": [d(), "31/12/2024"] }] })),
        ),
        // max compares one value of the column, whatever the operator.
        ("max ne", aggregate("max", "ne", "01/15/2025")),
        ("max gt", aggregate("max", "gt", "1 January 2020")),
        (
            "max with one bound of another shape",
            (
                "portable",
                json!({ "op": "aggregate_compare", "binding": "input",
                    "aggregate": { "max": "d" },
                    "compare": { "gte": "2020-01-01", "lte": "31/12/2024" } }),
            ),
        ),
    ] {
        cases.push((name.into(), verdict(&[("input", ISO_GAP)], &rule), REFUSED));
    }
    assert_all(cases);
}

#[test]
fn an_exempt_column_ordered_against_its_own_shape_keeps_its_verdict() {
    let one = |rule: (&str, Value)| verdict(&[("input", ISO_GAP)], &rule);
    let mut cases = Vec::new();
    for (name, rule, expected) in [
        (
            "<= a later day",
            ordered("lte", d(), json!("2030-01-01")),
            "PASS",
        ),
        (
            "<= an earlier day",
            ordered("lte", d(), json!("2024-12-31")),
            "FAIL",
        ),
        (
            "< a later day",
            ordered("lt", d(), json!("2030-01-01")),
            "PASS",
        ),
        (
            "literal first",
            ordered("gte", json!("2030-01-01"), d()),
            "PASS",
        ),
        ("itself", ordered("lte", d(), d()), "PASS"),
        (
            "max <=, later",
            aggregate("max", "lte", "2030-01-01"),
            "PASS",
        ),
        (
            "max <=, earlier",
            aggregate("max", "lte", "2024-12-31"),
            "FAIL",
        ),
        ("max ne", aggregate("max", "ne", "2024-01-01"), "PASS"),
        ("max eq", aggregate("max", "eq", "2025-01-15"), "PASS"),
        // A mismatched comparison that already fails stays a failure.
        (
            "fails, other shape",
            ordered("gte", d(), json!("31/12/2024")),
            "FAIL",
        ),
        (
            "max fails, other shape",
            aggregate("max", "eq", "15/01/2025"),
            "FAIL",
        ),
        // Number and other literals were already refused, and still are.
        ("a number", ordered("lte", d(), json!(2030)), "E_BAD_EXPR"),
        ("null", ordered("lte", d(), Value::Null), "E_BAD_EXPR"),
        (
            "max against a number",
            (
                "portable",
                json!({ "op": "aggregate_compare", "binding": "input",
                    "aggregate": { "max": "d" }, "compare": { "lte": 2030 } }),
            ),
            "E_BAD_CONSTRAINTS",
        ),
        // Rules that put nothing in order are not touched.
        ("ne another spelling", ne("01/15/2025"), "PASS"),
        ("a query", none_where("d = '01/15/2025'"), "PASS"),
    ] {
        cases.push((name.into(), one(rule), expected));
    }
    let compact = column(&["20250115", ""]);
    cases.push((
        "YYYYMMDD against a number".into(),
        verdict(
            &[("input", &compact)],
            &ordered("lte", d(), json!(20_300_101)),
        ),
        "E_BAD_EXPR",
    ));
    assert_all(cases);
}

#[test]
fn column_to_column_ordering_needs_one_shape() {
    let two = |left: [&str; 2], right: [&str; 2]| {
        format!(
            "id,d,e\nr0,{},{}\nr1,{},{}\n",
            left[0], right[0], left[1], right[1]
        )
    };
    let e = || json!({ "column": "e" });
    let own = |text: &str| verdict(&[("input", text)], &ordered("lte", d(), e()));
    let same = two(["2024-01-01", ""], ["2025-01-01", ""]);
    let backwards = two(["2025-01-01", ""], ["2024-01-01", ""]);
    let slashes = two(["2024-01-01", ""], ["2025/01/01", ""]);
    let months = two(["2025-01-15", ""], ["2025-02", ""]);
    let day_first = two(["2025-01-15", ""], ["31/12/2024", ""]);

    let across = |left: &str, right: &str| {
        verdict(
            &[("input", left), ("other", right)],
            &(
                "batch_only",
                json!({ "op": "predicate", "binding": "input", "expr":
                    { "lte": [d(), { "binding": "other", "column": "d" }] } }),
            ),
        )
    };
    let early = column(&["2024-01-01", ""]);
    let late = column(&["2025-01-01", ""]);
    let month = column(&["2025-02", ""]);
    let slash = column(&["2025/01/01", ""]);

    let said = report(&[("input", &slashes)], &[ordered("lte", d(), e())]);
    let named: Vec<String> = said["refusal"]["detail"]["columns"]
        .as_array()
        .map(|entries| {
            entries
                .iter()
                .map(|entry| format!("{} {}", entry["column"], entry["reason"]))
                .collect()
        })
        .unwrap_or_default();

    assert_all(vec![
        ("one shape".into(), own(&same), "PASS"),
        ("one shape, false".into(), own(&backwards), "FAIL"),
        ("two separators".into(), own(&slashes), REFUSED),
        ("day against month".into(), own(&months), REFUSED),
        ("day first".into(), own(&day_first), REFUSED),
        ("files, one shape".into(), across(&early, &late), "PASS"),
        (
            "files, one shape, false".into(),
            across(&late, &early),
            "FAIL",
        ),
        ("files, separators".into(), across(&early, &slash), REFUSED),
        (
            "files, day against month".into(),
            across(&early, &month),
            REFUSED,
        ),
        (
            "both columns are named".into(),
            named.join("; "),
            r#""d" "text_order"; "e" "text_order""#,
        ),
    ]);
}

/// The advice fits a column that is already in a year-first shape.
#[test]
fn the_refusal_says_to_write_the_other_side_in_the_same_shape() {
    let rule = ordered("lte", d(), json!("31/12/2024"));
    let said = report_shown(&[("input", ISO_GAP)], &[rule], &[]);
    let message = said["refusal"]["message"].as_str().unwrap_or("none");
    assert!(
        message.contains("write what it is compared with in the same shape"),
        "{message}"
    );
    for cell in ["2025-01-15", "31/12/2024"] {
        assert!(!said.to_string().contains(cell), "{cell} shown: {said}");
    }
}
