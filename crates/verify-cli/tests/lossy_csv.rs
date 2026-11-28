//! bd-qgt: a PASS that depends on a CSV column whose typed values cannot be relied on becomes
//! an `E_UNRELIABLE_COLUMN` refusal. FAILs and other refusals are never changed.

use std::{fs, process::Command};

use serde_json::{Value, json};
use tempfile::tempdir;

/// `(binding, CSV text)`.
type Tables<'a> = &'a [(&'a str, &'a str)];

fn report(tables: Tables<'_>, rules: &[(&str, Value)]) -> Value {
    report_shown(tables, rules, &["--explicit"])
}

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
        .args(["--json", "--no-witness"])
        .args(shown)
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

const REFUSED: &str = "E_UNRELIABLE_COLUMN";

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

/// One column `d` with these values.
fn column(values: &[&str]) -> String {
    let rows: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(row, value)| format!("r{row},{value}"))
        .collect();
    format!("id,d\n{}\n", rows.join("\n"))
}

/// The verdict of a rule that reads `d` and holds of any file without blanks.
fn reading_d(values: &[&str]) -> String {
    let text = column(values);
    verdict(
        &[("input", text.as_str())],
        "portable",
        json!({ "op": "not_null", "binding": "input", "columns": ["d"] }),
    )
}

fn each(cases: &[(&'static str, &[&str])], want: &'static str) {
    assert_all(
        cases
            .iter()
            .map(|(name, values)| (*name, reading_d(values), want))
            .collect(),
    );
}

/// A column whose own values force one reading, which released holds, is not refused.
#[test]
fn a_date_column_with_one_possible_reading_passes() {
    each(
        &[
            ("month first, forced", &["10/15/2024", "11/20/2024"]),
            ("day first, forced", &["13/01/2024", "02/03/2024"]),
            (
                "one value forces it",
                &["01/02/2024", "03/04/2024", "01/13/2024"],
            ),
            ("29 February forces it", &["02/29/2024", "01/05/2024"]),
            ("day equals month", &["01/01/2024", "05/05/2024"]),
            ("dots", &["13.01.2024", "01.02.2024"]),
            (
                "twelve-hour timestamps",
                &["10/15/2024 02:05:00 PM", "11/20/2024 03:00:00 AM"],
            ),
            ("two-digit year", &["01/15/24", "12/31/24"]),
        ],
        "PASS",
    );
}

/// A column that can be read two ways, or in no way this rule knows, is refused.
#[test]
fn an_ambiguous_date_column_refuses() {
    each(
        &[
            ("every value twelve or less", &["01/02/2024", "03/04/2024"]),
            ("dashes", &["01-02-2024", "03-04-2024"]),
            (
                "twelve-hour timestamps",
                &["10/01/2024 02:05:00 PM", "11/01/2024 03:00:00 AM"],
            ),
            ("two-digit year read as year first", &["05/01/24"]),
            (
                "two-digit day first, also a year first",
                &["15/03/24", "20/04/24"],
            ),
            ("infinity among dates", &["01/13/2024", "infinity"]),
            ("epoch among dates", &["01/13/2024", "epoch"]),
        ],
        REFUSED,
    );
}

/// A column is judged by its own values, not by what another column of its file forces.
#[test]
fn another_column_does_not_settle_an_ambiguous_one() {
    let text = "id,a,b\nr0,01/02/2024,13/01/2024\nr1,03/04/2024,14/02/2024\n";
    let reading = |name: &str| {
        verdict(
            &[("input", text)],
            "portable",
            json!({ "op": "not_null", "binding": "input", "columns": [name] }),
        )
    };
    assert_all(vec![
        ("the ambiguous column", reading("a"), REFUSED),
        ("the forced column", reading("b"), "PASS"),
    ]);
}

/// Read by a query, which released answers even over NaN: a portable rule over NaN or
/// Infinity already refuses, and a refusal is left as it is.
#[test]
fn numbers_that_lose_information_still_refuse() {
    let reading = |values: &[&str]| {
        let text = column(values);
        verdict(
            &[("input", text.as_str())],
            "batch_only",
            query(
                &["input"],
                "SELECT id AS key__id FROM input WHERE d IS NULL",
            ),
        )
    };
    let cases: [(&str, &[&str]); 5] = [
        ("20-digit id", &["12345678901234567890"]),
        ("20-decimal rate", &["0.05123456789012345678"]),
        ("NaN", &["1.5", "NaN"]),
        ("Infinity", &["1.5", "Infinity"]),
        ("a fraction past microseconds", &["10:00:00.1234567"]),
    ];
    assert_all(
        cases
            .iter()
            .map(|(name, values)| (*name, reading(values), REFUSED))
            .collect(),
    );
}

/// Nothing is carried from one file to another: each reads by its own values.
#[test]
fn two_files_are_judged_one_at_a_time() {
    let compare = |current: &[&str], prior: &[&str], operator: &str| {
        let (current, prior) = (column(current), column(prior));
        let mut expression = serde_json::Map::new();
        expression.insert(
            operator.to_owned(),
            json!([{ "column": "d" }, { "binding": "prior", "column": "d" }]),
        );
        verdict(
            &[("input", current.as_str()), ("prior", prior.as_str())],
            "batch_only",
            row("input", Value::Object(expression)),
        )
    };
    assert_all(vec![
        (
            "one day written in two orders",
            compare(&["13/01/2024"], &["01/13/2024"], "eq"),
            "PASS",
        ),
        // Each order is forced, so the same text in the first row is two days.
        (
            "one text, two orders",
            compare(
                &["01/02/2024", "13/01/2024"],
                &["01/02/2024", "01/13/2024"],
                "eq",
            ),
            "FAIL",
        ),
        (
            "one side ambiguous",
            compare(&["13/02/2024"], &["01/02/2024"], "gte"),
            REFUSED,
        ),
    ]);
}

#[test]
fn a_column_no_order_reads_keeps_the_released_refusal() {
    assert_all(vec![(
        "two orders in one column",
        reading_d(&["13/01/2024", "01/13/2024"]),
        "E_IO",
    )]);
}

/// Known limits: text alone cannot show these, so they pass although they may be misread.
#[test]
fn what_one_column_cannot_show_still_passes() {
    each(
        &[
            // A column that really mixes orders, with one value only month-first can read.
            ("mixed orders", &["03/04/2024", "01/13/2024"]),
            // The century is not written: 69 is read as 1969.
            ("century", &["06/30/69", "01/15/24"]),
        ],
        "PASS",
    );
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

/// A query over the whole of one file, which names no column.
fn any_query() -> Value {
    query(&["input"], "SELECT 1 AS key__id FROM input WHERE false")
}

/// For each reason: the code in the detail, and words the message must use to say why and
/// what to do.
#[test]
fn the_refusal_names_the_column_why_and_what_to_do() {
    let cases: [(&str, &[&str], &str, &str, &str); 5] = [
        (
            "two possible days",
            &["01/02/2024"],
            "ambiguous_date",
            "can be read as more than one day",
            "write dates as YYYY-MM-DD",
        ),
        (
            "no order",
            &["01/13/2024", "infinity"],
            "unreadable_date",
            "no one order of day, month and year reads",
            "write every date as YYYY-MM-DD",
        ),
        (
            "not finite",
            &["1.5", "NaN"],
            "non_finite_number",
            "holds NaN or Infinity",
            "put numbers there or remove those rows",
        ),
        (
            "too many digits",
            &["12345678901234567890"],
            "inexact_number",
            "more digits than can be kept exactly",
            "at most 15 significant digits; make a long identifier text",
        ),
        (
            "too fine a time",
            &["10:00:00.1234567"],
            "fine_time",
            "finer than a microsecond",
            "at most six digits after the seconds",
        ),
    ];
    let mut wrong = Vec::new();
    for (name, values, reason, why, fix) in cases {
        let text = column(values);
        let tables: Tables<'_> = &[("input", text.as_str())];
        let rules = [("batch_only", any_query())];
        let refused = report(tables, &rules);
        let message = refused["refusal"]["message"].as_str().unwrap_or_default();
        for words in ["input.d", why, fix] {
            if !message.contains(words) {
                wrong.push(format!("{name}: message lacks {words:?}: {message:?}"));
            }
        }
        let listed = &refused["refusal"]["detail"]["columns"];
        let expected =
            json!([{ "rule_id": "R0", "binding": "input", "column": "d", "reason": reason }]);
        if *listed != expected {
            wrong.push(format!("{name}: detail {listed}"));
        }
        let step = refused["refusal"]["next_step"].as_str().unwrap_or_default();
        if !step.contains("the message says how") {
            wrong.push(format!("{name}: next_step {step:?}"));
        }
        // The default output withholds cell values; none of this is one.
        let redacted = report_shown(tables, &rules, &[]);
        if redacted["refusal"] != refused["refusal"] {
            wrong.push(format!("{name}: redacted {}", redacted["refusal"]));
        }
        let shown = redacted.to_string();
        // "NaN" and "infinity" are the message's own words.
        let own_words = ["NaN", "infinity"];
        if values
            .iter()
            .any(|value| !own_words.contains(value) && shown.contains(value))
        {
            wrong.push(format!("{name}: a cell value is in the redacted report"));
        }
    }
    assert!(wrong.is_empty(), "{}", wrong.join("\n"));
}

/// Every column is named once, with its own reason, however many rules read it.
#[test]
fn the_message_names_every_column_once() {
    let text = "id,d,n\nr0,01/02/2024,12345678901234567890\n";
    let rules = [("batch_only", any_query()), ("batch_only", any_query())];
    let refused = report(&[("input", text)], &rules);
    let message = refused["refusal"]["message"].as_str().unwrap_or_default();
    assert_eq!(message.matches("input.d").count(), 1, "{message}");
    assert_eq!(message.matches("input.n").count(), 1, "{message}");
    assert_eq!(
        refused["refusal"]["detail"]["columns"]
            .as_array()
            .map(Vec::len),
        Some(4),
        "each rule's reading is listed: {refused}"
    );
}

/// What the messages tell a user to do lets the PASS stand. Quoting a number and leaving a
/// cell empty are not among them: the first changes nothing, the second turns the whole
/// column into text.
#[test]
fn what_the_message_says_to_do_works() {
    let typed = |values: &[&str], kind: &str| {
        let text = column(values);
        verdict(
            &[("input", text.as_str())],
            "batch_only",
            query(
                &["input"],
                &format!("SELECT id AS key__id FROM input WHERE typeof(d) <> '{kind}'"),
            ),
        )
    };
    assert_all(vec![
        ("ISO dates", typed(&["2024-01-02"], "DATE"), "PASS"),
        ("no NaN row", typed(&["1.5", "2.5"], "DOUBLE"), "PASS"),
        (
            "15 significant digits",
            typed(&["0.0512345678901235"], "DOUBLE"),
            "PASS",
        ),
        (
            "an identifier as text",
            typed(&["ID-12345678901234567890"], "VARCHAR"),
            "PASS",
        ),
        (
            "six time digits",
            typed(&["10:00:00.123456"], "TIME"),
            "PASS",
        ),
    ]);
}

/// Without a header row the file's text cannot be lined up with the typed reading, so no
/// number or date column of it is trusted; the header the message asks for is enough.
#[test]
fn a_file_without_a_header_row_is_not_checked_and_refuses() {
    let rows = "1,2.5,01/15/2024\n2,3.5,01/16/2024\n";
    let headed = format!("id,a,b\n{rows}");
    let judge = |text: &str| report(&[("input", text)], &[("batch_only", any_query())]);
    let without = judge(rows);
    assert_eq!(without["refusal"]["code"], REFUSED, "{without}");
    assert_eq!(
        without["refusal"]["detail"]["columns"][0]["reason"], "unchecked_column",
        "{without}"
    );
    assert_eq!(essence(&judge(&headed)), "PASS");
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
