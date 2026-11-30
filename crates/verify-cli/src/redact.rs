//! Default redaction of failing-row output (zero-retention safe by default).
//!
//! Without `--explicit`, a report never carries raw cell or key values from the bound
//! inputs. Rule ids, severities, counts, binding names, column names and the shape of
//! every entry are kept; each key value and cell value is replaced by a marker.
//!
//! Two marker modes:
//!
//! - **Ordinal refs (default).** `redacted:ref:k1`, `k2`, ... for key values and
//!   `redacted:ref:v1`, `v2`, ... for cell values, numbered in order of first appearance
//!   over the entries that are actually emitted. Keys and cells are separate namespaces, so a
//!   key and a cell holding equal bytes do not share a ref. No hash of any value is
//!   computed, so nothing here can be guessed from a dictionary. A ref reveals only the
//!   equality pattern inside this one output and the number of distinct values, never the
//!   content. Refs are not comparable across runs on different inputs or different sampling.
//!   Output is byte-identical when the same input is run again with the same flags.
//! - **Keyed markers (opt-in).** When `VERIFY_REDACTION_KEY` holds a key of at least 16
//!   bytes, each value becomes `redacted:hmac-sha256:<32 hex>`: HMAC-SHA256 over the
//!   canonical JSON of the value, truncated to 128 bits. Stable across runs and inputs for the
//!   key holder, unguessable without the key. An empty or short key is refused
//!   (`E_REDACTION_KEY`), never silently downgraded to ordinal refs.
//!
//! Hashes of content are handled apart, by [`redact_hashes`]: default output leaves them out,
//! or shows them as keyed markers. No ordinal ref stands in for a hash.
//!
//! What this is NOT: column names, binding names, rule ids, the rule's own SQL or
//! predicate text, file paths and counts are not redacted. Equality of values inside one
//! output is visible in both modes, and across outputs in keyed mode.
//!
//! The key rule, the keyed HMAC and the ref numbering come from `cmdrvl_core::redact`
//! (the raw-bytes keyed marker; [`Namespace::ROW`] for keys, [`Namespace::VALUE`] for cells). What
//! stays here: reading `VERIFY_REDACTION_KEY` (no other variable is read), the bytes that
//! are marked (`canonical`, below: serde_json's own text, NOT a core serializer, which would
//! reorder object members and change markers) and the `E_REDACTION_KEY` refusal.

use std::ffi::OsString;

use cmdrvl_core::redact::{self, Namespace};
pub use cmdrvl_core::redact::{KeyError, MIN_KEY_BYTES};
use serde_json::Value;
use verify_core::{
    refusal::{Refusal, RefusalCode},
    report::VerifyReport,
};

pub const ENV_KEY: &str = "VERIFY_REDACTION_KEY";
const REDACTED_TEXT: &str =
    "details withheld by default redaction; pass --explicit to include them";

/// An operator-held redaction key. `Debug` never prints the bytes.
#[derive(Clone)]
pub struct RedactionKey(redact::RedactionKey);

impl std::fmt::Debug for RedactionKey {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&self.0, formatter)
    }
}

impl RedactionKey {
    /// `None` when the variable is unset (ordinal refs). Set-but-empty and too-short values are
    /// errors, so a misconfigured key cannot quietly fall back.
    pub fn from_env_value(value: Option<OsString>) -> Result<Option<Self>, KeyError> {
        let Some(value) = value else {
            return Ok(None);
        };
        #[cfg(unix)]
        let bytes = std::os::unix::ffi::OsStringExt::into_vec(value);
        #[cfg(not(unix))]
        let bytes = value.to_string_lossy().into_owned().into_bytes();
        redact::RedactionKey::new(bytes).map(|key| Some(Self(key)))
    }

    pub fn from_env() -> Result<Option<Self>, KeyError> {
        Self::from_env_value(std::env::var_os(ENV_KEY))
    }

    /// `redacted:hmac-sha256:<32 hex>` over the canonical JSON of `value`.
    pub fn marker(&self, value: &Value) -> String {
        self.0.marker_raw(canonical(value).as_bytes())
    }
}

fn canonical(value: &Value) -> String {
    serde_json::to_string(value).expect("a JSON value serializes")
}

/// Marks for one report: keyed markers when there is a key, ordinal refs otherwise.
struct Marker<'a> {
    key: Option<&'a RedactionKey>,
    ordinals: redact::Marker<'static>,
}

impl<'a> Marker<'a> {
    fn new(key: Option<&'a RedactionKey>) -> Self {
        Self {
            key,
            ordinals: redact::Marker::ordinal(),
        }
    }

    fn mark(&mut self, namespace: Namespace, value: &Value) -> Value {
        Value::String(match self.key {
            Some(key) => key.marker(value),
            None => self.ordinals.mark(namespace, canonical(value).as_bytes()),
        })
    }
}

/// Redact a report in place.
///
/// `emitted_per_rule` is how many affected entries per rule the output will actually print
/// (`Some(n)` for human output under `--sample-affected n`, `None` when every entry is
/// printed). Ordinals are numbered over the emitted entries first, so an unprinted row can
/// never shift or reveal anything about a printed ref; entries that are never printed are
/// numbered afterwards.
pub fn redact_report(
    report: &mut VerifyReport,
    key: Option<&RedactionKey>,
    emitted_per_rule: Option<usize>,
) {
    let mut marker = Marker::new(key);
    for pass_emitted in [true, false] {
        for result in &mut report.results {
            let split =
                emitted_per_rule.map_or(result.affected.len(), |n| n.min(result.affected.len()));
            let range = if pass_emitted {
                0..split
            } else {
                split..result.affected.len()
            };
            for entry in &mut result.affected[range] {
                if let Some(entry_key) = entry.key.as_mut() {
                    for value in entry_key.values_mut() {
                        *value = marker.mark(Namespace::ROW, value);
                    }
                }
                if let Some(value) = entry.value.as_mut() {
                    *value = marker.mark(Namespace::VALUE, value);
                }
            }
        }
    }
    if let Some(refusal) = report.refusal.as_mut() {
        redact_key_objects(&mut refusal.detail, &mut marker);
        // DuckDB's own error text can quote data (a failed conversion names the
        // offending string). The one SQL_ERROR that carries a `column` field names
        // only a type, so it stays readable. Key tuples in details were marked above.
        let names_column_only = refusal.detail.get("column").is_some_and(Value::is_string);
        if refusal.code == RefusalCode::SqlError && !names_column_only {
            refusal.message = format!("{:?}: {REDACTED_TEXT}", refusal.code);
            if let Value::Object(fields) = &mut refusal.detail {
                for name in ["message", "error"] {
                    if fields.contains_key(name) {
                        fields.insert(name.to_owned(), Value::String(REDACTED_TEXT.to_owned()));
                    }
                }
            }
        }
    }
}

/// What a report's `constraint_hash` is a hash of.
#[derive(Debug, Clone, Copy)]
pub enum ConstraintHash {
    /// The compiled constraints of `run` and the one-step command: kept as it is.
    OfConstraints,
    /// The claims file of `ground`, which states values: a hash of content.
    OfClaims,
}

/// Take every unkeyed hash of content out of a report (bd-zfv). A hash of a bound file, of a
/// locked version or of a claims file can be matched by trying the few values it may hide. With
/// a key each becomes the keyed marker of its text, so equal hashes still compare equal;
/// without one it is left out.
pub fn redact_hashes(
    report: &mut VerifyReport,
    key: Option<&RedactionKey>,
    constraint: ConstraintHash,
) {
    for binding in report.bindings.values_mut() {
        binding.content_hash = binding
            .content_hash
            .take()
            .and_then(|hash| keyed(key, &hash));
    }
    if let ConstraintHash::OfClaims = constraint {
        report.constraint_hash = report
            .constraint_hash
            .take()
            .and_then(|hash| keyed(key, &hash));
    }
    if let Some(refusal) = report.refusal.as_mut()
        && refusal.code == RefusalCode::InputDrift
    {
        redact_drift(refusal, key);
    }
}

fn keyed(key: Option<&RedactionKey>, hash: &str) -> Option<String> {
    key.map(|key| key.marker(&Value::String(hash.to_owned())))
}

/// A drift refusal names the hash the lock expects and the hash observed: `run` in its detail
/// and its message, `ground` in its detail.
fn redact_drift(refusal: &mut Refusal, key: Option<&RedactionKey>) {
    let Value::Object(detail) = &mut refusal.detail else {
        return;
    };
    let mark = |hash: &Value| {
        hash.as_str()
            .and_then(|hash| keyed(key, hash))
            .map(Value::String)
    };
    // Rebuilt rather than edited, so that the remaining fields keep their order.
    *detail = std::mem::take(detail)
        .into_iter()
        .filter_map(|(name, value)| match name.as_str() {
            "expected_hash" | "observed_hash" => mark(&value).map(|marked| (name, marked)),
            "observed_hashes" => key.map(|_| {
                let marked = value.as_array().into_iter().flatten().filter_map(mark);
                (name, Value::Array(marked.collect()))
            }),
            _ => Some((name, value)),
        })
        .collect();
    let Some(binding) = detail.get("binding").and_then(Value::as_str) else {
        return;
    };
    let named = |field: &str| detail.get(field).and_then(Value::as_str);
    refusal.message = match (named("expected_hash"), named("observed_hash")) {
        (Some(expected), Some(observed)) => format!(
            "binding {binding} content hash drifted: expected {expected}, observed {observed}"
        ),
        _ => format!("binding {binding} content hash drifted"),
    };
}

/// What stands in default output for text that may quote a lock file.
const WITHHELD: &str = "details withheld, as they may quote the lock; --explicit shows them";

/// The messages of `serde_json` that are fixed words: they carry no text from the document.
const FIXED_PARSE_MESSAGES: [&str; 23] = [
    "EOF while parsing a list",
    "EOF while parsing an object",
    "EOF while parsing a string",
    "EOF while parsing a value",
    "expected `:`",
    "expected `,` or `]`",
    "expected `,` or `}`",
    "expected ident",
    "expected value",
    "expected `\"`",
    "invalid escape",
    "invalid number",
    "number out of range",
    "invalid unicode code point",
    "control character (\\u0000-\\u001F) found while parsing a string",
    "key must be a string",
    "invalid value: expected key to be a number in quotes",
    "float key must be finite (got NaN or +/-inf)",
    "lone leading surrogate in hex escape",
    "trailing comma",
    "trailing characters",
    "unexpected end of hex escape",
    "recursion limit exceeded",
];

/// The fields of a lock that a "missing field" or "duplicate field" message can name.
const LOCK_FIELDS: [&str; 5] = ["version", "members", "path", "bytes_hash", "content_hash"];

/// What default output prints of the text saying why a lock was refused (bd-4iv). That text
/// can quote the lock, and a lock can record an unkeyed hash of the file being checked.
///
/// This reads wording, so it fails closed: only the shapes below are printed, each as far as
/// it is known to quote no digest, and any other text is withheld whole. A member's path is
/// printed, as it always was.
pub fn lock_error_detail(detail: &str, key: Option<&RedactionKey>) -> String {
    unsupported_digest(detail, key)
        .or_else(|| lock_version(detail))
        .or_else(|| member_message(detail))
        .or_else(|| parse_error(detail))
        .unwrap_or_else(|| WITHHELD.to_owned())
}

/// `run` quoting a recorded digest it cannot use. The whole recorded text goes: it may be
/// anything. If the words around it occur twice, where it ends is unknown.
fn unsupported_digest(detail: &str, key: Option<&RedactionKey>) -> Option<String> {
    const BEFORE: &str = "unsupported hash algorithm";
    const BETWEEN: &str = "' for member ";
    const AFTER: &str = "; expected sha256: or blake3:";
    let body = detail
        .strip_prefix(BEFORE)?
        .strip_prefix(" in '")?
        .strip_suffix(AFTER)?;
    if body.matches(BETWEEN).count() != 1 {
        return None;
    }
    let (recorded, member) = body.split_once(BETWEEN)?;
    let quoted = keyed(key, recorded)
        .map(|marker| format!(" in '{marker}'"))
        .unwrap_or_default();
    Some(format!("{BEFORE}{quoted} for member {member}{AFTER}"))
}

/// An unsupported lock version is quoted only when it reads as a version name.
fn lock_version(detail: &str) -> Option<String> {
    const RUN: &str = "unsupported lock version: expected lock.v0 (or deprecated lock.input.v1)";
    let is_name = |version: &str| {
        ["lock.v", "lock.input.v"].iter().any(|prefix| {
            version.strip_prefix(prefix).is_some_and(|number| {
                (1..=4).contains(&number.len()) && number.bytes().all(|byte| byte.is_ascii_digit())
            })
        })
    };
    if let Some(rest) = detail.strip_prefix(RUN) {
        let version = rest.strip_prefix(", got ")?;
        return Some(if is_name(version) {
            detail.to_owned()
        } else {
            format!("{RUN} ({WITHHELD})")
        });
    }
    let version = detail
        .strip_prefix("unsupported version ")?
        .strip_suffix("; expected lock.v0")?;
    Some(if is_name(version) {
        detail.to_owned()
    } else {
        format!("unsupported version; expected lock.v0 ({WITHHELD})")
    })
}

/// Messages that name a member by its path and quote nothing else.
fn member_message(detail: &str) -> Option<String> {
    let rest = detail.strip_prefix("member ")?;
    [
        " has no bytes_hash",
        " has no content_hash",
        " has unsupported bytes_hash prefix",
        " has malformed digest",
    ]
    .iter()
    .any(|ending| rest.ends_with(ending))
    .then(|| detail.to_owned())
}

/// A `serde_json` error: its line and column stay. Its words stay only when they are fixed;
/// "invalid type" and "invalid value" keep those two words, as the rest quotes the document.
fn parse_error(detail: &str) -> Option<String> {
    let (prefix, error) = match detail.strip_prefix("invalid JSON: ") {
        Some(error) => ("invalid JSON: ", error),
        None => ("", detail),
    };
    let (words, position) = error.rsplit_once(" at line ")?;
    let (line, column) = position.split_once(" column ")?;
    let is_number = |text: &str| !text.is_empty() && text.bytes().all(|byte| byte.is_ascii_digit());
    if !is_number(line) || !is_number(column) {
        return None;
    }
    let names_a_lock_field = ["missing field `", "duplicate field `"]
        .iter()
        .any(|before| {
            words
                .strip_prefix(before)
                .and_then(|rest| rest.strip_suffix('`'))
                .is_some_and(|field| LOCK_FIELDS.contains(&field))
        });
    if FIXED_PARSE_MESSAGES.contains(&words) || names_a_lock_field {
        return Some(detail.to_owned());
    }
    let position = format!("at line {line} column {column}");
    Some(
        match ["invalid type", "invalid value"]
            .into_iter()
            .find(|kind| words.starts_with(&format!("{kind}: ")))
        {
            Some(kind) => format!("{prefix}{kind} {position} ({WITHHELD})"),
            None => format!("{prefix}parse error {position} ({WITHHELD})"),
        },
    )
}

/// Replace every value inside any object stored under a field named `key`.
fn redact_key_objects(value: &mut Value, marker: &mut Marker<'_>) {
    match value {
        Value::Object(fields) => {
            for (name, child) in fields.iter_mut() {
                if name == "key" {
                    match child {
                        Value::Object(inner) => {
                            for leaf in inner.values_mut() {
                                *leaf = marker.mark(Namespace::ROW, leaf);
                            }
                        }
                        Value::Null => {}
                        other => *other = marker.mark(Namespace::ROW, other),
                    }
                } else {
                    redact_key_objects(child, marker);
                }
            }
        }
        Value::Array(items) => {
            for item in items {
                redact_key_objects(item, marker);
            }
        }
        _ => {}
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use cmdrvl_core::redact::{HMAC_PREFIX, REF_PREFIX};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use verify_core::{
        constraint::Severity,
        report::{AffectedEntry, ExecutionMode, ResultStatus, RuleResult, VerifyReport},
    };

    use super::*;

    fn entry(key: &str, value: &str) -> AffectedEntry {
        AffectedEntry {
            binding: "loans".to_owned(),
            key: Some(BTreeMap::from([("loan_id".to_owned(), json!(key))])),
            field: Some("balance".to_owned()),
            value: Some(json!(value)),
        }
    }

    fn rule(id: &str, entries: Vec<AffectedEntry>) -> RuleResult {
        RuleResult {
            rule_id: id.to_owned(),
            severity: Severity::Error,
            status: ResultStatus::Fail,
            violation_count: entries.len(),
            affected: entries,
        }
    }

    fn report_with(results: Vec<RuleResult>) -> VerifyReport {
        // A neutral constraint hash, so "no sha256 text anywhere" checks only the redacted values.
        let mut report = VerifyReport::new(ExecutionMode::Batch, "set", "constraint-hash");
        report.results = results;
        report
    }

    fn refs(report: &VerifyReport) -> Vec<(String, String)> {
        report
            .results
            .iter()
            .flat_map(|result| &result.affected)
            .map(|entry| {
                (
                    entry.key.as_ref().unwrap()["loan_id"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                    entry.value.as_ref().unwrap().as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    #[test]
    fn ordinals_follow_first_appearance_and_equal_values_share_a_ref() {
        let mut report = report_with(vec![rule(
            "R",
            vec![entry("A", "x"), entry("B", "x"), entry("A", "y")],
        )]);
        redact_report(&mut report, None, None);
        assert_eq!(
            refs(&report),
            vec![
                ("redacted:ref:k1".into(), "redacted:ref:v1".into()),
                ("redacted:ref:k2".into(), "redacted:ref:v1".into()),
                ("redacted:ref:k1".into(), "redacted:ref:v2".into()),
            ]
        );
        let text = serde_json::to_string(&report).unwrap();
        assert!(!text.contains("\"A\"") && !text.contains("\"x\""), "{text}");
    }

    #[test]
    fn keys_and_cells_with_equal_bytes_use_separate_namespaces() {
        let mut report = report_with(vec![rule("R", vec![entry("same", "same")])]);
        redact_report(&mut report, None, None);
        assert_eq!(
            refs(&report),
            vec![("redacted:ref:k1".into(), "redacted:ref:v1".into())]
        );
    }

    #[test]
    fn unemitted_entries_cannot_shift_the_numbering_of_emitted_ones() {
        // Rule 1 prints only its first entry; its other entries hold three more distinct values.
        let build = || {
            report_with(vec![
                rule(
                    "R1",
                    vec![
                        entry("a", "1"),
                        entry("b", "2"),
                        entry("c", "3"),
                        entry("d", "4"),
                    ],
                ),
                rule("R2", vec![entry("z", "9")]),
            ])
        };
        let mut sampled = build();
        redact_report(&mut sampled, None, Some(1));
        let mut only_emitted = report_with(vec![
            rule("R1", vec![entry("a", "1")]),
            rule("R2", vec![entry("z", "9")]),
        ]);
        redact_report(&mut only_emitted, None, None);
        // The emitted entries (R1[0] and R2[0]) carry exactly the refs they would have if the
        // unprinted rows did not exist.
        assert_eq!(
            sampled.results[0].affected[0],
            only_emitted.results[0].affected[0]
        );
        assert_eq!(
            sampled.results[1].affected[0],
            only_emitted.results[1].affected[0]
        );
        assert_eq!(
            sampled.results[1].affected[0].key.as_ref().unwrap()["loan_id"],
            json!("redacted:ref:k2")
        );
    }

    #[test]
    fn default_output_contains_no_value_derived_hash() {
        let mut report = report_with(vec![rule("R", vec![entry("CANARY-KEY", "CANARY-CELL")])]);
        redact_report(&mut report, None, None);
        let text = serde_json::to_string(&report).unwrap();
        for canary in ["CANARY-KEY", "CANARY-CELL"] {
            let old = format!("{:x}", Sha256::digest(canonical(&json!(canary)).as_bytes()));
            assert!(!text.contains(&old[..16]) && !text.contains(&old), "{text}");
        }
        assert!(!text.contains("sha256"), "{text}");
        assert!(!text.contains("hmac"), "{text}");
    }

    #[test]
    fn key_validation_refuses_empty_and_short_and_accepts_16() {
        assert!(RedactionKey::from_env_value(None).unwrap().is_none());
        assert_eq!(
            RedactionKey::from_env_value(Some("".into())).unwrap_err(),
            KeyError::Empty
        );
        assert_eq!(
            RedactionKey::from_env_value(Some("0123456789abcde".into())).unwrap_err(),
            KeyError::TooShort
        );
        assert!(
            RedactionKey::from_env_value(Some("0123456789abcdef".into()))
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn keyed_markers_match_the_independent_known_answer_and_hide_the_key() {
        // Cross-checked with: printf '%s' '"CANARY-CELL-77c2d4"' | openssl dgst -sha256 -hmac 0123456789abcdef
        //   f90d3ee3380b0597dd4632a72c95605640d12893452bc855d916768ecd90b575
        let key = RedactionKey::from_env_value(Some("0123456789abcdef".into()))
            .unwrap()
            .unwrap();
        assert_eq!(
            key.marker(&json!("CANARY-CELL-77c2d4")),
            "redacted:hmac-sha256:f90d3ee3380b0597dd4632a72c956056"
        );
        let other = RedactionKey::from_env_value(Some("0123456789abcdeg".into()))
            .unwrap()
            .unwrap();
        assert_ne!(key.marker(&json!("v")), other.marker(&json!("v")));
        assert_eq!(key.marker(&json!("v")), key.marker(&json!("v")));
        assert!(!format!("{key:?}").contains("0123456789abcdef"));
    }

    #[test]
    fn keyed_mode_replaces_ordinals_and_is_stable_across_reports() {
        let key = RedactionKey::from_env_value(Some("0123456789abcdef".into()))
            .unwrap()
            .unwrap();
        let mut first = report_with(vec![rule("R", vec![entry("A", "x")])]);
        let mut second = report_with(vec![rule("R", vec![entry("B", "q"), entry("A", "x")])]);
        redact_report(&mut first, Some(&key), None);
        redact_report(&mut second, Some(&key), None);
        assert_eq!(first.results[0].affected[0], second.results[0].affected[1]);
        let text = serde_json::to_string(&first).unwrap();
        assert!(
            text.contains(HMAC_PREFIX) && !text.contains(REF_PREFIX),
            "{text}"
        );
    }

    /// Lock refusals are read by their wording. A wording that changed, or one that can be
    /// read two ways, must print nothing it quotes.
    #[test]
    fn changed_or_odd_lock_wording_never_shows_what_it_quotes() {
        let key = RedactionKey::from_env_value(Some("0123456789abcdef".into()))
            .unwrap()
            .unwrap();
        for odd in [
            // The unsupported-digest message with each fixed part changed in turn.
            "unsupported digest algorithm in 'md5:CANARY' for member a.csv; expected sha256: or blake3:",
            "unsupported hash algorithm in \"md5:CANARY\" for member a.csv; expected sha256: or blake3:",
            "unsupported hash algorithm in 'md5:CANARY' for file a.csv; expected sha256: or blake3:",
            "unsupported hash algorithm in 'md5:CANARY' for member a.csv; expected sha256:",
            "unsupported hash algorithm in 'md5:CANARY' for member a.csv; expected sha256: or blake3: ",
            "error: unsupported hash algorithm in 'md5:CANARY' for member a.csv; expected sha256: or blake3:",
            // The delimiter twice: in the member path, then in the recorded value.
            "unsupported hash algorithm in 'md5:CANARY' for member x' for member y; expected sha256: or blake3:",
            "unsupported hash algorithm in 'x' for member md5:CANARY' for member a.csv; expected sha256: or blake3:",
            // Other lock messages, reworded.
            "unsupported lock version md5:CANARY",
            "unsupported lock version: expected lock.v0 (or deprecated lock.input.v1): md5:CANARY",
            "unsupported version md5:CANARY",
            "member a.csv has bytes_hash md5:CANARY",
            // Parse errors without a usable position, or with words that are not fixed.
            "invalid type: string \"CANARY\", expected a sequence",
            "invalid type: string \"CANARY\", expected a sequence at line one column 2",
            "unknown variant `CANARY` at line 1 column 2",
            "expected value CANARY at line 1 column 2",
            "missing field `CANARY` at line 1 column 2",
            "string \"x at line 1 column CANARY\" at line 1 column 2",
            "invalid JSON: CANARY",
            "CANARY",
        ] {
            for key in [None, Some(&key)] {
                let shown = lock_error_detail(odd, key);
                assert!(!shown.contains("CANARY"), "{odd:?} -> {shown:?}");
                assert!(shown.contains(WITHHELD), "{odd:?} -> {shown:?}");
            }
        }
    }

    #[test]
    fn a_parse_error_position_comes_from_the_end_of_the_text() {
        assert_eq!(
            lock_error_detail(
                "invalid type: string \"CANARY at line 9 column 9\", expected a sequence at line 1 column 2",
                None,
            ),
            format!("invalid type at line 1 column 2 ({WITHHELD})")
        );
        assert_eq!(
            lock_error_detail("invalid JSON: invalid length 1 at line 3 column 4", None),
            format!("invalid JSON: parse error at line 3 column 4 ({WITHHELD})")
        );
        assert_eq!(
            lock_error_detail("duplicate field `bytes_hash` at line 1 column 2", None),
            "duplicate field `bytes_hash` at line 1 column 2"
        );
    }

    #[test]
    fn refusals_that_can_quote_data_are_scrubbed() {
        let mut report = VerifyReport::refusal(
            ExecutionMode::Batch,
            "set",
            "sha256:x",
            RefusalCode::SqlError,
            "SQL error: Could not convert string 'CANARY-CELL' to INT",
            json!({"rule_id": "R1", "message": "Could not convert string 'CANARY-CELL'",
                   "key": {"id": "CANARY-KEY"}}),
        );
        redact_report(&mut report, None, None);
        let text = serde_json::to_string(&report).unwrap();
        assert!(!text.contains("CANARY"), "{text}");
        assert!(
            text.contains("R1") && text.contains("redacted:ref:k1"),
            "{text}"
        );
    }
}
