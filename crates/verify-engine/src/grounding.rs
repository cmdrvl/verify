//! Pure-Rust grounding checks for claims cited against pinned document bytes.
//!
//! This module deliberately accepts documents in memory. Filesystem loading and
//! CLI rendering stay outside the engine so the same checks remain wasm-clean.

use std::{
    borrow::Cow,
    collections::{BTreeMap, BTreeSet},
    sync::OnceLock,
};

use cmdrvl_core::{
    hash::{self, Algorithm},
    lock_matching::{Member, SelectError, Verdict, select},
};
use serde::Deserialize;
use serde_json::{Number, Value, json};
use verify_core::{
    constraint::{BindingKind, Severity},
    order::sort_report,
    report::{
        AffectedEntry, BindingReport, ExecutionMode, InputVerification, Outcome, ResultStatus,
        RuleResult, VerifyReport,
    },
};

mod numbers;

use numbers::{Currency, InlineNumberEdges, NumberToken, TagBreak};

pub const GROUNDING_CONSTRAINT_SET: &str = "grounding.v1";

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ByteSpan {
    pub start: usize,
    pub end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NumericClaim {
    pub value: Number,
    pub scale: Scale,
    pub unit: Option<String>,
    target: Decimal,
    sign: SignPolicy,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct SignPolicy {
    accounting_parens: bool,
    allow_spaced_minus: bool,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum SignConvention {
    #[default]
    Strict,
    AccountingParens,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroundingClaim {
    pub claim_id: String,
    pub source: String,
    pub quote: String,
    pub byte_span: Option<ByteSpan>,
    pub numeric: Option<NumericClaim>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GroundingDocument {
    pub path: String,
    pub bytes: Vec<u8>,
}

impl GroundingDocument {
    pub fn new(path: impl Into<String>, bytes: Vec<u8>) -> Self {
        Self {
            path: path.into(),
            bytes,
        }
    }

    pub fn content_hash(&self) -> String {
        sha256_hash(&self.bytes)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum GroundingError {
    InvalidClaim {
        line: usize,
        detail: String,
    },
    EmptyClaims,
    DuplicateClaimId {
        claim_id: String,
    },
    MissingSource {
        claim_id: String,
        source: String,
    },
    InvalidSpan {
        claim_id: String,
        detail: String,
    },
    AmbiguousQuote {
        claim_id: String,
        match_count: usize,
    },
    Lock(LockError),
}

impl std::fmt::Display for GroundingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidClaim { line, detail } => {
                write!(
                    formatter,
                    "invalid grounding claim at line {line}: {detail}"
                )
            }
            Self::EmptyClaims => formatter.write_str("grounding claims input is empty"),
            Self::DuplicateClaimId { claim_id } => {
                write!(formatter, "duplicate grounding claim_id: {claim_id}")
            }
            Self::MissingSource { claim_id, source } => {
                write!(
                    formatter,
                    "claim {claim_id} references unknown source {source}"
                )
            }
            Self::InvalidSpan { claim_id, detail } => {
                write!(
                    formatter,
                    "claim {claim_id} has invalid byte_span: {detail}"
                )
            }
            Self::AmbiguousQuote {
                claim_id,
                match_count,
            } => write!(
                formatter,
                "claim {claim_id} has {match_count} matching normalized quote locations"
            ),
            Self::Lock(error) => error.fmt(formatter),
        }
    }
}

impl std::error::Error for GroundingError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LockError {
    Invalid {
        name: String,
        detail: String,
    },
    InputNotLocked {
        source: String,
        locks_checked: Vec<String>,
    },
    InputDrift {
        source: String,
        expected_hash: String,
        observed_hashes: Vec<String>,
    },
}

impl std::fmt::Display for LockError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Invalid { name, detail } => write!(formatter, "invalid lock {name}: {detail}"),
            Self::InputNotLocked {
                source,
                locks_checked,
            } => write!(
                formatter,
                "source {source} is not present in provided locks ({})",
                locks_checked.join(", ")
            ),
            Self::InputDrift {
                source,
                expected_hash,
                observed_hashes,
            } => write!(
                formatter,
                "source {source} drifted from {expected_hash}; observed {}",
                observed_hashes.join(", ")
            ),
        }
    }
}

impl std::error::Error for LockError {}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scale {
    Units,
    Thousands,
    Millions,
    Billions,
    Trillions,
    Percent,
    Bps,
}

impl Scale {
    pub fn parse(value: &str) -> Option<Self> {
        match value.to_ascii_lowercase().as_str() {
            "units" | "unit" => Some(Self::Units),
            "thousands" | "thousand" | "k" => Some(Self::Thousands),
            "millions" | "million" | "m" => Some(Self::Millions),
            // No lone `b` or `t`: either may mean something else.
            "billions" | "billion" | "bn" => Some(Self::Billions),
            "trillions" | "trillion" | "tn" | "trn" => Some(Self::Trillions),
            "percent" | "%" => Some(Self::Percent),
            "bps" | "bp" | "basis_points" => Some(Self::Bps),
            _ => None,
        }
    }

    fn apply(self, value: Decimal) -> Option<Decimal> {
        match self {
            Self::Units => Some(value),
            Self::Thousands => value.multiply(1_000),
            Self::Millions => value.multiply(1_000_000),
            Self::Billions => value.multiply(1_000_000_000),
            Self::Trillions => value.multiply(1_000_000_000_000),
            Self::Percent => value.divide_power_of_ten(2),
            Self::Bps => value.divide_power_of_ten(4),
        }
    }

    fn name(self) -> &'static str {
        match self {
            Self::Units => "units",
            Self::Thousands => "thousands",
            Self::Millions => "millions",
            Self::Billions => "billions",
            Self::Trillions => "trillions",
            Self::Percent => "percent",
            Self::Bps => "bps",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Decimal {
    coefficient: i128,
    scale: u32,
}

impl Decimal {
    fn new(coefficient: i128, scale: u32) -> Self {
        let mut value = Self { coefficient, scale };
        while value.scale > 0 && value.coefficient % 10 == 0 {
            value.coefficient /= 10;
            value.scale -= 1;
        }
        value
    }

    fn parse(raw: &str) -> Option<Self> {
        let mut text = raw.trim();
        text = text
            .strip_prefix('$')
            .or_else(|| text.strip_prefix('€'))
            .or_else(|| text.strip_prefix('£'))
            .unwrap_or(text);
        text = text.strip_suffix('%').unwrap_or(text);

        let (mantissa, exponent) = match text.find(['e', 'E']) {
            Some(index) => {
                let exponent = text[index + 1..].parse::<i32>().ok()?;
                (&text[..index], exponent)
            }
            None => (text, 0),
        };

        let negative = mantissa.starts_with('-');
        let unsigned = mantissa
            .strip_prefix(['+', '-'])
            .unwrap_or(mantissa)
            .replace(',', "");
        let (whole, fraction) = unsigned.split_once('.').unwrap_or((&unsigned, ""));
        if whole.is_empty() && fraction.is_empty()
            || !whole.bytes().all(|byte| byte.is_ascii_digit())
            || !fraction.bytes().all(|byte| byte.is_ascii_digit())
        {
            return None;
        }

        let digits = format!("{whole}{fraction}");
        let mut coefficient = digits.parse::<i128>().ok()?;
        if negative {
            coefficient = coefficient.checked_neg()?;
        }
        let mut scale = u32::try_from(fraction.len()).ok()?;
        if exponent >= 0 {
            let shift = u32::try_from(exponent).ok()?;
            if shift >= scale {
                coefficient = coefficient.checked_mul(pow10(shift - scale)?)?;
                scale = 0;
            } else {
                scale -= shift;
            }
        } else {
            scale = scale.checked_add(exponent.unsigned_abs())?;
        }
        Some(Self::new(coefficient, scale))
    }

    fn multiply(self, factor: i128) -> Option<Self> {
        Some(Self::new(self.coefficient.checked_mul(factor)?, self.scale))
    }

    fn divide_power_of_ten(self, places: u32) -> Option<Self> {
        Some(Self::new(self.coefficient, self.scale.checked_add(places)?))
    }
}

fn pow10(power: u32) -> Option<i128> {
    let mut value = 1_i128;
    for _ in 0..power {
        value = value.checked_mul(10)?;
    }
    Some(value)
}

#[derive(Debug, Deserialize)]
struct RawClaim {
    claim_id: String,
    source: String,
    quote: String,
    #[serde(default)]
    byte_span: Option<RawByteSpan>,
    #[serde(default)]
    value: Option<Number>,
    #[serde(default)]
    unit: Option<String>,
    #[serde(default)]
    scale: Option<String>,
    #[serde(default)]
    sign_convention: SignConvention,
    #[serde(default)]
    allow_spaced_minus: bool,
}

#[derive(Debug, Deserialize)]
struct RawByteSpan {
    start: usize,
    end: usize,
}

/// Parse the grounding JSONL without echoing a source line in any error.
pub fn parse_claims_jsonl(input: &[u8]) -> Result<Vec<GroundingClaim>, GroundingError> {
    let mut claims = Vec::new();
    let mut seen = BTreeSet::new();

    for (line_index, raw_line) in input.split(|byte| *byte == b'\n').enumerate() {
        let line = line_index + 1;
        if raw_line.iter().all(u8::is_ascii_whitespace) {
            continue;
        }
        let text = std::str::from_utf8(raw_line).map_err(|_| GroundingError::InvalidClaim {
            line,
            detail: "claim line is not valid UTF-8".to_owned(),
        })?;
        let raw: RawClaim =
            serde_json::from_str(text).map_err(|error| GroundingError::InvalidClaim {
                line,
                detail: format!("claim JSON does not match the grounding input shape: {error}"),
            })?;
        if raw.claim_id.trim().is_empty() {
            return Err(GroundingError::InvalidClaim {
                line,
                detail: "claim_id must not be empty".to_owned(),
            });
        }
        if !seen.insert(raw.claim_id.clone()) {
            return Err(GroundingError::DuplicateClaimId {
                claim_id: raw.claim_id,
            });
        }
        if raw.source.trim().is_empty() {
            return Err(GroundingError::InvalidClaim {
                line,
                detail: "source must not be empty".to_owned(),
            });
        }
        if raw.quote.is_empty() {
            return Err(GroundingError::InvalidClaim {
                line,
                detail: "quote must not be empty".to_owned(),
            });
        }

        let numeric = match (raw.value, raw.scale) {
            (None, None) if raw.unit.is_none() => None,
            (Some(value), Some(scale)) => {
                let scale = Scale::parse(&scale).ok_or_else(|| GroundingError::InvalidClaim {
                    line,
                    detail:
                        "scale must be units, thousands, millions, billions, trillions, percent, or bps"
                            .to_owned(),
                })?;
                let target = Decimal::parse(&value.to_string()).ok_or_else(|| {
                    GroundingError::InvalidClaim {
                        line,
                        detail: "value must be a finite decimal JSON number".to_owned(),
                    }
                })?;
                let target = scale
                    .apply(target)
                    .ok_or_else(|| GroundingError::InvalidClaim {
                        line,
                        detail: "value is outside the supported exact decimal range".to_owned(),
                    })?;
                Some(NumericClaim {
                    value,
                    scale,
                    unit: raw.unit,
                    target,
                    sign: SignPolicy {
                        accounting_parens: raw.sign_convention == SignConvention::AccountingParens,
                        allow_spaced_minus: raw.allow_spaced_minus,
                    },
                })
            }
            _ => {
                return Err(GroundingError::InvalidClaim {
                    line,
                    detail: "value, scale, and optional unit must be supplied together".to_owned(),
                });
            }
        };

        claims.push(GroundingClaim {
            claim_id: raw.claim_id,
            source: raw.source,
            quote: raw.quote,
            byte_span: raw.byte_span.map(|span| ByteSpan {
                start: span.start,
                end: span.end,
            }),
            numeric,
        });
    }

    if claims.is_empty() {
        return Err(GroundingError::EmptyClaims);
    }
    Ok(claims)
}

#[derive(Debug, Deserialize)]
struct LockFile {
    version: String,
    members: Vec<LockMember>,
}

#[derive(Debug, Deserialize)]
struct LockMember {
    path: String,
    bytes_hash: Option<String>,
}

#[derive(Debug, Clone)]
struct LockedMember {
    path: String,
    expected_hash: String,
    lock_name: String,
}

/// The typed input name as lock rule R1 reads it. On Windows `\` separates folders in a typed
/// name, so it becomes `/`; elsewhere it is an ordinary character. Member paths are never
/// converted. `verify run` and `verify ground` both match through this.
pub fn typed_name_for_matching(typed: &str) -> Cow<'_, str> {
    if cfg!(windows) {
        Cow::Owned(typed.replace('\\', "/"))
    } else {
        Cow::Borrowed(typed)
    }
}

/// Verify each in-memory document against the same lock.v0 prefix semantics as
/// the DuckDB batch path, without importing DuckDB into this crate.
///
/// Which members vouch for a document is lock rule R1, from `cmdrvl_core::lock_matching`
/// (bd-6nk): every candidate member must agree with its bytes. Reading locks, hashing,
/// refusals and report fields stay here.
pub fn verify_locks(
    lock_files: &[(String, Vec<u8>)],
    documents: &BTreeMap<String, GroundingDocument>,
) -> Result<BTreeMap<String, InputVerification>, GroundingError> {
    let mut members = Vec::new();
    let mut lock_names = Vec::new();
    for (lock_name, bytes) in lock_files {
        let lock: LockFile = serde_json::from_slice(bytes).map_err(|error| {
            GroundingError::Lock(LockError::Invalid {
                name: lock_name.clone(),
                detail: format!("invalid JSON: {error}"),
            })
        })?;
        if lock.version != "lock.v0" {
            return Err(GroundingError::Lock(LockError::Invalid {
                name: lock_name.clone(),
                detail: format!("unsupported version {}; expected lock.v0", lock.version),
            }));
        }
        for member in lock.members {
            let Some(bytes_hash) = member.bytes_hash else {
                return Err(GroundingError::Lock(LockError::Invalid {
                    name: lock_name.clone(),
                    detail: format!("member {} has no bytes_hash", member.path),
                }));
            };
            if !is_supported_hash(&bytes_hash) {
                return Err(GroundingError::Lock(LockError::Invalid {
                    name: lock_name.clone(),
                    detail: format!("member {} has unsupported bytes_hash prefix", member.path),
                }));
            }
            members.push(LockedMember {
                path: member.path,
                expected_hash: bytes_hash,
                lock_name: lock_name.clone(),
            });
        }
        lock_names.push(lock_name.clone());
    }

    let mut results = BTreeMap::new();
    for (name, document) in documents {
        // `Member::lock` carries the member's place in `members`, not a lock number. R1 hands
        // it back untouched, so reports use this function's own record.
        let offered = members.iter().enumerate().map(|(place, member)| Member {
            lock: place,
            path: &member.path,
            digest: &member.expected_hash,
        });
        let selection = match select(&typed_name_for_matching(&document.path), offered) {
            Ok(selection) => selection,
            Err(SelectError::NotListed | SelectError::SeveralPaths(_)) => {
                return Err(GroundingError::Lock(LockError::InputNotLocked {
                    source: document.path.clone(),
                    locks_checked: lock_names.clone(),
                }));
            }
            // Loading above already refused every digest R1 cannot use.
            Err(SelectError::UnusableDigest(unusable)) => {
                let member = &members[unusable.lock];
                return Err(GroundingError::Lock(LockError::Invalid {
                    name: member.lock_name.clone(),
                    detail: format!("member {} has malformed digest", member.path),
                }));
            }
        };

        let observed: Vec<(Algorithm, String)> = selection
            .algorithms()
            .into_iter()
            .map(|algorithm| (algorithm, hash::hash_bytes(algorithm, &document.bytes)))
            .collect();
        let judged: Vec<(Algorithm, &str)> = observed
            .iter()
            .map(|(algorithm, digest)| (*algorithm, digest.as_str()))
            .collect();
        let verdict = selection
            .judge(&judged)
            .expect("every algorithm the selection names was hashed");

        let vouching_locks = match verdict {
            Verdict::Verified { matched, .. } => {
                let mut locks: Vec<String> = Vec::new();
                for member in matched {
                    let lock_name = &members[member.lock].lock_name;
                    if !locks.contains(lock_name) {
                        locks.push(lock_name.clone());
                    }
                }
                locks
            }
            Verdict::Drift { differing, .. } => {
                let mut observed_hashes = Vec::new();
                for member in &selection.candidates {
                    let digest = hash_bytes(member.digest, &document.bytes)
                        .expect("a selected digest names a supported algorithm");
                    if !observed_hashes.contains(&digest) {
                        observed_hashes.push(digest);
                    }
                }
                return Err(GroundingError::Lock(LockError::InputDrift {
                    source: document.path.clone(),
                    expected_hash: differing[0].digest.to_owned(),
                    observed_hashes,
                }));
            }
        };
        results.insert(
            name.clone(),
            InputVerification {
                status: verify_core::report::InputVerificationStatus::Verified,
                locks: vouching_locks,
            },
        );
    }
    Ok(results)
}

fn is_supported_hash(hash: &str) -> bool {
    let Some((algorithm, digest)) = hash.split_once(':') else {
        return false;
    };
    let expected_len = match algorithm {
        "sha256" | "blake3" => 64,
        _ => return false,
    };
    digest.len() == expected_len && digest.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// `bytes` hashed with the algorithm `expected` names. `None` if unsupported.
fn hash_bytes(expected: &str, bytes: &[u8]) -> Option<String> {
    Algorithm::of(expected).map(|algorithm| hash::hash_bytes(algorithm, bytes))
}

fn sha256_hash(bytes: &[u8]) -> String {
    hash::hash_bytes(Algorithm::Sha256, bytes)
}

/// How [`evaluate_with`] and [`evaluate_prepared`] treat a batch. The default is what
/// [`evaluate`] does.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EvaluateOptions {
    /// A quote that occurs more than once with no `byte_span`, or a `byte_span` outside the
    /// document, fails that claim alone (`E_QUOTE_AMBIGUOUS`, `E_INVALID_SPAN`) instead of
    /// refusing the whole batch. Every other error still refuses it.
    pub isolate_claims: bool,
}

/// Evaluate all claims into the existing verify.report.v1 structures.
pub fn evaluate(
    claims: &[GroundingClaim],
    documents: &BTreeMap<String, GroundingDocument>,
    claims_hash: &str,
    lock_results: Option<&BTreeMap<String, InputVerification>>,
) -> Result<VerifyReport, GroundingError> {
    evaluate_with(
        claims,
        documents,
        claims_hash,
        lock_results,
        EvaluateOptions::default(),
    )
}

/// [`evaluate`] with options.
pub fn evaluate_with(
    claims: &[GroundingClaim],
    documents: &BTreeMap<String, GroundingDocument>,
    claims_hash: &str,
    lock_results: Option<&BTreeMap<String, InputVerification>>,
    options: EvaluateOptions,
) -> Result<VerifyReport, GroundingError> {
    let mut report = new_report(
        claims_hash,
        lock_results,
        documents
            .iter()
            .map(|(name, document)| (name, document, document.content_hash())),
    );
    // Only a document some claim uses is read.
    let mut texts = BTreeMap::<&str, PreparedText>::new();
    for claim in claims {
        let document = documents
            .get(&claim.source)
            .ok_or_else(|| missing_source(claim))?;
        let text = texts
            .entry(&claim.source)
            .or_insert_with(|| PreparedText::new(document));
        judge_claim(&mut report, claim, document, text, options)?;
    }
    Ok(finish_report(report))
}

/// [`evaluate_with`] over documents already read, so that many batches read each only once.
pub fn evaluate_prepared(
    claims: &[GroundingClaim],
    documents: &BTreeMap<String, PreparedDocument>,
    claims_hash: &str,
    lock_results: Option<&BTreeMap<String, InputVerification>>,
    options: EvaluateOptions,
) -> Result<VerifyReport, GroundingError> {
    let mut report = new_report(
        claims_hash,
        lock_results,
        documents
            .iter()
            .map(|(name, prepared)| (name, &prepared.document, prepared.content_hash.clone())),
    );
    for claim in claims {
        let prepared = documents
            .get(&claim.source)
            .ok_or_else(|| missing_source(claim))?;
        judge_claim(
            &mut report,
            claim,
            &prepared.document,
            &prepared.text,
            options,
        )?;
    }
    Ok(finish_report(report))
}

fn missing_source(claim: &GroundingClaim) -> GroundingError {
    GroundingError::MissingSource {
        claim_id: claim.claim_id.clone(),
        source: claim.source.clone(),
    }
}

/// A report with its bindings, from each document's name, bytes and hash.
fn new_report<'a>(
    claims_hash: &str,
    lock_results: Option<&BTreeMap<String, InputVerification>>,
    documents: impl Iterator<Item = (&'a String, &'a GroundingDocument, String)>,
) -> VerifyReport {
    let mut report = VerifyReport::new(ExecutionMode::Batch, GROUNDING_CONSTRAINT_SET, claims_hash);
    for (name, document, content_hash) in documents {
        report.bindings.insert(
            name.clone(),
            BindingReport {
                kind: BindingKind::Relation,
                source: document.path.clone(),
                content_hash: Some(content_hash),
                input_verification: lock_results.and_then(|results| results.get(name).cloned()),
            },
        );
    }
    report
}

/// Adds one claim's results to the report.
fn judge_claim(
    report: &mut VerifyReport,
    claim: &GroundingClaim,
    document: &GroundingDocument,
    text: &PreparedText,
    options: EvaluateOptions,
) -> Result<(), GroundingError> {
    let mut match_count = None;
    let resolution = match resolve_quote(claim, document, text) {
        Ok(resolution) => resolution,
        Err(error) if options.isolate_claims => {
            let code = match error {
                GroundingError::AmbiguousQuote {
                    match_count: count, ..
                } => {
                    match_count = Some(count);
                    "E_QUOTE_AMBIGUOUS"
                }
                GroundingError::InvalidSpan { .. } => "E_INVALID_SPAN",
                other => return Err(other),
            };
            // No span: an invalid one must not be used to read the document. No numbers:
            // a numeric claim cannot pass on a quote that was not established.
            QuoteResolution {
                raw_span: None,
                numbers: Vec::new(),
                failure: Some(code),
            }
        }
        Err(error) => return Err(error),
    };
    let mut quoted = quote_result(claim, &resolution, document);
    if let Some(count) = match_count
        && let Some(Value::Object(evidence)) = quoted
            .affected
            .first_mut()
            .and_then(|entry| entry.value.as_mut())
    {
        evidence.insert("match_count".to_owned(), json!(count));
    }
    report.results.push(quoted);
    if let Some(numeric) = &claim.numeric {
        report
            .results
            .push(numeric_result(claim, numeric, &resolution.numbers));
    }
    Ok(())
}

fn finish_report(mut report: VerifyReport) -> VerifyReport {
    crate::SummaryEngine::apply(&mut report);
    report.outcome = if report.summary.failed_rules > 0 {
        Outcome::Fail
    } else {
        Outcome::Pass
    };
    sort_report(&mut report);
    report
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RawSpan {
    start: usize,
    end: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct NormalizedText {
    text: String,
    origins: Vec<RawSpan>,
    breaks: Vec<TagBreak>,
    /// The byte ranges of `text` inside a `table` element, outermost ones only.
    tables: Vec<(usize, usize)>,
}

impl NormalizedText {
    fn raw_span_for_match(&self, start: usize, end: usize) -> Option<ByteSpan> {
        if start >= end || end > self.text.len() {
            return None;
        }
        let start_char = self.text[..start].chars().count();
        let end_char = self.text[..end].chars().count();
        let first = self.origins.get(start_char)?;
        let last = self.origins.get(end_char.checked_sub(1)?)?;
        Some(ByteSpan {
            start: first.start,
            end: last.end,
        })
    }
}

#[derive(Debug, Default)]
struct NormalizedBuilder {
    text: String,
    origins: Vec<RawSpan>,
    pending_whitespace: Option<RawSpan>,
    breaks: Vec<TagBreak>,
    pending_break: Option<TagBreak>,
    tables: Vec<(usize, usize)>,
    /// How many `table` elements are open, and where the outermost began.
    table_depth: usize,
    table_start: usize,
}

impl NormalizedBuilder {
    fn table_tag(&mut self, closing: bool) {
        if !closing {
            if self.table_depth == 0 {
                self.table_start = self.text.len();
            }
            self.table_depth += 1;
        } else if self.table_depth > 0 {
            self.table_depth -= 1;
            if self.table_depth == 0 {
                self.tables.push((self.table_start, self.text.len()));
            }
        }
    }

    /// A tag (or a skipped element) that separates the text on either side of it.
    fn separate(&mut self, origin: RawSpan, raised: bool, block: bool) -> &mut TagBreak {
        self.push(' ', origin);
        let pending = self.pending_break.get_or_insert(TagBreak {
            offset: self.text.len(),
            raised: false,
            block: false,
            cells_opened: 0,
            cell_closed: false,
        });
        pending.raised |= raised;
        pending.block |= block;
        pending
    }

    fn push(&mut self, character: char, origin: RawSpan) {
        if is_invisible(character) {
            return;
        }
        if character.is_whitespace() {
            self.pending_whitespace = Some(match self.pending_whitespace {
                Some(previous) => RawSpan {
                    start: previous.start,
                    end: origin.end,
                },
                None => origin,
            });
            return;
        }

        let separated = self.pending_break.take();
        if let Some(origin) = self.pending_whitespace.take()
            && !self.text.is_empty()
        {
            if let Some(boundary) = separated {
                self.breaks.push(boundary);
            }
            self.text.push(' ');
            self.origins.push(origin);
        }
        self.text.push(character);
        self.origins.push(origin);
    }

    fn finish(mut self) -> NormalizedText {
        // A table left open runs to the end of the document.
        if self.table_depth > 0 {
            self.tables.push((self.table_start, self.text.len()));
        }
        NormalizedText {
            text: self.text,
            origins: self.origins,
            breaks: self.breaks,
            tables: self.tables,
        }
    }
}

#[derive(Debug, Clone)]
struct QuoteResolution {
    raw_span: Option<ByteSpan>,
    /// The numbers inside the matched text; empty when the quote did not match.
    numbers: Vec<QuotedNumber>,
    failure: Option<&'static str>,
}

#[derive(Debug, Clone)]
struct QuotedNumber {
    token: NumberToken,
    surface: String,
}

fn quoted_numbers(
    text: &str,
    tokens: &[NumberToken],
    start: usize,
    end: usize,
) -> Vec<QuotedNumber> {
    tokens
        .iter()
        .filter(|token| !token.identifier && start <= token.start && token.end <= end)
        .map(|token| QuotedNumber {
            token: token.clone(),
            surface: token.surface(text, start, end).to_owned(),
        })
        .collect()
}

/// The part of the visible document that `span` covers, as a byte range of the normalized
/// text. `None` if the span covers no visible text or cuts a character reference.
fn span_projection(document: &NormalizedText, span: &ByteSpan) -> Option<(usize, usize)> {
    let mut covered: Vec<(usize, char, RawSpan)> = document
        .text
        .char_indices()
        .zip(&document.origins)
        .filter(|(_, origin)| origin.start < span.end && span.start < origin.end)
        .map(|((offset, character), origin)| (offset, character, *origin))
        .collect();
    while covered
        .last()
        .is_some_and(|(_, character, _)| *character == ' ')
    {
        covered.pop();
    }
    let leading = covered
        .iter()
        .take_while(|(_, character, _)| *character == ' ')
        .count();
    covered.drain(..leading);
    let inside = covered
        .iter()
        .all(|(_, _, origin)| span.start <= origin.start && origin.end <= span.end);
    let (first, ..) = covered.first()?;
    let (last, character, _) = covered.last()?;
    inside.then(|| (*first, last + character.len_utf8()))
}

/// A quote may repeat the document's raw markup only if the markup holds nothing that is not
/// visible text: no comment, script, style or attribute.
fn is_plain_markup(quote: &str) -> bool {
    quote.match_indices('<').all(|(start, _)| {
        if !opens_markup(quote, start) {
            return true;
        }
        let Some(end) = find_tag_end(quote, start) else {
            return false;
        };
        let inner = quote[start + 1..end - 1].trim_matches('/').trim();
        let name = inner.to_ascii_lowercase();
        !inner.starts_with(['!', '?'])
            && !inner.contains(|character: char| character.is_whitespace() || character == '=')
            && name != "script"
            && name != "style"
    })
}

/// What a document says before any claim is looked at. It costs time in proportion to the
/// document's size, so it is built once for all the claims on a document.
#[derive(Debug)]
struct PreparedText {
    /// `None` when the document is not UTF-8.
    normalized: Option<NormalizedText>,
    numbers: [OnceLock<PreparedNumbers>; 4],
}

#[derive(Debug, Default)]
struct PreparedNumbers {
    tokens: Vec<NumberToken>,
    markers: Vec<(usize, usize)>,
}

/// A document read once, for any number of claim batches with [`evaluate_prepared`]. It
/// keeps its own copy of the document, so claims cannot be judged against one document's
/// text and another's bytes.
#[derive(Debug)]
pub struct PreparedDocument {
    document: GroundingDocument,
    content_hash: String,
    text: PreparedText,
}

impl PreparedDocument {
    pub fn new(document: &GroundingDocument) -> Self {
        Self {
            document: document.clone(),
            content_hash: document.content_hash(),
            text: PreparedText::new(document),
        }
    }

    pub fn document(&self) -> &GroundingDocument {
        &self.document
    }
}

impl PreparedText {
    fn new(document: &GroundingDocument) -> Self {
        Self {
            normalized: normalize_html(&document.bytes),
            numbers: Default::default(),
        }
    }

    fn numbers(&self, policy: SignPolicy) -> &PreparedNumbers {
        let index =
            usize::from(policy.accounting_parens) * 2 + usize::from(policy.allow_spaced_minus);
        self.numbers[index].get_or_init(|| {
            self.normalized
                .as_ref()
                .map_or_else(PreparedNumbers::default, |document| {
                    let tokens = numbers::tokens(
                        &document.text,
                        &document.breaks,
                        &document.tables,
                        policy,
                        InlineNumberEdges::default(),
                    );
                    let markers =
                        numbers::currency_markers(&document.text, &document.breaks, &tokens);
                    PreparedNumbers { tokens, markers }
                })
        })
    }
}

fn resolve_quote(
    claim: &GroundingClaim,
    document: &GroundingDocument,
    prepared: &PreparedText,
) -> Result<QuoteResolution, GroundingError> {
    let target = normalize_whitespace(&claim.quote);
    let normalized_document = &prepared.normalized;
    let policy = claim
        .numeric
        .as_ref()
        .map_or_else(SignPolicy::default, |numeric| numeric.sign);
    let PreparedNumbers { tokens, markers } = prepared.numbers(policy);

    if let Some(span) = &claim.byte_span {
        if span.start > span.end || span.end > document.bytes.len() {
            return Err(GroundingError::InvalidSpan {
                claim_id: claim.claim_id.clone(),
                detail: format!(
                    "range {}..{} is outside document length {}",
                    span.start,
                    span.end,
                    document.bytes.len()
                ),
            });
        }
        let raw = &document.bytes[span.start..span.end];
        // The span must read the same on its own as it does where it sits in the document,
        // so it cannot start inside a comment, script or tag and borrow hidden text.
        let matched = normalized_document.as_ref().and_then(|normalized| {
            let (start, end) = span_projection(normalized, span)?;
            let visible = &normalized.text[start..end];
            let reads_alone = normalize_html(raw).is_some_and(|alone| alone.text == visible);
            let quoted = visible == target
                || (raw == claim.quote.as_bytes() && is_plain_markup(&claim.quote));
            if target.is_empty() || !reads_alone || !quoted {
                return None;
            }
            let ordinary = InlineNumberEdges::default();
            if numbers::stands_alone(&normalized.text, tokens, markers, start, end, ordinary) {
                return Some(quoted_numbers(&normalized.text, tokens, start, end));
            }
            let edges = inline_number_edges(&document.bytes, normalized, span, start, end);
            if edges == ordinary {
                return None;
            }
            // Recognize the number against the whole document so that affixes and
            // document-wide scale declarations still constrain the claim.
            let bounded = numbers::tokens(
                &normalized.text,
                &normalized.breaks,
                &normalized.tables,
                policy,
                edges,
            );
            numbers::stands_alone(&normalized.text, &bounded, markers, start, end, edges)
                .then(|| quoted_numbers(&normalized.text, &bounded, start, end))
        });
        if let Some(numbers) = matched {
            return Ok(QuoteResolution {
                raw_span: Some(span.clone()),
                numbers,
                failure: None,
            });
        }

        let elsewhere = normalized_document.as_ref().is_some_and(|document| {
            !normalized_matches(document, tokens, markers, &target).is_empty()
        });
        return Ok(QuoteResolution {
            raw_span: Some(span.clone()),
            numbers: Vec::new(),
            failure: Some(if elsewhere {
                "E_SPAN_MISMATCH"
            } else {
                "E_QUOTE_NOT_FOUND"
            }),
        });
    }

    let not_found = || QuoteResolution {
        raw_span: None,
        numbers: Vec::new(),
        failure: Some("E_QUOTE_NOT_FOUND"),
    };
    let Some(normalized_document) = normalized_document else {
        return Ok(not_found());
    };
    let matches = normalized_matches(normalized_document, tokens, markers, &target);
    match matches.as_slice() {
        [] => Ok(not_found()),
        [(start, end)] => Ok(QuoteResolution {
            raw_span: normalized_document.raw_span_for_match(*start, *end),
            numbers: quoted_numbers(&normalized_document.text, tokens, *start, *end),
            failure: None,
        }),
        _ => Err(GroundingError::AmbiguousQuote {
            claim_id: claim.claim_id.clone(),
            match_count: matches.len(),
        }),
    }
}

fn quote_result(
    claim: &GroundingClaim,
    resolution: &QuoteResolution,
    document: &GroundingDocument,
) -> RuleResult {
    let code = resolution.failure;
    let (rule_id, affected) = match code {
        None => (format!("grounding.{}.quote", claim.claim_id), Vec::new()),
        Some(code) => (
            format!("grounding.{}.{}", claim.claim_id, code),
            vec![AffectedEntry {
                binding: claim.source.clone(),
                key: Some(BTreeMap::from([(
                    "claim_id".to_owned(),
                    Value::String(claim.claim_id.clone()),
                )])),
                field: Some("quote".to_owned()),
                value: Some(json!({
                    "code": code,
                    "quote": claim.quote,
                    "byte_span": claim.byte_span.as_ref().map(|span| json!({
                        "start": span.start,
                        "end": span.end,
                    })),
                    "observed": resolution.raw_span.as_ref().map(|span| {
                        String::from_utf8_lossy(&document.bytes[span.start..span.end]).into_owned()
                    }),
                })),
            }],
        ),
    };
    RuleResult {
        rule_id,
        severity: Severity::Error,
        status: if affected.is_empty() {
            ResultStatus::Pass
        } else {
            ResultStatus::Fail
        },
        violation_count: usize::from(!affected.is_empty()),
        affected,
    }
}

/// Every place `target` stands in the document as whole words and whole numbers.
fn normalized_matches(
    document: &NormalizedText,
    tokens: &[NumberToken],
    markers: &[(usize, usize)],
    target: &str,
) -> Vec<(usize, usize)> {
    let mut matches = Vec::new();
    let Some(first) = target.chars().next() else {
        return matches;
    };
    let mut from = 0;
    while let Some(relative) = document.text[from..].find(target) {
        let start = from + relative;
        let end = start + target.len();
        if numbers::stands_alone(
            &document.text,
            tokens,
            markers,
            start,
            end,
            InlineNumberEdges::default(),
        ) {
            matches.push((start, end));
        }
        // Occurrences may overlap, and a rejected one must not hide the next.
        from = start + first.len_utf8();
    }
    matches
}

fn inline_number_edges(
    raw: &[u8],
    document: &NormalizedText,
    span: &ByteSpan,
    start: usize,
    end: usize,
) -> InlineNumberEdges {
    let text = &document.text;
    let edge_at = |offset: usize, raw_offset: usize, closing: bool| {
        let index = text[..offset].chars().count();
        let previous = document.origins.get(index.checked_sub(1)?)?;
        let next = document.origins.get(index)?;
        let gap = std::str::from_utf8(raw.get(previous.end..next.start)?).ok()?;
        let in_gap = raw_offset.checked_sub(previous.end)?;
        inline_tag_boundary(gap, in_gap, closing).then_some(offset)
    };
    InlineNumberEdges {
        start: (text[start..].starts_with(char::is_numeric)
            && alphabetic_neighbor(text[..start].chars().rev()))
        .then(|| edge_at(start, span.start, false))
        .flatten(),
        end: (text[..end].ends_with(char::is_numeric) && alphabetic_neighbor(text[end..].chars()))
            .then(|| edge_at(end, span.end, true))
            .flatten(),
    }
}

fn alphabetic_neighbor(mut characters: impl Iterator<Item = char>) -> bool {
    if !characters.next().is_some_and(char::is_alphabetic) {
        return false;
    }
    let following = characters.find(|character| !character.is_alphabetic());
    !following.is_some_and(|character| {
        character.is_numeric()
            || character == '_'
            || (matches!(character, '+' | '-' | '−' | '.' | ',')
                && characters.next().is_some_and(char::is_numeric))
    })
}

/// The visible characters must be separated only by complete inline tags, with a
/// closing tag beside the number on the right or an opening tag beside it on the left.
fn inline_tag_boundary(gap: &str, edge: usize, closing: bool) -> bool {
    let mut offset = 0;
    let mut exact = edge == 0;
    let mut opens_last = false;
    while offset < gap.len() {
        if !gap[offset..].starts_with('<') {
            return false;
        }
        let Some(end) = find_tag_end(gap, offset) else {
            return false;
        };
        let tag = &gap[offset..end];
        if !INLINE_TAGS.contains(&tag_name(tag).as_str())
            || tag.ends_with("/>")
            || (offset == 0 && closing && !tag.starts_with("</"))
        {
            return false;
        }
        opens_last = !tag.starts_with("</");
        exact |= edge == end;
        offset = end;
    }
    !gap.is_empty() && exact && (closing || opens_last)
}

/// Characters that do not show: they must not split or hide a word.
fn is_invisible(character: char) -> bool {
    matches!(
        character,
        '\u{ad}' | '\u{200b}' | '\u{200c}' | '\u{200d}' | '\u{2060}' | '\u{feff}'
    )
}

fn normalize_whitespace(value: &str) -> String {
    let mut normalized = String::new();
    let mut pending_space = false;
    for character in value.chars().filter(|character| !is_invisible(*character)) {
        if character.is_whitespace() {
            pending_space = true;
        } else {
            if pending_space && !normalized.is_empty() {
                normalized.push(' ');
            }
            normalized.push(character);
            pending_space = false;
        }
    }
    normalized
}

fn normalize_html(bytes: &[u8]) -> Option<NormalizedText> {
    let source = std::str::from_utf8(bytes).ok()?;
    let mut builder = NormalizedBuilder::default();
    let mut index = 0;
    while index < source.len() {
        let remaining = &source[index..];
        if remaining.starts_with("<!--") {
            index = source[index + 4..]
                .find("-->")
                .map(|end| index + 4 + end + 3)
                .unwrap_or(source.len());
            continue;
        }
        if starts_element(source, index, "script") || starts_element(source, index, "style") {
            let name = if starts_element(source, index, "script") {
                "script"
            } else {
                "style"
            };
            let end = skip_element(source, index, name);
            builder.separate(RawSpan { start: index, end }, false, false);
            index = end;
            continue;
        }
        if remaining.as_bytes().first() == Some(&b'<')
            && opens_markup(source, index)
            && let Some(end) = find_tag_end(source, index)
        {
            let name = tag_name(&source[index..end]);
            if name == "table" && !source[index..end].ends_with("/>") {
                builder.table_tag(source[index..end].starts_with("</"));
            }
            if !INLINE_TAGS.contains(&name.as_str()) {
                let raised = name == "sup" || name == "sub";
                let block = matches!(
                    name.as_str(),
                    "address"
                        | "article"
                        | "aside"
                        | "blockquote"
                        | "caption"
                        | "dd"
                        | "div"
                        | "dl"
                        | "dt"
                        | "fieldset"
                        | "figcaption"
                        | "figure"
                        | "footer"
                        | "form"
                        | "h1"
                        | "h2"
                        | "h3"
                        | "h4"
                        | "h5"
                        | "h6"
                        | "header"
                        | "hr"
                        | "li"
                        | "main"
                        | "nav"
                        | "ol"
                        | "p"
                        | "pre"
                        | "section"
                        | "table"
                        | "tbody"
                        | "tfoot"
                        | "thead"
                        | "tr"
                        | "ul"
                );
                let boundary = builder.separate(RawSpan { start: index, end }, raised, block);
                if matches!(name.as_str(), "td" | "th") {
                    if source[index..end].starts_with("</") {
                        boundary.cell_closed = true;
                    } else {
                        // Whitespace collapses, but each empty cell still separates columns.
                        boundary.cells_opened = boundary.cells_opened.saturating_add(1);
                    }
                }
            }
            index = end;
            continue;
        }
        if remaining.as_bytes().first() == Some(&b'&')
            && let Some((character, end)) = decode_entity(source, index)
        {
            builder.push(character, RawSpan { start: index, end });
            index = end;
            continue;
        }
        let character = remaining.chars().next()?;
        let end = index + character.len_utf8();
        builder.push(character, RawSpan { start: index, end });
        index = end;
    }
    Some(builder.finish())
}

/// A `<` starts markup only before a name, `/`, `!` or `?`; in "debt < 5" it is text.
fn opens_markup(source: &str, index: usize) -> bool {
    source[index + 1..]
        .chars()
        .next()
        .is_some_and(|next| next.is_alphabetic() || matches!(next, '/' | '!' | '?'))
}

/// Tags that style text without separating it, so `<b>Rev</b>enue` stays one word. Every
/// other tag, including `sup`, `sub`, `br`, table cells and XML elements, separates.
const INLINE_TAGS: [&str; 19] = [
    "a",
    "abbr",
    "b",
    "big",
    "del",
    "em",
    "font",
    "i",
    "ins",
    "mark",
    "nobr",
    "s",
    "small",
    "span",
    "strike",
    "strong",
    "u",
    "ix:nonfraction",
    "ix:nonnumeric",
];

/// The lower-cased element name of `<name ...>` or `</name>`.
fn tag_name(tag: &str) -> String {
    tag.trim_start_matches(['<', '/'])
        .chars()
        .take_while(|character| !character.is_whitespace() && !matches!(character, '>' | '/'))
        .collect::<String>()
        .to_ascii_lowercase()
}

fn starts_element(source: &str, index: usize, name: &str) -> bool {
    let prefix = format!("<{name}");
    if !starts_ignoring_case(&source.as_bytes()[index..], &prefix) {
        return false;
    }
    source[index + prefix.len()..]
        .chars()
        .next()
        .is_some_and(|character| character.is_ascii_whitespace() || matches!(character, '>' | '/'))
}

fn skip_element(source: &str, index: usize, name: &str) -> usize {
    let opening_end = find_tag_end(source, index).unwrap_or(source.len());
    let closing_prefix = format!("</{name}");
    let mut search = opening_end;
    while let Some(relative) = find_ascii_case_insensitive(&source[search..], &closing_prefix) {
        let close_start = search + relative;
        let boundary = source[close_start + closing_prefix.len()..]
            .chars()
            .next()
            .is_some_and(|character| character.is_ascii_whitespace() || character == '>');
        if boundary {
            return find_tag_end(source, close_start).unwrap_or(source.len());
        }
        search = close_start + closing_prefix.len();
    }
    source.len()
}

fn find_tag_end(source: &str, start: usize) -> Option<usize> {
    let mut quote = None;
    for (offset, byte) in source.as_bytes()[start..].iter().copied().enumerate() {
        match quote {
            Some(delimiter) if byte == delimiter => quote = None,
            Some(_) => {}
            None if matches!(byte, b'\'' | b'"') => quote = Some(byte),
            None if byte == b'>' => return Some(start + offset + 1),
            None => {}
        }
    }
    None
}

fn find_ascii_case_insensitive(source: &str, needle: &str) -> Option<usize> {
    source
        .char_indices()
        .map(|(index, _)| index)
        .find(|index| starts_ignoring_case(&source.as_bytes()[*index..], needle))
}

fn starts_ignoring_case(bytes: &[u8], prefix: &str) -> bool {
    bytes
        .get(..prefix.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(prefix.as_bytes()))
}

fn decode_entity(source: &str, start: usize) -> Option<(char, usize)> {
    let remainder = &source[start + 1..];
    let end = remainder.find(';')?;
    if end > 32 {
        return None;
    }
    let entity = &remainder[..end];
    let character = match entity {
        "amp" => '&',
        "lt" => '<',
        "gt" => '>',
        "quot" => '"',
        "apos" => '\'',
        "nbsp" => '\u{00a0}',
        "thinsp" => '\u{2009}',
        "ensp" => '\u{2002}',
        "emsp" => '\u{2003}',
        "shy" => '\u{00ad}',
        "zwnj" => '\u{200c}',
        "zwj" => '\u{200d}',
        "hyphen" => '\u{2010}',
        "minus" => '\u{2212}',
        "ndash" => '\u{2013}',
        "mdash" => '\u{2014}',
        "lsquo" => '\u{2018}',
        "rsquo" => '\u{2019}',
        "ldquo" => '\u{201c}',
        "rdquo" => '\u{201d}',
        "euro" => '\u{20ac}',
        "pound" => '\u{00a3}',
        "yen" => '\u{00a5}',
        "cent" => '\u{00a2}',
        _ if entity.starts_with("#x") || entity.starts_with("#X") => {
            char::from_u32(u32::from_str_radix(&entity[2..], 16).ok()?)?
        }
        _ if entity.starts_with('#') => char::from_u32(entity[1..].parse::<u32>().ok()?)?,
        _ => return None,
    };
    Some((character, start + 1 + end + 1))
}

fn numeric_result(
    claim: &GroundingClaim,
    numeric: &NumericClaim,
    numbers: &[QuotedNumber],
) -> RuleResult {
    let code = numeric_failure(numeric, numbers);
    let (rule_id, affected) = match code {
        None => (format!("grounding.{}.numeric", claim.claim_id), Vec::new()),
        Some(code) => (
            format!("grounding.{}.{}", claim.claim_id, code),
            vec![AffectedEntry {
                binding: claim.source.clone(),
                key: Some(BTreeMap::from([(
                    "claim_id".to_owned(),
                    Value::String(claim.claim_id.clone()),
                )])),
                field: Some("numeric".to_owned()),
                value: Some(json!({
                    "code": code,
                    "value": numeric.value,
                    "scale": numeric.scale.name(),
                    "unit": numeric.unit,
                    "surfaces": numbers.iter().map(|number| &number.surface).collect::<Vec<_>>(),
                })),
            }],
        ),
    };
    RuleResult {
        rule_id,
        severity: Severity::Error,
        status: if affected.is_empty() {
            ResultStatus::Pass
        } else {
            ResultStatus::Fail
        },
        violation_count: usize::from(!affected.is_empty()),
        affected,
    }
}

/// Whether the document itself states `claimed` as the unit of this number. A bare `$`
/// never establishes a named dollar: it may only accompany a marker that does.
fn unit_established(claimed: &str, scale: Scale, currencies: &[Currency]) -> bool {
    let claimed = claimed.trim().to_ascii_lowercase();
    let all_are = |wanted: Currency| {
        !currencies.is_empty() && currencies.iter().all(|found| *found == wanted)
    };
    let code = match claimed.as_str() {
        "%" | "percent" => return scale == Scale::Percent && currencies.is_empty(),
        "bps" | "bp" | "basis_points" | "basis points" => {
            return scale == Scale::Bps && currencies.is_empty();
        }
        "$" => return all_are(Currency::Dollar),
        "\u{a5}" => return all_are(Currency::Yen),
        "us$" => "USD".to_owned(),
        "c$" | "ca$" => "CAD".to_owned(),
        "a$" | "au$" => "AUD".to_owned(),
        "hk$" => "HKD".to_owned(),
        "\u{20ac}" => "EUR".to_owned(),
        "\u{a3}" => "GBP".to_owned(),
        "\u{20b9}" => "INR".to_owned(),
        other => other.to_ascii_uppercase(),
    };
    let dollar = matches!(code.as_str(), "USD" | "CAD" | "AUD" | "HKD" | "NZD" | "SGD");
    let named = |found: &Currency| matches!(found, Currency::Code(name) if *name == code);
    // A bare `$`, or one whose spaced prefix points to the same code, may accompany it.
    let agrees = |found: &Currency| match found {
        Currency::Dollar => dollar,
        Currency::Prefixed(name) => *name == code,
        _ => named(found),
    };
    currencies.iter().any(named) && currencies.iter().all(agrees)
}

/// Why this claim does not hold for the numbers in its matched quote, or `None`.
fn numeric_failure(numeric: &NumericClaim, numbers: &[QuotedNumber]) -> Option<&'static str> {
    let number = match numbers {
        [] => return Some("E_NUMBER_NOT_IN_SPAN"),
        [number] => &number.token,
        // Nothing says which of several numbers the claim is about.
        _ => return Some("E_NUMBER_UNBOUND"),
    };
    let Some((value, scale)) = number.value else {
        return Some("E_NUMBER_UNBOUND");
    };
    // A share (percent, bps) and a quantity are different claims, even when equal.
    let is_share = |scale: Scale| matches!(scale, Scale::Percent | Scale::Bps);
    if is_share(scale) != is_share(numeric.scale) || scale.apply(value) != Some(numeric.target) {
        return Some("E_SCALE_MISMATCH");
    }
    match &numeric.unit {
        Some(unit) if !unit_established(unit, scale, &number.currencies) => {
            Some("E_UNIT_NOT_ESTABLISHED")
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn document() -> BTreeMap<String, GroundingDocument> {
        BTreeMap::from([(
            "filing".to_owned(),
            GroundingDocument::new(
                "8-k.html",
                b"Revenue was $42.5 million.\nThe margin was 125 bps.".to_vec(),
            ),
        )])
    }

    fn claim_json(
        quote: &str,
        start: usize,
        end: usize,
        value: Option<&str>,
        scale: Option<&str>,
    ) -> String {
        let numeric = match (value, scale) {
            (Some(value), Some(scale)) => format!(",\"value\":{value},\"scale\":\"{scale}\""),
            _ => String::new(),
        };
        format!(
            "{{\"claim_id\":\"C1\",\"source\":\"filing\",\"quote\":{quote:?},\"byte_span\":{{\"start\":{start},\"end\":{end}}}{numeric}}}"
        )
    }

    fn claim_json_without_span(quote: &str) -> String {
        format!("{{\"claim_id\":\"C1\",\"source\":\"filing\",\"quote\":{quote:?}}}")
    }

    #[test]
    fn numeric_links_respect_html_boundaries_and_independent_scales() {
        for (document, quote, value, scale, passes) in [
            (
                "<table><tr><td>5.50%</td><td>02/2025</td></tr></table>",
                "5.50%",
                "5.5",
                "percent",
                true,
            ),
            (
                "<table><tr><td>10.00%</td><td>03/2024</td></tr></table>",
                "10.00%",
                "10",
                "percent",
                true,
            ),
            (
                "<table><tr><td>41</td><td>200</td></tr></table>",
                "41",
                "41",
                "units",
                true,
            ),
            (
                "<table><tr><td>41</td><td>200</td></tr></table>",
                "200",
                "200",
                "units",
                true,
            ),
            ("<p>10 to</p><p>20 million</p>", "10", "10", "units", true),
            ("<p>10 to 20 million</p>", "10", "10", "units", false),
            ("<p>11.00%/0.00%</p>", "11.00%", "11", "percent", true),
            ("<p>11.00%/0.00%</p>", "0.00%", "0", "percent", true),
            ("<p>100 bps/50 bps</p>", "100 bps", "100", "bps", true),
            ("<p>100 bps/50 bps</p>", "50 bps", "50", "bps", true),
            ("<p>9/30</p>", "9", "9", "units", false),
            ("<p>1/2</p>", "1", "1", "units", false),
            ("<p>10/20%</p>", "20%", "20", "percent", false),
            ("<span>3,080&nbsp;</span>", "3,080", "3080", "units", true),
            ("<p>5.50% 02/2025</p>", "5.50%", "5.5", "percent", true),
            ("<p>5.5 1/2</p>", "5.5", "5.5", "units", true),
            ("<p>5 1/2</p>", "5", "5", "units", false),
            ("<p>5 ½</p>", "5", "5", "units", false),
            ("<p>41 200</p>", "41", "41", "units", false),
            (
                "<p>Amounts in millions</p><table><tr><td>41</td><td>200</td></tr></table>",
                "41",
                "41",
                "units",
                false,
            ),
        ] {
            let docs = BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new("holding.html", document.as_bytes().to_vec()),
            )]);
            let start = document.find(quote).unwrap();
            let claims = claim_json(quote, start, start + quote.len(), Some(value), Some(scale));
            let claims = parse_claims_jsonl(claims.as_bytes()).unwrap();
            let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
            if passes {
                assert_eq!(report.outcome, Outcome::Pass, "{document}: {report:?}");
            } else {
                assert_eq!(report.outcome, Outcome::Fail, "{document}: {report:?}");
                assert!(
                    report
                        .results
                        .iter()
                        .any(|rule| rule.rule_id.ends_with("E_NUMBER_UNBOUND")),
                    "{document}: {report:?}"
                );
            }
        }
    }

    #[test]
    fn grounding_sign_opt_ins_require_the_whole_token_and_remain_per_claim() {
        for (document, quote, value, scale, accounting, spaced, passes) in [
            ("(100)", "(100)", -100.0, "units", false, false, false),
            ("(100)", "(100)", -100.0, "units", true, false, true),
            ("(100)", "100", -100.0, "units", true, false, false),
            ("(0)", "(0)", 0.0, "units", true, false, true),
            ("(0.00%)", "(0.00%)", 0.0, "percent", true, false, true),
            ("(1.25%)", "(1.25%)", -1.25, "percent", true, false, true),
            ("(1.25)%", "(1.25)%", -1.25, "percent", true, false, true),
            (
                "(5.0) million",
                "(5.0) million",
                -5.0,
                "millions",
                true,
                false,
                true,
            ),
            ("($4.50)", "($4.50)", -4.50, "units", true, false, true),
            ("(-5)", "(-5)", -5.0, "units", true, false, false),
            ("(+5)", "(+5)", -5.0, "units", true, false, false),
            ("(5", "5", 5.0, "units", true, false, false),
            (
                "Index - 1.15%",
                "- 1.15%",
                -1.15,
                "percent",
                false,
                false,
                false,
            ),
            (
                "Index - 1.15%",
                "- 1.15%",
                -1.15,
                "percent",
                false,
                true,
                true,
            ),
            (
                "Index − 1.15%",
                "− 1.15%",
                -1.15,
                "percent",
                false,
                true,
                true,
            ),
            (
                "Index - 1.15%",
                "1.15%",
                1.15,
                "percent",
                false,
                true,
                false,
            ),
            ("10 - 20", "- 20", -20.0, "units", false, true, false),
            ("10-20", "20", 20.0, "units", false, true, false),
            ("10 – 20", "20", 20.0, "units", false, true, false),
            (
                "<tr><td>-</td><td>20</td></tr>",
                "- 20",
                -20.0,
                "units",
                false,
                true,
                false,
            ),
            (
                "<tr><td>-</td><td>20</td></tr>",
                "- 20",
                -20.0,
                "units",
                false,
                false,
                false,
            ),
            (
                "<tr><td>-</td><td>&nbsp;</td><td>20</td></tr>",
                "- 20",
                -20.0,
                "units",
                false,
                true,
                false,
            ),
            ("COVID-19", "19", 19.0, "units", false, true, false),
            (
                "<td>(0.00)</td><td>%</td>",
                "(0.00) %",
                0.0,
                "percent",
                true,
                false,
                false,
            ),
        ] {
            let docs = BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new("holding.html", document.as_bytes().to_vec()),
            )]);
            let input = json!({
                "claim_id": "C1", "source": "filing", "quote": quote, "value": value, "scale": scale,
                "sign_convention": if accounting { "accounting_parens" } else { "strict" },
                "allow_spaced_minus": spaced,
            });
            let claims = parse_claims_jsonl(input.to_string().as_bytes()).unwrap();
            let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
            assert_eq!(
                report.outcome == Outcome::Pass,
                passes,
                "{document} {quote}: {report:?}"
            );
        }
    }

    #[test]
    fn explicit_span_includes_trailing_nonbreaking_space_in_inline_markup() {
        let text = "Value <span>3,080&nbsp;</span> was reported.";
        let start = text.find("<span>").unwrap();
        let end = text.find("</span>").unwrap() + "</span>".len();
        let input = claim_json("3,080", start, end, Some("3080"), Some("units"));
        let claims = parse_claims_jsonl(input.as_bytes()).unwrap();
        let docs = BTreeMap::from([(
            "filing".to_owned(),
            GroundingDocument::new("holding.html", text.as_bytes().to_vec()),
        )]);
        let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
        assert_eq!(report.outcome, Outcome::Pass, "{report:?}");
    }

    #[test]
    fn numeric_affixes_do_not_cross_html_rows_or_blocks() {
        for (document, quote, value) in [
            (
                "<table><tr><td>3,080</td></tr><tr><td>B+T Group</td></tr></table>",
                "3,080",
                "3080",
            ),
            (
                "<table><tr><td>37,394</td></tr><tr><td>BP Veraison</td></tr></table>",
                "37,394",
                "37394",
            ),
            (
                "<table><tr><td>85</td></tr><tr><td>CR Fitness</td></tr></table>",
                "85",
                "85",
            ),
            (
                "<table><tr><td>50</td></tr><tr><td>PPT Group</td></tr></table>",
                "50",
                "50",
            ),
            ("<p>30</p><p>million entries</p>", "30", "30"),
            ("<div>USD</div><div>20</div>", "20", "20"),
            ("<div>minus</div><div>20</div>", "20", "20"),
            ("<p>50 *</p><p>million entries</p>", "50", "50"),
            ("<p>60 million</p><p>billion</p>", "60 million", "60"),
        ] {
            let start = document.find(quote).unwrap();
            let docs = BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new("holding.html", document.as_bytes().to_vec()),
            )]);
            let scale = if quote.ends_with(" million") {
                "millions"
            } else {
                "units"
            };
            for numeric in [None, Some(value)] {
                let input = claim_json(
                    quote,
                    start,
                    start + quote.len(),
                    numeric,
                    numeric.map(|_| scale),
                );
                let claims = parse_claims_jsonl(input.as_bytes()).unwrap();
                let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
                assert_eq!(report.outcome, Outcome::Pass, "{document}: {report:?}");
            }
        }
    }

    #[test]
    fn html_row_boundaries_do_not_lend_signs_or_currency() {
        for (document, value, unit) in [
            ("<div>-</div><div>20</div>", -20, None),
            (
                "<table><tr><td>$</td></tr><tr><td>20</td></tr></table>",
                20,
                Some("$"),
            ),
            (
                "<table><tr><td>20</td></tr><tr><td>US dollars</td></tr></table>",
                20,
                Some("USD"),
            ),
        ] {
            let docs = BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new("holding.html", document.as_bytes().to_vec()),
            )]);
            let input = json!({
                "claim_id": "C1", "source": "filing", "quote": "20",
                "value": value, "scale": "units", "unit": unit, "allow_spaced_minus": true,
            });
            let claims = parse_claims_jsonl(input.to_string().as_bytes()).unwrap();
            let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
            assert_eq!(report.outcome, Outcome::Fail, "{document}: {report:?}");
        }
    }

    #[test]
    fn numeric_grounding_refuses_percent_across_html_cells() {
        let text = "<table><tr><td>(0.00)</td><td>%</td></tr></table>";
        let docs = BTreeMap::from([(
            "filing".to_owned(),
            GroundingDocument::new("holding.html", text.as_bytes().to_vec()),
        )]);
        let quote = "(0.00)";
        let start = text.find(quote).unwrap();
        let claims = claim_json(
            quote,
            start,
            start + quote.len(),
            Some("0"),
            Some("percent"),
        );
        let claims = parse_claims_jsonl(claims.as_bytes()).unwrap();
        let report = evaluate(&claims, &docs, "sha256:claims", None).unwrap();
        assert_eq!(report.outcome, Outcome::Fail);
        assert!(
            report
                .results
                .iter()
                .any(|rule| { rule.rule_id.ends_with("E_NUMBER_NOT_IN_SPAN") })
        );
    }

    #[test]
    fn exact_and_whitespace_quotes_and_numeric_scales_pass() {
        let bytes = b"Revenue was $42.5 million.";
        let exact = parse_claims_jsonl(
            claim_json(
                "Revenue was $42.5 million.",
                0,
                bytes.len(),
                Some("42.5"),
                Some("millions"),
            )
            .as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&exact, &document(), "sha256:claims", None).expect("evaluates");
        assert_eq!(report.outcome, Outcome::Pass);
        assert!(
            report
                .results
                .iter()
                .all(|result| result.affected.is_empty())
        );

        let whitespace = parse_claims_jsonl(
            claim_json("Revenue was $42.5   million.", 0, bytes.len(), None, None).as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&whitespace, &document(), "sha256:claims", None).expect("evaluates");
        assert_eq!(report.outcome, Outcome::Pass);
    }

    #[test]
    fn fabricated_quote_and_wrong_span_are_distinct_failures() {
        let fabricated = parse_claims_jsonl(
            claim_json("Revenue was $99 million.", 0, 24, None, None).as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&fabricated, &document(), "sha256:claims", None).expect("evaluates");
        assert!(report.results[0].rule_id.ends_with("E_QUOTE_NOT_FOUND"));

        let wrong_span = parse_claims_jsonl(
            claim_json("Revenue was $42.5 million.", 1, 25, None, None).as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&wrong_span, &document(), "sha256:claims", None).expect("evaluates");
        assert!(report.results[0].rule_id.ends_with("E_SPAN_MISMATCH"));
    }

    #[test]
    fn wrong_scale_fails_and_missing_number_is_not_in_span() {
        let wrong_scale = parse_claims_jsonl(
            claim_json(
                "Revenue was $42.5 million.",
                0,
                26,
                Some("42.5"),
                Some("thousands"),
            )
            .as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&wrong_scale, &document(), "sha256:claims", None).expect("evaluates");
        assert!(
            report
                .results
                .iter()
                .any(|result| result.rule_id.ends_with("E_SCALE_MISMATCH"))
        );

        let missing = parse_claims_jsonl(
            claim_json("The margin was 125 bps.", 0, 10, Some("125"), Some("bps")).as_bytes(),
        )
        .expect("claim parses");
        let report = evaluate(&missing, &document(), "sha256:claims", None).expect("evaluates");
        assert!(
            report
                .results
                .iter()
                .any(|result| result.rule_id.ends_with("E_NUMBER_NOT_IN_SPAN"))
        );
    }

    #[test]
    fn every_supported_scale_uses_exact_decimal_arithmetic() {
        let bytes =
            b"units 7; thousands 8 thousand; millions 9 million; percent 4.25%; bps 125 bps";
        let specifications = [
            ("units", "7", "7", "units"),
            ("thousands", "8 thousand", "8", "thousands"),
            ("millions", "9 million", "9", "millions"),
            ("percent", "4.25%", "4.25", "percent"),
            ("bps", "125 bps", "125", "bps"),
        ];
        let lines = specifications
            .iter()
            .map(|(claim_id, quote, value, scale)| {
                let start = bytes
                    .windows(quote.len())
                    .position(|window| window == quote.as_bytes())
                    .expect("scale fixture contains quote");
                json!({
                    "claim_id": claim_id,
                    "source": "filing",
                    "quote": quote,
                    "byte_span": {"start": start, "end": start + quote.len()},
                    "value": value.parse::<f64>().expect("test value"),
                    "scale": scale
                })
                .to_string()
            })
            .collect::<Vec<_>>()
            .join("\n");
        let claims = parse_claims_jsonl(lines.as_bytes()).expect("claims parse");
        let docs = BTreeMap::from([(
            "filing".to_owned(),
            GroundingDocument::new("scales.txt", bytes.to_vec()),
        )]);
        let report = evaluate(&claims, &docs, "sha256:claims", None).expect("evaluates");
        assert_eq!(report.outcome, Outcome::Pass);
        assert_eq!(report.summary.total_rules, 10);
        assert!(
            report
                .results
                .iter()
                .all(|result| result.affected.is_empty())
        );
    }

    #[test]
    fn lock_v0_sha256_and_blake3_prefixes_pin_documents() {
        let docs = document();
        let bytes = &docs["filing"].bytes;
        let sha = sha256_hash(bytes);
        let blake = format!("blake3:{}", blake3::hash(bytes).to_hex());
        for (name, hash) in [("sha.lock.json", sha), ("blake.lock.json", blake)] {
            let lock = format!(
                r#"{{"version":"lock.v0","members":[{{"path":"8-k.html","bytes_hash":"{hash}"}}]}}"#
            );
            let result = verify_locks(&[(name.to_owned(), lock.into_bytes())], &docs)
                .expect("lock should verify");
            assert_eq!(result["filing"].locks, vec![name]);
        }
    }

    #[test]
    fn html_tags_entities_and_cross_tag_whitespace_are_normalized() {
        let bytes = b"<p>Real&nbsp;<b>&amp;</b>\ntext</p>";
        let start = 0;
        let end = bytes.len();
        let claims =
            parse_claims_jsonl(claim_json("Real & text", start, end, None, None).as_bytes())
                .expect("claim parses");
        let report = evaluate(
            &claims,
            &BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new("fixture.html", bytes.to_vec()),
            )]),
            "sha256:claims",
            None,
        )
        .expect("evaluates");
        assert_eq!(report.outcome, Outcome::Pass);
    }

    #[test]
    fn omitted_span_refuses_ambiguous_visible_matches_with_count() {
        let claims = parse_claims_jsonl(claim_json_without_span("Repeated").as_bytes())
            .expect("claim parses");
        let error = evaluate(
            &claims,
            &BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new(
                    "fixture.html",
                    b"<p>Repeated</p><div>Repeated</div>".to_vec(),
                ),
            )]),
            "sha256:claims",
            None,
        )
        .expect_err("ambiguous quote must refuse");
        assert_eq!(
            error,
            GroundingError::AmbiguousQuote {
                claim_id: "C1".to_owned(),
                match_count: 2,
            }
        );
    }

    #[test]
    fn script_and_comment_text_are_not_visible_to_quote_search() {
        let claims =
            parse_claims_jsonl(claim_json_without_span("hidden").as_bytes()).expect("claim parses");
        let report = evaluate(
            &claims,
            &BTreeMap::from([(
                "filing".to_owned(),
                GroundingDocument::new(
                    "fixture.html",
                    b"<!-- hidden --><script>hidden</script><p>visible</p>".to_vec(),
                ),
            )]),
            "sha256:claims",
            None,
        )
        .expect("non-ambiguous hidden quote is a domain failure");
        assert_eq!(report.outcome, Outcome::Fail);
        assert!(report.results[0].rule_id.ends_with("E_QUOTE_NOT_FOUND"));
    }
}
