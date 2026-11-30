//! Columns whose values cannot be relied on (bd-qgt, bd-bap). Most of this is about CSV.
//! JSON, JSON Lines and Parquet columns are checked only for numbers loading cannot keep
//! (bd-1t5).
//!
//! DuckDB types each CSV column from its contents, and some typed values lose what the file
//! says: a number a double cannot hold, a date column that can be read two ways or in no
//! known way ([`crate::date_order`], which `infinity` and `epoch` fall under), `Infinity` and
//! `NaN`, a time fraction past microseconds. Different cells can then compare equal, or in
//! another order.
//!
//! A column the reader keeps as text is compared character by character. Where it looks
//! like dates ([`crate::date_shape`]) it cannot be relied on for any use. Where a rule
//! orders it, a predicate `lt`, `lte`, `gt` or `gte` or an aggregate `min` or `max`, it
//! cannot be relied on for that, whatever it holds. A column whose cells all share one
//! fixed-width year-first shape is exempt from both, because between values of that shape
//! text order is date order. For ordering, the exemption therefore holds only where the
//! other side, a value or another such column, has the same shape.
//!
//! The scoped refusal: a PASS that depends on such a column is not given. A predicate or
//! portable rule depends on the columns it reads, keys included. A query depends on every
//! loaded column, because SQL can read any loaded table; how a query orders text is not
//! looked into. Nothing else changes: FAILs and refusals stand, and no value is read
//! differently.

use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
};

use duckdb::Connection;
use serde_json::{Number, Value, value::RawValue};
use verify_core::constraint::{
    Aggregate, Binding, Check, ColumnReference, MembershipOperand, PredicateExpression,
    PredicateOperand, Rule,
};

use crate::{
    BindingColumn, BindingRegistry,
    date_order::{DateColumn, DateProblem},
    date_shape::{TextColumn, year_first_shape},
    quote_identifier,
};

/// Why a column's values cannot be relied on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnDoubt {
    AmbiguousDate,
    UnreadableDate,
    NonFiniteNumber,
    InexactNumber,
    FineTime,
    /// The text of the file could not be lined up with the typed reading.
    Unchecked,
    /// Held as text, with values that look like dates.
    TextDate,
    /// Held as text, and ordered by a rule.
    TextOrder,
}

impl ColumnDoubt {
    /// The `reason` in the refusal detail.
    pub const fn reason(self) -> &'static str {
        match self {
            Self::AmbiguousDate => "ambiguous_date",
            Self::UnreadableDate => "unreadable_date",
            Self::NonFiniteNumber => "non_finite_number",
            Self::InexactNumber => "inexact_number",
            Self::FineTime => "fine_time",
            Self::Unchecked => "unchecked_column",
            Self::TextDate => "text_date",
            Self::TextOrder => "text_order",
        }
    }

    /// Why, in words that follow the column's name. No cell value appears.
    pub const fn why(self) -> &'static str {
        match self {
            Self::AmbiguousDate => "has dates that can be read as more than one day",
            Self::UnreadableDate => {
                "has dates that no one order of day, month and year reads, such as infinity, \
                 epoch or a mix of shapes"
            }
            Self::NonFiniteNumber => "holds NaN or Infinity, or a number too large to keep",
            Self::InexactNumber => "holds a number with more digits than can be kept exactly",
            Self::FineTime => "holds a time finer than a microsecond",
            Self::Unchecked => "could not be checked against the file's text",
            Self::TextDate => {
                "is held as text and has values that look like dates or times, so rules \
                 compare characters, not days or hours"
            }
            Self::TextOrder => {
                "is held as text, so ordering it compares characters, not numbers or dates"
            }
        }
    }

    /// What the user can do. Each is a change that keeps the column the same kind of data:
    /// quoting a number changes nothing, and an empty cell turns a column into text (which
    /// is why a text column of dates must be in the exempt shape).
    pub const fn fix(self) -> &'static str {
        match self {
            Self::AmbiguousDate => "write dates as YYYY-MM-DD",
            Self::UnreadableDate => "write every date as YYYY-MM-DD",
            Self::NonFiniteNumber => "put numbers there or remove those rows",
            Self::InexactNumber => {
                "write at most 15 significant digits; make a long identifier text, for example \
                 with a letter prefix, or supply it as a JSON string"
            }
            Self::FineTime => "keep at most six digits after the seconds",
            Self::Unchecked => "give the file one header row that names every column",
            Self::TextDate => {
                "write every date as YYYY-MM-DD, or a time of day as 24-hour HH:MM:SS, in one \
                 shape through the column, and leave a missing one empty"
            }
            Self::TextOrder => {
                "fill every cell with a number, or write every date as YYYY-MM-DD, leave a \
                 missing one empty and write what it is compared with in the same shape; or \
                 compare the column without ordering it"
            }
        }
    }
}

/// What the text columns of a CSV relation allow.
#[derive(Debug, Default)]
pub(crate) struct TextColumns {
    /// Columns no rule can rely on: they look like dates.
    pub(crate) doubted: BTreeMap<String, ColumnDoubt>,
    /// Columns whose text order may not be the order meant.
    pub(crate) unordered: BTreeSet<String>,
    /// Columns in one year-first shape, and that shape: their text order is the order meant
    /// only against values of the same shape.
    pub(crate) year_first: BTreeMap<String, String>,
}

/// Judges every column the typed reading holds as text. Where the cells cannot be read, no
/// text column is trusted.
pub(crate) fn text_columns(
    connection: &Connection,
    relation_name: &str,
    columns: &[BindingColumn],
) -> TextColumns {
    let text: Vec<&BindingColumn> = columns
        .iter()
        .filter(|column| column.data_type == "VARCHAR")
        .collect();
    if text.is_empty() {
        return TextColumns::default();
    }
    let Ok(seen) = see_text(connection, relation_name, &text) else {
        return TextColumns {
            doubted: text
                .iter()
                .map(|column| (column.name.clone(), ColumnDoubt::Unchecked))
                .collect(),
            unordered: text.iter().map(|column| column.name.clone()).collect(),
            year_first: BTreeMap::new(),
        };
    };
    let mut found = TextColumns::default();
    for (column, cells) in text.iter().zip(seen) {
        if let Some(shape) = cells.year_first() {
            found
                .year_first
                .insert(column.name.clone(), shape.to_owned());
            continue;
        }
        found.unordered.insert(column.name.clone());
        if cells.looks_like_dates() {
            found
                .doubted
                .insert(column.name.clone(), ColumnDoubt::TextDate);
        }
    }
    found
}

fn see_text(
    connection: &Connection,
    relation_name: &str,
    text: &[&BindingColumn],
) -> duckdb::Result<Vec<TextColumn>> {
    let selected = text
        .iter()
        .map(|column| quote_identifier(&column.name))
        .collect::<Vec<_>>()
        .join(", ");
    let mut statement = connection.prepare(&format!(
        "SELECT {selected} FROM {}",
        quote_identifier(relation_name)
    ))?;
    let mut rows = statement.query([])?;
    let mut seen = vec![TextColumn::default(); text.len()];
    while let Some(row) = rows.next()? {
        for (position, column) in seen.iter_mut().enumerate() {
            let cell: Option<String> = row.get(position)?;
            if let Some(cell) = cell {
                column.see(&cell);
            }
        }
    }
    Ok(seen)
}

/// The columns of a freshly loaded CSV relation whose typed values may lose what the file
/// says, and why. `reader` is the `read_csv_auto(...)` call that reads the same file with
/// every column as text. Where the two readings cannot be lined up, every candidate column
/// is returned.
pub(crate) fn lossy_columns(
    connection: &Connection,
    relation_name: &str,
    reader: &str,
    columns: &[BindingColumn],
) -> BTreeMap<String, ColumnDoubt> {
    let candidates: Vec<&BindingColumn> = columns
        .iter()
        .filter(|column| may_lose(&column.data_type))
        .collect();
    if candidates.is_empty() {
        return BTreeMap::new();
    }
    compare_readings(connection, relation_name, reader, columns, &candidates)
        .ok()
        .flatten()
        .unwrap_or_else(|| {
            candidates
                .iter()
                .map(|column| (column.name.clone(), ColumnDoubt::Unchecked))
                .collect()
        })
}

fn may_lose(data_type: &str) -> bool {
    ["DOUBLE", "FLOAT", "DATE", "TIME"]
        .iter()
        .any(|prefix| data_type.starts_with(prefix))
}

/// `None` where the text reading does not have the same columns and rows.
fn compare_readings(
    connection: &Connection,
    relation_name: &str,
    reader: &str,
    columns: &[BindingColumn],
    candidates: &[&BindingColumn],
) -> duckdb::Result<Option<BTreeMap<String, ColumnDoubt>>> {
    let mut describe = connection.prepare(&format!("DESCRIBE SELECT * FROM {reader}"))?;
    let names = describe
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<duckdb::Result<Vec<_>>>()?;
    let count = |from: &str| {
        connection.query_row(&format!("SELECT COUNT(*) FROM {from}"), [], |row| {
            row.get::<_, u64>(0)
        })
    };
    let relation = quote_identifier(relation_name);
    if !names.iter().eq(columns.iter().map(|column| &column.name))
        || count(reader)? != count(&relation)?
    {
        return Ok(None);
    }

    let selected = candidates
        .iter()
        .map(|column| {
            let name = quote_identifier(&column.name);
            format!("written.{name}, CAST(typed.{name} AS VARCHAR)")
        })
        .collect::<Vec<_>>()
        .join(", ");
    let mut statement = connection.prepare(&format!(
        "SELECT {selected} FROM (SELECT * FROM {reader}) AS written \
         POSITIONAL JOIN {relation} AS typed"
    ))?;
    let mut rows = statement.query([])?;
    let mut lossy = BTreeMap::new();
    // A date's order is a matter for the whole column, so it is judged after the last row.
    let mut dates = vec![DateColumn::default(); candidates.len()];
    while let Some(row) = rows.next()? {
        for (position, column) in candidates.iter().enumerate() {
            let written: Option<String> = row.get(2 * position)?;
            let typed: Option<String> = row.get(2 * position + 1)?;
            if let (Some(written), Some(typed)) = (written, typed) {
                if has_a_date(&column.data_type) {
                    dates[position].see(&written, &typed);
                }
                if let Some(doubt) = loses(&column.data_type, &written, &typed) {
                    let kept = lossy.entry(column.name.clone()).or_insert(doubt);
                    // Whatever else a column holds, a value with no number says most.
                    if doubt == ColumnDoubt::NonFiniteNumber {
                        *kept = doubt;
                    }
                }
            }
        }
    }
    lossy.extend(candidates.iter().zip(&dates).filter_map(|(column, dates)| {
        let doubt = match dates.problem()? {
            DateProblem::Ambiguous => ColumnDoubt::AmbiguousDate,
            DateProblem::Unreadable => ColumnDoubt::UnreadableDate,
        };
        Some((column.name.clone(), doubt))
    }));
    Ok(Some(lossy))
}

/// The columns of a JSON or JSON Lines relation holding a number that the loaded double does
/// not print back (bd-1t5). The numbers are read from the file's own text. Where the file
/// cannot be read as rows of the relation's columns, every candidate column is returned.
pub(crate) fn json_lossy_columns(
    path: &Path,
    columns: &[BindingColumn],
) -> BTreeMap<String, ColumnDoubt> {
    let candidates: BTreeSet<&str> = columns
        .iter()
        .filter(|column| matches!(column.data_type.as_str(), "DOUBLE" | "FLOAT"))
        .map(|column| column.name.as_str())
        .collect();
    if candidates.is_empty() {
        return BTreeMap::new();
    }
    std::fs::read(path)
        .ok()
        .and_then(|bytes| json_numbers(&bytes, columns, &candidates))
        .unwrap_or_else(|| {
            candidates
                .iter()
                .map(|column| ((*column).to_owned(), ColumnDoubt::Unchecked))
                .collect()
        })
}

type JsonRow<'a> = BTreeMap<String, &'a RawValue>;

/// `None` where the text is not objects, or arrays of objects, keyed by column names.
fn json_numbers(
    bytes: &[u8],
    columns: &[BindingColumn],
    candidates: &BTreeSet<&str>,
) -> Option<BTreeMap<String, ColumnDoubt>> {
    let names: BTreeSet<&str> = columns.iter().map(|column| column.name.as_str()).collect();
    let bytes = bytes.strip_prefix(b"\xef\xbb\xbf").unwrap_or(bytes);
    let mut lossy = BTreeMap::new();
    for document in serde_json::Deserializer::from_slice(bytes).into_iter::<&RawValue>() {
        let text = document.ok()?.get();
        let rows: Vec<JsonRow<'_>> = if text.starts_with('[') {
            serde_json::from_str(text).ok()?
        } else {
            vec![serde_json::from_str(text).ok()?]
        };
        for (name, written) in rows.iter().flatten() {
            if !names.contains(name.as_str()) {
                return None;
            }
            let written = written.get();
            let is_number =
                written.starts_with(|first: char| first == '-' || first.is_ascii_digit());
            if is_number
                && candidates.contains(name.as_str())
                && let Some(doubt) = loses_as_double(written)
            {
                lossy.insert(name.clone(), doubt);
            }
        }
    }
    Some(lossy)
}

/// The Parquet `DECIMAL` columns holding a value that the double `verify` reads it as does
/// not print back (bd-1t5). A `DECIMAL` of scale 0 arrives as an integer, and a `DOUBLE` is
/// binary at its source. `DECIMAL`s nested in lists or structs are not looked into.
pub(crate) fn parquet_lossy_columns(
    connection: &Connection,
    relation_name: &str,
    columns: &[BindingColumn],
) -> BTreeMap<String, ColumnDoubt> {
    columns
        .iter()
        .filter(|column| {
            let kind = column.data_type.as_str();
            kind.starts_with("DECIMAL(") && kind.ends_with(')') && !kind.ends_with(",0)")
        })
        .filter_map(|column| {
            let doubt = decimal_doubt(connection, relation_name, &column.name)
                .unwrap_or(Some(ColumnDoubt::Unchecked))?;
            Some((column.name.clone(), doubt))
        })
        .collect()
}

fn decimal_doubt(
    connection: &Connection,
    relation_name: &str,
    column: &str,
) -> duckdb::Result<Option<ColumnDoubt>> {
    let mut statement = connection.prepare(&format!(
        "SELECT CAST({} AS VARCHAR) FROM {}",
        quote_identifier(column),
        quote_identifier(relation_name)
    ))?;
    let mut rows = statement.query([])?;
    while let Some(row) = rows.next()? {
        let written: Option<String> = row.get(0)?;
        if let Some(doubt) = written.as_deref().and_then(loses_as_double) {
            return Ok(Some(doubt));
        }
    }
    Ok(None)
}

/// Whether the double nearest a number's text prints back as another number.
fn loses_as_double(written: &str) -> Option<ColumnDoubt> {
    let held = written.parse::<f64>().ok().and_then(Number::from_f64);
    match held {
        Some(held) => loses("DOUBLE", written, &held.to_string()),
        None => Some(ColumnDoubt::NonFiniteNumber),
    }
}

fn has_a_date(data_type: &str) -> bool {
    data_type.starts_with("DATE") || data_type.starts_with("TIMESTAMP")
}

fn loses(data_type: &str, written: &str, typed: &str) -> Option<ColumnDoubt> {
    if data_type == "DOUBLE" || data_type == "FLOAT" {
        // Non-finite, or a decimal text whose value the double does not print back.
        return match (decimal(written), decimal(typed)) {
            (Some(written), Some(held)) => (written != held).then_some(ColumnDoubt::InexactNumber),
            // A finite double always prints as a decimal.
            (_, None) => Some(ColumnDoubt::NonFiniteNumber),
            (None, Some(_)) => Some(ColumnDoubt::InexactNumber),
        };
    }
    // A time's fraction past microseconds. A dotted date is not a fraction.
    let time = if has_a_date(data_type) {
        written
            .trim()
            .split_once([' ', 'T'])
            .map_or("", |(_, time)| time)
    } else {
        written
    };
    (data_type.starts_with("TIME")
        && time
            .rsplit_once('.')
            .is_some_and(|(_, tail)| tail.bytes().take_while(u8::is_ascii_digit).count() > 6))
    .then_some(ColumnDoubt::FineTime)
}

/// Sign, significant digits and power of ten of a plain or scientific decimal text.
fn decimal(text: &str) -> Option<(bool, String, i64)> {
    let text = text.trim();
    let (negative, body) = match text.strip_prefix('-') {
        Some(rest) => (true, rest),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let (mantissa, exponent) = match body.split_once(['e', 'E']) {
        Some((mantissa, exponent)) => (mantissa, exponent.parse::<i64>().ok()?),
        None => (body, 0),
    };
    let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
    let all = format!("{whole}{fraction}");
    if all.is_empty() || !all.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    let mut power = exponent.checked_sub(i64::try_from(fraction.len()).ok()?)?;
    let mut digits = all.trim_start_matches('0').to_owned();
    while digits.ends_with('0') {
        digits.pop();
        power = power.checked_add(1)?;
    }
    if digits.is_empty() {
        return Some((false, String::new(), 0));
    }
    Some((negative, digits, power))
}

/// The columns a PASS of `rule` cannot rely on, as `(binding, column)`, and why.
pub fn lossy_reads(
    rule: &Rule,
    declared: &[Binding],
    registry: &BindingRegistry,
) -> BTreeMap<(String, String), ColumnDoubt> {
    if matches!(rule.check, Check::QueryZeroRows { .. }) {
        return registry
            .iter()
            .flat_map(|(name, loaded)| {
                loaded
                    .lossy_columns()
                    .iter()
                    .map(|(column, doubt)| ((name.to_owned(), column.clone()), *doubt))
            })
            .collect();
    }
    let mut reads = columns_read(&rule.check);
    let participants: BTreeSet<String> = reads.iter().map(|(binding, _)| binding.clone()).collect();
    // A predicate across bindings joins their rows on the keys' exact text where a key is a
    // `DECIMAL` (bd-7k7), so rounding cannot touch that join.
    let joined = matches!(rule.check, Check::Predicate { .. }) && participants.len() > 1;
    for binding in declared {
        if participants.contains(&binding.name) {
            let loaded = registry.get(&binding.name);
            let joined_exactly = |key: &str| {
                joined
                    && loaded
                        .and_then(|loaded| loaded.column(key))
                        .is_some_and(|column| column.data_type.starts_with("DECIMAL"))
            };
            reads.extend(
                binding
                    .key_fields
                    .iter()
                    .filter(|key| !joined_exactly(key))
                    .map(|key| (binding.name.clone(), key.clone())),
            );
        }
    }
    let mut doubted: BTreeMap<(String, String), ColumnDoubt> = reads
        .into_iter()
        .filter_map(|(binding, column)| {
            let doubt = *registry.get(&binding)?.lossy_columns().get(&column)?;
            Some(((binding, column), doubt))
        })
        .collect();
    // Ordering asks more of a column than reading it does. A reason that holds for any use
    // is the one given.
    let unordered = columns_ordered(&rule.check)
        .into_iter()
        .filter(|(binding, column)| {
            registry
                .get(binding)
                .is_some_and(|loaded| loaded.unordered_columns().contains(column))
        });
    for found in unordered.chain(ordered_against_another_shape(&rule.check, registry)) {
        doubted.entry(found).or_insert(ColumnDoubt::TextOrder);
    }
    doubted
}

/// The columns in a year-first shape that a predicate or aggregate rule puts in order against
/// something not written in that shape: a value, or a column not wholly in it.
fn ordered_against_another_shape(
    check: &Check,
    registry: &BindingRegistry,
) -> BTreeSet<(String, String)> {
    let mut found = BTreeSet::new();
    let shape_of = |binding: &str, column: &str| {
        registry
            .get(binding)?
            .year_first_columns()
            .get(column)
            .map(String::as_str)
    };
    let written_in = |value: &Value, shape: &str| {
        value
            .as_str()
            .and_then(year_first_shape)
            .is_some_and(|written| written == shape)
    };
    match check {
        // `min` and `max` give one of the column's values, which is then compared with the
        // threshold: every threshold has to be in the column's shape, whatever its operator.
        Check::AggregateCompare {
            binding,
            aggregate,
            compare,
        } => {
            let thresholds = [
                &compare.eq,
                &compare.ne,
                &compare.gt,
                &compare.gte,
                &compare.lt,
                &compare.lte,
            ];
            for column in [&aggregate.min, &aggregate.max].into_iter().flatten() {
                if let Some(shape) = shape_of(binding, column)
                    && !thresholds
                        .iter()
                        .copied()
                        .flatten()
                        .all(|value| written_in(value, shape))
                {
                    found.insert((binding.clone(), column.clone()));
                }
            }
        }
        Check::Predicate { binding, expr } => {
            let mut comparisons = Vec::new();
            orderings(expr, &mut comparisons);
            for [left, right] in comparisons {
                for (side, other) in [(left, right), (right, left)] {
                    let PredicateOperand::Column(column) = side else {
                        continue;
                    };
                    let owner = column.binding.as_deref().unwrap_or(binding);
                    let Some(shape) = shape_of(owner, &column.column) else {
                        continue;
                    };
                    let same = match other {
                        PredicateOperand::Literal(value) => written_in(value, shape),
                        PredicateOperand::Column(other) => {
                            let owner = other.binding.as_deref().unwrap_or(binding);
                            shape_of(owner, &other.column) == Some(shape)
                        }
                    };
                    if !same {
                        found.insert((owner.to_owned(), column.column.clone()));
                    }
                }
            }
        }
        Check::Unique { .. }
        | Check::NotNull { .. }
        | Check::ForeignKey { .. }
        | Check::RowCount { .. }
        | Check::QueryZeroRows { .. } => {}
    }
    found
}

/// The columns a predicate or aggregate rule puts in order. A query's SQL is not read.
fn columns_ordered(check: &Check) -> BTreeSet<(String, String)> {
    let mut ordered = BTreeSet::new();
    match check {
        Check::AggregateCompare {
            binding, aggregate, ..
        } => {
            ordered.extend(
                [&aggregate.min, &aggregate.max]
                    .into_iter()
                    .flatten()
                    .map(|column| (binding.clone(), column.clone())),
            );
        }
        Check::Predicate { binding, expr } => {
            let mut comparisons = Vec::new();
            orderings(expr, &mut comparisons);
            for operand in comparisons.into_iter().flatten() {
                if let PredicateOperand::Column(column) = operand {
                    let owner = column.binding.as_deref().unwrap_or(binding);
                    ordered.insert((owner.to_owned(), column.column.clone()));
                }
            }
        }
        Check::Unique { .. }
        | Check::NotNull { .. }
        | Check::ForeignKey { .. }
        | Check::RowCount { .. }
        | Check::QueryZeroRows { .. } => {}
    }
    ordered
}

/// The two sides of every `lt`, `lte`, `gt` and `gte` in a predicate.
fn orderings<'a>(expression: &'a PredicateExpression, found: &mut Vec<&'a [PredicateOperand; 2]>) {
    match expression {
        PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => found.push(operands),
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                orderings(expression, found);
            }
        }
        PredicateExpression::Not { not } => orderings(not, found),
        PredicateExpression::Eq { .. }
        | PredicateExpression::Ne { .. }
        | PredicateExpression::In { .. }
        | PredicateExpression::Column(_)
        | PredicateExpression::IsNull { .. }
        | PredicateExpression::IsBlank { .. } => {}
    }
}

/// The columns a predicate or portable rule names. A row count reads no value.
fn columns_read(check: &Check) -> BTreeSet<(String, String)> {
    let mut reads = BTreeSet::new();
    let mut add = |binding: &str, columns: &[String]| {
        reads.extend(
            columns
                .iter()
                .map(|column| (binding.to_owned(), column.clone())),
        );
    };
    match check {
        Check::Unique { binding, columns } | Check::NotNull { binding, columns } => {
            add(binding, columns);
        }
        Check::ForeignKey {
            binding,
            columns,
            ref_binding,
            ref_columns,
        } => {
            add(binding, columns);
            add(ref_binding, ref_columns);
        }
        Check::AggregateCompare {
            binding, aggregate, ..
        } => {
            let Aggregate {
                sum, avg, min, max, ..
            } = aggregate;
            let columns: Vec<String> = [sum, avg, min, max]
                .into_iter()
                .flatten()
                .cloned()
                .collect();
            add(binding, &columns);
        }
        Check::Predicate { binding, expr } => predicate_reads(binding, expr, &mut reads),
        Check::RowCount { .. } | Check::QueryZeroRows { .. } => {}
    }
    reads
}

fn predicate_reads(
    anchor: &str,
    expression: &PredicateExpression,
    reads: &mut BTreeSet<(String, String)>,
) {
    let mut add = |column: &ColumnReference| {
        let binding = column.binding.as_deref().unwrap_or(anchor);
        reads.insert((binding.to_owned(), column.column.clone()));
    };
    match expression {
        PredicateExpression::Eq { eq: operands }
        | PredicateExpression::Ne { ne: operands }
        | PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => {
            for operand in operands {
                if let PredicateOperand::Column(column) = operand {
                    add(column);
                }
            }
        }
        PredicateExpression::In { r#in: operands } => {
            for operand in operands {
                if let MembershipOperand::Operand(PredicateOperand::Column(column)) = operand {
                    add(column);
                }
            }
        }
        PredicateExpression::Column(column)
        | PredicateExpression::IsNull { is_null: column }
        | PredicateExpression::IsBlank { is_blank: column } => add(column),
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                predicate_reads(anchor, expression, reads);
            }
        }
        PredicateExpression::Not { not } => predicate_reads(anchor, not, reads),
    }
}
