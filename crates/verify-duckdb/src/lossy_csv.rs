//! CSV columns whose values cannot be relied on (bd-qgt, bd-bap).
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
//! fixed-width year-first shape is exempt from both: its text order is its date order.
//!
//! The scoped refusal: a PASS that depends on such a column is not given. A predicate or
//! portable rule depends on the columns it reads, keys included. A query depends on every
//! loaded column, because SQL can read any loaded table; how a query orders text is not
//! looked into. Nothing else changes: FAILs and refusals stand, and no value is read
//! differently.

use std::collections::{BTreeMap, BTreeSet};

use duckdb::Connection;
use verify_core::constraint::{
    Aggregate, Binding, Check, ColumnReference, MembershipOperand, PredicateExpression,
    PredicateOperand, Rule,
};

use crate::{
    BindingColumn, BindingRegistry,
    date_order::{DateColumn, DateProblem},
    date_shape::TextColumn,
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
                "fill every cell with a number, or write every date as YYYY-MM-DD and leave a \
                 missing one empty; or compare the column without ordering it"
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
        };
    };
    let mut found = TextColumns::default();
    for (column, cells) in text.iter().zip(seen) {
        if cells.ordered_as_dates() {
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
    for binding in declared {
        if participants.contains(&binding.name) {
            reads.extend(
                binding
                    .key_fields
                    .iter()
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
    for (binding, column) in columns_ordered(&rule.check) {
        if registry
            .get(&binding)
            .is_some_and(|loaded| loaded.unordered_columns().contains(&column))
        {
            doubted
                .entry((binding, column))
                .or_insert(ColumnDoubt::TextOrder);
        }
    }
    doubted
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
        Check::Predicate { binding, expr } => predicate_orders(binding, expr, &mut ordered),
        Check::Unique { .. }
        | Check::NotNull { .. }
        | Check::ForeignKey { .. }
        | Check::RowCount { .. }
        | Check::QueryZeroRows { .. } => {}
    }
    ordered
}

fn predicate_orders(
    anchor: &str,
    expression: &PredicateExpression,
    ordered: &mut BTreeSet<(String, String)>,
) {
    match expression {
        PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => {
            for operand in operands {
                if let PredicateOperand::Column(column) = operand {
                    let binding = column.binding.as_deref().unwrap_or(anchor);
                    ordered.insert((binding.to_owned(), column.column.clone()));
                }
            }
        }
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                predicate_orders(anchor, expression, ordered);
            }
        }
        PredicateExpression::Not { not } => predicate_orders(anchor, not, ordered),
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
