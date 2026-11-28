//! TRIAL for bd-qgt, not merged.
//!
//! DuckDB types each CSV column from its contents, and some typed values lose what the file
//! says: a number a double cannot hold, a date column that can be read two ways or in no
//! known way ([`crate::date_order`], which `infinity` and `epoch` fall under), `Infinity` and
//! `NaN`, a time fraction past microseconds. Different cells can then compare equal, or in
//! another order.
//!
//! The scoped refusal: a PASS that depends on such a column is not given. A predicate or
//! portable rule depends on the columns it reads, keys included. A query depends on every
//! loaded column, because SQL can read any loaded table. Nothing else changes: FAILs and
//! refusals stand, and no value is read differently.

use std::collections::BTreeSet;

use duckdb::Connection;
use verify_core::constraint::{
    Aggregate, Binding, Check, ColumnReference, MembershipOperand, PredicateExpression,
    PredicateOperand, Rule,
};

use crate::{BindingColumn, BindingRegistry, date_order::DateColumn, quote_identifier};

/// The columns of a freshly loaded CSV relation whose typed values may lose what the file
/// says. `reader` is the `read_csv_auto(...)` call that reads the same file with every column
/// as text. Where the two readings cannot be lined up, every candidate column is returned.
pub(crate) fn lossy_columns(
    connection: &Connection,
    relation_name: &str,
    reader: &str,
    columns: &[BindingColumn],
) -> BTreeSet<String> {
    let candidates: Vec<&BindingColumn> = columns
        .iter()
        .filter(|column| may_lose(&column.data_type))
        .collect();
    if candidates.is_empty() {
        return BTreeSet::new();
    }
    compare_readings(connection, relation_name, reader, columns, &candidates)
        .ok()
        .flatten()
        .unwrap_or_else(|| {
            candidates
                .iter()
                .map(|column| column.name.clone())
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
) -> duckdb::Result<Option<BTreeSet<String>>> {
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
    let mut lossy = BTreeSet::new();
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
                if loses(&column.data_type, &written, &typed) {
                    lossy.insert(column.name.clone());
                }
            }
        }
    }
    lossy.extend(
        candidates
            .iter()
            .zip(&dates)
            .filter(|(_, dates)| dates.is_ambiguous())
            .map(|(column, _)| column.name.clone()),
    );
    Ok(Some(lossy))
}

fn has_a_date(data_type: &str) -> bool {
    data_type.starts_with("DATE") || data_type.starts_with("TIMESTAMP")
}

fn loses(data_type: &str, written: &str, typed: &str) -> bool {
    if data_type == "DOUBLE" || data_type == "FLOAT" {
        // Non-finite, or a decimal text whose value the double does not print back.
        return match (decimal(written), decimal(typed)) {
            (Some(written), Some(held)) => written != held,
            _ => true,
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
    data_type.starts_with("TIME")
        && time
            .rsplit_once('.')
            .is_some_and(|(_, tail)| tail.bytes().take_while(u8::is_ascii_digit).count() > 6)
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

/// The flagged columns a PASS of `rule` would depend on, as `(binding, column)`.
pub fn lossy_reads(
    rule: &Rule,
    declared: &[Binding],
    registry: &BindingRegistry,
) -> BTreeSet<(String, String)> {
    let flagged = |binding: &str, column: &str| {
        registry
            .get(binding)
            .is_some_and(|loaded| loaded.lossy_columns().contains(column))
    };
    if matches!(rule.check, Check::QueryZeroRows { .. }) {
        return registry
            .iter()
            .flat_map(|(name, loaded)| {
                loaded
                    .lossy_columns()
                    .iter()
                    .map(|column| (name.to_owned(), column.clone()))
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
    reads.retain(|(binding, column)| flagged(binding, column));
    reads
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
