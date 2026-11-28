//! Which rules need the string reading of a JSON binding (bd-yty).
//!
//! DuckDB's JSON reader loads date-, time- and UUID-like strings as those types, so different
//! strings can compare equal. That typed reading is left exactly as it is. A second
//! connection, built by [`crate::prepare_string_context`], loads the same bindings with
//! those columns as VARCHAR. Being a separate database, it is invisible to every statement
//! run against the typed one.

use std::collections::{BTreeMap, BTreeSet};

use verify_core::constraint::{
    Binding, Check, ColumnReference, MembershipOperand, PredicateExpression, PredicateOperand, Rule,
};

use crate::{BindingRegistry, bindings::inferred_from_strings, duckdb_type_is_temporal};

/// By binding, the columns the JSON reader typed from what their strings look like.
#[derive(Debug, Clone, Default)]
pub struct LookalikeColumns(BTreeMap<String, BTreeSet<String>>);

/// One column a rule reads, and whether it only asks if values are equal.
struct Use<'a> {
    binding: &'a str,
    column: &'a str,
    equality: bool,
}

impl LookalikeColumns {
    pub fn of(registry: &BindingRegistry) -> Self {
        Self(
            registry
                .iter()
                .filter_map(|(name, loaded)| {
                    let columns: BTreeSet<String> = loaded
                        .columns()
                        .iter()
                        .filter(|column| inferred_from_strings(loaded.format(), column))
                        .map(|column| column.name.clone())
                        .collect();
                    (!columns.is_empty()).then(|| (name.to_owned(), columns))
                })
                .collect(),
        )
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn contains(&self, binding: &str, column: &str) -> bool {
        self.0
            .get(binding)
            .is_some_and(|columns| columns.contains(column))
    }

    /// Whether some binding has such a column among its key fields.
    pub fn has_lookalike_key(&self, declared: &[Binding]) -> bool {
        declared.iter().any(|binding| {
            binding
                .key_fields
                .iter()
                .any(|key| self.contains(&binding.name, key))
        })
    }

    /// Whether a predicate, unique or foreign_key rule is decided on the string reading.
    /// It must use such a column, and use every such column only to test equality (`eq`,
    /// `ne`, `in`, unique, foreign_key). None of them may be a key field: keys keep their
    /// typed reading ([`crate::StringKeys::AsTyped`]), and a rule that reads one would
    /// compare the two readings with each other.
    ///
    /// One ordering, extremum or presence test of such a column keeps the whole rule on the
    /// typed reading: a rule answered half from each could pass where neither would.
    /// `query_zero_rows` is not decided here; it runs on both readings.
    pub fn rule_compares_strings(&self, rule: &Rule, declared: &[Binding]) -> bool {
        let mut found = false;
        for used in column_uses(&rule.check) {
            if self.contains(used.binding, used.column) {
                if !used.equality || is_key(declared, used.binding, used.column) {
                    return false;
                }
                found = true;
            }
        }
        found
    }
}

fn is_key(declared: &[Binding], binding: &str, column: &str) -> bool {
    declared.iter().any(|candidate| {
        candidate.name == binding && candidate.key_fields.iter().any(|key| key == column)
    })
}

/// The columns a rule reads.
fn column_uses(check: &Check) -> Vec<Use<'_>> {
    let mut uses = Vec::new();
    match check {
        Check::Unique { binding, columns } => {
            equalities(&mut uses, binding, columns);
        }
        Check::ForeignKey {
            binding,
            columns,
            ref_binding,
            ref_columns,
        } => {
            equalities(&mut uses, binding, columns);
            equalities(&mut uses, ref_binding, ref_columns);
        }
        Check::Predicate { binding, expr } => {
            predicate_uses(binding, expr, &mut uses);
        }
        // None of these is a test of equality alone, so they keep the typed reading.
        Check::NotNull { .. }
        | Check::RowCount { .. }
        | Check::AggregateCompare { .. }
        | Check::QueryZeroRows { .. } => {}
    }
    uses
}

fn equalities<'a>(uses: &mut Vec<Use<'a>>, binding: &'a str, columns: &'a [String]) {
    uses.extend(columns.iter().map(|column| Use {
        binding,
        column,
        equality: true,
    }));
}

fn reference<'a>(anchor: &'a str, column: &'a ColumnReference, equality: bool) -> Use<'a> {
    Use {
        binding: column.binding.as_deref().unwrap_or(anchor),
        column: &column.column,
        equality,
    }
}

fn operand<'a>(anchor: &'a str, operand: &'a PredicateOperand, equality: bool) -> Option<Use<'a>> {
    match operand {
        PredicateOperand::Column(column) => Some(reference(anchor, column, equality)),
        PredicateOperand::Literal(_) => None,
    }
}

fn predicate_uses<'a>(
    anchor: &'a str,
    expression: &'a PredicateExpression,
    uses: &mut Vec<Use<'a>>,
) {
    match expression {
        PredicateExpression::Eq { eq: operands } | PredicateExpression::Ne { ne: operands } => {
            uses.extend(operands.iter().filter_map(|one| operand(anchor, one, true)));
        }
        PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => {
            uses.extend(
                operands
                    .iter()
                    .filter_map(|one| operand(anchor, one, false)),
            );
        }
        PredicateExpression::In { r#in: operands } => {
            uses.extend(operands.iter().filter_map(|member| match member {
                MembershipOperand::Operand(one) => operand(anchor, one, true),
                MembershipOperand::Set(_) => None,
            }));
        }
        PredicateExpression::Column(column)
        | PredicateExpression::IsNull { is_null: column }
        | PredicateExpression::IsBlank { is_blank: column } => {
            uses.push(reference(anchor, column, false));
        }
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                predicate_uses(anchor, expression, uses);
            }
        }
        PredicateExpression::Not { not } => predicate_uses(anchor, not, uses),
    }
}

/// A column as `(binding, field)`.
type Named<'a> = (&'a str, &'a str);

impl LookalikeColumns {
    /// Whether a rule tests such a column for equality with a date or time column that no
    /// JSON reader typed (CSV, workbook, Parquet). That is a comparison of dates by the
    /// documented rules, which the strings cannot make, so the rule stays typed as a whole.
    pub fn compares_with_a_typed_date(&self, rule: &Rule, registry: &BindingRegistry) -> bool {
        let typed_date = |(binding, field): Named<'_>| {
            !self.contains(binding, field)
                && registry
                    .get(binding)
                    .and_then(|loaded| loaded.column(field))
                    .is_some_and(|column| duckdb_type_is_temporal(&column.data_type))
        };
        compared_columns(&rule.check)
            .into_iter()
            .any(|(left, right)| {
                (self.contains(left.0, left.1) && typed_date(right))
                    || (self.contains(right.0, right.1) && typed_date(left))
            })
    }
}

/// The pairs of columns a rule tests for equality.
fn compared_columns(check: &Check) -> Vec<(Named<'_>, Named<'_>)> {
    match check {
        Check::ForeignKey {
            binding,
            columns,
            ref_binding,
            ref_columns,
        } => columns
            .iter()
            .zip(ref_columns)
            .map(|(column, referenced)| {
                (
                    (binding.as_str(), column.as_str()),
                    (ref_binding.as_str(), referenced.as_str()),
                )
            })
            .collect(),
        Check::Predicate { binding, expr } => {
            let mut pairs = Vec::new();
            predicate_pairs(binding, expr, &mut pairs);
            pairs
        }
        _ => Vec::new(),
    }
}

fn predicate_pairs<'a>(
    anchor: &'a str,
    expression: &'a PredicateExpression,
    pairs: &mut Vec<(Named<'a>, Named<'a>)>,
) {
    match expression {
        PredicateExpression::Eq { eq: operands } | PredicateExpression::Ne { ne: operands } => {
            if let [
                PredicateOperand::Column(left),
                PredicateOperand::Column(right),
            ] = operands
            {
                let named = |column: &'a ColumnReference| {
                    let binding = column.binding.as_deref().unwrap_or(anchor);
                    (binding, column.column.as_str())
                };
                pairs.push((named(left), named(right)));
            }
        }
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                predicate_pairs(anchor, expression, pairs);
            }
        }
        PredicateExpression::Not { not } => predicate_pairs(anchor, not, pairs),
        // `in` compares with literals; the others do not test equality.
        _ => {}
    }
}
