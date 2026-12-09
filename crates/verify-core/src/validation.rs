use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use serde::Serialize;
use serde_json::{Value, json};

use crate::constraint::{
    Check, ColumnReference, ConstraintSet, MembershipOperand, Portability, PredicateExpression,
    PredicateOperand, Rule,
};

/// Columns used by relational ordering, including extrema.
pub fn columns_ordered(check: &Check) -> BTreeSet<(String, String)> {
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
            predicate_orderings(expr, &mut comparisons);
            for operand in comparisons.into_iter().flatten() {
                if let PredicateOperand::Column(column) = operand {
                    let owner = column.binding.as_deref().unwrap_or(binding);
                    ordered.insert((owner.to_owned(), column.column.clone()));
                }
            }
        }
        _ => {}
    }
    ordered
}

pub fn declared_text_ordering(
    check: &Check,
    bindings: &[crate::constraint::Binding],
) -> Option<(String, String)> {
    columns_ordered(check)
        .into_iter()
        .find(|(binding, column)| {
            bindings.iter().any(|declared| {
                declared.name == *binding && declared.column_types.contains_key(column)
            })
        })
}

/// The two sides of every relational ordering operator in a predicate.
pub fn predicate_orderings<'a>(
    expression: &'a PredicateExpression,
    found: &mut Vec<&'a [PredicateOperand; 2]>,
) {
    match expression {
        PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => found.push(operands),
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                predicate_orderings(expression, found);
            }
        }
        PredicateExpression::Not { not } => predicate_orderings(not, found),
        _ => {}
    }
}

/// A column reference with an omitted binding resolved against its predicate anchor.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedColumnReference {
    pub binding: String,
    pub column: String,
}

/// Deterministic, execution-independent analysis of one predicate expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateAnalysis {
    pub anchor_binding: String,
    pub references: Vec<ResolvedColumnReference>,
    pub participating_bindings: Vec<String>,
    pub derived_portability: Portability,
}

/// A validated predicate paired with its rule identity.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedPredicate {
    pub rule_id: String,
    pub analysis: PredicateAnalysis,
}

/// Stable reasons shared by compiled-artifact and authoring validation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ConstraintValidationReason {
    PortabilityMismatch,
    UndeclaredReference,
    MissingKeyFields,
    EmptyKeyFields,
    KeyArityMismatch,
}

impl ConstraintValidationReason {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::PortabilityMismatch => "portability_mismatch",
            Self::UndeclaredReference => "undeclared_reference",
            Self::MissingKeyFields => "missing_key_fields",
            Self::EmptyKeyFields => "empty_key_fields",
            Self::KeyArityMismatch => "key_arity_mismatch",
        }
    }
}

/// A structured validation failure whose detail is ready for a refusal envelope.
#[derive(Debug, Clone, PartialEq)]
pub struct ConstraintValidationError {
    pub reason: ConstraintValidationReason,
    pub rule_id: String,
    pub detail: Value,
}

impl ConstraintValidationError {
    fn new(reason: ConstraintValidationReason, rule_id: &str, detail: Value) -> Self {
        Self {
            reason,
            rule_id: rule_id.to_owned(),
            detail,
        }
    }
}

impl fmt::Display for ConstraintValidationError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "{} for predicate rule {}",
            self.reason.as_str(),
            self.rule_id
        )
    }
}

impl std::error::Error for ConstraintValidationError {}

/// Resolves every column reference, preserving AST traversal order and duplicates.
pub fn analyze_predicate(
    anchor_binding: &str,
    expression: &PredicateExpression,
) -> PredicateAnalysis {
    let mut references = Vec::new();
    collect_expression_references(expression, anchor_binding, &mut references);

    let mut participating = BTreeSet::from([anchor_binding.to_owned()]);
    participating.extend(references.iter().map(|reference| reference.binding.clone()));
    let derived_portability = if participating
        .iter()
        .all(|binding| binding == anchor_binding)
    {
        Portability::Portable
    } else {
        Portability::BatchOnly
    };

    PredicateAnalysis {
        anchor_binding: anchor_binding.to_owned(),
        references,
        participating_bindings: participating.into_iter().collect(),
        derived_portability,
    }
}

/// Validates predicate declarations and key shape without reading relation data.
///
/// Returned analyses are sorted by rule ID. Runtime key validity, uniqueness, and
/// counterpart matching deliberately remain outside this pure protocol layer.
pub fn validate_constraint_predicates(
    constraints: &ConstraintSet,
) -> Result<Vec<ValidatedPredicate>, ConstraintValidationError> {
    let declared_bindings = constraints
        .bindings
        .iter()
        .map(|binding| (binding.name.as_str(), binding))
        .collect::<BTreeMap<_, _>>();
    let mut predicate_rules = constraints
        .rules
        .iter()
        .filter_map(predicate_rule)
        .collect::<Vec<_>>();
    predicate_rules.sort_by(|left, right| left.0.id.cmp(&right.0.id));

    let mut validated = Vec::with_capacity(predicate_rules.len());
    for (rule, anchor_binding, expression) in predicate_rules {
        let analysis = analyze_predicate(anchor_binding, expression);
        if rule.portability != analysis.derived_portability {
            return Err(ConstraintValidationError::new(
                ConstraintValidationReason::PortabilityMismatch,
                &rule.id,
                json!({
                    "reason": ConstraintValidationReason::PortabilityMismatch,
                    "rule_id": rule.id,
                    "declared_portability": rule.portability,
                    "derived_portability": analysis.derived_portability,
                    "participating_bindings": analysis.participating_bindings,
                }),
            ));
        }

        if let Some(binding) = analysis
            .participating_bindings
            .iter()
            .find(|binding| !declared_bindings.contains_key(binding.as_str()))
        {
            return Err(ConstraintValidationError::new(
                ConstraintValidationReason::UndeclaredReference,
                &rule.id,
                json!({
                    "reason": ConstraintValidationReason::UndeclaredReference,
                    "rule_id": rule.id,
                    "binding": binding,
                    "participating_bindings": analysis.participating_bindings,
                }),
            ));
        }

        if analysis.derived_portability == Portability::BatchOnly {
            let declarations = analysis
                .participating_bindings
                .iter()
                .map(|name| {
                    let key_fields = declared_bindings.get(name.as_str()).and_then(|binding| {
                        (!binding.key_fields.is_empty()).then(|| binding.key_fields.clone())
                    });
                    (name.clone(), key_fields)
                })
                .collect();
            validate_predicate_key_fields(
                &rule.id,
                anchor_binding,
                &analysis.participating_bindings,
                &declarations,
            )?;
        }

        validated.push(ValidatedPredicate {
            rule_id: rule.id.clone(),
            analysis,
        });
    }

    Ok(validated)
}

/// Validates key declarations for a binding-qualified predicate.
///
/// `None` represents an omitted declaration, while `Some(vec![])` represents an
/// explicitly empty declaration. The authoring lane can therefore reuse this
/// function before compilation, while compiled artifacts use `None` for the
/// legacy omitted representation.
pub fn validate_predicate_key_fields(
    rule_id: &str,
    anchor_binding: &str,
    participating_bindings: &[String],
    key_fields_by_binding: &BTreeMap<String, Option<Vec<String>>>,
) -> Result<(), ConstraintValidationError> {
    for binding in participating_bindings {
        match key_fields_by_binding.get(binding) {
            None | Some(None) => {
                return Err(key_fields_error(
                    ConstraintValidationReason::MissingKeyFields,
                    rule_id,
                    binding,
                    participating_bindings,
                    key_fields_by_binding,
                ));
            }
            Some(Some(key_fields)) if key_fields.is_empty() => {
                return Err(key_fields_error(
                    ConstraintValidationReason::EmptyKeyFields,
                    rule_id,
                    binding,
                    participating_bindings,
                    key_fields_by_binding,
                ));
            }
            Some(Some(_)) => {}
        }
    }

    let expected_fields = match key_fields_by_binding.get(anchor_binding) {
        None | Some(None) => {
            return Err(key_fields_error(
                ConstraintValidationReason::MissingKeyFields,
                rule_id,
                anchor_binding,
                participating_bindings,
                key_fields_by_binding,
            ));
        }
        Some(Some(key_fields)) if key_fields.is_empty() => {
            return Err(key_fields_error(
                ConstraintValidationReason::EmptyKeyFields,
                rule_id,
                anchor_binding,
                participating_bindings,
                key_fields_by_binding,
            ));
        }
        Some(Some(key_fields)) => key_fields,
    };
    for binding in participating_bindings {
        let Some(Some(actual_fields)) = key_fields_by_binding.get(binding) else {
            return Err(key_fields_error(
                ConstraintValidationReason::MissingKeyFields,
                rule_id,
                binding,
                participating_bindings,
                key_fields_by_binding,
            ));
        };
        if actual_fields.len() != expected_fields.len() {
            return Err(ConstraintValidationError::new(
                ConstraintValidationReason::KeyArityMismatch,
                rule_id,
                json!({
                    "reason": ConstraintValidationReason::KeyArityMismatch,
                    "rule_id": rule_id,
                    "binding": binding,
                    "anchor_binding": anchor_binding,
                    "expected_arity": expected_fields.len(),
                    "actual_arity": actual_fields.len(),
                    "participating_bindings": participating_bindings,
                    "key_fields_by_binding": key_fields_by_binding,
                }),
            ));
        }
    }

    Ok(())
}

/// Whether a rule is evaluated by the portable engine over materialized rows.
///
/// Query rules and binding-qualified predicates stay inside the batch engine
/// and never read a `Relation`. Both executors classify rules through this one
/// function so the portable and batch-only lanes cannot drift apart.
pub const fn routes_to_portable_engine(rule: &Rule) -> bool {
    match &rule.check {
        Check::QueryZeroRows { .. } => false,
        Check::Predicate { .. } => matches!(rule.portability, Portability::Portable),
        _ => true,
    }
}

/// The columns each binding must materialize for portable rule evaluation.
///
/// Portable rules read only their declared columns, their predicate operand
/// columns, and the binding's `key_fields` for failure localization. A binding
/// absent from the result is never read by the portable engine; a binding
/// present with an empty set is read for its row count alone. Columns no rule
/// references are never observed, so an executor may project them away instead
/// of materializing whole relations.
pub fn portable_relation_columns(
    constraints: &ConstraintSet,
) -> BTreeMap<String, BTreeSet<String>> {
    let mut columns: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for rule in constraints
        .rules
        .iter()
        .filter(|rule| routes_to_portable_engine(rule))
    {
        match &rule.check {
            Check::Unique {
                binding,
                columns: c,
            }
            | Check::NotNull {
                binding,
                columns: c,
            } => {
                columns
                    .entry(binding.clone())
                    .or_default()
                    .extend(c.iter().cloned());
            }
            Check::Predicate { binding, expr } => {
                let entry = columns.entry(binding.clone()).or_default();
                for reference in analyze_predicate(binding, expr).references {
                    entry.insert(reference.column);
                }
            }
            Check::RowCount { binding, .. } => {
                columns.entry(binding.clone()).or_default();
            }
            Check::AggregateCompare {
                binding, aggregate, ..
            } => {
                let entry = columns.entry(binding.clone()).or_default();
                for column in [
                    aggregate.sum.as_ref(),
                    aggregate.avg.as_ref(),
                    aggregate.min.as_ref(),
                    aggregate.max.as_ref(),
                ]
                .into_iter()
                .flatten()
                {
                    entry.insert(column.clone());
                }
            }
            Check::ForeignKey {
                binding,
                columns: c,
                ref_binding,
                ref_columns,
            } => {
                columns
                    .entry(binding.clone())
                    .or_default()
                    .extend(c.iter().cloned());
                columns
                    .entry(ref_binding.clone())
                    .or_default()
                    .extend(ref_columns.iter().cloned());
            }
            Check::QueryZeroRows { .. } => {}
        }
    }

    // Key fields localize every failure, so a read binding always carries them.
    for binding in &constraints.bindings {
        if let Some(entry) = columns.get_mut(&binding.name) {
            entry.extend(binding.key_fields.iter().cloned());
        }
    }

    columns
}

fn predicate_rule(rule: &Rule) -> Option<(&Rule, &str, &PredicateExpression)> {
    match &rule.check {
        Check::Predicate { binding, expr } => Some((rule, binding, expr)),
        _ => None,
    }
}

fn key_fields_error(
    reason: ConstraintValidationReason,
    rule_id: &str,
    binding: &str,
    participating_bindings: &[String],
    key_fields_by_binding: &BTreeMap<String, Option<Vec<String>>>,
) -> ConstraintValidationError {
    ConstraintValidationError::new(
        reason,
        rule_id,
        json!({
            "reason": reason,
            "rule_id": rule_id,
            "binding": binding,
            "participating_bindings": participating_bindings,
            "key_fields_by_binding": key_fields_by_binding,
        }),
    )
}

fn collect_expression_references(
    expression: &PredicateExpression,
    anchor_binding: &str,
    references: &mut Vec<ResolvedColumnReference>,
) {
    match expression {
        PredicateExpression::Column(reference) => {
            push_reference(reference, anchor_binding, references);
        }
        PredicateExpression::Eq { eq: operands }
        | PredicateExpression::Ne { ne: operands }
        | PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => {
            for operand in operands {
                collect_operand_reference(operand, anchor_binding, references);
            }
        }
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                collect_expression_references(expression, anchor_binding, references);
            }
        }
        PredicateExpression::Not { not: expression } => {
            collect_expression_references(expression, anchor_binding, references);
        }
        PredicateExpression::In { r#in: operands } => {
            for operand in operands {
                if let MembershipOperand::Operand(operand) = operand {
                    collect_operand_reference(operand, anchor_binding, references);
                }
            }
        }
        PredicateExpression::IsNull { is_null: reference }
        | PredicateExpression::IsBlank {
            is_blank: reference,
        } => push_reference(reference, anchor_binding, references),
    }
}

fn collect_operand_reference(
    operand: &PredicateOperand,
    anchor_binding: &str,
    references: &mut Vec<ResolvedColumnReference>,
) {
    if let PredicateOperand::Column(reference) = operand {
        push_reference(reference, anchor_binding, references);
    }
}

fn push_reference(
    reference: &ColumnReference,
    anchor_binding: &str,
    references: &mut Vec<ResolvedColumnReference>,
) {
    references.push(ResolvedColumnReference {
        binding: reference
            .binding
            .as_deref()
            .unwrap_or(anchor_binding)
            .to_owned(),
        column: reference.column.clone(),
    });
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::json;

    use super::{
        ConstraintValidationReason, analyze_predicate, portable_relation_columns,
        routes_to_portable_engine, validate_constraint_predicates, validate_predicate_key_fields,
    };
    use crate::CONSTRAINT_VERSION;
    use crate::constraint::{
        Aggregate, Binding, BindingKind, Check, Comparison, ConstraintSet, Portability,
        PredicateExpression, Rule, Severity,
    };

    fn expression(value: serde_json::Value) -> PredicateExpression {
        serde_json::from_value(value).expect("test predicate should parse")
    }

    fn binding(name: &str, key_fields: &[&str]) -> Binding {
        Binding {
            name: name.to_owned(),
            kind: BindingKind::Relation,
            key_fields: key_fields.iter().map(|field| (*field).to_owned()).collect(),
            column_types: Default::default(),
        }
    }

    fn constraint(
        bindings: Vec<Binding>,
        portability: Portability,
        expression: PredicateExpression,
    ) -> ConstraintSet {
        ConstraintSet {
            version: CONSTRAINT_VERSION.to_owned(),
            constraint_set_id: "binding.qualified.test".to_owned(),
            bindings,
            rules: vec![Rule {
                id: "CHECK_VALUE".to_owned(),
                severity: Severity::Error,
                portability,
                check: Check::Predicate {
                    binding: "current".to_owned(),
                    expr: expression,
                },
            }],
        }
    }

    #[test]
    fn recursive_analysis_visits_every_expression_form_and_resolves_anchor_references() {
        let predicate = expression(json!({
            "and": [
                {"eq": [{"column": "eq_current"}, {"binding": "prior", "column": "eq_prior"}]},
                {"ne": [{"column": "ne_current"}, 0]},
                {"gt": [{"binding": "history", "column": "gt_history"}, 0]},
                {"gte": [{"column": "gte_current"}, 0]},
                {"lt": [{"column": "lt_current"}, 1]},
                {"lte": [{"column": "lte_current"}, 1]},
                {"or": [
                    {"is_null": {"binding": "prior", "column": "nullable"}},
                    {"not": {"is_blank": {"column": "blankable"}}}
                ]},
                {"in": [{"binding": "history", "column": "status"}, ["A", "B"]]}
            ]
        }));

        let analysis = analyze_predicate("current", &predicate);

        assert_eq!(analysis.derived_portability, Portability::BatchOnly);
        assert_eq!(
            analysis.participating_bindings,
            vec!["current", "history", "prior"]
        );
        assert_eq!(analysis.references.len(), 10);
        assert_eq!(analysis.references[0].binding, "current");
        assert_eq!(analysis.references[1].binding, "prior");
        assert_eq!(analysis.references[9].column, "status");
    }

    #[test]
    fn explicit_anchor_reference_remains_portable_without_key_fields() {
        let constraints = constraint(
            vec![binding("current", &[])],
            Portability::Portable,
            expression(json!({
                "eq": [
                    {"binding": "current", "column": "value"},
                    {"column": "expected"}
                ]
            })),
        );

        let validated = validate_constraint_predicates(&constraints)
            .expect("same-anchor predicate should be portable");

        assert_eq!(validated.len(), 1);
        assert_eq!(
            validated[0].analysis.derived_portability,
            Portability::Portable
        );
    }

    #[test]
    fn valid_binding_qualified_predicate_allows_different_physical_key_names() {
        let constraints = constraint(
            vec![
                binding("current", &["loan_id", "tranche_id"]),
                binding("prior", &["asset_number", "class_code"]),
            ],
            Portability::BatchOnly,
            expression(json!({
                "eq": [
                    {"column": "maturity_date"},
                    {"binding": "prior", "column": "maturity_date"}
                ]
            })),
        );

        validate_constraint_predicates(&constraints)
            .expect("positionally aligned keys should validate");
    }

    #[test]
    fn validation_reasons_and_details_are_stable() {
        let qualified = || {
            expression(json!({
                "eq": [
                    {"column": "value"},
                    {"binding": "prior", "column": "value"}
                ]
            }))
        };

        let mismatch = validate_constraint_predicates(&constraint(
            vec![binding("current", &["id"]), binding("prior", &["id"])],
            Portability::Portable,
            qualified(),
        ))
        .expect_err("declared portability must match analysis");
        assert_eq!(
            mismatch.reason,
            ConstraintValidationReason::PortabilityMismatch
        );
        assert_eq!(mismatch.detail["reason"], "portability_mismatch");

        let undeclared = validate_constraint_predicates(&constraint(
            vec![binding("current", &["id"])],
            Portability::BatchOnly,
            qualified(),
        ))
        .expect_err("every resolved binding must be declared");
        assert_eq!(
            undeclared.reason,
            ConstraintValidationReason::UndeclaredReference
        );
        assert_eq!(undeclared.detail["binding"], "prior");

        let missing = validate_constraint_predicates(&constraint(
            vec![binding("current", &["id"]), binding("prior", &[])],
            Portability::BatchOnly,
            qualified(),
        ))
        .expect_err("every participant needs key fields");
        assert_eq!(missing.reason, ConstraintValidationReason::MissingKeyFields);
        assert_eq!(missing.detail["binding"], "prior");

        let arity = validate_constraint_predicates(&constraint(
            vec![
                binding("current", &["id", "part"]),
                binding("prior", &["id"]),
            ],
            Portability::BatchOnly,
            qualified(),
        ))
        .expect_err("participant key arity must match the anchor");
        assert_eq!(arity.reason, ConstraintValidationReason::KeyArityMismatch);
        assert_eq!(arity.detail["expected_arity"], 2);
        assert_eq!(arity.detail["actual_arity"], 1);
    }

    #[test]
    fn reusable_key_validator_distinguishes_missing_from_explicitly_empty() {
        let participants = vec!["current".to_owned(), "prior".to_owned()];
        let missing = BTreeMap::from([
            ("current".to_owned(), Some(vec!["id".to_owned()])),
            ("prior".to_owned(), None),
        ]);
        let error =
            validate_predicate_key_fields("CHECK_VALUE", "current", &participants, &missing)
                .expect_err("missing key declaration should fail");
        assert_eq!(error.reason, ConstraintValidationReason::MissingKeyFields);

        let empty = BTreeMap::from([
            ("current".to_owned(), Some(vec!["id".to_owned()])),
            ("prior".to_owned(), Some(Vec::new())),
        ]);
        let error = validate_predicate_key_fields("CHECK_VALUE", "current", &participants, &empty)
            .expect_err("empty key declaration should fail");
        assert_eq!(error.reason, ConstraintValidationReason::EmptyKeyFields);
        assert_eq!(error.detail["reason"], "empty_key_fields");

        let malformed_participants = vec!["prior".to_owned()];
        let missing_anchor = BTreeMap::from([("prior".to_owned(), Some(vec!["id".to_owned()]))]);
        let error = validate_predicate_key_fields(
            "CHECK_VALUE",
            "current",
            &malformed_participants,
            &missing_anchor,
        )
        .expect_err("a missing anchor declaration should return an error, not panic");
        assert_eq!(error.reason, ConstraintValidationReason::MissingKeyFields);
        assert_eq!(error.detail["binding"], "current");
    }

    #[test]
    fn portable_columns_cover_only_what_rules_read() {
        let constraints = ConstraintSet {
            version: CONSTRAINT_VERSION.to_owned(),
            constraint_set_id: "tests.portable_columns".to_owned(),
            bindings: vec![
                binding("tape", &["loan_id"]),
                binding("reference", &["ref_id"]),
            ],
            rules: vec![
                Rule {
                    id: "UNIQUE_LOAN".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::Portable,
                    check: Check::Unique {
                        binding: "tape".to_owned(),
                        columns: vec!["loan_id".to_owned()],
                    },
                },
                Rule {
                    id: "BALANCE_POSITIVE".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::Portable,
                    check: Check::Predicate {
                        binding: "tape".to_owned(),
                        expr: expression(json!({"gt": [{"column": "balance"}, 0]})),
                    },
                },
                Rule {
                    id: "TAPE_TOTAL".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::Portable,
                    check: Check::AggregateCompare {
                        binding: "tape".to_owned(),
                        aggregate: Aggregate {
                            sum: Some("balance".to_owned()),
                            ..Aggregate::default()
                        },
                        compare: Comparison::default(),
                    },
                },
                Rule {
                    id: "TAPE_REFERENCES".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::Portable,
                    check: Check::ForeignKey {
                        binding: "tape".to_owned(),
                        columns: vec!["ref_id".to_owned()],
                        ref_binding: "reference".to_owned(),
                        ref_columns: vec!["id".to_owned()],
                    },
                },
            ],
        };

        let columns = portable_relation_columns(&constraints);

        // Read columns plus the binding key fields that localize failures, and
        // nothing else: an unreferenced column must never reach the executor.
        assert_eq!(
            columns["tape"].iter().cloned().collect::<Vec<_>>(),
            vec!["balance", "loan_id", "ref_id"]
        );
        assert_eq!(
            columns["reference"].iter().cloned().collect::<Vec<_>>(),
            vec!["id", "ref_id"]
        );
    }

    #[test]
    fn batch_only_rules_contribute_no_materialized_columns() {
        let constraints = ConstraintSet {
            version: CONSTRAINT_VERSION.to_owned(),
            constraint_set_id: "tests.batch_only_columns".to_owned(),
            bindings: vec![
                binding("current", &["loan_id"]),
                binding("prior", &["loan_id"]),
            ],
            rules: vec![
                Rule {
                    id: "MATURITY_IMMUTABLE".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::BatchOnly,
                    check: Check::Predicate {
                        binding: "current".to_owned(),
                        expr: expression(json!({
                            "eq": [
                                {"column": "maturity_date"},
                                {"binding": "prior", "column": "maturity_date"}
                            ]
                        })),
                    },
                },
                Rule {
                    id: "NO_ORPHANS".to_owned(),
                    severity: Severity::Error,
                    portability: Portability::BatchOnly,
                    check: Check::QueryZeroRows {
                        bindings: vec!["current".to_owned()],
                        query: "SELECT 1 WHERE 1 = 0".to_owned(),
                    },
                },
            ],
        };

        // Both lanes classify through routes_to_portable_engine, so a batch-only
        // run materializes nothing and cannot fail on a value DuckDB owns.
        assert!(!constraints.rules.iter().any(routes_to_portable_engine));
        assert!(portable_relation_columns(&constraints).is_empty());
    }

    #[test]
    fn row_count_reads_a_relation_without_reading_a_column() {
        let constraints = ConstraintSet {
            version: CONSTRAINT_VERSION.to_owned(),
            constraint_set_id: "tests.row_count_columns".to_owned(),
            bindings: vec![Binding {
                name: "tape".to_owned(),
                kind: BindingKind::Relation,
                key_fields: Vec::new(),
                column_types: Default::default(),
            }],
            rules: vec![Rule {
                id: "TAPE_NOT_EMPTY".to_owned(),
                severity: Severity::Error,
                portability: Portability::Portable,
                check: Check::RowCount {
                    binding: "tape".to_owned(),
                    compare: Comparison::default(),
                },
            }],
        };

        let columns = portable_relation_columns(&constraints);

        // Present means "rows are read"; empty means "no column is converted".
        assert!(columns["tape"].is_empty());
    }
}
