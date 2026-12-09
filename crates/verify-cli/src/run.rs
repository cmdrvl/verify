use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use clap::{ArgAction, Args, ValueEnum};
use cmdrvl_core::hash::{Algorithm, hash_bytes};
use serde_json::{Map, Value, json};
use verify_core::{
    constraint::{
        Check, ConstraintSet, MembershipOperand, Portability, PredicateExpression,
        PredicateOperand, Rule,
    },
    order::sort_report,
    refusal::RefusalCode,
    report::{
        BindingReport, ExecutionMode, InputVerification, Outcome, ResultStatus, VerifyReport,
    },
    validation::{
        declared_text_ordering, portable_relation_columns, routes_to_portable_engine,
        validate_constraint_predicates,
    },
};
use verify_duckdb::{
    BatchBindingError, BatchBindingInput, BatchBindingLimits, BatchContext, BindingPredicateError,
    BindingRegistry, LockError, LookalikeColumns, StringKeys, duckdb_cell_to_protocol,
    duckdb_type_is_temporal, evaluate_binding_predicate, execute_query_rules, lossy_reads,
    prepare_batch_context, prepare_string_context, query_cells, quote_identifier, verify_locks,
};
use verify_engine::{Relation, SummaryEngine, portable_relation, portable_row};

use crate::redact::{ConstraintHash, ENV_KEY, KeyError, MIN_KEY_BYTES, RedactionKey};
use crate::witness::{self, WitnessInput};

pub const SHORTCUT_SUBCOMMAND: &str = "__shortcut__";

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, ValueEnum)]
pub enum FailOn {
    #[default]
    Any,
    Error,
}

#[derive(Debug, Clone, Args, Default)]
pub struct CommonRunArgs {
    #[arg(long = "lock", action = ArgAction::Append, value_name = "LOCKFILE")]
    pub locks: Vec<PathBuf>,
    #[arg(long, value_name = "N")]
    pub max_rows: Option<u64>,
    #[arg(long, value_name = "N")]
    pub max_bytes: Option<u64>,
    #[arg(long)]
    pub json: bool,
    #[arg(long, value_name = "N", value_parser = parse_sample_affected)]
    pub sample_affected: Option<usize>,
    #[arg(long)]
    pub no_witness: bool,
    /// Exit successfully on advisory warnings alone when set to error.
    #[arg(long, value_enum, default_value = "any")]
    pub fail_on: FailOn,
    /// Include raw failing keys and cell values (default output is redacted).
    #[arg(long)]
    pub explicit: bool,
}

#[derive(Debug, Clone, Args)]
pub struct RunArgs {
    #[arg(value_name = "COMPILED_CONSTRAINTS")]
    pub compiled_constraints: PathBuf,
    #[arg(long = "bind", action = ArgAction::Append, value_name = "NAME=PATH", required = true)]
    pub binds: Vec<String>,
    #[command(flatten)]
    pub common: CommonRunArgs,
}

#[derive(Debug, Clone, Args)]
pub struct ShortcutArgs {
    #[arg(value_name = "DATASET")]
    pub dataset: PathBuf,
    #[arg(long, value_name = "SOURCE", required = true)]
    pub rules: PathBuf,
    #[arg(long, value_name = "COLUMN")]
    pub key: Option<String>,
    #[command(flatten)]
    pub common: CommonRunArgs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RunExit {
    Pass,
    Advisory,
    Fail,
    Refusal,
}

impl RunExit {
    pub const fn exit_code(self) -> u8 {
        match self {
            Self::Pass | Self::Advisory => 0,
            Self::Fail => 1,
            Self::Refusal => 2,
        }
    }

    pub const fn witness_outcome(self) -> &'static str {
        match self {
            Self::Pass => "PASS",
            Self::Fail | Self::Advisory => "FAIL",
            Self::Refusal => "REFUSAL",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RunCommandResult {
    pub exit: RunExit,
    pub stdout: Option<String>,
    pub stderr: Option<String>,
}

fn parse_sample_affected(raw: &str) -> Result<usize, String> {
    let value = raw
        .parse::<usize>()
        .map_err(|_| format!("invalid value for --sample-affected: {raw}"))?;
    if value == 0 {
        Err("--sample-affected must be at least 1".to_owned())
    } else {
        Ok(value)
    }
}

impl RunCommandResult {
    pub fn refusal(report: VerifyReport, json_output: bool) -> Self {
        let rendered =
            serde_json::to_string(&report).expect("refusal reports must serialize to valid JSON");
        let message = report
            .refusal
            .as_ref()
            .map(|refusal| refusal.message.clone())
            .unwrap_or_else(|| "verify refused to evaluate safely".to_owned());

        if json_output {
            Self {
                exit: RunExit::Refusal,
                stdout: Some(rendered),
                stderr: None,
            }
        } else {
            Self {
                exit: RunExit::Refusal,
                stdout: None,
                stderr: Some(message),
            }
        }
    }

    pub(crate) fn append_warning(&mut self, warning: String) {
        match &mut self.stderr {
            Some(stderr) if !stderr.is_empty() => {
                stderr.push('\n');
                stderr.push_str(&warning);
            }
            Some(stderr) => stderr.push_str(&warning),
            None => self.stderr = Some(warning),
        }
    }
}

// ---------------------------------------------------------------------------
// Public entry points
// ---------------------------------------------------------------------------

pub fn execute(args: RunArgs) -> RunCommandResult {
    let mut column_types = BTreeMap::new();
    let key = match RedactionKey::from_env() {
        Ok(key) => key,
        Err(error) => {
            let mut result =
                RunCommandResult::refusal(redaction_key_refusal(error), args.common.json);
            append_witness_for_run(&args, &mut result, &column_types);
            return result;
        }
    };
    let mut report = match run_batch_inner(&args, key.as_ref(), &mut column_types) {
        Ok(report) | Err(report) => report,
    };
    redact_unless_explicit(&mut report, &args.common, key.as_ref());
    let mut result = execution_result(report, &args.common);
    append_witness_for_run(&args, &mut result, &column_types);
    result
}

pub fn execute_shortcut(args: ShortcutArgs) -> RunCommandResult {
    let mut column_types = BTreeMap::new();
    let key = match RedactionKey::from_env() {
        Ok(key) => key,
        Err(error) => {
            let mut result =
                RunCommandResult::refusal(redaction_key_refusal(error), args.common.json);
            append_witness_for_shortcut(&args, &mut result, &column_types);
            return result;
        }
    };
    let mut report = match run_shortcut_inner(&args, key.as_ref(), &mut column_types) {
        Ok(report) | Err(report) => report,
    };
    redact_unless_explicit(&mut report, &args.common, key.as_ref());
    let mut result = execution_result(report, &args.common);
    append_witness_for_shortcut(&args, &mut result, &column_types);
    result
}

pub(crate) fn redact_unless_explicit(
    report: &mut VerifyReport,
    common: &CommonRunArgs,
    key: Option<&RedactionKey>,
) {
    if common.explicit {
        return;
    }
    // `--sample-affected` limits only the human output; JSON always prints every entry.
    let emitted_per_rule = if common.json {
        None
    } else {
        common.sample_affected
    };
    crate::redact::redact_report(report, key, emitted_per_rule);
    crate::redact::redact_hashes(report, key, ConstraintHash::OfConstraints);
}

/// A set-but-unusable `VERIFY_REDACTION_KEY` is refused before any input is read. The message
/// and detail name the variable and the rule, never the key or its length.
pub(crate) fn redaction_key_refusal(error: KeyError) -> VerifyReport {
    batch_refusal(
        RefusalCode::RedactionKey,
        format!(
            "{ENV_KEY} is set but {}; it must be at least {MIN_KEY_BYTES} bytes",
            match error {
                KeyError::Empty => "empty",
                KeyError::TooShort => "too short",
            }
        ),
        json!({
            "env_var": ENV_KEY,
            "reason": error.reason(),
            "min_bytes": MIN_KEY_BYTES,
        }),
    )
}

// ---------------------------------------------------------------------------
// Batch run path  (verify run <compiled> --bind name=path ...)
// ---------------------------------------------------------------------------

fn run_batch_inner(
    args: &RunArgs,
    key: Option<&RedactionKey>,
    column_types: &mut BTreeMap<String, Value>,
) -> Result<VerifyReport, VerifyReport> {
    // 1. Read compiled constraints from disk.
    let constraint_bytes = std::fs::read(&args.compiled_constraints).map_err(|error| {
        batch_refusal(
            RefusalCode::Io,
            format!(
                "failed to read constraint file {}: {error}",
                args.compiled_constraints.display()
            ),
            json!({ "path": args.compiled_constraints.to_string_lossy() }),
        )
    })?;

    // 2. Compute content hash of the constraint file.
    let constraint_hash = sha256_of_bytes(&constraint_bytes);

    // 3. Parse JSON into ConstraintSet.
    let constraints: ConstraintSet =
        serde_json::from_slice(&constraint_bytes).map_err(|error| {
            batch_refusal_ctx(
                "",
                &constraint_hash,
                RefusalCode::BadConstraints,
                format!("failed to parse compiled constraints: {error}"),
                json!({ "error": error.to_string() }),
            )
        })?;

    // 4. Validate the compiled contract before reading any bound input.
    validate_compiled_constraints(&constraints, &constraint_hash)?;
    record_column_types(&constraints, column_types);

    // 5. Parse --bind NAME=PATH arguments.
    let inputs = parse_bind_args(&args.binds).map_err(|message| {
        batch_refusal_ctx(
            &constraints.constraint_set_id,
            &constraint_hash,
            RefusalCode::BadConstraints,
            message.clone(),
            json!({ "error": message }),
        )
    })?;

    // 6. Prepare DuckDB context (loads all bindings as temp tables).
    let limits = BatchBindingLimits {
        max_bytes: args.common.max_bytes,
        max_rows: args.common.max_rows,
    };
    let strings = StringReading::new(inputs.clone(), limits);
    let context = prepare_batch_context(&constraints, inputs, limits)
        .map_err(|error| load_refusal(&constraints, &constraint_hash, &error))?;

    // 7. Optional lock verification.
    let lock_results = verify_locks_if_present(
        &args.common,
        key,
        context.bindings(),
        &constraints.constraint_set_id,
        &constraint_hash,
    )?;

    // 8. Evaluate all rules.
    evaluate_batch(
        &constraints,
        &constraint_hash,
        context,
        strings,
        lock_results,
    )
}

// ---------------------------------------------------------------------------
// Shortcut path  (verify <dataset> --rules <authoring> [--key col])
// ---------------------------------------------------------------------------

fn run_shortcut_inner(
    args: &ShortcutArgs,
    key: Option<&RedactionKey>,
    column_types: &mut BTreeMap<String, Value>,
) -> Result<VerifyReport, VerifyReport> {
    // 1. Compile authoring YAML/SQL into a ConstraintSet.
    let mut constraints = compile_authoring(&args.rules)?;
    record_column_types(&constraints, column_types);

    // 2. --key supplies key_fields only where authoring declared none. One that disagrees
    //    with authored key_fields is refused: it never rewrites the authored contract.
    let mut supplied_key = None;
    if let Some(key) = &args.key
        && let Some(binding) = constraints.bindings.first_mut()
    {
        if binding.key_fields.is_empty() {
            if key.is_empty() {
                let detail = json!({ "binding": binding.name, "reason": "empty_key_fields" });
                return Err(batch_refusal_ctx(
                    &constraints.constraint_set_id,
                    &constraint_hash(&constraints),
                    RefusalCode::BadConstraints,
                    "--key must name a column".to_owned(),
                    detail,
                ));
            }
            binding.key_fields = vec![key.clone()];
            supplied_key = Some(key);
        } else if binding.key_fields != std::slice::from_ref(key) {
            let detail = json!({
                "binding": binding.name,
                "authored_key_fields": binding.key_fields,
                "cli_key_field": key,
            });
            let message = format!(
                "--key {key} conflicts with the authored key_fields of binding {}",
                binding.name
            );
            return Err(batch_refusal_ctx(
                &constraints.constraint_set_id,
                &constraint_hash(&constraints),
                RefusalCode::KeyConflict,
                message,
                detail,
            ));
        }
    }

    // 3. Hash the compiled constraints (serialized form).
    let constraint_hash = constraint_hash(&constraints);

    // 4. Determine the single binding name.
    let binding_name = constraints
        .bindings
        .first()
        .map(|b| b.name.clone())
        .ok_or_else(|| {
            batch_refusal_ctx(
                &constraints.constraint_set_id,
                &constraint_hash,
                RefusalCode::BadAuthoring,
                "compiled constraints declare no bindings".to_owned(),
                json!({}),
            )
        })?;

    // 5. Create single binding input.
    let inputs = vec![BatchBindingInput::new(&binding_name, &args.dataset)];
    let limits = BatchBindingLimits {
        max_bytes: args.common.max_bytes,
        max_rows: args.common.max_rows,
    };

    // 6. Prepare DuckDB context.
    let strings = StringReading::new(inputs.clone(), limits);
    let context = prepare_batch_context(&constraints, inputs, limits)
        .map_err(|error| load_refusal(&constraints, &constraint_hash, &error))?;

    // A key supplied on the command line must name a column.
    if let Some(column) = supplied_key
        && context
            .bindings()
            .get(&binding_name)
            .is_some_and(|loaded| loaded.column(column).is_none())
    {
        return Err(batch_refusal_ctx(
            &constraints.constraint_set_id,
            &constraint_hash,
            RefusalCode::FieldNotFound,
            format!("--key {column} names no column of binding {binding_name}"),
            json!({ "binding": binding_name, "cli_key_field": column }),
        ));
    }

    // 7. Optional lock verification.
    let lock_results = verify_locks_if_present(
        &args.common,
        key,
        context.bindings(),
        &constraints.constraint_set_id,
        &constraint_hash,
    )?;

    // 8. Evaluate all rules.
    evaluate_batch(
        &constraints,
        &constraint_hash,
        context,
        strings,
        lock_results,
    )
}

/// The hash of an in-memory contract, as the one-step path has no compiled file.
fn constraint_hash(constraints: &ConstraintSet) -> String {
    sha256_of_bytes(&serde_json::to_vec(constraints).expect("ConstraintSet serializes"))
}

fn load_refusal(
    constraints: &ConstraintSet,
    constraint_hash: &str,
    error: &BatchBindingError,
) -> VerifyReport {
    let r = error.to_refusal();
    VerifyReport::refusal(
        ExecutionMode::Batch,
        constraints.constraint_set_id.clone(),
        constraint_hash,
        r.code,
        r.message,
        error.detail(),
    )
}

/// The string readings of the bindings (bd-yty), each loaded only when a rule first needs it.
struct StringReading {
    inputs: Vec<BatchBindingInput>,
    limits: BatchBindingLimits,
    keys_as_written: Option<BatchContext>,
    keys_as_typed: Option<BatchContext>,
}

impl StringReading {
    fn new(inputs: Vec<BatchBindingInput>, limits: BatchBindingLimits) -> Self {
        Self {
            inputs,
            limits,
            keys_as_written: None,
            keys_as_typed: None,
        }
    }

    fn context(
        &mut self,
        constraints: &ConstraintSet,
        constraint_hash: &str,
        typed: &BindingRegistry,
        keys: StringKeys,
    ) -> Result<&BatchContext, VerifyReport> {
        let slot = match keys {
            StringKeys::AsWritten => &mut self.keys_as_written,
            StringKeys::AsTyped => &mut self.keys_as_typed,
        };
        let context = match slot.take() {
            Some(context) => context,
            None => {
                prepare_string_context(constraints, self.inputs.clone(), self.limits, typed, keys)
                    .map_err(|error| load_refusal(constraints, constraint_hash, &error))?
            }
        };
        Ok(slot.insert(context))
    }
}

// ---------------------------------------------------------------------------
// Core evaluation — shared by both run and shortcut paths
// ---------------------------------------------------------------------------

fn evaluate_batch(
    constraints: &ConstraintSet,
    constraint_hash: &str,
    context: BatchContext,
    mut strings: StringReading,
    lock_results: Option<BTreeMap<String, InputVerification>>,
) -> Result<VerifyReport, VerifyReport> {
    let (connection, registry) = context.into_parts();
    let lookalikes = LookalikeColumns::of(&registry);
    let compares_strings = |rule: &Rule| {
        lookalikes.rule_compares_strings(rule, &constraints.bindings)
            && !lookalikes.compares_with_a_typed_date(rule, &registry)
    };
    // Rules keep keys typed; queries read them as text. Without such a key the two string
    // readings are the same, and one serves both.
    let rule_keys = if lookalikes.has_lookalike_key(&constraints.bindings) {
        StringKeys::AsTyped
    } else {
        StringKeys::AsWritten
    };

    // Build binding reports with optional lock verification.
    let mut bindings = registry.binding_reports();
    if let Some(locks) = &lock_results {
        for (name, verification) in locks {
            if let Some(binding_report) = bindings.get_mut(name) {
                binding_report.input_verification = Some(verification.clone());
            }
        }
    }
    for rule in &constraints.rules {
        let ordered_text =
            declared_text_ordering(&rule.check, &constraints.bindings).or_else(|| {
                match &rule.check {
                    Check::QueryZeroRows { query, .. }
                        if verify_duckdb::query_rules::query_has_relational_order(query) =>
                    {
                        constraints.bindings.iter().find_map(|binding| {
                            binding
                                .column_types
                                .keys()
                                .next()
                                .map(|column| (binding.name.clone(), column.clone()))
                        })
                    }
                    _ => None,
                }
            });
        if let Some((binding, column)) = ordered_text {
            let mut report = VerifyReport::refusal(
                ExecutionMode::Batch,
                constraints.constraint_set_id.clone(),
                constraint_hash,
                RefusalCode::UnreliableColumn,
                "ordering declared text is not enabled",
                json!({"columns": [{"rule_id": rule.id, "binding": binding, "column": column, "reason": "text_order"}]}),
            );
            report.bindings = bindings;
            return Err(report);
        }
    }

    // Materialize DuckDB tables only when at least one rule routes to the
    // portable engine. Pure batch-only runs stay entirely inside DuckDB.
    // Each reading is materialized for its own rules only, so a column that only a
    // string rule reads cannot fail the typed load.
    let (string_rules, typed_rules): (Vec<Rule>, Vec<Rule>) = constraints
        .rules
        .iter()
        .cloned()
        .partition(&compares_strings);
    let typed = ConstraintSet {
        rules: typed_rules,
        ..constraints.clone()
    };
    let relations = if typed.rules.iter().any(routes_to_portable_engine) {
        materialize_all_bindings(&connection, &registry, &typed, constraint_hash)?
    } else {
        BTreeMap::new()
    };
    let by_string = ConstraintSet {
        rules: string_rules,
        ..constraints.clone()
    };
    let string_relations = if by_string.rules.iter().any(routes_to_portable_engine) {
        let second = strings.context(constraints, constraint_hash, &registry, rule_keys)?;
        materialize_all_bindings(
            second.connection(),
            second.bindings(),
            &by_string,
            constraint_hash,
        )?
    } else {
        BTreeMap::new()
    };

    // Initialize report.
    let mut report = VerifyReport::new(
        ExecutionMode::Batch,
        constraints.constraint_set_id.clone(),
        constraint_hash,
    );
    report.bindings = bindings;

    // Evaluate portable rules and binding-qualified batch predicates. Query
    // rules remain on their dedicated batch path below.
    for rule in &constraints.rules {
        let on_strings = compares_strings(rule);
        let relations = if on_strings {
            &string_relations
        } else {
            &relations
        };
        let result = match &rule.check {
            Check::QueryZeroRows { .. } => continue,
            Check::Predicate { .. } if rule.portability == Portability::BatchOnly => {
                let (connection, registry) = if on_strings {
                    let second =
                        strings.context(constraints, constraint_hash, &registry, rule_keys)?;
                    (second.connection(), second.bindings())
                } else {
                    (&connection, &registry)
                };
                evaluate_binding_predicate(rule, connection, registry).map_err(|error| {
                    binding_predicate_refusal(
                        constraints,
                        constraint_hash,
                        &report.bindings,
                        &error,
                    )
                })?
            }
            Check::Unique { .. } | Check::NotNull { .. } | Check::Predicate { .. } => {
                portable_row::evaluate_rule(rule, relations).map_err(|error| {
                    portable_row_refusal(constraints, constraint_hash, rule, &error)
                })?
            }
            Check::RowCount { .. } | Check::AggregateCompare { .. } | Check::ForeignKey { .. } => {
                portable_relation::evaluate_rule(rule, relations).map_err(|error| {
                    VerifyReport::refusal(
                        ExecutionMode::Batch,
                        constraints.constraint_set_id.clone(),
                        constraint_hash,
                        RefusalCode::BadConstraints,
                        format!("portable rule evaluation error: {error}"),
                        json!({ "rule_id": rule.id, "error": error.to_string() }),
                    )
                })?
            }
        };
        report.results.push(result);
    }

    // Execute query_zero_rows rules against DuckDB.
    for rule in &constraints.rules {
        if !matches!(rule.check, Check::QueryZeroRows { .. }) {
            continue;
        }
        let one = std::slice::from_ref(rule);
        let mut results = execute_query_rules(&connection, one).map_err(|error| {
            let r = error.to_refusal();
            VerifyReport::refusal(
                ExecutionMode::Batch,
                constraints.constraint_set_id.clone(),
                constraint_hash,
                r.code,
                r.message,
                error.detail(),
            )
        })?;
        // A query may read any loaded table, so wherever a binding has look-alike strings a
        // PASS also needs the string reading to find nothing (bd-yty).
        if !lookalikes.is_empty() {
            for result in &mut results {
                if result.status != ResultStatus::Pass {
                    continue;
                }
                let keys = StringKeys::AsWritten;
                let second = strings.context(constraints, constraint_hash, &registry, keys)?;
                // A query written for the typed columns may not run on the strings; it
                // then has no second answer and the typed one stands.
                if let Ok(mut found) = execute_query_rules(second.connection(), one)
                    && let Some(found) = found.pop()
                    && found.status == ResultStatus::Fail
                {
                    *result = found;
                }
            }
        }
        report.results.extend(results);
    }

    // Apply summary, determine outcome, sort.
    SummaryEngine::apply(&mut report);
    report.outcome = if report.summary.failed_rules > 0 {
        Outcome::Fail
    } else {
        Outcome::Pass
    };
    sort_report(&mut report);

    // A run does not PASS on a CSV column whose typed values cannot be relied on (bd-qgt).
    // A run that fails or refuses is left as it is.
    if report.outcome == Outcome::Pass
        && let Some(refusal) =
            unreliable_column_refusal(constraints, constraint_hash, &registry, &report.bindings)
    {
        return Err(refusal);
    }

    // A missing authored key cannot support a PASS. Keep rule failures and existing refusals.
    if report.outcome == Outcome::Pass {
        for binding in &constraints.bindings {
            if let Some(loaded) = registry.get(&binding.name)
                && let Some(column) = binding
                    .key_fields
                    .iter()
                    .find(|key| loaded.column(key).is_none())
            {
                return Err(batch_refusal_ctx(
                    &constraints.constraint_set_id,
                    constraint_hash,
                    RefusalCode::FieldNotFound,
                    format!(
                        "key_fields entry {column} names no column of binding {}",
                        binding.name
                    ),
                    json!({ "binding": binding.name, "key_field": column }),
                ));
            }
        }
    }

    Ok(report)
}

/// The detail lists each rule's reading of such a column. The message names each column
/// once, says why and says what to do; it holds no cell value, so redaction keeps it.
fn unreliable_column_refusal(
    constraints: &ConstraintSet,
    constraint_hash: &str,
    registry: &BindingRegistry,
    bindings: &BTreeMap<String, BindingReport>,
) -> Option<VerifyReport> {
    let mut listed = Vec::new();
    let mut named = BTreeMap::new();
    for rule in &constraints.rules {
        for ((binding, column), doubt) in lossy_reads(rule, &constraints.bindings, registry) {
            listed.push(
                json!({ "rule_id": rule.id, "binding": binding, "column": column,
                "reason": doubt.reason() }),
            );
            named.insert((binding, column), doubt);
        }
    }
    if named.is_empty() {
        return None;
    }
    let columns = named
        .iter()
        .map(|((binding, column), doubt)| {
            format!(
                "column {binding}.{column} {} (to fix: {})",
                doubt.why(),
                doubt.fix()
            )
        })
        .collect::<Vec<_>>()
        .join("; ");
    let queries = constraints
        .rules
        .iter()
        .any(|rule| matches!(rule.check, Check::QueryZeroRows { .. }));
    let scope = if queries {
        ". A query rule can read any loaded column, so each of these counts"
    } else {
        ""
    };
    let mut report = VerifyReport::refusal(
        ExecutionMode::Batch,
        constraints.constraint_set_id.clone(),
        constraint_hash,
        RefusalCode::UnreliableColumn,
        format!("verify cannot give a PASS here: {columns}{scope}"),
        json!({ "columns": listed }),
    );
    report.bindings = bindings.clone();
    Some(report)
}

fn validate_compiled_constraints(
    constraints: &ConstraintSet,
    constraint_hash: &str,
) -> Result<(), VerifyReport> {
    if constraints.version != verify_core::CONSTRAINT_VERSION {
        return Err(batch_refusal_ctx(
            &constraints.constraint_set_id,
            constraint_hash,
            RefusalCode::BadConstraints,
            format!(
                "unexpected constraint version: expected {}, got {}",
                verify_core::CONSTRAINT_VERSION,
                constraints.version
            ),
            json!({
                "expected_version": verify_core::CONSTRAINT_VERSION,
                "actual_version": constraints.version,
            }),
        ));
    }

    validate_constraint_predicates(constraints)
        .map(|_| ())
        .map_err(|error| {
            batch_refusal_ctx(
                &constraints.constraint_set_id,
                constraint_hash,
                RefusalCode::BadConstraints,
                format!("invalid compiled constraints: {error}"),
                error.detail,
            )
        })
}

fn binding_predicate_refusal(
    constraints: &ConstraintSet,
    constraint_hash: &str,
    bindings: &BTreeMap<String, BindingReport>,
    error: &BindingPredicateError,
) -> VerifyReport {
    let refusal = error.to_refusal();
    let mut report = VerifyReport::refusal(
        ExecutionMode::Batch,
        constraints.constraint_set_id.clone(),
        constraint_hash,
        refusal.code,
        refusal.message,
        refusal.detail,
    );
    report.bindings = bindings.clone();
    report
}

fn portable_row_refusal(
    constraints: &ConstraintSet,
    constraint_hash: &str,
    rule: &Rule,
    error: &portable_row::EngineError,
) -> VerifyReport {
    let code = if error.is_bad_expression() {
        RefusalCode::BadExpr
    } else {
        RefusalCode::BadConstraints
    };
    let mut detail = error.detail();
    if let Value::Object(fields) = &mut detail {
        fields.insert("rule_id".to_owned(), Value::String(rule.id.clone()));
    }

    VerifyReport::refusal(
        ExecutionMode::Batch,
        constraints.constraint_set_id.clone(),
        constraint_hash,
        code,
        format!("portable rule evaluation error: {error}"),
        detail,
    )
}

// ---------------------------------------------------------------------------
// DuckDB → Relation materialization
// ---------------------------------------------------------------------------

fn materialize_all_bindings(
    connection: &duckdb::Connection,
    registry: &BindingRegistry,
    constraints: &ConstraintSet,
    constraint_hash: &str,
) -> Result<BTreeMap<String, Relation>, VerifyReport> {
    let requested_columns = portable_relation_columns(constraints);
    let temporal_nullity_columns = temporal_nullity_columns(constraints);
    let mut relations = BTreeMap::new();
    for (name, loaded) in registry.iter() {
        let key_fields = constraints
            .bindings
            .iter()
            .find(|b| b.name == name)
            .map(|b| b.key_fields.clone())
            .unwrap_or_default();

        // A binding no portable rule reads is never observed, so it is not
        // materialized at all. Otherwise project only the referenced columns:
        // a column no rule names must not be able to fail the load. Columns
        // absent from the relation are dropped here so the portable engine
        // still reports them as missing fields rather than DuckDB failing the
        // projection with a raw SQL error.
        let Some(columns) = requested_columns.get(name) else {
            relations.insert(name.to_owned(), Relation::empty(key_fields));
            continue;
        };
        let projection: Vec<&str> = columns
            .iter()
            .filter(|column| loaded.column(column).is_some())
            .map(String::as_str)
            .collect();
        let temporal_as_text = projection
            .iter()
            .filter(|column| {
                temporal_nullity_columns
                    .get(name)
                    .is_some_and(|columns| columns.iter().any(|name| name == *column))
                    && loaded
                        .column(column)
                        .is_some_and(|loaded| duckdb_type_is_temporal(&loaded.data_type))
            })
            .map(|column| (*column).to_owned())
            .collect::<BTreeSet<_>>();

        let relation = materialize_relation(
            connection,
            loaded.relation_name(),
            key_fields,
            &projection,
            &temporal_as_text,
        )
        .map_err(|error| {
            let detail = match &error {
                // The column name comes from the constraints, and the text
                // names only a DuckDB type, so default redaction keeps it.
                MaterializeError::Unrepresentable { column, .. } => {
                    json!({ "binding": name, "column": column, "error": error.to_string() })
                }
                MaterializeError::Duckdb(_) => {
                    json!({ "binding": name, "error": error.to_string() })
                }
            };
            VerifyReport::refusal(
                ExecutionMode::Batch,
                constraints.constraint_set_id.clone(),
                constraint_hash,
                RefusalCode::SqlError,
                format!("failed to materialize binding {name}: {error}"),
                detail,
            )
        })?;
        relations.insert(name.to_owned(), relation);
    }
    Ok(relations)
}

enum MaterializeError {
    /// DuckDB's own error text, which can quote data.
    Duckdb(String),
    /// A column holds a type with no protocol scalar form; the text names a type only.
    Unrepresentable { column: String, text: String },
}

impl std::fmt::Display for MaterializeError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Duckdb(text) => formatter.write_str(text),
            Self::Unrepresentable { column, text } => write!(formatter, "column {column}: {text}"),
        }
    }
}

fn materialize_relation(
    connection: &duckdb::Connection,
    relation_name: &str,
    key_fields: Vec<String>,
    projection: &[&str],
    temporal_as_text: &BTreeSet<String>,
) -> Result<Relation, MaterializeError> {
    let duck = |error: duckdb::Error| MaterializeError::Duckdb(error.to_string());
    // A rule may read a relation for its row count alone, with no column of
    // its own. Counting keeps that row identity without converting any value.
    if projection.is_empty() {
        let row_count: u64 = connection
            .query_row(
                &format!("SELECT COUNT(*) FROM {relation_name}"),
                [],
                |row| row.get(0),
            )
            .map_err(duck)?;
        let rows = vec![BTreeMap::new(); usize::try_from(row_count).unwrap_or(usize::MAX)];
        return Ok(Relation::new(key_fields, rows));
    }

    let column_names: Vec<String> = projection.iter().map(|name| (*name).to_owned()).collect();
    let selected = projection
        .iter()
        .map(|name| {
            let quoted = quote_identifier(name);
            if temporal_as_text.contains(*name) {
                format!("CAST({quoted} AS VARCHAR) AS {quoted}")
            } else {
                quoted
            }
        })
        .collect::<Vec<_>>()
        .join(", ");
    let query = format!("SELECT {selected} FROM {relation_name}");
    let mut statement = connection.prepare(&query).map_err(duck)?;
    let mut rows = Vec::new();
    for cells in query_cells(&mut statement, []).map_err(duck)?.rows {
        let mut row_map = BTreeMap::new();
        for (col_name, cell) in column_names.iter().zip(cells) {
            let protocol_value = duckdb_cell_to_protocol(cell).map_err(|error| {
                MaterializeError::Unrepresentable {
                    column: col_name.clone(),
                    text: error.to_string(),
                }
            })?;
            row_map.insert(col_name.clone(), protocol_value);
        }
        rows.push(row_map);
    }

    Ok(Relation::new(key_fields, rows))
}

#[derive(Default)]
struct ColumnUsage {
    nullity: bool,
    value: bool,
}

/// Find temporal columns whose only portable consumers ask about presence.
///
/// The protocol deliberately has no temporal scalar representation. These
/// columns may be rendered as DuckDB text for failure localization, but only
/// after this analysis proves that no rule, comparison, aggregate, foreign-key
/// check, or key field needs their value.
fn temporal_nullity_columns(constraints: &ConstraintSet) -> BTreeMap<String, BTreeSet<String>> {
    let mut usage = BTreeMap::<String, BTreeMap<String, ColumnUsage>>::new();

    for rule in constraints
        .rules
        .iter()
        .filter(|rule| routes_to_portable_engine(rule))
    {
        match &rule.check {
            Check::Unique { binding, columns } => {
                mark_values(&mut usage, binding, columns);
            }
            Check::NotNull { binding, columns } => {
                mark_nullity(&mut usage, binding, columns);
            }
            Check::Predicate { binding, expr } => {
                classify_predicate_columns(binding, expr, &mut usage);
            }
            Check::RowCount { .. } | Check::QueryZeroRows { .. } => {}
            Check::AggregateCompare {
                binding, aggregate, ..
            } => {
                mark_values(
                    &mut usage,
                    binding,
                    [
                        aggregate.sum.as_ref(),
                        aggregate.avg.as_ref(),
                        aggregate.min.as_ref(),
                        aggregate.max.as_ref(),
                    ]
                    .into_iter()
                    .flatten(),
                );
            }
            Check::ForeignKey {
                binding,
                columns,
                ref_binding,
                ref_columns,
            } => {
                mark_values(&mut usage, binding, columns);
                mark_values(&mut usage, ref_binding, ref_columns);
            }
        }
    }

    // Key fields are materialized for localization and must remain protocol
    // scalars even when a nullity rule also names the same column.
    for binding in &constraints.bindings {
        mark_values(&mut usage, &binding.name, &binding.key_fields);
    }

    usage
        .into_iter()
        .map(|(binding, columns)| {
            let nullity_only = columns
                .into_iter()
                .filter_map(|(column, usage)| (usage.nullity && !usage.value).then_some(column))
                .collect();
            (binding, nullity_only)
        })
        .collect()
}

fn mark_nullity<'a>(
    usage: &mut BTreeMap<String, BTreeMap<String, ColumnUsage>>,
    binding: &str,
    columns: impl IntoIterator<Item = &'a String>,
) {
    for column in columns {
        usage
            .entry(binding.to_owned())
            .or_default()
            .entry(column.clone())
            .or_default()
            .nullity = true;
    }
}

fn mark_values<'a>(
    usage: &mut BTreeMap<String, BTreeMap<String, ColumnUsage>>,
    binding: &str,
    columns: impl IntoIterator<Item = &'a String>,
) {
    for column in columns {
        usage
            .entry(binding.to_owned())
            .or_default()
            .entry(column.clone())
            .or_default()
            .value = true;
    }
}

fn mark_reference(
    usage: &mut BTreeMap<String, BTreeMap<String, ColumnUsage>>,
    anchor_binding: &str,
    reference: &verify_core::constraint::ColumnReference,
    nullity: bool,
) {
    let binding = reference.binding.as_deref().unwrap_or(anchor_binding);
    let entry = usage
        .entry(binding.to_owned())
        .or_default()
        .entry(reference.column.clone())
        .or_default();
    if nullity {
        entry.nullity = true;
    } else {
        entry.value = true;
    }
}

fn mark_operand_value(
    usage: &mut BTreeMap<String, BTreeMap<String, ColumnUsage>>,
    anchor_binding: &str,
    operand: &PredicateOperand,
) {
    if let PredicateOperand::Column(reference) = operand {
        mark_reference(usage, anchor_binding, reference, false);
    }
}

fn classify_predicate_columns(
    anchor_binding: &str,
    expression: &PredicateExpression,
    usage: &mut BTreeMap<String, BTreeMap<String, ColumnUsage>>,
) {
    match expression {
        PredicateExpression::Column(reference)
        | PredicateExpression::IsNull { is_null: reference }
        | PredicateExpression::IsBlank {
            is_blank: reference,
        } => mark_reference(usage, anchor_binding, reference, true),
        PredicateExpression::Eq { eq: operands }
        | PredicateExpression::Ne { ne: operands }
        | PredicateExpression::Gt { gt: operands }
        | PredicateExpression::Gte { gte: operands }
        | PredicateExpression::Lt { lt: operands }
        | PredicateExpression::Lte { lte: operands } => {
            for operand in operands {
                mark_operand_value(usage, anchor_binding, operand);
            }
        }
        PredicateExpression::And { and: expressions }
        | PredicateExpression::Or { or: expressions } => {
            for expression in expressions {
                classify_predicate_columns(anchor_binding, expression, usage);
            }
        }
        PredicateExpression::Not { not: expression } => {
            classify_predicate_columns(anchor_binding, expression, usage);
        }
        PredicateExpression::In { r#in: operands } => {
            for operand in operands {
                if let MembershipOperand::Operand(operand) = operand {
                    mark_operand_value(usage, anchor_binding, operand);
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

pub(crate) fn report_to_result(
    report: VerifyReport,
    json: bool,
    sample_affected: Option<usize>,
) -> RunCommandResult {
    match report.outcome {
        Outcome::Refusal => RunCommandResult::refusal(report, json),
        _ => {
            let exit = if report.outcome == Outcome::Pass {
                RunExit::Pass
            } else {
                RunExit::Fail
            };
            let rendered = crate::render::render_report(&report, json, sample_affected);
            RunCommandResult {
                exit,
                stdout: Some(rendered),
                stderr: None,
            }
        }
    }
}

fn execution_result(report: VerifyReport, common: &CommonRunArgs) -> RunCommandResult {
    let advisory = common.fail_on == FailOn::Error
        && report.outcome == Outcome::Fail
        && report.summary.by_severity.error == 0
        && report.summary.by_severity.warn > 0;
    let mut result = report_to_result(report, common.json, common.sample_affected);
    if advisory {
        result.exit = RunExit::Advisory;
    }
    result
}

pub(crate) fn sha256_of_bytes(bytes: &[u8]) -> String {
    hash_bytes(Algorithm::Sha256, bytes)
}

fn parse_bind_args(binds: &[String]) -> Result<Vec<BatchBindingInput>, String> {
    binds
        .iter()
        .map(|bind| {
            let (name, path) = bind
                .split_once('=')
                .ok_or_else(|| format!("invalid --bind: expected NAME=PATH, got: {bind}"))?;
            // `NAME=report.xlsx#Sheet1` picks a worksheet; other paths are used as written.
            let (path, sheet) = verify_duckdb::xlsx::split_sheet_selector(path);
            let input = BatchBindingInput::new(name, path);
            Ok(match sheet {
                Some(sheet) => input.with_sheet(sheet),
                None => input,
            })
        })
        .collect()
}

fn verify_locks_if_present(
    common: &CommonRunArgs,
    key: Option<&RedactionKey>,
    registry: &BindingRegistry,
    constraint_set_id: &str,
    constraint_hash: &str,
) -> Result<Option<BTreeMap<String, InputVerification>>, VerifyReport> {
    if common.locks.is_empty() {
        return Ok(None);
    }
    verify_locks(&common.locks, registry)
        .map(Some)
        .map_err(|error| {
            // Why a lock was refused can quote it (bd-4iv). The message is built from this text.
            let error = match error {
                LockError::BadLock { path, detail } if !common.explicit => LockError::BadLock {
                    path,
                    detail: crate::redact::lock_error_detail(&detail, key),
                },
                other => other,
            };
            let r = error.to_refusal();
            VerifyReport::refusal(
                ExecutionMode::Batch,
                constraint_set_id,
                constraint_hash,
                r.code,
                r.message,
                error.detail(),
            )
        })
}

fn batch_refusal(code: RefusalCode, message: String, detail: Value) -> VerifyReport {
    VerifyReport::refusal(ExecutionMode::Batch, "", "", code, message, detail)
}

fn batch_refusal_ctx(
    constraint_set_id: &str,
    constraint_hash: &str,
    code: RefusalCode,
    message: String,
    detail: Value,
) -> VerifyReport {
    VerifyReport::refusal(
        ExecutionMode::Batch,
        constraint_set_id,
        constraint_hash,
        code,
        message,
        detail,
    )
}

fn compile_authoring(path: &Path) -> Result<ConstraintSet, VerifyReport> {
    if crate::compile::query::is_query_authoring(path) {
        crate::compile::query::compile_from_path(path).map_err(|error| {
            batch_refusal(
                RefusalCode::BadAuthoring,
                error.render(path),
                json!({ "path": path.to_string_lossy() }),
            )
        })
    } else {
        crate::compile::portable::compile_from_path(path).map_err(|error| {
            batch_refusal(
                RefusalCode::BadAuthoring,
                error.render(path),
                json!({ "path": path.to_string_lossy() }),
            )
        })
    }
}

// ---------------------------------------------------------------------------
// Witness helpers
// ---------------------------------------------------------------------------

fn record_column_types(constraints: &ConstraintSet, metadata: &mut BTreeMap<String, Value>) {
    metadata.extend(
        constraints
            .bindings
            .iter()
            .filter(|binding| !binding.column_types.is_empty())
            .map(|binding| (binding.name.clone(), json!(binding.column_types))),
    );
}

fn append_witness_for_run(
    args: &RunArgs,
    result: &mut RunCommandResult,
    column_types: &BTreeMap<String, Value>,
) {
    if args.common.no_witness {
        return;
    }

    let mut params = Map::new();
    params.insert("surface".to_owned(), Value::String("run".to_owned()));
    if args.common.fail_on == FailOn::Error {
        params.insert("fail_on".to_owned(), json!("error"));
    }
    params.insert("json".to_owned(), Value::Bool(args.common.json));
    params.insert("binds".to_owned(), Value::Array(bind_names(&args.binds)));
    if !column_types.is_empty() {
        params.insert("column_types".to_owned(), json!(column_types));
    }

    if let Some(max_rows) = args.common.max_rows {
        params.insert("max_rows".to_owned(), Value::Number(max_rows.into()));
    }

    if let Some(max_bytes) = args.common.max_bytes {
        params.insert("max_bytes".to_owned(), Value::Number(max_bytes.into()));
    }

    let mut inputs = vec![WitnessInput::from_path(&args.compiled_constraints)];
    inputs.extend(bind_paths(&args.binds));
    inputs.extend(args.common.locks.iter().map(WitnessInput::from_path));

    if let Err(error) = witness::append_run_record(
        "run",
        result.exit.witness_outcome(),
        result.exit.exit_code(),
        inputs,
        params,
        rendered_output_bytes(result).as_slice(),
    ) {
        result.append_warning(format!(
            "verify: warning: failed to append witness record: {error}"
        ));
    }
}

fn append_witness_for_shortcut(
    args: &ShortcutArgs,
    result: &mut RunCommandResult,
    column_types: &BTreeMap<String, Value>,
) {
    if args.common.no_witness {
        return;
    }

    let mut params = Map::new();
    params.insert("surface".to_owned(), Value::String("shortcut".to_owned()));
    if !column_types.is_empty() {
        params.insert("column_types".to_owned(), json!(column_types));
    }
    if args.common.fail_on == FailOn::Error {
        params.insert("fail_on".to_owned(), json!("error"));
    }
    params.insert("json".to_owned(), Value::Bool(args.common.json));

    if let Some(key) = &args.key {
        params.insert("key".to_owned(), Value::String(key.clone()));
    }

    if let Some(max_rows) = args.common.max_rows {
        params.insert("max_rows".to_owned(), Value::Number(max_rows.into()));
    }

    if let Some(max_bytes) = args.common.max_bytes {
        params.insert("max_bytes".to_owned(), Value::Number(max_bytes.into()));
    }

    let mut inputs = vec![
        WitnessInput::from_path(&args.dataset),
        WitnessInput::from_path(&args.rules),
    ];
    inputs.extend(args.common.locks.iter().map(WitnessInput::from_path));

    if let Err(error) = witness::append_run_record(
        "shortcut",
        result.exit.witness_outcome(),
        result.exit.exit_code(),
        inputs,
        params,
        rendered_output_bytes(result).as_slice(),
    ) {
        result.append_warning(format!(
            "verify: warning: failed to append witness record: {error}"
        ));
    }
}

fn bind_names(binds: &[String]) -> Vec<Value> {
    binds
        .iter()
        .filter_map(|bind| {
            bind.split_once('=')
                .map(|(name, _)| Value::String(name.to_owned()))
        })
        .collect()
}

fn bind_paths(binds: &[String]) -> Vec<WitnessInput> {
    binds
        .iter()
        .map(|bind| bind.split_once('=').map_or(bind.as_str(), |(_, path)| path))
        .map(WitnessInput::from_path)
        .collect()
}

fn rendered_output_bytes(result: &RunCommandResult) -> Vec<u8> {
    let mut bytes = Vec::new();

    if let Some(stdout) = &result.stdout {
        bytes.extend_from_slice(stdout.as_bytes());
    }

    if let Some(stderr) = &result.stderr {
        bytes.extend_from_slice(stderr.as_bytes());
    }

    bytes
}
