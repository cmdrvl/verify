use std::{
    collections::{BTreeMap, BTreeSet},
    ffi::OsStr,
    fs, io,
    path::{Path, PathBuf},
};

use cmdrvl_core::hash::{Algorithm, hash_bytes};
use duckdb::Connection;
use serde_json::json;
use verify_core::{
    constraint::{Binding, ConstraintSet},
    refusal::{Refusal, RefusalCode},
    report::BindingReport,
};

use crate::lossy_csv::ColumnDoubt;

pub const SUPPORTED_EXTENSIONS: &[&str] =
    &["csv", "json", "jsonl", "parquet", "xlsx", "xlsm", "xls"];
const CSV_NULL_SENTINEL: &str = "__VERIFY_NULL_SENTINEL__";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BindingFormat {
    Csv,
    Json,
    Jsonl,
    Parquet,
    /// An Excel worksheet, read through `cmdrvl-tabular` and loaded as CSV.
    Xlsx,
}

impl BindingFormat {
    pub fn detect(path: &Path) -> Result<Self, BatchBindingError> {
        let extension = path
            .extension()
            .and_then(OsStr::to_str)
            .map(|value| value.to_ascii_lowercase());

        match extension.as_deref() {
            Some("csv") => Ok(Self::Csv),
            Some("json") => Ok(Self::Json),
            Some("jsonl") => Ok(Self::Jsonl),
            Some("parquet") => Ok(Self::Parquet),
            Some("xlsx" | "xlsm" | "xls") => Ok(Self::Xlsx),
            _ => Err(BatchBindingError::FormatDetect {
                binding: String::new(),
                path: path.to_path_buf(),
                detail: format!(
                    "unsupported extension; expected one of {}",
                    SUPPORTED_EXTENSIONS.join(", ")
                ),
            }),
        }
    }

    fn create_sql(self, binding: &Binding, path: &Path) -> String {
        let relation_name = quote_identifier(&binding.name);
        let escaped_path = sql_string_literal(path);
        let text_types = if binding.column_types.is_empty() {
            String::new()
        } else {
            let columns = binding
                .column_types
                .keys()
                .map(|name| format!("'{}': 'VARCHAR'", name.replace('\'', "''")))
                .collect::<Vec<_>>()
                .join(", ");
            format!(", header=true, types={{{columns}}}")
        };

        match self {
            // An Excel binding is loaded from the CSV written for the selected worksheet.
            Self::Csv | Self::Xlsx => format!(
                "CREATE TEMP TABLE {relation_name} AS SELECT * FROM read_csv_auto('{escaped_path}', nullstr='{CSV_NULL_SENTINEL}'{text_types});"
            ),
            Self::Json => format!(
                "CREATE TEMP TABLE {relation_name} AS SELECT * FROM read_json_auto('{escaped_path}');"
            ),
            Self::Jsonl => format!(
                "CREATE TEMP TABLE {relation_name} AS SELECT * FROM read_ndjson_auto('{escaped_path}');"
            ),
            Self::Parquet => format!(
                "CREATE TEMP TABLE {relation_name} AS SELECT * FROM read_parquet('{escaped_path}');"
            ),
        }
    }

    fn json_reader(self) -> Option<&'static str> {
        match self {
            Self::Json => Some("read_json_auto"),
            Self::Jsonl => Some("read_ndjson_auto"),
            Self::Csv | Self::Parquet | Self::Xlsx => None,
        }
    }

    fn json_objects_reader(self) -> Option<&'static str> {
        match self {
            Self::Json => Some("read_json_objects_auto"),
            Self::Jsonl => Some("read_ndjson_objects"),
            Self::Csv | Self::Parquet | Self::Xlsx => None,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchBindingInput {
    pub name: String,
    pub path: PathBuf,
    /// Worksheet name or 0-based index, for Excel workbooks only.
    pub sheet: Option<String>,
}

impl BatchBindingInput {
    pub fn new(name: impl Into<String>, path: impl Into<PathBuf>) -> Self {
        Self {
            name: name.into(),
            path: path.into(),
            sheet: None,
        }
    }

    pub fn with_sheet(mut self, sheet: impl Into<String>) -> Self {
        self.sheet = Some(sheet.into());
        self
    }
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct BatchBindingLimits {
    pub max_bytes: Option<u64>,
    pub max_rows: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingColumn {
    pub name: String,
    pub data_type: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BindingMetadata {
    pub source: String,
    pub content_hash: String,
    pub byte_len: u64,
    pub row_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadedBinding {
    declared: Binding,
    source_path: PathBuf,
    format: BindingFormat,
    relation_name: String,
    columns: Vec<BindingColumn>,
    metadata: BindingMetadata,
    /// CSV columns whose values cannot be relied on, and why (bd-qgt, bd-bap).
    lossy_columns: BTreeMap<String, ColumnDoubt>,
    /// CSV text columns whose text order may not be the order meant (bd-bap).
    unordered_columns: BTreeSet<String>,
    /// CSV text columns in one year-first shape, and that shape (bd-bap).
    year_first_columns: BTreeMap<String, String>,
}

impl LoadedBinding {
    pub fn year_first_columns(&self) -> &BTreeMap<String, String> {
        &self.year_first_columns
    }

    pub fn lossy_columns(&self) -> &BTreeMap<String, ColumnDoubt> {
        &self.lossy_columns
    }

    pub fn unordered_columns(&self) -> &BTreeSet<String> {
        &self.unordered_columns
    }

    pub fn declared(&self) -> &Binding {
        &self.declared
    }

    pub fn source_path(&self) -> &Path {
        &self.source_path
    }

    pub fn format(&self) -> BindingFormat {
        self.format
    }

    pub fn relation_name(&self) -> &str {
        &self.relation_name
    }

    pub fn columns(&self) -> &[BindingColumn] {
        &self.columns
    }

    pub fn column(&self, name: &str) -> Option<&BindingColumn> {
        self.columns.iter().find(|column| column.name == name)
    }

    pub fn metadata(&self) -> &BindingMetadata {
        &self.metadata
    }

    pub fn binding_report(&self) -> BindingReport {
        BindingReport {
            kind: self.declared.kind,
            source: self.metadata.source.clone(),
            content_hash: Some(self.metadata.content_hash.clone()),
            input_verification: None,
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindingRegistry {
    bindings: BTreeMap<String, LoadedBinding>,
}

impl BindingRegistry {
    pub fn get(&self, name: &str) -> Option<&LoadedBinding> {
        self.bindings.get(name)
    }

    pub fn iter(&self) -> impl Iterator<Item = (&str, &LoadedBinding)> {
        self.bindings
            .iter()
            .map(|(name, binding)| (name.as_str(), binding))
    }

    pub fn binding_reports(&self) -> BTreeMap<String, BindingReport> {
        self.bindings
            .iter()
            .map(|(name, binding)| (name.clone(), binding.binding_report()))
            .collect()
    }

    pub fn declarations(&self) -> Vec<Binding> {
        self.bindings
            .values()
            .map(|binding| binding.declared.clone())
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn from_relations_for_test(
        connection: &Connection,
        declarations: Vec<Binding>,
    ) -> duckdb::Result<Self> {
        let mut bindings = BTreeMap::new();
        for declared in declarations {
            let relation_name = declared.name.clone();
            let columns = describe_relation(connection, &relation_name)?;
            let row_count = count_rows(connection, &relation_name)?;
            let source_path = PathBuf::from(format!("<test:{relation_name}>"));
            let loaded = LoadedBinding {
                declared,
                source_path,
                format: BindingFormat::Csv,
                relation_name: relation_name.clone(),
                columns,
                metadata: BindingMetadata {
                    source: format!("memory:{relation_name}"),
                    content_hash: format!("sha256:test-{relation_name}"),
                    byte_len: 0,
                    row_count,
                },
                lossy_columns: BTreeMap::new(),
                unordered_columns: BTreeSet::new(),
                year_first_columns: BTreeMap::new(),
            };
            bindings.insert(relation_name, loaded);
        }
        Ok(Self { bindings })
    }
}

#[derive(Debug)]
pub enum BatchBindingError {
    OpenConnection {
        source: duckdb::Error,
    },
    /// Locking down external access after the bindings were loaded failed. The
    /// run is refused: evaluating rules on an unlocked connection would let a rule
    /// file read or write host files.
    Lockdown {
        source: duckdb::Error,
    },
    Io {
        binding: String,
        path: PathBuf,
        source: io::Error,
    },
    DuplicateBinding {
        binding: String,
    },
    MissingBinding {
        binding: String,
    },
    UndeclaredBinding {
        binding: String,
        path: PathBuf,
    },
    FormatDetect {
        binding: String,
        path: PathBuf,
        detail: String,
    },
    TooLarge {
        binding: String,
        path: PathBuf,
        limit_kind: &'static str,
        limit: u64,
        observed: u64,
    },
    Load {
        binding: String,
        path: PathBuf,
        source: duckdb::Error,
    },
}

impl BatchBindingError {
    pub fn open_connection(source: duckdb::Error) -> Self {
        Self::OpenConnection { source }
    }

    pub fn refusal_code(&self) -> RefusalCode {
        match self {
            Self::OpenConnection { .. }
            | Self::Lockdown { .. }
            | Self::Io { .. }
            | Self::Load { .. } => RefusalCode::Io,
            Self::DuplicateBinding { .. } => RefusalCode::DuplicateBinding,
            Self::MissingBinding { .. } => RefusalCode::MissingBinding,
            Self::UndeclaredBinding { .. } => RefusalCode::UndeclaredBinding,
            Self::FormatDetect { .. } => RefusalCode::FormatDetect,
            Self::TooLarge { .. } => RefusalCode::TooLarge,
        }
    }

    pub fn to_refusal(&self) -> Refusal {
        Refusal::new(self.refusal_code(), self.to_string(), self.detail())
    }

    pub fn detail(&self) -> serde_json::Value {
        match self {
            Self::OpenConnection { .. } => json!({}),
            Self::Lockdown { .. } => json!({ "stage": "lockdown" }),
            Self::Io { binding, path, .. } => json!({
                "binding": binding,
                "path": path.to_string_lossy(),
            }),
            Self::DuplicateBinding { binding } => json!({
                "binding": binding,
            }),
            Self::MissingBinding { binding } => json!({
                "binding": binding,
            }),
            Self::UndeclaredBinding { binding, .. } => json!({
                "binding": binding,
            }),
            Self::FormatDetect {
                binding,
                path,
                detail,
            } => json!({
                "binding": binding,
                "path": path.to_string_lossy(),
                "detail": detail,
            }),
            Self::TooLarge {
                binding,
                limit_kind,
                limit,
                observed,
                ..
            } => json!({
                "binding": binding,
                "limit_kind": limit_kind,
                "limit": limit,
                "observed": observed,
            }),
            Self::Load { binding, path, .. } => json!({
                "binding": binding,
                "path": path.to_string_lossy(),
            }),
        }
    }
}

impl std::fmt::Display for BatchBindingError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::OpenConnection { .. } => {
                write!(formatter, "failed to open in-memory DuckDB connection")
            }
            Self::Lockdown { .. } => write!(
                formatter,
                "failed to lock down DuckDB external access after loading bindings"
            ),
            Self::Io { binding, path, .. } => write!(
                formatter,
                "binding {binding} is unreadable: {}",
                path.to_string_lossy()
            ),
            Self::DuplicateBinding { binding } => {
                write!(formatter, "binding {binding} was supplied more than once")
            }
            Self::MissingBinding { binding } => {
                write!(
                    formatter,
                    "constraint set expects binding {binding}, but no input was supplied"
                )
            }
            Self::UndeclaredBinding { binding, .. } => {
                write!(
                    formatter,
                    "binding {binding} was supplied but not declared by the constraint set"
                )
            }
            Self::FormatDetect {
                binding,
                path,
                detail,
            } => write!(
                formatter,
                "binding {binding} cannot be loaded from {}: {detail}",
                path.to_string_lossy()
            ),
            Self::TooLarge {
                binding,
                limit_kind,
                limit,
                observed,
                ..
            } => write!(
                formatter,
                "binding {binding} exceeds {limit_kind} limit {limit} (observed {observed})"
            ),
            Self::Load { binding, path, .. } => write!(
                formatter,
                "failed to load binding {binding} from {} into DuckDB",
                path.to_string_lossy()
            ),
        }
    }
}

impl std::error::Error for BatchBindingError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::OpenConnection { source } | Self::Lockdown { source } => Some(source),
            Self::Io { source, .. } => Some(source),
            Self::Load { source, .. } => Some(source),
            Self::DuplicateBinding { .. }
            | Self::MissingBinding { .. }
            | Self::UndeclaredBinding { .. }
            | Self::FormatDetect { .. }
            | Self::TooLarge { .. } => None,
        }
    }
}

pub fn load_binding_registry(
    connection: &Connection,
    constraints: &ConstraintSet,
    inputs: Vec<BatchBindingInput>,
    limits: BatchBindingLimits,
) -> Result<BindingRegistry, BatchBindingError> {
    load_registry(connection, constraints, inputs, limits, None)
}

/// What a string reading does with a declared key column typed from its strings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StringKeys {
    /// Loaded as VARCHAR like the rest. A query may compare keys as strings.
    AsWritten,
    /// Left as the typed reading has it, so that keys are checked and matched as before.
    AsTyped,
}

/// With `typed`, the registry the typed reading loaded, this loads a string reading of the
/// same files: each table is still created once, with the JSON columns that were typed from
/// their strings declared VARCHAR, except the keys that [`StringKeys`] leaves typed.
pub(crate) fn load_registry(
    connection: &Connection,
    constraints: &ConstraintSet,
    inputs: Vec<BatchBindingInput>,
    limits: BatchBindingLimits,
    typed: Option<(&BindingRegistry, StringKeys)>,
) -> Result<BindingRegistry, BatchBindingError> {
    let declared = constraints
        .bindings
        .iter()
        .map(|binding| (binding.name.as_str(), binding))
        .collect::<BTreeMap<_, _>>();
    let mut supplied = BTreeMap::new();

    for input in inputs {
        if supplied.contains_key(input.name.as_str()) {
            return Err(BatchBindingError::DuplicateBinding {
                binding: input.name.clone(),
            });
        }

        if !declared.contains_key(input.name.as_str()) {
            return Err(BatchBindingError::UndeclaredBinding {
                binding: input.name,
                path: input.path,
            });
        }

        supplied.insert(input.name, (input.path, input.sheet));
    }

    let mut bindings = BTreeMap::new();
    for declared_binding in &constraints.bindings {
        let (path, sheet) = supplied
            .remove(declared_binding.name.as_str())
            .ok_or_else(|| BatchBindingError::MissingBinding {
                binding: declared_binding.name.clone(),
            })?;
        let loaded = load_single_binding(
            connection,
            declared_binding.clone(),
            path,
            sheet.as_deref(),
            limits,
            typed.and_then(|(registry, keys)| Some((registry.get(&declared_binding.name)?, keys))),
        )?;
        bindings.insert(declared_binding.name.clone(), loaded);
    }

    Ok(BindingRegistry { bindings })
}

fn load_single_binding(
    connection: &Connection,
    declared: Binding,
    path: PathBuf,
    sheet: Option<&str>,
    limits: BatchBindingLimits,
    typed: Option<(&LoadedBinding, StringKeys)>,
) -> Result<LoadedBinding, BatchBindingError> {
    let metadata = fs::metadata(&path).map_err(|source| BatchBindingError::Io {
        binding: declared.name.clone(),
        path: path.clone(),
        source,
    })?;

    if !metadata.is_file() {
        return Err(BatchBindingError::Io {
            binding: declared.name.clone(),
            path: path.clone(),
            source: io::Error::other("binding path is not a file"),
        });
    }

    let byte_len = metadata.len();
    if let Some(limit) = limits.max_bytes
        && byte_len > limit
    {
        return Err(BatchBindingError::TooLarge {
            binding: declared.name.clone(),
            path: path.clone(),
            limit_kind: "max_bytes",
            limit,
            observed: byte_len,
        });
    }

    let format = BindingFormat::detect(&path).map_err(|error| match error {
        BatchBindingError::FormatDetect { detail, .. } => BatchBindingError::FormatDetect {
            binding: declared.name.clone(),
            path: path.clone(),
            detail,
        },
        other => other,
    })?;

    if sheet.is_some() && format != BindingFormat::Xlsx {
        return Err(BatchBindingError::FormatDetect {
            binding: declared.name.clone(),
            path: path.clone(),
            detail: "a sheet selector applies only to .xlsx, .xlsm and .xls inputs".to_owned(),
        });
    }

    // For a workbook, the selected worksheet is written to this temp CSV (removed on drop,
    // after the table is created) and DuckDB loads it like any CSV.
    let worksheet_csv = if format == BindingFormat::Xlsx {
        Some(crate::xlsx::to_temp_csv(&declared.name, &path, sheet)?)
    } else {
        None
    };
    let load_path = worksheet_csv
        .as_ref()
        .map_or(path.as_path(), |file| file.path());
    let kept_typed: &[String] = match typed {
        Some((_, StringKeys::AsTyped)) => &declared.key_fields,
        _ => &[],
    };
    let as_text = |column: &BindingColumn| {
        inferred_from_strings(format, column) && !kept_typed.contains(&column.name)
    };
    let looks_alike = typed.filter(|(typed, _)| typed.columns.iter().any(as_text));
    let load_sql = match looks_alike {
        Some((typed, _)) => string_load_sql(
            connection,
            format,
            &declared.name,
            &path,
            &typed.columns,
            &as_text,
        )?,
        None => format.create_sql(&declared, load_path),
    };
    match connection.execute_batch(&load_sql) {
        Ok(()) => {}
        Err(source) if typed.is_none() => {
            let Some(retry_sql) = json_integer_retry_sql(connection, format, &declared.name, &path)
            else {
                return Err(BatchBindingError::Load {
                    binding: declared.name.clone(),
                    path: path.clone(),
                    source,
                });
            };
            connection
                .execute_batch(&retry_sql)
                .map_err(|source| BatchBindingError::Load {
                    binding: declared.name.clone(),
                    path: path.clone(),
                    source,
                })?;
        }
        Err(source) => {
            return Err(BatchBindingError::Load {
                binding: declared.name.clone(),
                path: path.clone(),
                source,
            });
        }
    }

    let columns = describe_relation(connection, &declared.name).map_err(|source| {
        BatchBindingError::Load {
            binding: declared.name.clone(),
            path: path.clone(),
            source,
        }
    })?;
    for column in declared.column_types.keys() {
        if !columns
            .iter()
            .any(|loaded| loaded.name == *column && loaded.data_type == "VARCHAR")
        {
            return Err(BatchBindingError::FormatDetect {
                binding: declared.name.clone(),
                path: path.clone(),
                detail: format!(
                    "declared text column {column:?} is missing or is not stored as text"
                ),
            });
        }
    }

    if matches!(format, BindingFormat::Json | BindingFormat::Jsonl) {
        enforce_row_oriented_json(&declared.name, &path, &columns)?;
    }

    let row_count =
        count_rows(connection, &declared.name).map_err(|source| BatchBindingError::Load {
            binding: declared.name.clone(),
            path: path.clone(),
            source,
        })?;

    if let Some(limit) = limits.max_rows
        && row_count > limit
    {
        return Err(BatchBindingError::TooLarge {
            binding: declared.name.clone(),
            path: path.clone(),
            limit_kind: "max_rows",
            limit,
            observed: row_count,
        });
    }

    let (lossy_columns, unordered_columns, year_first_columns) =
        if matches!(format, BindingFormat::Csv | BindingFormat::Xlsx) {
            let as_text = format!(
                "read_csv_auto('{}', nullstr='{CSV_NULL_SENTINEL}', all_varchar=true, header=true)",
                sql_string_literal(load_path)
            );
            let mut lossy =
                crate::lossy_csv::lossy_columns(connection, &declared.name, &as_text, &columns);
            let mut text = crate::lossy_csv::text_columns(connection, &declared.name, &columns);
            for name in declared.column_types.keys() {
                if text.doubted.get(name) == Some(&ColumnDoubt::TextDate) {
                    text.doubted.remove(name);
                }
                text.year_first.remove(name);
                text.unordered.insert(name.clone());
            }
            lossy.extend(text.doubted);
            (lossy, text.unordered, text.year_first)
        } else {
            let lossy = if format == BindingFormat::Parquet {
                crate::lossy_csv::parquet_lossy_columns(connection, &declared.name, &columns)
            } else {
                crate::lossy_csv::json_lossy_columns(&path, &columns)
            };
            (lossy, BTreeSet::new(), BTreeMap::new())
        };

    let content_hash = file_sha256(&path, &declared.name)?;
    // The report names the bytes of the typed reading, so the second must be of the same.
    if typed.is_some_and(|(typed, _)| typed.metadata.content_hash != content_hash) {
        return Err(BatchBindingError::Io {
            binding: declared.name.clone(),
            path,
            source: io::Error::other("binding file changed while it was being read"),
        });
    }
    Ok(LoadedBinding {
        lossy_columns,
        unordered_columns,
        year_first_columns,
        relation_name: declared.name.clone(),
        declared,
        source_path: path.clone(),
        format,
        columns,
        metadata: BindingMetadata {
            source: path.to_string_lossy().to_string(),
            content_hash,
            byte_len,
            row_count,
        },
    })
}

fn file_sha256(path: &Path, binding: &str) -> Result<String, BatchBindingError> {
    let bytes = fs::read(path).map_err(|source| BatchBindingError::Io {
        binding: binding.to_owned(),
        path: path.to_path_buf(),
        source,
    })?;
    Ok(hash_bytes(Algorithm::Sha256, &bytes))
}

struct JsonIntegerState {
    valid: bool,
    wide: bool,
    negative: bool,
}

impl Default for JsonIntegerState {
    fn default() -> Self {
        Self {
            valid: true,
            wide: false,
            negative: false,
        }
    }
}

/// Find flat JSON columns whose non-null values are all protocol integers and at least
/// one value is above i64::MAX. serde_json keeps those values as u64, while values beyond
/// u64 or with a fractional form are deliberately left to the existing DuckDB path.
fn json_wide_integer_types(
    connection: &Connection,
    format: BindingFormat,
    path: &Path,
) -> Option<BTreeMap<String, &'static str>> {
    let objects_reader = format.json_objects_reader()?;
    let escaped_path = sql_string_literal(path);
    let mut statement = connection
        .prepare(&format!(
            "SELECT json FROM {objects_reader}('{escaped_path}')"
        ))
        .ok()?;
    let rows = statement
        .query_map([], |row| row.get::<_, String>(0))
        .ok()?;
    let mut states = BTreeMap::<String, JsonIntegerState>::new();
    for row in rows {
        let raw = row.ok()?;
        let serde_json::Value::Object(fields) = serde_json::from_str(&raw).ok()? else {
            return None;
        };
        for (name, value) in fields {
            let state = states.entry(name).or_default();
            if value.is_null() {
                continue;
            }
            let serde_json::Value::Number(number) = value else {
                state.valid = false;
                continue;
            };
            if let Some(value) = number.as_i64() {
                state.negative |= value < 0;
            } else if let Some(value) = number.as_u64() {
                state.wide |= value > i64::MAX as u64;
            } else {
                state.valid = false;
            }
        }
    }
    Some(
        states
            .into_iter()
            .filter_map(|(name, state)| {
                (state.valid && state.wide)
                    .then_some((name, if state.negative { "HUGEINT" } else { "UBIGINT" }))
            })
            .collect(),
    )
}

/// DuckDB's automatic JSON schema reader rejects integers in (i64::MAX, u64::MAX]
/// instead of inferring UBIGINT. Its object reader can still inspect the raw JSON
/// and reports the exact integer schema. Retry only that diagnosed case, so unrelated
/// JSON load errors retain their existing refusal.
fn json_integer_retry_sql(
    connection: &Connection,
    format: BindingFormat,
    binding_name: &str,
    path: &Path,
) -> Option<String> {
    let reader = format.json_reader()?;
    let escaped_path = sql_string_literal(path);
    let wide_types = json_wide_integer_types(connection, format, path)?;
    if wide_types.is_empty() {
        return None;
    }
    let objects_reader = format.json_objects_reader()?;
    let structure: String = connection
        .query_row(
            &format!("SELECT json_group_structure(json) FROM {objects_reader}('{escaped_path}')"),
            [],
            |row| row.get(0),
        )
        .ok()?;
    let serde_json::Value::Object(fields) = serde_json::from_str(&structure).ok()? else {
        return None;
    };

    let columns = fields
        .into_iter()
        .map(|(name, data_type)| {
            let data_type = wide_types
                .get(&name)
                .copied()
                .or_else(|| data_type.as_str())?;
            Some(format!(
                "'{}': '{}'",
                name.replace('\'', "''"),
                data_type.replace('\'', "''")
            ))
        })
        .collect::<Option<Vec<_>>>()?
        .join(", ");
    let relation_name = quote_identifier(binding_name);
    Some(format!(
        "DROP TABLE IF EXISTS {relation_name}; CREATE TEMP TABLE {relation_name} \
         AS SELECT * FROM {reader}('{escaped_path}', columns={{{columns}}});"
    ))
}

fn describe_relation(
    connection: &Connection,
    relation_name: &str,
) -> duckdb::Result<Vec<BindingColumn>> {
    let mut statement = connection.prepare(&format!(
        "DESCRIBE SELECT * FROM {}",
        quote_identifier(relation_name)
    ))?;
    let rows = statement.query_map([], |row| {
        Ok(BindingColumn {
            name: row.get(0)?,
            data_type: row.get(1)?,
        })
    })?;

    let mut columns = Vec::new();
    for row in rows {
        columns.push(row?);
    }
    Ok(columns)
}

/// The column types DuckDB's JSON reader can only have taken from a JSON boolean, number or
/// string kept as text. Any other scalar type it inferred from what a string looks like.
const JSON_VALUE_TYPES: &[&str] = &[
    "BOOLEAN", "BIGINT", "UBIGINT", "HUGEINT", "UHUGEINT", "DOUBLE", "VARCHAR",
];

/// Whether this column's type came from what a JSON file's strings look like.
pub(crate) fn inferred_from_strings(format: BindingFormat, column: &BindingColumn) -> bool {
    matches!(format, BindingFormat::Json | BindingFormat::Jsonl)
        && !JSON_VALUE_TYPES.contains(&column.data_type.as_str())
}

/// The load statement of a string reading. JSON says which values are strings, so where the
/// reader typed one as a date, time, timestamp or UUID, a column `as_text` picks is declared
/// VARCHAR, which keeps each string as written. Every other column keeps its typed type.
///
/// Declared columns are matched to object keys by name. DuckDB renames a key it cannot use as
/// a column name (keys differing only in case, an empty key), and a renamed column would match
/// nothing and load as null. So the typed column names must be the file's keys exactly.
fn string_load_sql(
    connection: &Connection,
    format: BindingFormat,
    relation_name: &str,
    path: &Path,
    typed_columns: &[BindingColumn],
    as_text: &dyn Fn(&BindingColumn) -> bool,
) -> Result<String, BatchBindingError> {
    let keys =
        json_object_keys(connection, format, path).map_err(|source| BatchBindingError::Load {
            binding: relation_name.to_owned(),
            path: path.to_path_buf(),
            source,
        })?;
    let names = typed_columns
        .iter()
        .map(|column| column.name.clone())
        .collect::<BTreeSet<_>>();
    if names != keys {
        return Err(BatchBindingError::FormatDetect {
            binding: relation_name.to_owned(),
            path: path.to_path_buf(),
            detail: "cannot compare its date-like, time-like or UUID-like strings as text: \
                     the column names are not the object keys (rows that are not objects, an \
                     empty key, or keys differing only in case)"
                .to_owned(),
        });
    }

    let columns = typed_columns
        .iter()
        .map(|column| {
            let data_type = if as_text(column) {
                "VARCHAR"
            } else {
                column.data_type.as_str()
            };
            format!("'{}': '{data_type}'", column.name.replace('\'', "''"))
        })
        .collect::<Vec<_>>()
        .join(", ");
    let reader = if format == BindingFormat::Jsonl {
        "read_ndjson_auto"
    } else {
        "read_json_auto"
    };
    Ok(format!(
        "CREATE TEMP TABLE {} AS SELECT * FROM {reader}('{}', columns={{{columns}}});",
        quote_identifier(relation_name),
        sql_string_literal(path)
    ))
}

/// Every key of every top-level object in a JSON or JSONL file, as written.
fn json_object_keys(
    connection: &Connection,
    format: BindingFormat,
    path: &Path,
) -> duckdb::Result<BTreeSet<String>> {
    let reader = if format == BindingFormat::Jsonl {
        "read_ndjson_objects"
    } else {
        "read_json_objects_auto"
    };
    let mut statement = connection.prepare(&format!(
        "SELECT DISTINCT unnest(json_keys(json)) FROM {reader}('{}')",
        sql_string_literal(path)
    ))?;
    statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect()
}

fn count_rows(connection: &Connection, relation_name: &str) -> duckdb::Result<u64> {
    connection.query_row(
        &format!("SELECT COUNT(*) FROM {}", quote_identifier(relation_name)),
        [],
        |row| row.get::<_, u64>(0),
    )
}

fn enforce_row_oriented_json(
    binding: &str,
    path: &Path,
    columns: &[BindingColumn],
) -> Result<(), BatchBindingError> {
    let nested_columns = columns
        .iter()
        .filter(|column| is_nested_type(&column.data_type))
        .map(|column| format!("{} ({})", column.name, column.data_type))
        .collect::<Vec<_>>();

    if nested_columns.is_empty() {
        return Ok(());
    }

    Err(BatchBindingError::FormatDetect {
        binding: binding.to_owned(),
        path: path.to_path_buf(),
        detail: format!(
            "JSON binding must be row-oriented; nested columns: {}",
            nested_columns.join(", ")
        ),
    })
}

fn is_nested_type(data_type: &str) -> bool {
    let normalized = data_type.to_ascii_uppercase();
    normalized == "JSON"
        || normalized.contains("STRUCT(")
        || normalized.contains("MAP(")
        || normalized.contains("UNION(")
        || normalized.contains("LIST")
        || normalized.contains("[]")
}

/// Quotes a SQL identifier so arbitrary column and relation names are safe
/// to interpolate into a generated query.
pub fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

fn sql_string_literal(path: &Path) -> String {
    path.to_string_lossy().replace('\'', "''")
}

#[cfg(test)]
mod tests {
    use std::{
        error::Error,
        fs, io,
        path::{Path, PathBuf},
        sync::atomic::{AtomicU64, Ordering},
        time::{SystemTime, UNIX_EPOCH},
    };

    use duckdb::Connection;
    use verify_core::constraint::{Binding, BindingKind, ConstraintSet};

    use super::{
        BatchBindingError, BatchBindingInput, BatchBindingLimits, BindingFormat, BindingRegistry,
        count_rows, file_sha256, load_binding_registry, quote_identifier, sql_string_literal,
    };

    static NEXT_TEST_DIR_ID: AtomicU64 = AtomicU64::new(0);

    struct TestDir {
        path: PathBuf,
    }

    impl TestDir {
        fn new() -> io::Result<Self> {
            let timestamp = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map_err(io::Error::other)?
                .as_nanos();

            for _ in 0..16 {
                let unique = NEXT_TEST_DIR_ID.fetch_add(1, Ordering::Relaxed);
                let path =
                    std::env::temp_dir().join(format!("verify-bindings-{timestamp}-{unique}"));

                match fs::create_dir(&path) {
                    Ok(()) => return Ok(Self { path }),
                    Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                    Err(error) => return Err(error),
                }
            }

            Err(io::Error::new(
                io::ErrorKind::AlreadyExists,
                "failed to allocate unique binding test directory",
            ))
        }

        fn path(&self) -> &Path {
            &self.path
        }
    }

    impl Drop for TestDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn write_fixture(dir: &TestDir, name: &str, contents: &str) -> io::Result<PathBuf> {
        let path = dir.path().join(name);
        fs::write(&path, contents)?;
        Ok(path)
    }

    fn write_parquet_fixture(dir: &TestDir, name: &str) -> Result<PathBuf, Box<dyn Error>> {
        let path = dir.path().join(name);
        let connection = Connection::open_in_memory()?;
        let escaped_path = sql_string_literal(&path);
        // ubs:ignore — test-only temp path is escaped by sql_string_literal before interpolation.
        connection.execute_batch(&format!(
            "COPY (
                SELECT 'LN-001' AS loan_id, 100.0 AS balance
                UNION ALL
                SELECT 'LN-002' AS loan_id, 250.5 AS balance
            ) TO '{escaped_path}' (FORMAT parquet);"
        ))?;
        Ok(path)
    }

    fn count_relation_rows(
        connection: &Connection,
        relation_name: &str,
    ) -> Result<u64, Box<dyn Error>> {
        Ok(count_rows(connection, relation_name)?)
    }

    fn constraint_with_bindings(binding_names: &[&str]) -> ConstraintSet {
        let mut constraints = ConstraintSet::new("fixtures.batch.bindings");
        constraints.bindings = binding_names
            .iter()
            .map(|name| Binding {
                name: (*name).to_owned(),
                kind: BindingKind::Relation,
                key_fields: Vec::new(),
                column_types: Default::default(),
            })
            .collect();
        constraints
    }

    fn load_registry_for_test(
        constraints: &ConstraintSet,
        inputs: Vec<BatchBindingInput>,
        limits: BatchBindingLimits,
    ) -> Result<(Connection, BindingRegistry), BatchBindingError> {
        let connection =
            Connection::open_in_memory().map_err(BatchBindingError::open_connection)?;
        let registry = load_binding_registry(&connection, constraints, inputs, limits)?;
        Ok((connection, registry))
    }

    #[test]
    fn detects_supported_binding_formats() -> Result<(), Box<dyn Error>> {
        assert_eq!(
            BindingFormat::detect(Path::new("input.csv"))?,
            BindingFormat::Csv
        );
        assert_eq!(
            BindingFormat::detect(Path::new("input.json"))?,
            BindingFormat::Json
        );
        assert_eq!(
            BindingFormat::detect(Path::new("input.jsonl"))?,
            BindingFormat::Jsonl
        );
        assert_eq!(
            BindingFormat::detect(Path::new("input.parquet"))?,
            BindingFormat::Parquet
        );
        Ok(())
    }

    #[test]
    fn rejects_unsupported_binding_extension() -> Result<(), Box<dyn Error>> {
        let error =
            BindingFormat::detect(Path::new("input.txt")).expect_err("unsupported extension");
        assert!(matches!(error, BatchBindingError::FormatDetect { .. }));
        Ok(())
    }

    #[test]
    fn loads_csv_binding_and_preserves_blank_strings() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(
            &dir,
            "input.csv",
            "row_id,required_value\nROW-001,\nROW-002,\"   \"\nROW-003,present\n",
        )?;
        let constraints = constraint_with_bindings(&["input"]);
        let (connection, registry) = load_registry_for_test(
            &constraints,
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits::default(),
        )?;

        assert_eq!(count_relation_rows(&connection, "input")?, 3);
        let mut statement = connection.prepare(&format!(
            "SELECT required_value FROM {} ORDER BY row_id",
            quote_identifier("input")
        ))?;
        let rows = statement.query_map([], |row| row.get::<_, Option<String>>(0))?;
        let values = rows.collect::<Result<Vec<_>, _>>()?;

        assert_eq!(
            values,
            vec![
                Some(String::new()),
                Some("   ".to_owned()),
                Some("present".to_owned())
            ]
        );
        assert_eq!(
            registry
                .get("input")
                .expect("binding exists")
                .metadata()
                .row_count,
            3
        );
        Ok(())
    }

    #[test]
    fn loads_json_jsonl_and_parquet_bindings() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let json_path = write_fixture(
            &dir,
            "input.json",
            r#"[{"loan_id":"LN-001","balance":100.0},{"loan_id":"LN-002","balance":250.5}]"#,
        )?;
        let jsonl_path = write_fixture(
            &dir,
            "input.jsonl",
            "{\"loan_id\":\"LN-001\",\"balance\":100.0}\n{\"loan_id\":\"LN-002\",\"balance\":250.5}\n",
        )?;
        let parquet_path = write_parquet_fixture(&dir, "input.parquet")?;

        for path in [&json_path, &jsonl_path, &parquet_path] {
            let constraints = constraint_with_bindings(&["input"]);
            let (connection, registry) = load_registry_for_test(
                &constraints,
                vec![BatchBindingInput::new("input", path)],
                BatchBindingLimits::default(),
            )?;
            assert_eq!(count_relation_rows(&connection, "input")?, 2);
            assert_eq!(
                registry
                    .get("input")
                    .expect("binding exists")
                    .columns()
                    .len(),
                2
            );
        }

        Ok(())
    }

    #[test]
    fn rejects_nested_json_bindings() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(
            &dir,
            "input.json",
            r#"[{"loan_id":"LN-001","payload":{"nested":true}}]"#,
        )?;
        let constraints = constraint_with_bindings(&["input"]);
        let error = load_registry_for_test(
            &constraints,
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits::default(),
        )
        .expect_err("nested json should refuse");

        assert!(matches!(error, BatchBindingError::FormatDetect { .. }));
        Ok(())
    }

    #[test]
    fn enforces_max_bytes_before_loading() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(
            &dir,
            "input.csv",
            "loan_id,balance\nLN-001,100.0\nLN-002,250.5\n",
        )?;
        let constraints = constraint_with_bindings(&["input"]);
        let error = load_registry_for_test(
            &constraints,
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits {
                max_bytes: Some(8),
                max_rows: None,
            },
        )
        .expect_err("max bytes should refuse");

        assert!(matches!(
            error,
            BatchBindingError::TooLarge {
                limit_kind: "max_bytes",
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn enforces_max_rows_after_loading() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(
            &dir,
            "input.csv",
            "loan_id,balance\nLN-001,100.0\nLN-002,250.5\n",
        )?;
        let constraints = constraint_with_bindings(&["input"]);
        let error = load_registry_for_test(
            &constraints,
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits {
                max_bytes: None,
                max_rows: Some(1),
            },
        )
        .expect_err("max rows should refuse");

        assert!(matches!(
            error,
            BatchBindingError::TooLarge {
                limit_kind: "max_rows",
                ..
            }
        ));
        Ok(())
    }

    #[test]
    fn rejects_duplicate_missing_and_undeclared_bindings() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(&dir, "input.csv", "loan_id\nLN-001\n")?;

        let duplicate_error = load_registry_for_test(
            &constraint_with_bindings(&["input"]),
            vec![
                BatchBindingInput::new("input", &path),
                BatchBindingInput::new("input", &path),
            ],
            BatchBindingLimits::default(),
        )
        .expect_err("duplicate binding should refuse");
        assert!(matches!(
            duplicate_error,
            BatchBindingError::DuplicateBinding { .. }
        ));

        let missing_error = load_registry_for_test(
            &constraint_with_bindings(&["input", "reference"]),
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits::default(),
        )
        .expect_err("missing binding should refuse");
        assert!(matches!(
            missing_error,
            BatchBindingError::MissingBinding { .. }
        ));

        let undeclared_error = load_registry_for_test(
            &constraint_with_bindings(&["input"]),
            vec![BatchBindingInput::new("extra", &path)],
            BatchBindingLimits::default(),
        )
        .expect_err("undeclared binding should refuse");
        assert!(matches!(
            undeclared_error,
            BatchBindingError::UndeclaredBinding { .. }
        ));

        Ok(())
    }

    #[test]
    fn binding_reports_expose_stable_metadata() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let path = write_fixture(&dir, "input.csv", "loan_id\nLN-001\n")?;
        let constraints = constraint_with_bindings(&["input"]);
        let (_, registry) = load_registry_for_test(
            &constraints,
            vec![BatchBindingInput::new("input", &path)],
            BatchBindingLimits::default(),
        )?;

        let reports = registry.binding_reports();
        let report = reports.get("input").expect("report exists");
        let expected_hash = file_sha256(&path, "input")?;

        assert_eq!(report.kind, BindingKind::Relation);
        assert_eq!(report.source, path.to_string_lossy());
        assert_eq!(report.content_hash, Some(expected_hash));
        assert!(report.input_verification.is_none());
        Ok(())
    }

    #[test]
    fn json_integer_range_above_i64_loads_as_ubigint() -> Result<(), Box<dyn Error>> {
        let dir = TestDir::new()?;
        let constraints = constraint_with_bindings(&["input"]);

        for (name, contents, expected_type) in [
            (
                "input.json",
                r#"[{"value":9223372036854775808,"label":"json"}]"#,
                "UBIGINT",
            ),
            (
                "input.jsonl",
                r#"{"value":18446744073709551615,"label":"jsonl"}"#,
                "UBIGINT",
            ),
            (
                "mixed.json",
                r#"[{"value":-1,"label":"neg"},{"value":9223372036854775808,"label":"wide"}]"#,
                "HUGEINT",
            ),
        ] {
            let path = write_fixture(&dir, name, contents)?;
            let (_, registry) = load_registry_for_test(
                &constraints,
                vec![BatchBindingInput::new("input", &path)],
                BatchBindingLimits::default(),
            )?;
            assert_eq!(
                registry
                    .get("input")
                    .expect("input")
                    .column("value")
                    .expect("value")
                    .data_type,
                expected_type,
                "{name}"
            );
            assert_eq!(
                registry
                    .get("input")
                    .expect("input")
                    .column("label")
                    .expect("label")
                    .data_type,
                "VARCHAR",
                "{name}"
            );
        }
        Ok(())
    }
}
