//! ScalarFunction trait and FunctionRegistry.

use std::collections::HashMap;
use std::fmt::Debug;
use std::sync::Arc;

use arneb_common::error::ExecutionError;
use arneb_common::types::DataType;
use arrow::array::ArrayRef;

/// A scalar function that operates on Arrow arrays.
pub trait ScalarFunction: Send + Sync + Debug {
    /// The function name (uppercase canonical form).
    fn name(&self) -> &str;

    /// Infer the return type given argument types.
    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType, ExecutionError>;

    /// Evaluate the function on columnar arguments, producing a columnar result.
    fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError>;

    /// Evaluate the function for a batch of `num_rows` rows.
    ///
    /// This is the entry point the expression evaluator uses. The
    /// default forwards to [`ScalarFunction::evaluate`]; nullary
    /// functions (`now()`, `pi()`, `random()`, ...) override it because
    /// they have no argument array to take the batch length from.
    fn invoke(&self, args: &[ArrayRef], num_rows: usize) -> Result<ArrayRef, ExecutionError> {
        let _ = num_rows;
        self.evaluate(args)
    }
}

/// Registry of scalar functions, keyed by lowercase name for case-insensitive lookup.
#[derive(Debug)]
pub struct FunctionRegistry {
    functions: HashMap<String, Arc<dyn ScalarFunction>>,
}

impl FunctionRegistry {
    /// Create an empty registry.
    pub fn new() -> Self {
        Self {
            functions: HashMap::new(),
        }
    }

    /// Register a scalar function. Overwrites any existing function with the same name.
    pub fn register(&mut self, func: Arc<dyn ScalarFunction>) {
        self.functions.insert(func.name().to_lowercase(), func);
    }

    /// Register `alias` as an additional name for an already-registered
    /// function `target`. No-op when `target` is unknown.
    pub fn register_alias(&mut self, alias: &str, target: &str) {
        if let Some(f) = self.functions.get(&target.to_lowercase()).cloned() {
            self.functions.insert(alias.to_lowercase(), f);
        }
    }

    /// All registered names (lowercase, including aliases), sorted.
    pub fn names(&self) -> Vec<String> {
        let mut names: Vec<String> = self.functions.keys().cloned().collect();
        names.sort();
        names
    }

    /// Look up a function by name (case-insensitive).
    pub fn get(&self, name: &str) -> Option<&Arc<dyn ScalarFunction>> {
        self.functions.get(&name.to_lowercase())
    }
}

impl Default for FunctionRegistry {
    fn default() -> Self {
        Self::new()
    }
}

/// Create a default registry pre-populated with all built-in scalar functions.
pub fn default_registry() -> FunctionRegistry {
    let mut reg = FunctionRegistry::new();

    // String functions
    for f in super::string::all_string_functions() {
        reg.register(f);
    }

    // Math functions
    for f in super::math::all_math_functions() {
        reg.register(f);
    }

    // Date functions
    for f in super::date::all_date_functions() {
        reg.register(f);
    }

    for f in super::iso8601::iso8601_functions() {
        reg.register(f);
    }

    // Integers as bits and in other bases.
    for f in super::bitwise::all_bitwise_functions() {
        reg.register(f);
    }

    // Hashes of bytes.
    for f in super::hash::all_hash_functions() {
        reg.register(f);
    }

    // Parts of a URL.
    for f in super::url::all_url_functions() {
        reg.register(f);
    }

    // Conditional functions (GREATEST / LEAST). IF is desugared to CASE
    // in the parser and TRY is handled by the expression evaluator.
    for f in super::conditional::all_conditional_functions() {
        reg.register(f);
    }

    // Regular-expression functions
    for f in super::regexp::all_regexp_functions() {
        reg.register(f);
    }

    // Array functions.
    for f in super::array::all_array_functions() {
        reg.register(f);
    }
    reg.register(super::to_json::to_json());

    // JSON functions.
    for f in super::varbinary::conversions() {
        reg.register(f);
    }
    for f in super::json::all_json_functions() {
        reg.register(f);
    }

    // PostgreSQL catalog functions pgwire clients call.
    for f in super::pg_catalog::all_pg_catalog_functions() {
        reg.register(f);
    }

    // Trino-compatible alternate spellings.
    for (alias, target) in [
        ("SUBSTR", "SUBSTRING"),
        ("CEILING", "CEIL"),
        ("POW", "POWER"),
        ("RAND", "RANDOM"),
        ("DAY_OF_MONTH", "DAY"),
        ("DOW", "DAY_OF_WEEK"),
        ("DOY", "DAY_OF_YEAR"),
        ("WEEK_OF_YEAR", "WEEK"),
        ("YOW", "YEAR_OF_WEEK"),
        ("CURRENT_TIMESTAMP", "NOW"),
        ("LOCALTIMESTAMP", "NOW"),
    ] {
        reg.register_alias(alias, target);
    }

    reg
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn registry_case_insensitive_lookup() {
        let reg = default_registry();
        assert!(reg.get("UPPER").is_some());
        assert!(reg.get("upper").is_some());
        assert!(reg.get("Upper").is_some());
        assert!(reg.get("nonexistent").is_none());
    }

    #[test]
    fn registry_has_all_builtin_functions() {
        let reg = default_registry();
        for name in [
            "upper",
            "lower",
            "substring",
            "trim",
            "ltrim",
            "rtrim",
            "concat",
            "length",
            "replace",
            "position",
            "abs",
            "round",
            "ceil",
            "floor",
            "mod",
            "power",
        ] {
            assert!(reg.get(name).is_some(), "missing function: {name}");
        }
    }

    #[test]
    fn substr_is_an_alias_of_substring() {
        // Trino and TPC-DS spell it SUBSTR; the planner already types it.
        let reg = default_registry();
        assert!(reg.get("substr").is_some(), "missing function: substr");
        assert!(reg.get("SUBSTR").is_some(), "missing function: SUBSTR");
    }

    /// Every function and alias added by trino-functions-batch1.
    const BATCH1: &[&str] = &[
        // conditional
        "greatest",
        "least",
        // string
        "split_part",
        "starts_with",
        "strpos",
        "reverse",
        "lpad",
        "rpad",
        "chr",
        "codepoint",
        "concat_ws",
        "levenshtein_distance",
        "hamming_distance",
        "translate",
        // regexp
        "regexp_like",
        "regexp_extract",
        "regexp_replace",
        "regexp_count",
        // math
        "sqrt",
        "cbrt",
        "exp",
        "ln",
        "log2",
        "log10",
        "log",
        "sign",
        "truncate",
        "pi",
        "e",
        "random",
        "rand",
        "degrees",
        "radians",
        "sin",
        "cos",
        "tan",
        "asin",
        "acos",
        "atan",
        "atan2",
        "sinh",
        "cosh",
        "tanh",
        "is_nan",
        "is_finite",
        "is_infinite",
        "nan",
        "infinity",
        "ceiling",
        "pow",
        // date / time
        "year",
        "quarter",
        "month",
        "week",
        "week_of_year",
        "day",
        "day_of_month",
        "day_of_week",
        "dow",
        "day_of_year",
        "doy",
        "year_of_week",
        "yow",
        "hour",
        "minute",
        "second",
        "millisecond",
        "date_add",
        "date_diff",
        "last_day_of_month",
        "now",
        "current_timestamp",
        "localtimestamp",
        "from_unixtime",
        "to_unixtime",
        "date",
        "date_format",
        "date_parse",
        "format_datetime",
    ];

    #[test]
    fn registry_has_trino_batch1_functions_and_aliases() {
        let reg = default_registry();
        for name in BATCH1 {
            assert!(reg.get(name).is_some(), "missing function: {name}");
        }
        assert_eq!(reg.get("ceiling").unwrap().name(), "CEIL");
        assert_eq!(reg.get("dow").unwrap().name(), "DAY_OF_WEEK");
        assert_eq!(reg.get("current_timestamp").unwrap().name(), "NOW");
    }

    /// The planner's `function_return_type` table and each function's
    /// `ScalarFunction::return_type` must agree: `ProjectionExec` casts
    /// every evaluated column to the planned type, so a mismatch would
    /// silently convert results.
    #[test]
    fn planner_and_registry_return_types_agree() {
        use arneb_common::types::{ColumnInfo, TimeUnit};
        use arneb_planner::analyzer::plan_expr_type;
        use arneb_planner::PlanExpr;

        let ts = DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        let s = DataType::Utf8;
        let b = DataType::Binary;
        let i = DataType::Int64;
        let i32t = DataType::Int32;
        let f = DataType::Float64;
        let d = DataType::Date32;
        let dec = DataType::Decimal128 {
            precision: 12,
            scale: 2,
        };
        let dec38 = DataType::Decimal128 {
            precision: 38,
            scale: 38,
        };
        let dec_whole = DataType::Decimal128 {
            precision: 7,
            scale: 0,
        };
        let dec_negative_scale = DataType::Decimal128 {
            precision: 5,
            scale: -2,
        };
        let list = DataType::List(Box::new(i32t.clone()));
        let map = DataType::Map(Box::new(s.clone()), Box::new(i.clone()));
        let cases: Vec<(&str, Vec<DataType>)> = vec![
            ("__single_row_check", vec![i.clone(), s.clone()]),
            ("__single_row_check", vec![i.clone(), dec.clone()]),
            ("__recursion_limit", vec![i.clone()]),
            ("__is_distinct_from", vec![s.clone(), s.clone()]),
            ("__decimal_avg", vec![dec38.clone(), i.clone()]),
            ("greatest", vec![i32t.clone(), i.clone()]),
            ("least", vec![i.clone(), f.clone()]),
            ("greatest", vec![dec.clone(), dec.clone()]),
            ("split_part", vec![s.clone(), s.clone(), i.clone()]),
            ("starts_with", vec![s.clone(), s.clone()]),
            ("strpos", vec![s.clone(), s.clone()]),
            ("reverse", vec![s.clone()]),
            ("reverse", vec![b.clone()]),
            ("substring", vec![b.clone(), i.clone()]),
            ("substr", vec![b.clone(), i.clone(), i.clone()]),
            ("lpad", vec![b.clone(), i.clone(), b.clone()]),
            ("rpad", vec![b.clone(), i.clone(), b.clone()]),
            ("concat", vec![b.clone(), b.clone()]),
            ("concat", vec![DataType::Null, b.clone()]),
            ("concat", vec![b.clone(), s.clone()]),
            ("concat", vec![DataType::Null, DataType::Null]),
            ("length", vec![b.clone()]),
            ("to_hex", vec![b.clone()]),
            ("from_hex", vec![s.clone()]),
            ("to_base64", vec![b.clone()]),
            ("from_base64", vec![s.clone()]),
            ("to_utf8", vec![s.clone()]),
            ("from_utf8", vec![b.clone()]),
            ("md5", vec![b.clone()]),
            ("sha1", vec![b.clone()]),
            ("sha256", vec![b.clone()]),
            ("sha512", vec![b.clone()]),
            ("xxhash64", vec![b.clone()]),
            ("crc32", vec![b.clone()]),
            ("hmac_md5", vec![b.clone(), b.clone()]),
            ("hmac_sha1", vec![b.clone(), b.clone()]),
            ("hmac_sha256", vec![b.clone(), b.clone()]),
            ("hmac_sha512", vec![b.clone(), b.clone()]),
            ("bitwise_and", vec![i32t.clone(), i.clone()]),
            ("bitwise_or", vec![i.clone(), i.clone()]),
            ("bitwise_xor", vec![i.clone(), i.clone()]),
            ("bitwise_not", vec![i32t.clone()]),
            ("bitwise_left_shift", vec![DataType::Int8, i.clone()]),
            ("bitwise_right_shift", vec![i32t.clone(), i.clone()]),
            ("bitwise_right_shift_arithmetic", vec![i.clone(), i.clone()]),
            ("bitwise_left_shift", vec![DataType::Null, i.clone()]),
            ("bit_count", vec![i.clone(), i.clone()]),
            ("to_base", vec![i.clone(), i.clone()]),
            ("from_base", vec![s.clone(), i.clone()]),
            (
                "width_bucket",
                vec![f.clone(), f.clone(), f.clone(), i.clone()],
            ),
            ("split", vec![s.clone(), s.clone()]),
            ("split", vec![s.clone(), s.clone(), i.clone()]),
            ("url_extract_protocol", vec![s.clone()]),
            ("url_extract_host", vec![s.clone()]),
            ("url_extract_port", vec![s.clone()]),
            ("url_extract_path", vec![s.clone()]),
            ("url_extract_query", vec![s.clone()]),
            ("url_extract_fragment", vec![s.clone()]),
            ("url_extract_parameter", vec![s.clone(), s.clone()]),
            ("url_encode", vec![s.clone()]),
            ("url_decode", vec![s.clone()]),
            ("to_iso8601", vec![d.clone()]),
            ("to_iso8601", vec![ts.clone()]),
            ("from_iso8601_date", vec![s.clone()]),
            ("lpad", vec![s.clone(), i.clone(), s.clone()]),
            ("rpad", vec![s.clone(), i.clone(), s.clone()]),
            ("chr", vec![i.clone()]),
            ("codepoint", vec![s.clone()]),
            ("concat_ws", vec![s.clone(), s.clone(), s.clone()]),
            ("levenshtein_distance", vec![s.clone(), s.clone()]),
            ("hamming_distance", vec![s.clone(), s.clone()]),
            ("translate", vec![s.clone(), s.clone(), s.clone()]),
            ("regexp_like", vec![s.clone(), s.clone()]),
            ("regexp_extract", vec![s.clone(), s.clone()]),
            ("regexp_replace", vec![s.clone(), s.clone(), s.clone()]),
            ("regexp_count", vec![s.clone(), s.clone()]),
            ("power", vec![i.clone(), f.clone()]),
            ("pow", vec![i.clone(), i.clone()]),
            ("power", vec![i32t.clone(), dec.clone()]),
            ("sqrt", vec![i.clone()]),
            ("ln", vec![dec.clone()]),
            ("log", vec![f.clone(), f.clone()]),
            ("atan2", vec![f.clone(), f.clone()]),
            ("pi", vec![]),
            ("e", vec![]),
            ("nan", vec![]),
            ("infinity", vec![]),
            ("is_nan", vec![f.clone()]),
            ("abs", vec![DataType::Int8]),
            ("abs", vec![DataType::Int16]),
            ("abs", vec![i32t.clone()]),
            ("abs", vec![i.clone()]),
            ("abs", vec![dec.clone()]),
            ("abs", vec![f.clone()]),
            ("ceil", vec![i32t.clone()]),
            ("ceiling", vec![DataType::Int16]),
            ("floor", vec![i.clone()]),
            ("floor", vec![f.clone()]),
            ("ceil", vec![dec.clone()]),
            ("ceiling", vec![dec38.clone()]),
            ("floor", vec![dec_whole.clone()]),
            ("floor", vec![dec_negative_scale.clone()]),
            ("abs", vec![dec38.clone()]),
            ("round", vec![DataType::Int8]),
            ("round", vec![DataType::Int16]),
            ("round", vec![i32t.clone()]),
            ("round", vec![i.clone()]),
            ("round", vec![DataType::Int8, i32t.clone()]),
            ("round", vec![DataType::Int16, i.clone()]),
            ("round", vec![i32t.clone(), i.clone()]),
            ("round", vec![i.clone(), i32t.clone()]),
            ("round", vec![dec.clone()]),
            ("round", vec![dec.clone(), i32t.clone()]),
            ("round", vec![dec38.clone(), i32t.clone()]),
            ("round", vec![dec_whole.clone()]),
            ("round", vec![dec_negative_scale.clone()]),
            ("round", vec![f.clone()]),
            ("round", vec![f.clone(), i32t.clone()]),
            ("mod", vec![DataType::Int8, DataType::Int8]),
            ("mod", vec![i32t.clone(), i32t.clone()]),
            ("mod", vec![i32t.clone(), i.clone()]),
            ("mod", vec![i.clone(), DataType::Int16]),
            ("mod", vec![dec.clone(), dec_whole.clone()]),
            ("mod", vec![i.clone(), dec.clone()]),
            ("mod", vec![dec.clone(), f.clone()]),
            ("mod", vec![f.clone(), f.clone()]),
            ("sign", vec![i32t.clone()]),
            ("sign", vec![dec.clone()]),
            ("truncate", vec![f.clone()]),
            ("truncate", vec![i.clone(), i.clone()]),
            ("random", vec![]),
            ("rand", vec![i.clone()]),
            ("year", vec![d.clone()]),
            ("day_of_week", vec![ts.clone()]),
            ("dow", vec![d.clone()]),
            ("hour", vec![ts.clone()]),
            ("millisecond", vec![ts.clone()]),
            ("date_trunc", vec![s.clone(), d.clone()]),
            ("date_trunc", vec![s.clone(), ts.clone()]),
            ("date_add", vec![s.clone(), i.clone(), d.clone()]),
            ("date_add", vec![s.clone(), i.clone(), ts.clone()]),
            ("date_diff", vec![s.clone(), d.clone(), d.clone()]),
            ("last_day_of_month", vec![d.clone()]),
            ("now", vec![]),
            ("current_timestamp", vec![]),
            ("from_unixtime", vec![f.clone()]),
            ("to_unixtime", vec![ts.clone()]),
            ("date", vec![s.clone()]),
            ("date_format", vec![ts.clone(), s.clone()]),
            ("date_parse", vec![s.clone(), s.clone()]),
            ("format_datetime", vec![ts.clone(), s.clone()]),
            ("extract", vec![s.clone(), ts.clone()]),
            ("current_date", vec![]),
            ("like_escape", vec![s.clone(), s.clone()]),
            ("format_type", vec![i.clone(), i32t.clone()]),
            ("pg_get_userbyid", vec![i.clone()]),
            ("to_regtype", vec![s.clone()]),
            ("pg_table_is_visible", vec![i.clone()]),
            ("pg_is_other_temp_schema", vec![i.clone()]),
            ("obj_description", vec![i.clone(), s.clone()]),
            ("col_description", vec![i.clone(), i32t.clone()]),
            ("pg_get_constraintdef", vec![i.clone(), DataType::Boolean]),
            ("pg_get_expr", vec![s.clone(), i.clone(), DataType::Boolean]),
            ("pg_get_partkeydef", vec![i.clone()]),
            ("pg_table_size", vec![i.clone()]),
            ("pg_size_pretty", vec![i.clone()]),
            (
                "pg_get_indexdef",
                vec![i.clone(), i32t.clone(), DataType::Boolean],
            ),
            ("pg_get_serial_sequence", vec![s.clone(), s.clone()]),
            ("pg_collation_is_visible", vec![i.clone()]),
            ("version", vec![]),
            ("current_setting", vec![s.clone(), DataType::Boolean]),
            ("current_schemas", vec![DataType::Boolean, s.clone()]),
            ("json_build_object", vec![s.clone(), i.clone()]),
            ("format", vec![s.clone(), i.clone(), s.clone()]),
            (
                "__regclass_name",
                vec![i.clone(), s.clone(), s.clone(), s.clone()],
            ),
            (
                "__regclass_oid",
                vec![s.clone(), s.clone(), s.clone(), s.clone()],
            ),
            ("__has_privilege", vec![s.clone(); 9]),
            ("json_extract", vec![s.clone(), s.clone()]),
            ("__json_extract", vec![DataType::Json, s.clone()]),
            ("json_extract_scalar", vec![s.clone(), s.clone()]),
            (
                "array_join",
                vec![DataType::List(Box::new(s.clone())), s.clone()],
            ),
            ("map_keys", vec![map.clone()]),
            ("map_values", vec![map.clone()]),
            ("map_keys", vec![DataType::Null]),
            ("map_entries", vec![map.clone()]),
            ("cardinality", vec![list.clone()]),
            ("cardinality", vec![map.clone()]),
            ("element_at", vec![list.clone(), i.clone()]),
            ("element_at", vec![map.clone(), s.clone()]),
            ("contains", vec![list.clone(), i32t.clone()]),
            ("array_position", vec![list.clone(), i32t.clone()]),
            ("array_distinct", vec![list.clone()]),
            ("array_sort", vec![list.clone()]),
            ("array_sort", vec![DataType::Null]),
            ("array_max", vec![list.clone()]),
            ("array_min", vec![list.clone()]),
            ("slice", vec![list.clone(), i.clone(), i.clone()]),
            ("sequence", vec![i32t.clone(), i.clone()]),
            ("sequence", vec![d.clone(), d.clone()]),
            ("__to_json", vec![list.clone(), s.clone()]),
            ("json_parse", vec![s.clone()]),
            ("json_format", vec![DataType::Json]),
            ("__json_key", vec![DataType::Json]),
            ("__json_to_varchar", vec![DataType::Json]),
            ("__json_to_varchar", vec![DataType::Json, i.clone()]),
            ("__json_to_bigint", vec![DataType::Json]),
            ("__json_to_double", vec![DataType::Json]),
            ("__json_to_boolean", vec![DataType::Json]),
            ("__json_to_decimal_text", vec![DataType::Json]),
            ("__json_to_date_text", vec![DataType::Json]),
            ("__approx_set_cardinality", vec![DataType::Binary]),
        ];
        let reg = default_registry();
        for (name, arg_types) in cases {
            let schema: Vec<ColumnInfo> = arg_types
                .iter()
                .enumerate()
                .map(|(idx, t)| ColumnInfo {
                    name: format!("c{idx}"),
                    data_type: t.clone(),
                    nullable: true,
                })
                .collect();
            let expr = PlanExpr::Function {
                order_by: None,
                name: name.to_string(),
                args: (0..arg_types.len())
                    .map(|idx| PlanExpr::Column {
                        index: idx,
                        name: format!("c{idx}"),
                        span: None,
                    })
                    .collect(),
                distinct: false,
                span: None,
            };
            let planned = plan_expr_type(&expr, &schema)
                .unwrap_or_else(|| panic!("planner has no return type for {name}"));
            let executed = reg.get(name).unwrap().return_type(&arg_types).unwrap();
            assert_eq!(planned, executed, "{name}({arg_types:?})");
        }
    }
}
