//! The protocol crate's integration tests, as one test binary.
//!
//! Each file under `tests/protocol/` used to be its own test binary, each
//! linking the whole engine: about 70 of them, relinked after every change
//! upstream, which filled `target/` with tens of gigabytes per branch and
//! made every test build slow. Now they are modules of this one binary.
//! Two stay their own binaries: `tests/tls.rs`, so `-E 'not binary(tls)'`
//! still leaves out the TLS tests, and `tests/metabase_corpus.rs`, which
//! reads a process-global counter that the other tests here would move
//! while it runs under `cargo test` (one process, many threads).
//!
//! Add a test file as `tests/protocol/<name>.rs` and declare it below.

mod aggregate_filter;
mod array_functions;
mod support;
mod token_source;

mod access_control;
mod admission;
mod arrays;
mod auth;
mod binary_results;
mod bind_parameters;
mod cancel;
mod case_branch_evaluation;
mod cast_to_integer_rounding;
mod char_semantics;
mod char_substr;
mod client_compat;
mod column_aliases;
mod comma_join_beside_subquery;
mod comma_join_shared_names;
mod common_aggregates;
mod copy_to;
mod correlated_count_subquery;
mod correlated_scalar_positions;
mod correlated_select_subquery;
mod count_null;
mod cross_joined_subqueries_prune_columns;
mod data_error_codes;
mod ddl_dml;
mod decimal_round;
mod deep_expressions;
mod deep_set_operations;
mod eager_aggregation_dimension_key;
mod engine_entry_points;
mod exists_and_correlated_in;
mod flight_sql;
mod float_parameters;
mod full_column_qualifier;
mod group_by_rollup;
mod in_subquery_not_false;
mod in_subquery_over_multi_key_group_by;
mod information_schema_fallback;
mod integration;
mod join_on_expression_keys;
mod json_and_approx_distinct;
mod long_in_lists;
mod look_alike_expressions;
mod memory_limit;
mod metabase_features;
mod nested_aggregates;
mod nested_join;
mod nested_types;
mod not_in_null_semantics;
mod not_in_null_semantics_at_scale;
mod or_subquery_join_columns;
mod order_by_qualified_hidden;
mod outer_join_nullability;
mod outer_to_inner_join;
mod parenthesized_set_operations;
mod pg_catalog;
mod pg_catalog_build_cost;
mod pg_catalog_surface;
mod pg_reflection;
mod pre_aggregation_under_dimension_case;
mod query_history;
mod read_files;
mod recursion_depth;
mod rollup_evaluates_input_once;
mod rollup_input_keeps_its_rewrites;
mod scalar_subquery_comma_join;
mod scalar_subquery_inside_subquery;
mod scalar_subquery_pre_evaluation;
mod search_path;
mod semi_join_outer_condition;
mod session_functions;
mod simple_case_coercion;
mod small_integer_coercion;
mod small_sql_gaps;
mod smallint_literal_coercion;
mod subquery_key_types;
mod subquery_under_or_and_not;
mod subquery_under_or_at_scale;
mod subquery_under_or_with_comma_join;
mod subquery_values;
mod table_versions;
mod timeout;
mod trino;
mod trino_auth;
mod trino_functions;
mod trino_tls;
mod union_branch_pruning;
mod variance_aggregates;
mod window_navigation;
mod window_rows_frame;
mod window_types;
