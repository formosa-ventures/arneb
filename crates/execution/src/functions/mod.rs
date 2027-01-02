//! Scalar function registry and built-in function implementations.

mod args;
mod array;
mod conditional;
mod date;
mod json;
mod json_text;
mod math;
mod pg_catalog;
mod regexp;
mod registry;
mod string;
mod to_json;
mod varbinary;

pub(crate) use date::add_months_days;
pub use registry::{default_registry, FunctionRegistry, ScalarFunction};
