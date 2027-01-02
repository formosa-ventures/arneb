//! Scalar function registry and built-in function implementations.

mod args;
mod array;
mod bitwise;
mod conditional;
mod date;
mod hash;
mod iso8601;
mod json;
mod json_text;
mod math;
mod pg_catalog;
mod regexp;
mod registry;
mod string;
mod to_json;
mod url;
mod varbinary;

pub use registry::{default_registry, FunctionRegistry, ScalarFunction};
