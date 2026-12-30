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
mod varbinary;

pub use registry::{default_registry, FunctionRegistry, ScalarFunction};
