//! Expression evaluator for the execution engine.
//!
//! Evaluates [`PlanExpr`] nodes against an Arrow [`RecordBatch`], producing
//! an [`ArrayRef`] result. Uses Arrow compute kernels for all operations.

use std::sync::Arc;

use arneb_common::comparison::{compare, CompareOp};
use arneb_common::error::{DataErrorKind, ExecutionError};
use arneb_common::float_zero::{f32_key_bits, f64_key_bits};
use arneb_common::numeric_cast::cast_fractional_to_integer;
use arneb_common::stack::with_room;
use arneb_common::types::{char_storage_value, ColumnInfo, DataType, ScalarValue};
use arneb_common::varchar_length::apply_varchar_length;
use arneb_planner::analyzer::coercion_matrix::decimal_arithmetic_type;
use arneb_planner::analyzer::plan_expr_type;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast;
use arrow::array::{
    Array, ArrayAccessor, ArrayRef, AsArray, BooleanArray, Float32Array, Float64Array, Int32Array,
    Int64Array, ListArray, NullArray, StringArray, UInt32Array,
};
use arrow::buffer::OffsetBuffer;
use arrow::compute::kernels;
use arrow::datatypes::{DataType as ArrowDataType, Field};
use arrow::record_batch::{RecordBatch, RecordBatchOptions};

use crate::functions::{default_registry, FunctionRegistry};

/// The stored form of a CHAR(`length`) column: each value of the Utf8
/// array `array` truncated to `length` characters, without trailing blanks.
fn char_storage_array(array: &ArrayRef, length: u32) -> Result<ArrayRef, ExecutionError> {
    let strings = array
        .as_any()
        .downcast_ref::<StringArray>()
        .ok_or_else(|| {
            ExecutionError::InvalidOperation(format!(
                "CHAR({length}) cast expects a Utf8 array, got {}",
                array.data_type()
            ))
        })?;
    let stored: StringArray = strings
        .iter()
        .map(|v| v.map(|s| char_storage_value(s, length)))
        .collect();
    Ok(Arc::new(stored))
}

/// The stored form of a CHAR(n) target, or of a list of them, applied to
/// `cast`, the values already cast to the Arrow type of `target`. Any other
/// target returns `cast` as it is.
fn apply_char_storage(cast: ArrayRef, target: &DataType) -> Result<ArrayRef, ExecutionError> {
    match target {
        DataType::Char(length) => char_storage_array(&cast, *length),
        DataType::List(element) if holds_char(element) => {
            map_elements(cast.as_list(), |values| apply_char_storage(values, element))
        }
        _ => Ok(cast),
    }
}

fn holds_char(data_type: &DataType) -> bool {
    match data_type {
        DataType::Char(_) => true,
        DataType::List(element) => holds_char(element),
        _ => false,
    }
}

/// `list` with its elements replaced by `f` of them, which returns one value
/// for each it is given.
fn map_elements(
    list: &ListArray,
    f: impl FnOnce(ArrayRef) -> Result<ArrayRef, ExecutionError>,
) -> Result<ArrayRef, ExecutionError> {
    // A slice shares its values with rows outside it, which must not fail
    // this one.
    let offsets = list.value_offsets();
    let (first, last) = (offsets[0] as usize, offsets[list.len()] as usize);
    let values = f(list.values().slice(first, last - first))?;
    // Same field shape as `DataType::List` converts to.
    let field = Field::new("item", values.data_type().clone(), true);
    Ok(Arc::new(ListArray::try_new(
        Arc::new(field),
        OffsetBuffer::from_lengths(list.offsets().lengths()),
        values,
        list.nulls().cloned(),
    )?))
}

/// `cast`, the values of `source` cast to the Arrow type of `target`, with
/// the length of a VARCHAR(n) target applied.
fn varchar_array(
    source: &ArrayRef,
    cast: ArrayRef,
    target: &DataType,
) -> Result<ArrayRef, ExecutionError> {
    apply_varchar_length(source.data_type(), cast, target).map_err(|message| ExecutionError::Data {
        kind: DataErrorKind::InvalidTextRepresentation,
        message,
    })
}

/// `array` cast to `target` by the rules of `CAST`, which `INSERT` uses too.
/// The length of a VARCHAR(n) or CHAR(n) target is not applied.
///
/// Strict, as in Trino and as the plan-time fold (`cast_scalar`): a value
/// the target cannot hold (`3000000000` as INTEGER, `'abc'` as INTEGER, NaN
/// as BIGINT) is an error, never a silent NULL. `TRY(CAST(...))` turns the
/// failing rows into NULL. The elements of an array follow the same rules.
///
/// The error of a failed Arrow cast is returned as it is, in
/// [`ExecutionError::ArrowError`]: the caller decides its kind and text.
pub fn cast_array(array: &ArrayRef, target: &DataType) -> Result<ArrayRef, ExecutionError> {
    if let DataType::List(element) = target {
        if is_text(array.data_type()) {
            return text_to_list(array, element);
        }
        if let ArrowDataType::List(_) = array.data_type() {
            return map_elements(array.as_list(), |values| cast_array(&values, element));
        }
    }
    let arrow_type: ArrowDataType = target.clone().into();
    cast_fractional_to_integer(array, &arrow_type, &CHECKED_CAST)
        .and_then(|result| match result {
            Some(result) => Ok(Some(result)),
            None => arneb_common::timestamp_text::cast_timestamp_to_text(
                array,
                &arrow_type,
                &CHECKED_CAST,
            ),
        })
        .and_then(|result| match result {
            Some(result) => Ok(result),
            None => arrow::compute::cast_with_options(array, &arrow_type, &CHECKED_CAST),
        })
        .map_err(ExecutionError::ArrowError)
}

/// The error `CAST` reports when [`cast_array`] fails with `err`.
fn cast_error(err: ExecutionError, from: &ArrowDataType, target: &DataType) -> ExecutionError {
    let ExecutionError::ArrowError(err) = err else {
        return err;
    };
    let array_text = is_text(from) && matches!(target, DataType::List(_));
    let to: ArrowDataType = target.clone().into();
    // A cast Arrow cannot do at all is an engine error, not a bad value; the
    // analyzer should not have planned it.
    if !array_text && arrow::compute::can_cast_types(from, &to) {
        let kind = DataErrorKind::of_cast_error(from, &to, &err);
        data_error(err, kind)
    } else {
        ExecutionError::from(err)
    }
}

fn is_text(data_type: &ArrowDataType) -> bool {
    matches!(data_type, ArrowDataType::Utf8 | ArrowDataType::LargeUtf8)
}

/// Process-wide default registry, lazily initialised on first use.
/// Acts as a fallback when `evaluate` is called with `registry: None`
/// (most operators historically don't plumb the registry through).
/// Built from `default_registry()` — identical contents to the
/// per-query registry created by `ExecutionContext`.
fn process_default_registry() -> &'static FunctionRegistry {
    use std::sync::OnceLock;
    static REGISTRY: OnceLock<FunctionRegistry> = OnceLock::new();
    REGISTRY.get_or_init(default_registry)
}

/// Evaluates a plan expression against a record batch, producing a columnar result.
///
/// When `registry` is provided, scalar function calls are resolved through it.
/// Aggregate functions are still handled by the aggregate operator, not here.
pub(crate) fn evaluate(
    expr: &PlanExpr,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    with_room(|| evaluate_node(expr, batch, registry))
}

/// The value of an expression that reads no column, such as
/// `current_timestamp - INTERVAL '1' DAY`.
pub fn evaluate_constant(expr: &PlanExpr) -> Result<ScalarValue, ExecutionError> {
    let one_row = RecordBatch::try_new_with_options(
        Arc::new(arrow::datatypes::Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    crate::operator::extract_scalar(&evaluate(expr, &one_row, None)?, 0)
}

fn evaluate_node(
    expr: &PlanExpr,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    match expr {
        PlanExpr::Column { index, .. } => {
            if *index >= batch.num_columns() {
                return Err(ExecutionError::InvalidOperation(format!(
                    "column index {} out of bounds (batch has {} columns)",
                    index,
                    batch.num_columns()
                )));
            }
            Ok(batch.column(*index).clone())
        }

        PlanExpr::Literal { value, .. } => scalar_to_array(value, batch.num_rows()),

        PlanExpr::Array {
            elements,
            element_type,
            ..
        } => {
            let arrays = elements
                .iter()
                .map(|e| evaluate(e, batch, registry))
                .collect::<Result<Vec<_>, _>>()?;
            build_list_array(arrays, element_type, batch.num_rows())
        }

        PlanExpr::ArrayContains {
            expr,
            array,
            negated,
            ..
        } => {
            let value = evaluate(expr, batch, registry)?;
            if let PlanExpr::Literal {
                value: ScalarValue::List { values, element },
                ..
            } = array.as_ref()
            {
                // One array for all rows, such as the values of a subquery.
                let element: ArrowDataType = (**element).clone().into();
                let value = if value.data_type() == &element {
                    value
                } else {
                    arrow::compute::cast(&value, &element)?
                };
                let list: Vec<PlanExpr> = values
                    .iter()
                    .map(|value| PlanExpr::Literal {
                        value: value.clone(),
                        span: None,
                    })
                    .collect();
                return evaluate_in_list(&value, &list, *negated, batch, registry);
            }
            let list = evaluate(array, batch, registry)?;
            array_contains(&value, &list, *negated)
        }

        PlanExpr::ArrayElement(pair) => evaluate_array_element(pair, batch, registry),

        PlanExpr::GetField(pair) => evaluate_get_field(pair, batch, registry),

        PlanExpr::BinaryOp {
            left,
            op: op @ (ast::BinaryOp::And | ast::BinaryOp::Or),
            right,
            ..
        } => evaluate_logical(left, op, right, batch, registry),

        PlanExpr::BinaryOp {
            left, op, right, ..
        } => {
            let left_arr = evaluate(left, batch, registry)?;
            let right_arr = evaluate(right, batch, registry)?;
            evaluate_binary_op(&left_arr, op, &right_arr)
        }

        PlanExpr::UnaryOp { op, expr, .. } => {
            let arr = evaluate(expr, batch, registry)?;
            evaluate_unary_op(op, &arr)
        }

        PlanExpr::IsNull { expr, .. } => {
            let arr = evaluate(expr, batch, registry)?;
            let result = kernels::boolean::is_null(&arr)?;
            Ok(Arc::new(result))
        }

        PlanExpr::IsNotNull { expr, .. } => {
            let arr = evaluate(expr, batch, registry)?;
            let result = kernels::boolean::is_not_null(&arr)?;
            Ok(Arc::new(result))
        }

        PlanExpr::Cast {
            expr, data_type, ..
        } => {
            let arr = evaluate(expr, batch, registry)?;
            let result =
                cast_array(&arr, data_type).map_err(|e| cast_error(e, arr.data_type(), data_type))?;
            let result = apply_char_storage(result, data_type)?;
            varchar_array(&arr, result, data_type)
        }

        PlanExpr::Between {
            expr,
            negated,
            low,
            high,
            ..
        } => {
            // expr BETWEEN low AND high  ≡  expr >= low AND expr <= high
            let val = evaluate(expr, batch, registry)?;
            let low_val = evaluate(low, batch, registry)?;
            let high_val = evaluate(high, batch, registry)?;

            let ge_low = compare_op(&val, &low_val, CompareOp::GtEq)?;
            let le_high = compare_op(&val, &high_val, CompareOp::LtEq)?;
            let result = kernels::boolean::and_kleene(&ge_low, &le_high)?;

            if *negated {
                let negated_result = kernels::boolean::not(&result)?;
                Ok(Arc::new(negated_result))
            } else {
                Ok(Arc::new(result))
            }
        }

        PlanExpr::InList {
            expr,
            list,
            negated,
            ..
        } => {
            let val = evaluate(expr, batch, registry)?;

            evaluate_in_list(&val, list, *negated, batch, registry)
        }

        PlanExpr::Function {
            name,
            args,
            ..
        } => {
            // TRY(expr) must observe its argument's evaluation errors,
            // so it cannot be an ordinary registry function (those only
            // see already-evaluated argument arrays).
            if name.eq_ignore_ascii_case("TRY") {
                return evaluate_try(args, batch, registry);
            }
            // Try the caller-supplied registry first, then fall back
            // to the process-wide default registry. Many operators
            // (ProjectionExec, FilterExec, SortExec, HashAggregateExec
            // aggregate-input eval, etc.) historically called
            // `expression::evaluate(_, _, None)` because the registry
            // wasn't plumbed through them — leaving scalar functions
            // like UPPER/LOWER/EXTRACT/DATE_TRUNC undiscoverable from
            // those call sites. The default-registry fallback fixes
            // every such call without invasive plumbing.
            let func = registry
                .and_then(|reg| reg.get(name).cloned())
                .or_else(|| process_default_registry().get(name).cloned());
            if let Some(func) = func {
                let evaluated_args: Vec<ArrayRef> = args
                    .iter()
                    .map(|a| evaluate(a, batch, registry))
                    .collect::<Result<Vec<_>, _>>()?;
                return func.invoke(&evaluated_args, batch.num_rows());
            }
            Err(ExecutionError::InvalidOperation(format!(
                "unknown scalar function: {name}; aggregate functions are handled by the aggregate operator"
            )))
        }

        PlanExpr::ScalarSubquery { .. } => {
            // Execute the subquery plan and return a scalar value repeated for all rows
            // This requires an ExecutionContext which we don't have here.
            // For now, return an error — scalar subqueries in expressions need
            // to be pre-evaluated at the operator level.
            Err(ExecutionError::InvalidOperation(
                "scalar subquery in expression requires pre-evaluation at operator level"
                    .to_string(),
            ))
        }

        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => evaluate_case(
            operand.as_deref(),
            when_clauses,
            else_result.as_deref(),
            batch,
            registry,
        ),

        PlanExpr::Wildcard => Err(ExecutionError::InvalidOperation(
            "wildcard should have been expanded during planning".to_string(),
        )),

        // Parameters (`$1`, `$2`, …) must be substituted with
        // literals before the plan reaches the evaluator. The
        // extended-query handler in `crates/protocol` does this via
        // `bind_parameters` before execution; a `Parameter` node
        // reaching this point is an internal invariant violation.
        PlanExpr::Parameter { index, .. } => Err(ExecutionError::InvalidOperation(format!(
            "unbound parameter ${index}; extended-query protocol must Bind all parameters before Execute"
        ))),
    }
}

/// Trino's `TRY(expr)`: evaluate `expr`, turning evaluation errors into
/// NULL for the offending rows only.
///
/// The whole batch is evaluated first (the fast, common path). If that
/// fails, the batch is halved and each half retried, down to single rows,
/// so rows that succeed keep their value and rows that fail become NULL.
/// A batch with a few bad rows costs about `bad × log2(rows)` small
/// evaluations instead of one per row. The result has the type of `expr`
/// even when every row fails ([`try_null_type`]). Every
/// evaluation error is caught (Trino catches only a fixed set of error
/// codes — division by zero, invalid cast/argument, overflow — but in
/// practice those are the errors scalar evaluation raises).
fn evaluate_try(
    args: &[PlanExpr],
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    let [arg] = args else {
        return Err(ExecutionError::InvalidOperation(format!(
            "TRY expects exactly 1 argument, got {}",
            args.len()
        )));
    };
    if let Ok(arr) = evaluate(arg, batch, registry) {
        return Ok(arr);
    }
    // `Err(1)` stands for one failed row.
    let mut runs: Vec<Result<ArrayRef, usize>> = Vec::new();
    try_bisect(arg, batch, registry, &mut runs);
    let Some(data_type) = runs
        .iter()
        .flatten()
        .map(|a| a.data_type().clone())
        .find(|t| *t != ArrowDataType::Null)
    else {
        let data_type = try_null_type(arg, batch, registry);
        return Ok(new_null_array(&data_type, batch.num_rows()));
    };
    let pieces: Vec<ArrayRef> = runs
        .into_iter()
        .map(|run| match run {
            Ok(a) if a.data_type() == &data_type => Ok(a),
            Ok(a) => kernels::cast::cast(&a, &data_type).map_err(ExecutionError::from),
            Err(len) => Ok(arrow::array::new_null_array(&data_type, len)),
        })
        .collect::<Result<_, _>>()?;
    let refs: Vec<&dyn Array> = pieces.iter().map(|a| a.as_ref()).collect();
    Ok(kernels::concat::concat(&refs)?)
}

/// The type of `TRY(arg)` over a batch in which no row has a value to show
/// it. Out of line so the recursive `evaluate` frame stays small.
#[inline(never)]
fn try_null_type(
    arg: &PlanExpr,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> ArrowDataType {
    // Over no rows there is no bad value to fail on, and `arg` has the type
    // it has in the batches where it succeeds. A slice of `batch` would not
    // do: its list columns keep their elements, which `array_contains` reads.
    let no_rows = RecordBatch::new_empty(batch.schema());
    if let Ok(arr) = evaluate(arg, &no_rows, registry) {
        return arr.data_type().clone();
    }
    // `arg` fails whatever the rows, such as a cast Arrow does not have:
    // the type it was planned with.
    let columns: Vec<ColumnInfo> = no_rows
        .schema()
        .fields()
        .iter()
        .map(|field| ColumnInfo {
            name: field.name().clone(),
            data_type: DataType::try_from(field.data_type().clone()).unwrap_or(DataType::Null),
            nullable: field.is_nullable(),
        })
        .collect();
    plan_expr_type(arg, &columns).map_or(ArrowDataType::Null, ArrowDataType::from)
}

/// `left AND right` / `left OR right` in SQL three-valued logic.
///
/// The operator is associative, so a side that is the same operator again
/// is taken apart: the terms of the whole chain are evaluated one by one,
/// from the left, however they are nested. The planner nests a long chain
/// on both sides to keep it shallow.
///
/// A term counts only for the rows the terms before it leave open (not
/// FALSE for AND, not TRUE for OR), as in Trino: a guard such as
/// `s <> 'n/a' AND CAST(s AS INTEGER) > 0` never fails on a row it rules
/// out. A term is evaluated over the whole batch first (one vectorized
/// pass, the common case); only if that fails is it evaluated again over
/// just the open rows, where an error is the query's.
///
/// Cost of the retry: on a batch where the whole-batch pass fails, the
/// term is evaluated twice (once over the batch, once over the open rows)
/// plus a `take` to gather those rows. So a chain evaluates each of its
/// terms at most twice. The other operator nested in a term doubles that at
/// each level whose whole-batch pass fails, so `a AND (b OR c)` can evaluate
/// `c` four times. Clean data, or terms that decide every row, pay nothing
/// extra.
fn evaluate_logical(
    left: &PlanExpr,
    op: &ast::BinaryOp,
    right: &PlanExpr,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    let is_and = matches!(op, ast::BinaryOp::And);
    let name = if is_and { "AND" } else { "OR" };
    let num_rows = batch.num_rows();
    // Every row decided by the terms so far: FALSE under AND, TRUE under OR.
    let deciding = if is_and { 0 } else { num_rows };
    let mut terms = ChainTerms {
        op,
        pending: vec![right, left],
    };
    let first = terms.next().expect("a chain has terms");
    let mut result = as_boolean_operand(&evaluate(first, batch, registry)?, name)?;
    for term in terms {
        if result.null_count() == 0 && result.true_count() == deciding {
            break;
        }
        let arr = match evaluate(term, batch, registry) {
            Ok(arr) => arr,
            Err(e) => {
                // The rows the terms so far leave open: not FALSE for AND,
                // not TRUE for OR.
                let open: Vec<u32> = (0..num_rows)
                    .filter(|&i| result.is_null(i) || result.value(i) == is_and)
                    .map(|i| i as u32)
                    .collect();
                if open.len() == num_rows {
                    return Err(e);
                }
                // Rows left out come back NULL, which the Kleene kernels
                // resolve to the deciding value they already have.
                let arr = evaluate_case_rows(term, batch, &open, registry)?;
                expand_case_rows(&arr, &open, num_rows)?
            }
        };
        let values = as_boolean_operand(&arr, name)?;
        result = if is_and {
            kernels::boolean::and_kleene(&result, &values)?
        } else {
            kernels::boolean::or_kleene(&result, &values)?
        };
    }
    Ok(Arc::new(result))
}

/// The terms of a chain of `op`, left to right. Walks the chain without
/// recursion: it can have thousands of terms on the left of one another.
struct ChainTerms<'a> {
    op: &'a ast::BinaryOp,
    /// What is still to be taken apart, the leftmost last.
    pending: Vec<&'a PlanExpr>,
}

impl<'a> Iterator for ChainTerms<'a> {
    type Item = &'a PlanExpr;

    fn next(&mut self) -> Option<&'a PlanExpr> {
        loop {
            match self.pending.pop()? {
                PlanExpr::BinaryOp {
                    left, op, right, ..
                } if op == self.op => self.pending.extend([right.as_ref(), left.as_ref()]),
                term => return Some(term),
            }
        }
    }
}

/// Evaluate `arg` over `batch` in order, appending each succeeding run's
/// values and `Err(1)` for each row that fails on its own. The caller
/// already knows the whole of `batch` fails.
fn try_bisect(
    arg: &PlanExpr,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
    runs: &mut Vec<Result<ArrayRef, usize>>,
) {
    let rows = batch.num_rows();
    if rows <= 1 {
        runs.push(Err(rows));
        return;
    }
    let half = rows / 2;
    for part in [batch.slice(0, half), batch.slice(half, rows - half)] {
        match evaluate(arg, &part, registry) {
            Ok(arr) => runs.push(Ok(arr)),
            Err(_) => try_bisect(arg, &part, registry, runs),
        }
    }
}

/// Threshold above which `InList` switches from `OR`-of-Arrow-`eq`-
/// kernels to a typed `FastHashSet` per-row lookup. Empirically:
/// small lists (≤ 16) benefit from Arrow's vectorised kernel and
/// avoid the set-build overhead; bigger lists win on amortised
/// O(1) lookup vs O(N) linear scan per row.
const INLIST_HASHSET_THRESHOLD: usize = 16;

/// `value = item` for one item of an IN list. An untyped NULL on either side
/// is a NULL of the other side's type.
fn inlist_item_eq(value: &ArrayRef, item: &ArrayRef) -> Result<BooleanArray, ExecutionError> {
    let typed = |side: &ArrayRef, other: &ArrayRef| match side.data_type() {
        ArrowDataType::Null => new_null_array(other.data_type(), side.len()),
        _ => side.clone(),
    };
    compare_op(&typed(value, item), &typed(item, value), CompareOp::Eq)
}

/// Check each row of `value` against a typed `FastHashSet` of the constants
/// in `list`: one lookup per row, however many there are.
///
/// Returns the mask and the items it does not cover, which the caller has to
/// compare with `=` one by one: those that are not constant, fail to
/// evaluate or are not of exactly `value`'s type, or every item (and no
/// mask) when that type has no set. So `=` answers or refuses what the set
/// does not know, and nothing counts as "no match" because it was not
/// expected.
fn evaluate_inlist_hashset<'a>(
    value: &ArrayRef,
    list: &'a [PlanExpr],
) -> Result<(Option<BooleanArray>, Vec<&'a PlanExpr>), ExecutionError> {
    let one_row = RecordBatch::try_new_with_options(
        Arc::new(arrow::datatypes::Schema::empty()),
        vec![],
        &RecordBatchOptions::new().with_row_count(Some(1)),
    )?;
    let mut literals = Vec::with_capacity(list.len());
    let mut computed: Vec<ArrayRef> = Vec::new();
    let mut others = Vec::new();
    for item in list {
        match item {
            PlanExpr::Literal { value, .. } => literals.push(value),
            // The planner leaves some constants as expressions, such as
            // `-1.5` and `CAST(NULL AS DOUBLE)`: compute those once, not for
            // every row.
            _ if is_constant(item) => match evaluate(item, &one_row, None) {
                Ok(constant) if constant.data_type() == value.data_type() => {
                    computed.push(constant)
                }
                _ => others.push(item),
            },
            _ => others.push(item),
        }
    }
    let computed = if computed.is_empty() {
        arrow::array::new_empty_array(value.data_type())
    } else {
        let arrays: Vec<&dyn Array> = computed.iter().map(|a| a.as_ref()).collect();
        arrow::compute::concat(&arrays)?
    };
    match inlist_mask(value, &literals, &computed)? {
        Some(mask) => Ok((Some(mask), others)),
        None => Ok((None, list.iter().collect())),
    }
}

/// Whether `expr` has the same value for every row: a literal, also behind
/// casts, signs and operators. A function may be volatile, so none counts.
fn is_constant(expr: &PlanExpr) -> bool {
    match expr {
        PlanExpr::Literal { .. } => true,
        PlanExpr::Cast { expr, .. } | PlanExpr::UnaryOp { expr, .. } => is_constant(expr),
        PlanExpr::BinaryOp { left, right, .. } => is_constant(left) && is_constant(right),
        _ => false,
    }
}

/// Whether each row of `value` is one of `literals` or of `computed`, an
/// array of `value`'s type. `None` when that type has no set here, or a
/// literal is neither NULL nor of exactly that type.
fn inlist_mask(
    value: &ArrayRef,
    literals: &[&ScalarValue],
    computed: &ArrayRef,
) -> Result<Option<BooleanArray>, ExecutionError> {
    use arrow::datatypes::*;

    // For one type: the array, what two of its values are compared by, and
    // the value of a literal of that type.
    macro_rules! lookup {
        ($cast:ident $(::<$arrow_type:ty>)?, $key:expr
         $(, $literal:pat $(if $same_type:expr)? => $literal_value:expr)?) => {
            inlist_lookup(
                value.$cast$(::<$arrow_type>)?(),
                computed.$cast$(::<$arrow_type>)?(),
                literals,
                $key,
                |literal| match literal {
                    $($literal $(if $same_type)? => Some($literal_value),)?
                    _ => None,
                },
            )
        };
    }

    match value.data_type() {
        ArrowDataType::Boolean => lookup!(as_boolean, Some, ScalarValue::Boolean(v) => *v),
        // No literal has one of these two types.
        ArrowDataType::Int8 => lookup!(as_primitive::<Int8Type>, Some),
        ArrowDataType::Int16 => lookup!(as_primitive::<Int16Type>, Some),
        ArrowDataType::Int32 => {
            lookup!(as_primitive::<Int32Type>, Some, ScalarValue::Int32(v) => *v)
        }
        ArrowDataType::Int64 => {
            lookup!(as_primitive::<Int64Type>, Some, ScalarValue::Int64(v) => *v)
        }
        // As `compare` does: `-0.0` is `0.0`, and NaN equals nothing.
        ArrowDataType::Float32 => {
            lookup!(as_primitive::<Float32Type>, |v| (!v.is_nan()).then(|| f32_key_bits(v)),
                ScalarValue::Float32(v) => *v)
        }
        ArrowDataType::Float64 => {
            lookup!(as_primitive::<Float64Type>, |v| (!v.is_nan()).then(|| f64_key_bits(v)),
                ScalarValue::Float64(v) => *v)
        }
        ArrowDataType::Utf8 => lookup!(as_string::<i32>, Some, ScalarValue::Utf8(v) => v.as_str()),
        ArrowDataType::Binary => {
            lookup!(as_binary::<i32>, Some, ScalarValue::Binary(v) => v.as_slice())
        }
        ArrowDataType::Date32 => {
            lookup!(as_primitive::<Date32Type>, Some, ScalarValue::Date32(v) => *v)
        }
        ArrowDataType::Decimal128(p, s) => {
            lookup!(as_primitive::<Decimal128Type>, Some,
                ScalarValue::Decimal128 { value, precision, scale }
                    if (precision, scale) == (p, s) => *value)
        }
        ArrowDataType::Timestamp(unit, tz) => {
            macro_rules! timestamp {
                ($arrow_type:ty) => {
                    lookup!(as_primitive::<$arrow_type>, Some,
                        ScalarValue::Timestamp { value, unit: u, timezone }
                            if TimeUnit::from(*u) == *unit
                                && timezone.as_deref() == tz.as_deref() => *value)
                };
            }
            match unit {
                TimeUnit::Second => timestamp!(TimestampSecondType),
                TimeUnit::Millisecond => timestamp!(TimestampMillisecondType),
                TimeUnit::Microsecond => timestamp!(TimestampMicrosecondType),
                TimeUnit::Nanosecond => timestamp!(TimestampNanosecondType),
            }
        }
        _ => Ok(None),
    }
}

/// [`inlist_mask`] for one type. Two values are equal when `key` gives equal
/// keys, and a value without a key equals nothing; `literal_value` is `None`
/// for a literal of another type.
fn inlist_lookup<'a, A, K>(
    rows: A,
    computed: A,
    literals: &[&'a ScalarValue],
    key: impl Fn(A::Item) -> Option<K>,
    literal_value: impl Fn(&'a ScalarValue) -> Option<A::Item>,
) -> Result<Option<BooleanArray>, ExecutionError>
where
    A: ArrayAccessor,
    K: Eq + std::hash::Hash,
{
    use crate::fast_hash::FastHashSet;
    let mut set: FastHashSet<K> = FastHashSet::default();
    set.reserve(literals.len() + computed.len());
    let mut has_null = false;
    for &literal in literals {
        if matches!(literal, ScalarValue::Null) {
            has_null = true;
        } else if let Some(value) = literal_value(literal) {
            set.extend(key(value));
        } else {
            return Ok(None);
        }
    }
    for i in 0..computed.len() {
        if computed.is_null(i) {
            has_null = true;
        } else {
            set.extend(key(computed.value(i)));
        }
    }

    let mut mask = inlist_mask_primitive(rows.len(), |i| {
        if rows.is_null(i) {
            None
        } else {
            Some(key(rows.value(i)).is_some_and(|key| set.contains(&key)))
        }
    });
    if has_null {
        // `= NULL` is unknown: TRUE stays, FALSE becomes NULL.
        mask = kernels::boolean::or_kleene(&mask, &BooleanArray::new_null(rows.len()))?;
    }
    Ok(Some(mask))
}

/// Build a `BooleanArray` of length `n` from a per-row predicate that
/// returns `None` for SQL NULL (propagated as NULL into the mask).
fn inlist_mask_primitive<F>(n: usize, mut pred: F) -> BooleanArray
where
    F: FnMut(usize) -> Option<bool>,
{
    use arrow::array::BooleanBuilder;
    let mut builder = BooleanBuilder::with_capacity(n);
    for i in 0..n {
        match pred(i) {
            Some(b) => builder.append_value(b),
            None => builder.append_null(),
        }
    }
    builder.finish()
}

/// Converts a [`ScalarValue`] to an Arrow array of the given length.
pub(crate) fn scalar_to_array(
    value: &ScalarValue,
    num_rows: usize,
) -> Result<ArrayRef, ExecutionError> {
    match value {
        ScalarValue::List { element, values } => {
            let elem_type: ArrowDataType = element.as_ref().clone().into();
            let values_array = crate::operator::scalars_to_array(values, &elem_type)?;
            let one = list_from_values(values_array, &elem_type, &[values.len()])?;
            if num_rows == 1 {
                return Ok(one);
            }
            let indices = arrow::array::UInt32Array::from(vec![0u32; num_rows]);
            arrow::compute::take(one.as_ref(), &indices, None).map_err(ExecutionError::from)
        }
        ScalarValue::Null => Ok(Arc::new(NullArray::new(num_rows))),
        ScalarValue::Boolean(v) => Ok(Arc::new(BooleanArray::from(vec![*v; num_rows]))),
        ScalarValue::Int32(v) => Ok(Arc::new(Int32Array::from(vec![*v; num_rows]))),
        ScalarValue::Int64(v) => Ok(Arc::new(Int64Array::from(vec![*v; num_rows]))),
        ScalarValue::Float32(v) => Ok(Arc::new(Float32Array::from(vec![*v; num_rows]))),
        ScalarValue::Float64(v) => Ok(Arc::new(Float64Array::from(vec![*v; num_rows]))),
        ScalarValue::Utf8(v) => Ok(Arc::new(StringArray::from(vec![v.as_str(); num_rows]))),
        ScalarValue::Binary(v) => Ok(Arc::new(arrow::array::BinaryArray::from(vec![
            v.as_slice();
            num_rows
        ]))),
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        } => {
            let arr = arrow::array::Decimal128Array::from(vec![*value; num_rows])
                .with_precision_and_scale(*precision, *scale)
                .map_err(|e| {
                    ExecutionError::InvalidOperation(format!(
                        "invalid decimal precision/scale: {e}"
                    ))
                })?;
            Ok(Arc::new(arr))
        }
        ScalarValue::Date32(v) => Ok(Arc::new(arrow::array::Date32Array::from(vec![
            *v;
            num_rows
        ]))),
        ScalarValue::Timestamp {
            value,
            unit,
            timezone,
        } => {
            let arrow_unit: arrow::datatypes::TimeUnit = (*unit).into();
            let tz: Option<Arc<str>> = timezone.as_ref().map(|s| Arc::from(s.as_str()));
            let arr = match arrow_unit {
                arrow::datatypes::TimeUnit::Second => Arc::new(
                    arrow::array::TimestampSecondArray::from(vec![*value; num_rows])
                        .with_timezone_opt(tz),
                ) as ArrayRef,
                arrow::datatypes::TimeUnit::Millisecond => Arc::new(
                    arrow::array::TimestampMillisecondArray::from(vec![*value; num_rows])
                        .with_timezone_opt(tz),
                ) as ArrayRef,
                arrow::datatypes::TimeUnit::Microsecond => Arc::new(
                    arrow::array::TimestampMicrosecondArray::from(vec![*value; num_rows])
                        .with_timezone_opt(tz),
                ) as ArrayRef,
                arrow::datatypes::TimeUnit::Nanosecond => Arc::new(
                    arrow::array::TimestampNanosecondArray::from(vec![*value; num_rows])
                        .with_timezone_opt(tz),
                ) as ArrayRef,
            };
            Ok(arr)
        }
        _ => Err(ExecutionError::InvalidOperation(
            "unsupported scalar type for array conversion".to_string(),
        )),
    }
}

/// Wraps `values` (the concatenated elements) in a `ListArray` whose rows
/// have the given lengths.
fn list_from_values(
    values: ArrayRef,
    elem_type: &ArrowDataType,
    lengths: &[usize],
) -> Result<ArrayRef, ExecutionError> {
    // Same field shape as `DataType::List` converts to.
    let field = Arc::new(arrow::datatypes::Field::new(
        "item",
        elem_type.clone(),
        true,
    ));
    let offsets = arrow::buffer::OffsetBuffer::from_lengths(lengths.iter().copied());
    Ok(Arc::new(arrow::array::ListArray::try_new(
        field, offsets, values, None,
    )?))
}

/// Builds one list per row from `arrays`, the element arrays of an
/// `ARRAY[...]` constructor (each `num_rows` long): row `r` holds
/// `arrays[0][r], arrays[1][r], ...`.
fn build_list_array(
    arrays: Vec<ArrayRef>,
    element_type: &DataType,
    num_rows: usize,
) -> Result<ArrayRef, ExecutionError> {
    let elem_type: ArrowDataType = element_type.clone().into();
    let arrays = arrays
        .into_iter()
        .map(|a| {
            if a.data_type() == &elem_type {
                Ok(a)
            } else {
                arrow::compute::cast(&a, &elem_type)
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let k = arrays.len();
    let values = if k == 0 {
        arrow::array::new_empty_array(&elem_type)
    } else {
        let refs: Vec<&dyn Array> = arrays.iter().map(|a| a.as_ref()).collect();
        let indices: Vec<(usize, usize)> = (0..num_rows)
            .flat_map(|r| (0..k).map(move |i| (i, r)))
            .collect();
        arrow::compute::interleave(&refs, &indices)?
    };
    list_from_values(values, &elem_type, &vec![k; num_rows])
}

/// `array[index]`: out of line so the recursive `evaluate` frame stays small.
#[inline(never)]
fn evaluate_array_element(
    pair: &(PlanExpr, PlanExpr),
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    let list = evaluate(&pair.0, batch, registry)?;
    let index = evaluate(&pair.1, batch, registry)?;
    match list.as_map_opt() {
        Some(map) => map_element(map, &index),
        None => array_element(&list, &index),
    }
}

/// The value of the key `index` in the map of each row; NULL for a NULL map
/// or key, or a key the map does not have. The planner has given `index` a
/// type that holds every key.
pub(crate) fn map_element(
    map: &arrow::array::MapArray,
    index: &ArrayRef,
) -> Result<ArrayRef, ExecutionError> {
    let rows = map.len();
    if index.data_type() == &ArrowDataType::Null {
        return Ok(arrow::array::new_null_array(map.value_type(), rows));
    }
    let offsets = map.value_offsets();
    let (first, last) = (offsets[0] as usize, offsets[rows] as usize);
    // The row of each entry, so all keys are compared in one kernel call.
    let mut owner = vec![0u32; last - first];
    for row in 0..rows {
        let entries = offsets[row] as usize - first..offsets[row + 1] as usize - first;
        owner[entries].fill(row as u32);
    }
    let keys = map.keys().slice(first, last - first);
    let keys = kernels::cast::cast(&keys, index.data_type())?;
    let wanted = kernels::take::take(index.as_ref(), &UInt32Array::from(owner), None)?;
    let equal = compare_op(&keys, &wanted, CompareOp::Eq)?;
    let positions: UInt32Array = (0..rows)
        .map(|row| {
            if map.is_null(row) || index.is_null(row) {
                return None;
            }
            (offsets[row] as usize..offsets[row + 1] as usize)
                .find(|&i| equal.is_valid(i - first) && equal.value(i - first))
                .map(|i| i as u32)
        })
        .collect();
    Ok(kernels::take::take(
        map.values().as_ref(),
        &positions,
        None,
    )?)
}

/// The element at the 1-based `index` of each row of `list`; NULL for a NULL
/// array or index, or an index outside `1..=len`.
pub(crate) fn array_element(list: &ArrayRef, index: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    let rows = list.len();
    let Some(list) = list.as_any().downcast_ref::<arrow::array::ListArray>() else {
        // An untyped NULL array.
        if list.data_type() == &ArrowDataType::Null {
            return Ok(arrow::array::new_null_array(&ArrowDataType::Null, rows));
        }
        return Err(ExecutionError::InvalidOperation(format!(
            "cannot subscript type {} because it is not an array",
            list.data_type()
        )));
    };
    let index = kernels::cast::cast(index, &ArrowDataType::Int64)?;
    let index = index
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("cast to Int64 yields Int64Array");
    let offsets = list.value_offsets();
    let positions: arrow::array::UInt32Array = (0..rows)
        .map(|row| {
            if list.is_null(row) || index.is_null(row) {
                return None;
            }
            let (start, end) = (offsets[row] as i64, offsets[row + 1] as i64);
            let i = index.value(row);
            (i >= 1 && i <= end - start).then(|| (start + i - 1) as u32)
        })
        .collect();
    Ok(kernels::take::take(
        list.values().as_ref(),
        &positions,
        None,
    )?)
}

/// `(expr).field`: out of line so the recursive `evaluate` frame stays small.
#[inline(never)]
fn evaluate_get_field(
    pair: &(PlanExpr, String),
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    let value = evaluate(&pair.0, batch, registry)?;
    get_field(&value, &pair.1)
}

/// The field `name` (see [`arneb_common::types::struct_field_position`]) of
/// each row of a struct array; NULL
/// where the struct is NULL.
pub(crate) fn get_field(value: &ArrayRef, name: &str) -> Result<ArrayRef, ExecutionError> {
    let rows = value.len();
    let Some(st) = value.as_any().downcast_ref::<arrow::array::StructArray>() else {
        if value.data_type() == &ArrowDataType::Null {
            return Ok(arrow::array::new_null_array(&ArrowDataType::Null, rows));
        }
        return Err(ExecutionError::InvalidOperation(format!(
            "column notation .{name} applied to type {}, which is not a composite type",
            value.data_type()
        )));
    };
    let names = st.fields().iter().map(|f| f.name().as_str());
    let position = arneb_common::types::struct_field_position(names, name).ok_or_else(|| {
        ExecutionError::InvalidOperation(format!(
            "column \"{name}\" not found in data type {}",
            value.data_type()
        ))
    })?;
    let column = st.column(position).clone();
    let Some(outer) = st.nulls() else {
        return Ok(column);
    };
    let nulls = arrow::buffer::NullBuffer::union(Some(outer), column.nulls());
    let data = column.to_data().into_builder().nulls(nulls).build()?;
    Ok(arrow::array::make_array(data))
}

/// `val [NOT] IN (list)`, row by row.
fn evaluate_in_list(
    val: &ArrayRef,
    list: &[PlanExpr],
    negated: bool,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    // Fast path: build a typed `FastHashSet<T>` of the constants of a
    // moderately large list (every item, in the dynamic-filter shape
    // from `inject_inlist_dynamic_filters`) once and check membership
    // O(1) per row. For small lists (< INLIST_HASHSET_THRESHOLD) the
    // OR-of-kernels path below is faster because Arrow's vectorised
    // `eq` plus `boolean::or_kleene` outperforms scalar set lookups
    // when there are only a handful of literals.
    let (mut result, items) = if list.len() >= INLIST_HASHSET_THRESHOLD {
        evaluate_inlist_hashset(val, list)?
    } else {
        (None, list.iter().collect())
    };

    // OR together equality checks for each item the set does not cover
    for item in items {
        let item_val = evaluate(item, batch, registry)?;
        let eq = inlist_item_eq(val, &item_val)?;
        result = Some(match result {
            Some(prev) => kernels::boolean::or_kleene(&prev, &eq)?,
            None => eq,
        });
    }

    let final_result = result.unwrap_or_else(|| BooleanArray::from(vec![false; batch.num_rows()]));

    if negated {
        let negated_result = kernels::boolean::not(&final_result)?;
        Ok(Arc::new(negated_result))
    } else {
        Ok(Arc::new(final_result))
    }
}

/// `value = ANY (list)` per row, or `value <> ALL (list)` when `negated`,
/// with SQL's three-valued logic: an empty list is false (`<> ALL`: true)
/// whatever `value` is, a NULL list is NULL, otherwise a match is true, a
/// NULL `value` or a NULL element without a match is NULL, and no match is
/// false.
fn array_contains(
    value: &ArrayRef,
    list: &ArrayRef,
    negated: bool,
) -> Result<ArrayRef, ExecutionError> {
    let rows = value.len();
    if list.data_type() == &ArrowDataType::Null {
        return Ok(Arc::new(BooleanArray::new_null(rows)));
    }
    let list = list.as_list_opt::<i32>().ok_or_else(|| {
        ExecutionError::InvalidOperation(format!(
            "ANY / ALL requires an array operand, got {}",
            list.data_type()
        ))
    })?;
    let elements = list.values();
    let offsets = list.value_offsets();
    // The row each element belongs to, so `value` can be compared with every
    // element in one kernel call.
    let mut owner = vec![0u32; elements.len()];
    for r in 0..rows {
        for slot in &mut owner[offsets[r] as usize..offsets[r + 1] as usize] {
            *slot = r as u32;
        }
    }
    let expanded = arrow::compute::take(value.as_ref(), &UInt32Array::from(owner), None)?;
    let expanded = if expanded.data_type() == elements.data_type() {
        expanded
    } else {
        arrow::compute::cast(&expanded, elements.data_type())?
    };
    let equal = compare_op(&expanded, elements, CompareOp::Eq)?;
    let out: BooleanArray = (0..rows)
        .map(|r| {
            if list.is_null(r) {
                return None;
            }
            let (start, end) = (offsets[r] as usize, offsets[r + 1] as usize);
            let found = if start == end {
                Some(false)
            } else if value.is_null(r) {
                None
            } else {
                let mut saw_null = false;
                let mut hit = false;
                for i in start..end {
                    if equal.is_null(i) {
                        saw_null = true;
                    } else if equal.value(i) {
                        hit = true;
                        break;
                    }
                }
                if hit {
                    Some(true)
                } else if saw_null {
                    None
                } else {
                    Some(false)
                }
            };
            found.map(|b| b != negated)
        })
        .collect();
    Ok(Arc::new(out))
}

/// Casts the text of each row (PostgreSQL array syntax, see
/// [`arneb_common::array_text`]) to a list of `element`. A malformed array
/// or an element that does not parse as `element` is an error, not NULL.
fn text_to_list(array: &ArrayRef, element: &DataType) -> Result<ArrayRef, ExecutionError> {
    let texts = arrow::compute::cast(array, &ArrowDataType::Utf8)?;
    let texts = texts.as_string::<i32>();
    let mut flat: Vec<Option<String>> = Vec::new();
    let mut lengths = Vec::with_capacity(texts.len());
    let mut valid = Vec::with_capacity(texts.len());
    for text in texts.iter() {
        match text {
            Some(text) => {
                let parsed = arneb_common::array_text::parse_array_text(text)
                    .map_err(ExecutionError::InvalidOperation)?;
                lengths.push(parsed.len());
                valid.push(true);
                flat.extend(parsed);
            }
            None => {
                lengths.push(0);
                valid.push(false);
            }
        }
    }
    let elem_type: ArrowDataType = element.clone().into();
    let flat: ArrayRef = Arc::new(StringArray::from(flat));
    let values = arrow::compute::cast_with_options(&flat, &elem_type, &CHECKED_CAST)?;
    let field = Arc::new(arrow::datatypes::Field::new("item", elem_type, true));
    let offsets = arrow::buffer::OffsetBuffer::from_lengths(lengths);
    Ok(Arc::new(arrow::array::ListArray::try_new(
        field,
        offsets,
        values,
        Some(arrow::buffer::NullBuffer::from(valid)),
    )?))
}

// ---------------------------------------------------------------------------
// Internal helpers
// ---------------------------------------------------------------------------

/// Type-dispatch comparison producing a BooleanArray.
///
/// Operands MUST have the same Arrow type — the planner's
/// [`arneb_planner::analyzer::TypeCoercion`] pass inserts `Cast`
/// nodes so execution only ever sees pre-aligned inputs. A
/// mismatched call here indicates the analyzer was bypassed or
/// regressed; we fail loudly with a clear error rather than silently
/// coercing (historical behavior).
pub(crate) fn compare_op(
    left: &ArrayRef,
    right: &ArrayRef,
    op: CompareOp,
) -> Result<BooleanArray, ExecutionError> {
    use arrow::array::AsArray;
    use arrow::datatypes::*;

    if left.data_type() != right.data_type() {
        return Err(ExecutionError::InvalidOperation(format!(
            "internal: compare_op received mismatched types {lt:?} vs {rt:?}; analyzer should have inserted Cast",
            lt = left.data_type(),
            rt = right.data_type()
        )));
    }
    let left = left.clone();
    let right = right.clone();

    match left.data_type() {
        ArrowDataType::Int8 => {
            let l = left.as_primitive::<Int8Type>();
            let r = right.as_primitive::<Int8Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Int16 => {
            let l = left.as_primitive::<Int16Type>();
            let r = right.as_primitive::<Int16Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Int32 => {
            let l = left.as_primitive::<Int32Type>();
            let r = right.as_primitive::<Int32Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Int64 => {
            let l = left.as_primitive::<Int64Type>();
            let r = right.as_primitive::<Int64Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Float32 => {
            let l = left.as_primitive::<Float32Type>();
            let r = right.as_primitive::<Float32Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Float64 => {
            let l = left.as_primitive::<Float64Type>();
            let r = right.as_primitive::<Float64Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Utf8 => {
            let l = left.as_string::<i32>();
            let r = right.as_string::<i32>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Binary => {
            let l = left.as_binary::<i32>();
            let r = right.as_binary::<i32>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Boolean => {
            let l = left.as_boolean();
            let r = right.as_boolean();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Date32 => {
            let l = left.as_primitive::<Date32Type>();
            let r = right.as_primitive::<Date32Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Decimal128(_, _) => {
            let l = left.as_primitive::<Decimal128Type>();
            let r = right.as_primitive::<Decimal128Type>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Timestamp(TimeUnit::Second, _) => {
            let l = left.as_primitive::<TimestampSecondType>();
            let r = right.as_primitive::<TimestampSecondType>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Timestamp(TimeUnit::Millisecond, _) => {
            let l = left.as_primitive::<TimestampMillisecondType>();
            let r = right.as_primitive::<TimestampMillisecondType>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Timestamp(TimeUnit::Microsecond, _) => {
            let l = left.as_primitive::<TimestampMicrosecondType>();
            let r = right.as_primitive::<TimestampMicrosecondType>();
            typed_cmp(l, r, op)
        }
        ArrowDataType::Timestamp(TimeUnit::Nanosecond, _) => {
            let l = left.as_primitive::<TimestampNanosecondType>();
            let r = right.as_primitive::<TimestampNanosecondType>();
            typed_cmp(l, r, op)
        }
        dt => Err(ExecutionError::InvalidOperation(format!(
            "comparison not supported for type {dt:?}"
        ))),
    }
}

fn typed_cmp<T: arrow::array::Datum>(
    left: &T,
    right: &T,
    op: CompareOp,
) -> Result<BooleanArray, ExecutionError> {
    Ok(compare(left, right, op)?)
}

/// Evaluate a binary operation (arithmetic, comparison, logical, string).
pub(crate) fn evaluate_binary_op(
    left: &ArrayRef,
    op: &ast::BinaryOp,
    right: &ArrayRef,
) -> Result<ArrayRef, ExecutionError> {
    match op {
        // Arithmetic
        ast::BinaryOp::Plus => arithmetic_op(left, right, ArithOp::Add),
        ast::BinaryOp::Minus => arithmetic_op(left, right, ArithOp::Sub),
        ast::BinaryOp::Multiply => arithmetic_op(left, right, ArithOp::Mul),
        ast::BinaryOp::Divide => arithmetic_op(left, right, ArithOp::Div),
        ast::BinaryOp::Modulo => arithmetic_op(left, right, ArithOp::Rem),

        // Comparison
        ast::BinaryOp::Eq => Ok(Arc::new(compare_op(left, right, CompareOp::Eq)?)),
        ast::BinaryOp::NotEq => Ok(Arc::new(compare_op(left, right, CompareOp::NotEq)?)),
        ast::BinaryOp::Lt => Ok(Arc::new(compare_op(left, right, CompareOp::Lt)?)),
        ast::BinaryOp::LtEq => Ok(Arc::new(compare_op(left, right, CompareOp::LtEq)?)),
        ast::BinaryOp::Gt => Ok(Arc::new(compare_op(left, right, CompareOp::Gt)?)),
        ast::BinaryOp::GtEq => Ok(Arc::new(compare_op(left, right, CompareOp::GtEq)?)),

        // Logical
        // SQL three-valued logic: the `_kleene` kernels give
        // `NULL AND FALSE = FALSE` and `NULL OR TRUE = TRUE`, whereas the
        // plain `and`/`or` kernels propagate NULL whenever either side is
        // NULL (wrong for SQL, silently drops rows in WHERE).
        ast::BinaryOp::And => {
            let l = as_boolean_operand(left, "AND")?;
            let r = as_boolean_operand(right, "AND")?;
            Ok(Arc::new(kernels::boolean::and_kleene(&l, &r)?))
        }
        ast::BinaryOp::Or => {
            let l = as_boolean_operand(left, "OR")?;
            let r = as_boolean_operand(right, "OR")?;
            Ok(Arc::new(kernels::boolean::or_kleene(&l, &r)?))
        }

        // String pattern matching
        ast::BinaryOp::Like => {
            let result = kernels::comparison::like(
                left.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    ExecutionError::InvalidOperation("LIKE requires string operands".to_string())
                })?,
                right
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        ExecutionError::InvalidOperation("LIKE requires string pattern".to_string())
                    })?,
            )?;
            Ok(Arc::new(result))
        }
        ast::BinaryOp::NotLike => {
            let result = kernels::comparison::nlike(
                left.as_any().downcast_ref::<StringArray>().ok_or_else(|| {
                    ExecutionError::InvalidOperation(
                        "NOT LIKE requires string operands".to_string(),
                    )
                })?,
                right
                    .as_any()
                    .downcast_ref::<StringArray>()
                    .ok_or_else(|| {
                        ExecutionError::InvalidOperation(
                            "NOT LIKE requires string pattern".to_string(),
                        )
                    })?,
            )?;
            Ok(Arc::new(result))
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum ArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
}

/// Arithmetic on two Arrow arrays. Like [`compare_op`], operands
/// MUST have the same Arrow type — the analyzer inserts `Cast`
/// nodes to guarantee this.
fn arithmetic_op(
    left: &ArrayRef,
    right: &ArrayRef,
    op: ArithOp,
) -> Result<ArrayRef, ExecutionError> {
    // `date - date` is the number of days between them (PostgreSQL).
    if matches!(op, ArithOp::Sub)
        && left.data_type() == &ArrowDataType::Date32
        && right.data_type() == &ArrowDataType::Date32
    {
        let li = arrow::compute::cast(left, &ArrowDataType::Int32)?;
        let ri = arrow::compute::cast(right, &ArrowDataType::Int32)?;
        return Ok(kernels::numeric::sub(&li, &ri)?);
    }
    // Date ± integer is a valid mismatched-type combination —
    // Arrow's `numeric::add/sub` handles `Date32 + Int32 = Date32`
    // (and Int64) directly at the kernel level, matching SQL
    // `DATE - INTERVAL 'N' DAY` semantics after `convert_interval`
    // folds the interval to an integer day count.
    // Date ± integer-days arithmetic: Arrow's generic numeric kernel
    // rejects `Date32 ± Int32` as ambiguous, so we route this case
    // manually. Date32 is `days-since-epoch` stored as i32 — we cast
    // the Date32 column to Int32, do the integer arithmetic, then
    // cast back to Date32. Matches SQL `DATE - INTERVAL 'N' DAY`
    // semantics after the planner lowers a day interval on a date to
    // an integer day count.
    let date_int_mix = matches!(
        (left.data_type(), right.data_type()),
        (ArrowDataType::Date32, ArrowDataType::Int32)
            | (ArrowDataType::Date32, ArrowDataType::Int64)
            | (ArrowDataType::Int32, ArrowDataType::Date32)
            | (ArrowDataType::Int64, ArrowDataType::Date32)
    ) && matches!(op, ArithOp::Add | ArithOp::Sub);
    if date_int_mix {
        let cast_to_int = |arr: &ArrayRef| -> Result<ArrayRef, ExecutionError> {
            if matches!(
                arr.data_type(),
                ArrowDataType::Date32 | ArrowDataType::Int64
            ) {
                Ok(arrow::compute::cast(arr, &ArrowDataType::Int32)?)
            } else {
                Ok(arr.clone())
            }
        };
        let li = cast_to_int(left)?;
        let ri = cast_to_int(right)?;
        let raw = match op {
            ArithOp::Add => kernels::numeric::add(&li, &ri)?,
            ArithOp::Sub => kernels::numeric::sub(&li, &ri)?,
            _ => unreachable!("date_int_mix only matches Add/Sub"),
        };
        return Ok(arrow::compute::cast(&raw, &ArrowDataType::Date32)?);
    }

    if let (ArrowDataType::Decimal128(p1, s1), ArrowDataType::Decimal128(p2, s2)) =
        (left.data_type(), right.data_type())
    {
        return decimal_arithmetic(left, (*p1, *s1), right, (*p2, *s2), op);
    }

    if left.data_type() != right.data_type() {
        return Err(ExecutionError::InvalidOperation(format!(
            "internal: arithmetic_op received mismatched types {lt:?} vs {rt:?}; analyzer should have inserted Cast",
            lt = left.data_type(),
            rt = right.data_type()
        )));
    }
    let result: ArrayRef = match op {
        ArithOp::Add => kernels::numeric::add(left, right)?,
        ArithOp::Sub => kernels::numeric::sub(left, right)?,
        ArithOp::Mul => kernels::numeric::mul(left, right)?,
        ArithOp::Div => kernels::numeric::div(left, right)?,
        ArithOp::Rem => kernels::numeric::rem(left, right)?,
    };
    Ok(result)
}

/// Decimal arithmetic with Trino result types. Operands may differ in
/// precision/scale (the analyzer leaves them as-is); the result is cast to
/// [`decimal_arithmetic_type`], the same type the analyzer declares, and a
/// value that does not fit it is an error rather than a wrap.
fn decimal_arithmetic(
    left: &ArrayRef,
    l: (u8, i8),
    right: &ArrayRef,
    r: (u8, i8),
    op: ArithOp,
) -> Result<ArrayRef, ExecutionError> {
    let ast_op = match op {
        ArithOp::Add => ast::BinaryOp::Plus,
        ArithOp::Sub => ast::BinaryOp::Minus,
        ArithOp::Mul => ast::BinaryOp::Multiply,
        ArithOp::Div => ast::BinaryOp::Divide,
        ArithOp::Rem => ast::BinaryOp::Modulo,
    };
    let (precision, scale) =
        decimal_arithmetic_type(&ast_op, l, r).expect("arithmetic op has a decimal type");
    let raw = match op {
        ArithOp::Add => kernels::numeric::add(left, right)?,
        ArithOp::Sub => kernels::numeric::sub(left, right)?,
        ArithOp::Mul => kernels::numeric::mul(left, right)?,
        // Arrow divides at the dividend's scale + 4 (truncating); rescale the
        // dividend to the result scale so the final cast rounds half up from
        // exact digits.
        ArithOp::Div if scale > l.1 => {
            let p = (l.0 as i8 + scale - l.1).min(38) as u8;
            let rescaled = ArrowDataType::Decimal128(p, scale);
            let left = arrow::compute::cast_with_options(left, &rescaled, &CHECKED_CAST)
                .map_err(decimal_overflow)?;
            kernels::numeric::div(&left, right)?
        }
        ArithOp::Div => kernels::numeric::div(left, right)?,
        ArithOp::Rem => kernels::numeric::rem(left, right)?,
    };
    let target = ArrowDataType::Decimal128(precision, scale);
    let result = arrow::compute::cast_with_options(&raw, &target, &CHECKED_CAST)
        .map_err(decimal_overflow)?;
    // At the 38-digit clamp the kernels' i128 math can still hold a value
    // wider than 38 digits that the cast does not re-check.
    if precision == 38 {
        result
            .as_primitive::<arrow::datatypes::Decimal128Type>()
            .validate_decimal_precision(precision)
            .map_err(decimal_overflow)?;
    }
    Ok(result)
}

/// A decimal result that does not fit its type (Trino `Decimal overflow`).
fn decimal_overflow(err: arrow::error::ArrowError) -> ExecutionError {
    data_error(err, DataErrorKind::NumericValueOutOfRange)
}

/// `err`, raised on a bad value, as a data error of `kind`. The message is
/// Arrow's without its variant prefix (`Cast error: `).
fn data_error(err: arrow::error::ArrowError, kind: DataErrorKind) -> ExecutionError {
    use arrow::error::ArrowError;
    let message = match err {
        ArrowError::CastError(m)
        | ArrowError::InvalidArgumentError(m)
        | ArrowError::ComputeError(m)
        | ArrowError::ParseError(m)
        | ArrowError::ArithmeticOverflow(m) => m,
        other => other.to_string(),
    };
    ExecutionError::Data { kind, message }
}

/// Casts that fail on overflow instead of yielding NULL.
pub(crate) const CHECKED_CAST: arrow::compute::CastOptions<'static> = arrow::compute::CastOptions {
    safe: false,
    format_options: arrow::util::display::FormatOptions::new(),
};

/// View `arr` as a boolean operand of a logical operator. An untyped
/// NULL (Arrow `Null` array, e.g. from a bare `NULL` literal — the
/// analyzer does not coerce AND/OR/NOT operands) is treated as an
/// all-NULL boolean column so three-valued logic applies to it.
pub(crate) fn as_boolean_operand(arr: &ArrayRef, op: &str) -> Result<BooleanArray, ExecutionError> {
    if let Some(b) = arr.as_any().downcast_ref::<BooleanArray>() {
        return Ok(b.clone());
    }
    if arr.data_type() == &ArrowDataType::Null {
        return Ok(BooleanArray::new_null(arr.len()));
    }
    Err(ExecutionError::InvalidOperation(format!(
        "{op} requires boolean operands"
    )))
}

/// Evaluates a unary operation.
fn evaluate_unary_op(op: &ast::UnaryOp, arr: &ArrayRef) -> Result<ArrayRef, ExecutionError> {
    match op {
        ast::UnaryOp::Not => {
            // `not` maps NULL -> NULL, which is already the SQL semantics.
            let bool_arr = as_boolean_operand(arr, "NOT")?;
            Ok(Arc::new(kernels::boolean::not(&bool_arr)?))
        }
        ast::UnaryOp::Minus => Ok(kernels::numeric::neg(arr)?),
        ast::UnaryOp::Plus => Ok(arr.clone()),
    }
}

// The runtime coercion helpers `coerce_numeric_pair` and
// `wider_numeric_type` have been deleted. Implicit type alignment is
// now a planner concern — `arneb_planner::analyzer::TypeCoercion`
// inserts `Cast` nodes so that every `compare_op` / `arithmetic_op`
// call receives pre-aligned operands. See the `planner-type-coercion`
// OpenSpec change for rationale and gated deletion plan.

/// Evaluate a CASE expression.
///
/// For searched CASE (operand is None): evaluate each when_clause condition as a boolean,
/// pick the first matching result.
/// For simple CASE (operand is Some): compare operand to each when_clause condition using equality.
fn evaluate_case(
    operand: Option<&PlanExpr>,
    when_clauses: &[(PlanExpr, PlanExpr)],
    else_result: Option<&PlanExpr>,
    batch: &RecordBatch,
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    let num_rows = batch.num_rows();

    // Evaluate the operand once if this is a simple CASE
    let operand_arr = match operand {
        Some(op) => Some(evaluate(op, batch, registry)?),
        None => None,
    };

    let mut remaining: Vec<u32> = (0..num_rows as u32).collect();
    // Collect (condition_mask, result_array) for each WHEN clause
    let mut branches: Vec<(BooleanArray, ArrayRef)> = Vec::new();

    for (cond, result) in when_clauses {
        let cond_bool = if remaining.is_empty() {
            BooleanArray::from(Vec::<bool>::new())
        } else if let Some(ref op_arr) = operand_arr {
            // Simple CASE: compare operand to condition value
            let cond_arr = evaluate_case_rows(cond, batch, &remaining, registry)?;
            let op_arr = arrow::compute::take(op_arr, &UInt32Array::from(remaining.clone()), None)?;
            compare_op(&op_arr, &cond_arr, CompareOp::Eq)?
        } else {
            // Searched CASE: condition should evaluate to boolean. An
            // untyped NULL never matches.
            let mut cond_arr = evaluate_case_rows(cond, batch, &remaining, registry)?;
            if cond_arr.data_type() == &ArrowDataType::Null {
                cond_arr = arrow::array::new_null_array(&ArrowDataType::Boolean, cond_arr.len());
            }
            cond_arr
                .as_any()
                .downcast_ref::<BooleanArray>()
                .ok_or_else(|| {
                    ExecutionError::InvalidOperation(
                        "CASE WHEN condition must be boolean".to_string(),
                    )
                })?
                .clone()
        };

        let mut matched = Vec::new();
        let mut next_remaining = Vec::new();
        for (i, row) in remaining.into_iter().enumerate() {
            if !cond_bool.is_null(i) && cond_bool.value(i) {
                matched.push(row);
            } else {
                next_remaining.push(row);
            }
        }
        remaining = next_remaining;
        let mut mask = vec![false; num_rows];
        for &row in &matched {
            mask[row as usize] = true;
        }
        let effective_mask = BooleanArray::from(mask);
        let result_arr = evaluate_case_rows(result, batch, &matched, registry)?;
        let result_arr = expand_case_rows(&result_arr, &matched, num_rows)?;
        branches.push((effective_mask, result_arr));
    }

    // Evaluate ELSE if provided
    let else_arr = match else_result {
        Some(el) => {
            let arr = evaluate_case_rows(el, batch, &remaining, registry)?;
            Some(expand_case_rows(&arr, &remaining, num_rows)?)
        }
        None => None,
    };

    // Determine output type from the first non-null branch result, or else, or default to Utf8
    let output_type = branches
        .iter()
        .map(|(_, arr)| arr.data_type().clone())
        .chain(else_arr.iter().map(|a| a.data_type().clone()))
        .find(|dt| *dt != ArrowDataType::Null)
        .unwrap_or(ArrowDataType::Utf8);

    // Build the result array row by row using arrow's MutableArrayData
    // Strategy: build nullable arrays for each branch, then select per-row
    // Simpler approach: build result using take/interleave patterns
    // For simplicity, we build the result by iterating rows

    // Cast all branch results and else to the output type
    let cast_branches: Vec<(BooleanArray, ArrayRef)> = branches
        .into_iter()
        .map(|(mask, arr)| {
            let casted = if arr.data_type() == &output_type {
                arr
            } else if *arr.data_type() == ArrowDataType::Null {
                // Create a null array of the target type
                new_null_array(&output_type, num_rows)
            } else {
                arrow::compute::cast(&arr, &output_type).map_err(|e| {
                    ExecutionError::InvalidOperation(format!("CASE branch type cast failed: {e}"))
                })?
            };
            Ok((mask, casted))
        })
        .collect::<Result<Vec<_>, ExecutionError>>()?;

    let else_casted = match else_arr {
        Some(arr) => {
            if arr.data_type() == &output_type {
                Some(arr)
            } else if *arr.data_type() == ArrowDataType::Null {
                Some(new_null_array(&output_type, num_rows))
            } else {
                Some(arrow::compute::cast(&arr, &output_type).map_err(|e| {
                    ExecutionError::InvalidOperation(format!("CASE ELSE type cast failed: {e}"))
                })?)
            }
        }
        None => None,
    };

    // Build result using arrow interleave: for each row, pick from the right source
    // We'll use indices into sources array
    let mut sources: Vec<&ArrayRef> = cast_branches.iter().map(|(_, arr)| arr).collect();
    let null_arr;
    if let Some(ref ea) = else_casted {
        sources.push(ea);
    } else {
        null_arr = new_null_array(&output_type, num_rows);
        sources.push(&null_arr);
    }
    let else_idx = sources.len() - 1;

    let indices: Vec<(usize, usize)> = (0..num_rows)
        .map(|row| {
            for (branch_idx, (mask, _)) in cast_branches.iter().enumerate() {
                if !mask.is_null(row) && mask.value(row) {
                    return (branch_idx, row);
                }
            }
            (else_idx, row)
        })
        .collect();

    let source_refs: Vec<&dyn Array> = sources.iter().map(|a| a.as_ref()).collect();
    let result = arrow::compute::interleave(&source_refs, &indices)?;

    Ok(result)
}

fn evaluate_case_rows(
    expr: &PlanExpr,
    batch: &RecordBatch,
    rows: &[u32],
    registry: Option<&FunctionRegistry>,
) -> Result<ArrayRef, ExecutionError> {
    if rows.len() == batch.num_rows()
        && rows
            .iter()
            .enumerate()
            .all(|(index, &row)| index == row as usize)
    {
        return evaluate(expr, batch, registry);
    }
    let mut referenced = vec![false; batch.num_columns()];
    case_referenced_columns(expr, &mut referenced);
    let indices = UInt32Array::from(rows.to_vec());
    let columns = batch
        .columns()
        .iter()
        .enumerate()
        .map(|(index, column)| {
            if referenced[index] {
                arrow::compute::take(column, &indices, None)
            } else {
                Ok(column.slice(0, rows.len()))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let options = RecordBatchOptions::new().with_row_count(Some(rows.len()));
    let selected = RecordBatch::try_new_with_options(batch.schema(), columns, &options)?;
    evaluate(expr, &selected, registry)
}

fn case_referenced_columns(expr: &PlanExpr, referenced: &mut [bool]) {
    with_room(|| case_referenced_columns_of_node(expr, referenced))
}

fn case_referenced_columns_of_node(expr: &PlanExpr, referenced: &mut [bool]) {
    match expr {
        PlanExpr::Column { index, .. } => {
            if let Some(column) = referenced.get_mut(*index) {
                *column = true;
            }
        }
        PlanExpr::BinaryOp { left, right, .. } => {
            case_referenced_columns(left, referenced);
            case_referenced_columns(right, referenced);
        }
        PlanExpr::UnaryOp { expr, .. }
        | PlanExpr::IsNull { expr, .. }
        | PlanExpr::IsNotNull { expr, .. }
        | PlanExpr::Cast { expr, .. } => case_referenced_columns(expr, referenced),
        PlanExpr::Between {
            expr, low, high, ..
        } => {
            case_referenced_columns(expr, referenced);
            case_referenced_columns(low, referenced);
            case_referenced_columns(high, referenced);
        }
        PlanExpr::InList { expr, list, .. } => {
            case_referenced_columns(expr, referenced);
            for item in list {
                case_referenced_columns(item, referenced);
            }
        }
        PlanExpr::Array { elements, .. } => {
            for item in elements {
                case_referenced_columns(item, referenced);
            }
        }
        PlanExpr::ArrayContains { expr, array, .. } => {
            case_referenced_columns(expr, referenced);
            case_referenced_columns(array, referenced);
        }
        PlanExpr::ArrayElement(pair) => {
            case_referenced_columns(&pair.0, referenced);
            case_referenced_columns(&pair.1, referenced);
        }
        PlanExpr::GetField(pair) => case_referenced_columns(&pair.0, referenced),
        PlanExpr::Function { args, order_by, .. } => {
            for arg in args {
                case_referenced_columns(arg, referenced);
            }
            for s in order_by.iter().flat_map(|v| v.iter()) {
                case_referenced_columns(&s.expr, referenced);
            }
        }
        PlanExpr::CaseExpr {
            operand,
            when_clauses,
            else_result,
            ..
        } => {
            if let Some(operand) = operand {
                case_referenced_columns(operand, referenced);
            }
            for (condition, result) in when_clauses {
                case_referenced_columns(condition, referenced);
                case_referenced_columns(result, referenced);
            }
            if let Some(else_result) = else_result {
                case_referenced_columns(else_result, referenced);
            }
        }
        PlanExpr::Literal { .. }
        | PlanExpr::Wildcard
        | PlanExpr::ScalarSubquery { .. }
        | PlanExpr::Parameter { .. } => {}
    }
}

fn expand_case_rows(
    arr: &ArrayRef,
    rows: &[u32],
    num_rows: usize,
) -> Result<ArrayRef, ExecutionError> {
    let mut indices = vec![None; num_rows];
    for (index, &row) in rows.iter().enumerate() {
        indices[row as usize] = Some(index as u32);
    }
    Ok(arrow::compute::take(
        arr,
        &UInt32Array::from(indices),
        None,
    )?)
}

/// Create a null array of the given type and length.
fn new_null_array(data_type: &ArrowDataType, len: usize) -> ArrayRef {
    arrow::array::new_null_array(data_type, len)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::datatypes::{Field, Schema};

    #[test]
    fn array_constructor_builds_one_list_per_row() {
        let batch = make_batch();
        let col = |index| PlanExpr::Column {
            index,
            name: String::new(),
            span: None,
        };
        // ARRAY[a, CAST(b AS INT)] over rows of (Int32, Int64).
        let expr = PlanExpr::Array {
            elements: vec![
                col(0),
                PlanExpr::Cast {
                    expr: Box::new(col(1)),
                    data_type: DataType::Int32,
                    span: None,
                },
            ],
            element_type: DataType::Int32,
            span: None,
        };
        let out = evaluate(&expr, &batch, None).unwrap();
        assert_eq!(out.len(), batch.num_rows());
        for row in 0..batch.num_rows() {
            let ScalarValue::List { element, values } =
                crate::operator::extract_scalar(&out, row).unwrap()
            else {
                panic!("expected a list");
            };
            assert_eq!(*element, DataType::Int32);
            assert_eq!(values.len(), 2);
        }
    }

    #[test]
    fn list_literal_round_trips_through_arrays() {
        let v = ScalarValue::List {
            element: Box::new(DataType::Int64),
            values: vec![
                ScalarValue::Int64(7),
                ScalarValue::Null,
                ScalarValue::Int64(9),
            ],
        };
        let arr = scalar_to_array(&v, 3).unwrap();
        assert_eq!(arr.len(), 3);
        for row in 0..3 {
            assert_eq!(crate::operator::extract_scalar(&arr, row).unwrap(), v);
        }
        let column = crate::operator::scalars_to_array(
            &[v.clone(), ScalarValue::Null],
            &arr.data_type().clone(),
        )
        .unwrap();
        assert_eq!(column.len(), 2);
        assert!(column.is_null(1));
    }

    fn make_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("a", ArrowDataType::Int32, false),
            Field::new("b", ArrowDataType::Int64, false),
            Field::new("c", ArrowDataType::Utf8, false),
            Field::new("d", ArrowDataType::Boolean, false),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int32Array::from(vec![1, 2, 3])),
                Arc::new(Int64Array::from(vec![10, 20, 30])),
                Arc::new(StringArray::from(vec!["hello", "world", "foo"])),
                Arc::new(BooleanArray::from(vec![true, false, true])),
            ],
        )
        .unwrap()
    }

    #[test]
    fn eval_column() {
        let batch = make_batch();
        let expr = PlanExpr::Column {
            index: 0,
            name: "a".to_string(),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.values(), &[1, 2, 3]);
    }

    #[test]
    fn eval_literal_int() {
        let batch = make_batch();
        let expr = PlanExpr::Literal {
            value: ScalarValue::Int64(42),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.value(0), 42);
        assert_eq!(arr.len(), 3);
    }

    #[test]
    fn eval_literal_string() {
        let batch = make_batch();
        let expr = PlanExpr::Literal {
            value: ScalarValue::Utf8("test".to_string()),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "test");
    }

    #[test]
    fn eval_add() {
        let batch = make_batch();
        // a + 1 (Int32 + Int32)
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Plus,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.values(), &[2, 3, 4]);
    }

    #[test]
    fn eval_add_mixed_types() {
        let batch = make_batch();
        // Int32 + Int64 with NO planner Cast inserted: the
        // evaluator now treats this as an internal invariant
        // violation (the analyzer must have inserted the Cast). This
        // is Task 54 of the `planner-type-coercion` change: execution
        // no longer silently coerces mismatched types.
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Plus,
            right: Box::new(PlanExpr::Column {
                index: 1,
                name: "b".to_string(),
                span: None,
            }),
            span: None,
        };
        let err = evaluate(&expr, &batch, None).unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("mismatched types") && msg.contains("analyzer should have inserted Cast"),
            "got: {msg}"
        );

        // With an explicit Cast (as the analyzer would insert), the
        // expression succeeds as before.
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Cast {
                expr: Box::new(PlanExpr::Column {
                    index: 0,
                    name: "a".to_string(),
                    span: None,
                }),
                data_type: arneb_common::types::DataType::Int64,
                span: None,
            }),
            op: ast::BinaryOp::Plus,
            right: Box::new(PlanExpr::Column {
                index: 1,
                name: "b".to_string(),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.values(), &[11, 22, 33]);
    }

    #[test]
    fn eval_comparison() {
        let batch = make_batch();
        // a > 1
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!arr.value(0));
        assert!(arr.value(1));
        assert!(arr.value(2));
    }

    #[test]
    fn eval_and_or() {
        let batch = make_batch();
        // d AND true
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 3,
                name: "d".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::And,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Boolean(true),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(arr.value(0));
        assert!(!arr.value(1));
        assert!(arr.value(2));
    }

    // -- Three-valued (Kleene) boolean logic ------------------------------

    /// Batch with every (l, r) pair from {TRUE, FALSE, NULL}^2: 9 rows.
    fn kleene_batch() -> RecordBatch {
        let vals = [Some(true), Some(false), None];
        let mut l = Vec::new();
        let mut r = Vec::new();
        for a in vals {
            for b in vals {
                l.push(a);
                r.push(b);
            }
        }
        let schema = Arc::new(Schema::new(vec![
            Field::new("l", ArrowDataType::Boolean, true),
            Field::new("r", ArrowDataType::Boolean, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(BooleanArray::from(l)),
                Arc::new(BooleanArray::from(r)),
            ],
        )
        .unwrap()
    }

    fn col_ref(index: usize, name: &str) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: name.to_string(),
            span: None,
        }
    }

    fn eval_bool(expr: &PlanExpr, batch: &RecordBatch) -> Vec<Option<bool>> {
        let result = evaluate(expr, batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        arr.iter().collect()
    }

    fn bin(left: PlanExpr, op: ast::BinaryOp, right: PlanExpr) -> PlanExpr {
        PlanExpr::BinaryOp {
            left: Box::new(left),
            op,
            right: Box::new(right),
            span: None,
        }
    }

    fn lit(value: ScalarValue) -> PlanExpr {
        PlanExpr::Literal { value, span: None }
    }

    /// `CAST(NULL AS INTEGER)` — the shape the analyzer produces when an
    /// untyped NULL meets an Int32 operand in a comparison.
    fn typed_null_i32() -> PlanExpr {
        PlanExpr::Cast {
            expr: Box::new(lit(ScalarValue::Null)),
            data_type: arneb_common::types::DataType::Int32,
            span: None,
        }
    }

    #[test]
    fn and_full_kleene_truth_table() {
        let batch = kleene_batch();
        let expr = bin(col_ref(0, "l"), ast::BinaryOp::And, col_ref(1, "r"));
        // Rows: (T,T) (T,F) (T,N) (F,T) (F,F) (F,N) (N,T) (N,F) (N,N)
        assert_eq!(
            eval_bool(&expr, &batch),
            vec![
                Some(true),
                Some(false),
                None,
                Some(false),
                Some(false),
                Some(false),
                None,
                Some(false),
                None,
            ]
        );
    }

    #[test]
    fn or_full_kleene_truth_table() {
        let batch = kleene_batch();
        let expr = bin(col_ref(0, "l"), ast::BinaryOp::Or, col_ref(1, "r"));
        // Rows: (T,T) (T,F) (T,N) (F,T) (F,F) (F,N) (N,T) (N,F) (N,N)
        assert_eq!(
            eval_bool(&expr, &batch),
            vec![
                Some(true),
                Some(true),
                Some(true),
                Some(true),
                Some(false),
                None,
                Some(true),
                None,
                None,
            ]
        );
    }

    #[test]
    fn not_kleene_truth_table() {
        let batch = kleene_batch();
        let expr = PlanExpr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(col_ref(0, "l")),
            span: None,
        };
        let got = eval_bool(&expr, &batch);
        // Rows 0, 3, 6 carry l = TRUE, FALSE, NULL.
        assert_eq!(got[0], Some(false));
        assert_eq!(got[3], Some(true));
        assert_eq!(got[6], None);
    }

    #[test]
    fn untyped_null_literal_in_and_or_not() {
        // `NULL OR TRUE` -> TRUE, `FALSE AND NULL` -> FALSE,
        // `NULL AND TRUE` -> NULL, `NOT NULL` -> NULL, where the NULL
        // literal evaluates to an untyped (Arrow `Null`) array.
        let batch = kleene_batch();
        let n = batch.num_rows();
        let null = || lit(ScalarValue::Null);
        let b = |v: bool| lit(ScalarValue::Boolean(v));
        assert_eq!(
            eval_bool(&bin(null(), ast::BinaryOp::Or, b(true)), &batch),
            vec![Some(true); n]
        );
        assert_eq!(
            eval_bool(&bin(b(false), ast::BinaryOp::And, null()), &batch),
            vec![Some(false); n]
        );
        assert_eq!(
            eval_bool(&bin(null(), ast::BinaryOp::And, b(true)), &batch),
            vec![None; n]
        );
        assert_eq!(
            eval_bool(&bin(null(), ast::BinaryOp::Or, null()), &batch),
            vec![None; n]
        );
        let not_null = PlanExpr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(null()),
            span: None,
        };
        assert_eq!(eval_bool(&not_null, &batch), vec![None; n]);
    }

    #[test]
    fn in_list_with_null_item_is_kleene() {
        // `x IN (1, NULL)`: x=1 -> TRUE (not NULL), x=2 -> NULL.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![Some(1), Some(2), None]))],
        )
        .unwrap();
        let expr = PlanExpr::InList {
            expr: Box::new(col_ref(0, "x")),
            list: vec![lit(ScalarValue::Int32(1)), typed_null_i32()],
            negated: false,
            span: None,
        };
        assert_eq!(eval_bool(&expr, &batch), vec![Some(true), None, None]);
    }

    /// One array for all rows, short and long enough for a hash set, answers
    /// like an array per row.
    #[test]
    fn a_literal_array_contains_what_an_array_column_does() {
        let values = vec![Some(1i32), Some(77), None];
        for (length, with_null) in [(0, false), (3, false), (3, true), (40, false), (40, true)] {
            let mut items: Vec<Option<i64>> = (0..length).map(Some).collect();
            items.extend(with_null.then_some(None));
            let rows = (0..values.len()).map(|_| Some(items.clone()));
            let lists =
                arrow::array::ListArray::from_iter_primitive::<arrow::datatypes::Int64Type, _, _>(
                    rows,
                );
            let schema = Schema::new(vec![
                Field::new("x", ArrowDataType::Int32, true),
                Field::new("list", lists.data_type().clone(), true),
            ]);
            let columns: Vec<ArrayRef> =
                vec![Arc::new(Int32Array::from(values.clone())), Arc::new(lists)];
            let batch = RecordBatch::try_new(Arc::new(schema), columns).unwrap();
            let literal = lit(ScalarValue::List {
                values: items
                    .iter()
                    .map(|v| v.map_or(ScalarValue::Null, ScalarValue::Int64))
                    .collect(),
                element: Box::new(DataType::Int64),
            });
            for negated in [false, true] {
                let contains = |array: PlanExpr| PlanExpr::ArrayContains {
                    expr: Box::new(col_ref(0, "x")),
                    array: Box::new(array),
                    negated,
                    span: None,
                };
                assert_eq!(
                    eval_bool(&contains(literal.clone()), &batch),
                    eval_bool(&contains(col_ref(1, "list")), &batch),
                    "{length} {with_null} {negated}"
                );
            }
        }
    }

    /// A long list of literals answers row by row as the same list does in
    /// two short halves, for every type a literal can have, with and
    /// without a NULL among the items.
    #[test]
    fn a_long_in_list_answers_like_two_short_ones() {
        use arneb_common::types::TimeUnit;
        use arrow::array::{
            BinaryArray, Date32Array, Decimal128Array, Float32Array, TimestampMicrosecondArray,
            TimestampMillisecondArray,
        };

        let timestamp =
            |value: i64, unit: TimeUnit, timezone: Option<&str>| ScalarValue::Timestamp {
                value,
                unit,
                timezone: timezone.map(str::to_string),
            };
        type Item = Box<dyn Fn(i32) -> ScalarValue>;
        // Each column holds the values 0, 5, 15, 16 and 40 in its own type,
        // then NULL; its list, the values 0 to 17.
        let numbers = [Some(0), Some(5), Some(15), Some(16), Some(40), None];
        let cases: Vec<(ArrayRef, Item)> = vec![
            (
                Arc::new(numbers.iter().copied().collect::<Int32Array>()),
                Box::new(ScalarValue::Int32),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(i64::from))
                        .collect::<Int64Array>(),
                ),
                Box::new(|i| ScalarValue::Int64(i.into())),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(|n: i32| n as f32))
                        .collect::<Float32Array>(),
                ),
                Box::new(|i| ScalarValue::Float32(i as f32)),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(f64::from))
                        .collect::<Float64Array>(),
                ),
                Box::new(|i| ScalarValue::Float64(i.into())),
            ),
            // Values equality has its own rules for.
            (
                Arc::new(Float64Array::from(vec![
                    f64::NAN,
                    0.0,
                    -0.0,
                    f64::INFINITY,
                    f64::NEG_INFINITY,
                    1.0,
                ])),
                Box::new(|i| {
                    ScalarValue::Float64(match i {
                        0 => f64::NAN,
                        1 => -0.0,
                        2 => f64::INFINITY,
                        _ => f64::from(i) + 0.25,
                    })
                }),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(i128::from))
                        .collect::<Decimal128Array>()
                        .with_precision_and_scale(10, 2)
                        .unwrap(),
                ),
                Box::new(|i| ScalarValue::Decimal128 {
                    value: i.into(),
                    precision: 10,
                    scale: 2,
                }),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(|n| n.to_string()))
                        .collect::<StringArray>(),
                ),
                Box::new(|i| ScalarValue::Utf8(i.to_string())),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(|n| n.to_string().into_bytes()))
                        .collect::<BinaryArray>(),
                ),
                Box::new(|i| ScalarValue::Binary(i.to_string().into_bytes())),
            ),
            (
                Arc::new(numbers.iter().copied().collect::<Date32Array>()),
                Box::new(ScalarValue::Date32),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(i64::from))
                        .collect::<TimestampMicrosecondArray>(),
                ),
                Box::new(move |i| timestamp(i.into(), TimeUnit::Microsecond, None)),
            ),
            (
                Arc::new(
                    numbers
                        .iter()
                        .map(|n| n.map(i64::from))
                        .collect::<TimestampMillisecondArray>()
                        .with_timezone("UTC"),
                ),
                Box::new(move |i| timestamp(i.into(), TimeUnit::Millisecond, Some("UTC"))),
            ),
            (
                Arc::new(BooleanArray::from(vec![Some(true), Some(false), None])),
                Box::new(|_| ScalarValue::Boolean(true)),
            ),
        ];

        let in_list = |items: &[ScalarValue], negated: bool| PlanExpr::InList {
            expr: Box::new(col_ref(0, "x")),
            list: items.iter().cloned().map(lit).collect(),
            negated,
            span: None,
        };
        let mut wrong = Vec::new();
        for (column, item) in cases {
            let batch = single_column_batch(column);
            let data_type = batch.column(0).data_type().clone();
            let items: Vec<ScalarValue> = (0..18).map(item).collect();
            for negated in [false, true] {
                let join = match negated {
                    false => ast::BinaryOp::Or,
                    true => ast::BinaryOp::And,
                };
                let halves = bin(
                    in_list(&items[..9], negated),
                    join,
                    in_list(&items[9..], negated),
                );
                let want = match evaluate(&halves, &batch, None) {
                    Ok(_) => eval_bool(&halves, &batch),
                    // A type `=` does not take: the long list says so too.
                    Err(short) => {
                        if evaluate(&in_list(&items, negated), &batch, None).is_ok() {
                            wrong.push(format!(
                                "{data_type:?}, negated {negated}: a short list fails with \
                                 {short}, a long one answers"
                            ));
                        }
                        continue;
                    }
                };
                let got = evaluate(&in_list(&items, negated), &batch, None)
                    .map(|_| eval_bool(&in_list(&items, negated), &batch))
                    .map_err(|e| e.to_string());
                if got.as_ref() != Ok(&want) {
                    wrong.push(format!(
                        "{data_type:?}, negated {negated}: got {got:?}, want {want:?}"
                    ));
                }

                // With a NULL item, a value that is not found is unknown.
                let mut with_null = items.clone();
                with_null.insert(3, ScalarValue::Null);
                let want: Vec<Option<bool>> =
                    want.iter().map(|w| w.filter(|w| *w != negated)).collect();
                let got = evaluate(&in_list(&with_null, negated), &batch, None)
                    .map(|_| eval_bool(&in_list(&with_null, negated), &batch))
                    .map_err(|e| e.to_string());
                if got.as_ref() != Ok(&want) {
                    wrong.push(format!(
                        "{data_type:?} and a NULL item, negated {negated}: got {got:?}, \
                         want {want:?}"
                    ));
                }
            }
        }
        assert!(
            wrong.is_empty(),
            "{} wrong\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    #[test]
    fn long_in_list_of_a_type_without_a_hash_set() {
        // Timestamps are not hashed, however long the list is.
        let ts = |value| ScalarValue::Timestamp {
            value,
            unit: arneb_common::types::TimeUnit::Nanosecond,
            timezone: None,
        };
        let column = arrow::array::TimestampNanosecondArray::from(vec![Some(3), Some(-3), None]);
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            column.data_type().clone(),
            true,
        )]));
        let batch = RecordBatch::try_new(schema, vec![Arc::new(column)]).unwrap();
        for negated in [false, true] {
            let expr = PlanExpr::InList {
                expr: Box::new(col_ref(0, "x")),
                list: (0..2 * INLIST_HASHSET_THRESHOLD as i64)
                    .map(|v| lit(ts(v)))
                    .collect(),
                negated,
                span: None,
            };
            assert_eq!(
                eval_bool(&expr, &batch),
                vec![Some(!negated), Some(negated), None]
            );
        }
    }

    #[test]
    fn between_with_null_bound_is_kleene() {
        // `x BETWEEN NULL AND 5`: x=10 -> (NULL AND FALSE) = FALSE,
        // x=3 -> (NULL AND TRUE) = NULL.
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int32,
            true,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int32Array::from(vec![10, 3]))]).unwrap();
        let expr = PlanExpr::Between {
            expr: Box::new(col_ref(0, "x")),
            negated: false,
            low: Box::new(typed_null_i32()),
            high: Box::new(lit(ScalarValue::Int32(5))),
            span: None,
        };
        assert_eq!(eval_bool(&expr, &batch), vec![Some(false), None]);
    }

    #[test]
    fn eval_not() {
        let batch = make_batch();
        let expr = PlanExpr::UnaryOp {
            op: ast::UnaryOp::Not,
            expr: Box::new(PlanExpr::Column {
                index: 3,
                name: "d".to_string(),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!arr.value(0));
        assert!(arr.value(1));
        assert!(!arr.value(2));
    }

    #[test]
    fn eval_negate() {
        let batch = make_batch();
        let expr = PlanExpr::UnaryOp {
            op: ast::UnaryOp::Minus,
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.values(), &[-1, -2, -3]);
    }

    #[test]
    fn eval_is_null() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![Some(1), None, Some(3)]))],
        )
        .unwrap();

        let expr = PlanExpr::IsNull {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "x".to_string(),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!arr.value(0));
        assert!(arr.value(1));
        assert!(!arr.value(2));
    }

    #[test]
    fn array_element_is_one_based_and_null_out_of_range() {
        use arrow::array::{Int64Builder, ListBuilder};
        // Rows: [10, 20, 30] (sliced past a leading [0]), NULL, [].
        let mut b = ListBuilder::new(Int64Builder::new());
        b.values().append_value(0);
        b.append(true);
        b.values().append_slice(&[10, 20, 30]);
        b.append(true);
        b.append_null();
        b.append(true);
        let list: ArrayRef = Arc::new(b.finish().slice(1, 3));
        let at = |index: Vec<Option<i64>>| {
            let out =
                array_element(&list, &(Arc::new(Int64Array::from(index)) as ArrayRef)).unwrap();
            out.as_any()
                .downcast_ref::<Int64Array>()
                .unwrap()
                .iter()
                .collect::<Vec<_>>()
        };
        assert_eq!(at(vec![Some(1), Some(1), Some(1)]), [Some(10), None, None]);
        assert_eq!(at(vec![Some(3), Some(2), Some(0)]), [Some(30), None, None]);
        assert_eq!(at(vec![Some(4), None, Some(-1)]), [None, None, None]);
        assert_eq!(at(vec![Some(0), Some(1), Some(1)]), [None, None, None]);
        assert_eq!(at(vec![None, Some(1), Some(1)]), [None, None, None]);
        // An Int32 index is accepted too.
        let out = array_element(
            &list,
            &(Arc::new(Int32Array::from(vec![2, 1, 1])) as ArrayRef),
        )
        .unwrap();
        assert_eq!(
            out.as_any().downcast_ref::<Int64Array>().unwrap().value(0),
            20
        );
    }

    #[test]
    fn subscript_and_field_of_an_untyped_null_are_null() {
        let null: ArrayRef = Arc::new(NullArray::new(2));
        let index: ArrayRef = Arc::new(Int64Array::from(vec![1, 1]));
        let out = array_element(&null, &index).unwrap();
        assert_eq!((out.len(), out.data_type()), (2, &ArrowDataType::Null));
        let out = get_field(&null, "x").unwrap();
        assert_eq!((out.len(), out.data_type()), (2, &ArrowDataType::Null));
        // A non-NULL non-array is still refused.
        let ints: ArrayRef = Arc::new(Int64Array::from(vec![1, 2]));
        assert!(array_element(&ints, &index).is_err());
        assert!(get_field(&ints, "x").is_err());
    }

    #[test]
    fn eval_between() {
        let batch = make_batch();
        // a BETWEEN 1 AND 2
        let expr = PlanExpr::Between {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            negated: false,
            low: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(1),
                span: None,
            }),
            high: Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(2),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(arr.value(0)); // 1 in [1,2]
        assert!(arr.value(1)); // 2 in [1,2]
        assert!(!arr.value(2)); // 3 not in [1,2]
    }

    #[test]
    fn eval_in_list() {
        let batch = make_batch();
        // a IN (1, 3)
        let expr = PlanExpr::InList {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            list: vec![
                PlanExpr::Literal {
                    value: ScalarValue::Int32(1),
                    span: None,
                },
                PlanExpr::Literal {
                    value: ScalarValue::Int32(3),
                    span: None,
                },
            ],
            negated: false,
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(arr.value(0)); // 1 in list
        assert!(!arr.value(1)); // 2 not in list
        assert!(arr.value(2)); // 3 in list
    }

    #[test]
    fn eval_like() {
        let batch = make_batch();
        // c LIKE 'he%'
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 2,
                name: "c".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Like,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Utf8("he%".to_string()),
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(arr.value(0)); // "hello" matches
        assert!(!arr.value(1)); // "world" doesn't
        assert!(!arr.value(2)); // "foo" doesn't
    }

    /// `CAST(x AS data_type)` over column 0.
    fn cast_x(data_type: arneb_common::types::DataType) -> PlanExpr {
        PlanExpr::Cast {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "x".to_string(),
                span: None,
            }),
            data_type,
            span: None,
        }
    }

    fn single_column_batch(column: ArrayRef) -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            column.data_type().clone(),
            true,
        )]));
        RecordBatch::try_new(schema, vec![column]).unwrap()
    }

    /// A runtime CAST to a type that cannot hold the value is an error, as in
    /// Trino and as the plan-time fold of the same literal, never a silent NULL.
    #[test]
    fn a_runtime_cast_the_target_cannot_hold_is_an_error() {
        use arneb_common::types::DataType as T;
        let cases: Vec<(ArrayRef, T)> = vec![
            (Arc::new(Int64Array::from(vec![1, 3_000_000_000])), T::Int32),
            (Arc::new(Int64Array::from(vec![70_000])), T::Int16),
            (Arc::new(Int32Array::from(vec![300])), T::Int8),
            (Arc::new(StringArray::from(vec!["12", "abc"])), T::Int32),
            (Arc::new(Float64Array::from(vec![f64::NAN])), T::Int64),
            (Arc::new(StringArray::from(vec!["1998-13-45"])), T::Date32),
        ];
        for (column, data_type) in cases {
            let batch = single_column_batch(column);
            let expr = cast_x(data_type.clone());
            let err =
                evaluate(&expr, &batch, None).expect_err(&format!("CAST to {data_type} must fail"));
            assert!(
                err.to_string().to_lowercase().contains("cast"),
                "{data_type}: {err}"
            );
        }
    }

    #[test]
    fn an_array_cast_reads_only_its_own_rows_and_reports_the_element_kind() {
        let doubles = |values: Vec<Option<f64>>| {
            list_from_values(
                Arc::new(Float64Array::from(values)),
                &ArrowDataType::Float64,
                &[1, 1, 1],
            )
            .unwrap()
        };
        let to = DataType::List(Box::new(DataType::Int32));
        // The first row does not fit, but is outside the slice.
        let list = doubles(vec![Some(1e30), Some(1.5), None]);
        let cast = cast_array(&list.slice(1, 2), &to).unwrap();
        let cast = cast.as_list::<i32>();
        assert_eq!(cast.len(), 2);
        assert_eq!(
            cast.values().as_primitive::<arrow::datatypes::Int32Type>(),
            &Int32Array::from(vec![Some(2), None])
        );

        let list = doubles(vec![Some(f64::NAN), None, None]);
        let err = cast_array(&list, &to).unwrap_err();
        assert!(matches!(
            cast_error(err, list.data_type(), &to),
            ExecutionError::Data {
                kind: DataErrorKind::NanToInteger,
                ..
            }
        ));
    }

    #[test]
    fn a_runtime_cast_in_range_keeps_its_values_and_nulls() {
        let column: ArrayRef =
            Arc::new(Int64Array::from(vec![Some(1), None, Some(-2_147_483_648)]));
        let batch = single_column_batch(column);
        let expr = cast_x(arneb_common::types::DataType::Int32);
        let result = evaluate(&expr, &batch, None).unwrap();
        let ints = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            ints.iter().collect::<Vec<_>>(),
            vec![Some(1), None, Some(i32::MIN)]
        );
    }

    /// `TRY(CAST(...))` still turns only the failing rows into NULL.
    #[test]
    fn try_turns_only_the_failing_cast_rows_into_null() {
        let column: ArrayRef = Arc::new(Int64Array::from(vec![7, 3_000_000_000, -1]));
        let batch = single_column_batch(column);
        let expr = PlanExpr::Function {
            name: "TRY".to_string(),
            args: vec![cast_x(arneb_common::types::DataType::Int32)],
            distinct: false,
            order_by: None,
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let ints = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(
            ints.iter().collect::<Vec<_>>(),
            vec![Some(7), None, Some(-1)]
        );
    }

    #[test]
    fn try_of_rows_that_all_fail_keeps_the_type() {
        let batch = single_column_batch(Arc::new(StringArray::from(vec!["a", "b"])));
        for (data_type, expected) in [
            (arneb_common::types::DataType::Int64, ArrowDataType::Int64),
            (arneb_common::types::DataType::Date32, ArrowDataType::Date32),
            (
                arneb_common::types::DataType::Decimal128 {
                    precision: 10,
                    scale: 2,
                },
                ArrowDataType::Decimal128(10, 2),
            ),
        ] {
            let expr = PlanExpr::Function {
                name: "TRY".to_string(),
                args: vec![cast_x(data_type)],
                distinct: false,
                order_by: None,
                span: None,
            };
            let result = evaluate(&expr, &batch, None).unwrap();
            assert_eq!(result.data_type(), &expected);
            assert_eq!((result.len(), result.null_count()), (2, 2));
        }
    }

    /// TRY keeps every good row and nulls every bad one, wherever the bad
    /// rows fall in the batch.
    #[test]
    fn try_nulls_scattered_failing_rows_and_keeps_the_rest() {
        let values: Vec<i64> = (0..37)
            .map(|i| if i % 5 == 3 { 3_000_000_000 } else { i })
            .collect();
        let batch = single_column_batch(Arc::new(Int64Array::from(values.clone())));
        let expr = PlanExpr::Function {
            name: "TRY".to_string(),
            args: vec![cast_x(arneb_common::types::DataType::Int32)],
            distinct: false,
            order_by: None,
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let ints = result.as_any().downcast_ref::<Int32Array>().unwrap();
        let expected: Vec<Option<i32>> = values.iter().map(|&v| i32::try_from(v).ok()).collect();
        assert_eq!(ints.iter().collect::<Vec<_>>(), expected);
    }

    /// The right side of AND/OR sees only the rows the left side leaves
    /// open, so a strict cast there is not evaluated on the others.
    #[test]
    fn and_or_evaluate_the_right_side_only_where_the_left_leaves_it_open() {
        let batch = single_column_batch(Arc::new(StringArray::from(vec![
            Some("12"),
            Some("abc"),
            None,
        ])));
        let x = || PlanExpr::Column {
            index: 0,
            name: "x".to_string(),
            span: None,
        };
        let s = |v: &str| PlanExpr::Literal {
            value: ScalarValue::Utf8(v.to_string()),
            span: None,
        };
        let cast_gt_0 = bin(
            cast_x(arneb_common::types::DataType::Int32),
            ast::BinaryOp::Gt,
            PlanExpr::Literal {
                value: ScalarValue::Int32(0),
                span: None,
            },
        );
        let and = bin(
            bin(x(), ast::BinaryOp::NotEq, s("abc")),
            ast::BinaryOp::And,
            cast_gt_0.clone(),
        );
        assert_eq!(eval_bool(&and, &batch), vec![Some(true), Some(false), None]);
        let or = bin(
            bin(x(), ast::BinaryOp::Eq, s("abc")),
            ast::BinaryOp::Or,
            cast_gt_0.clone(),
        );
        assert_eq!(eval_bool(&or, &batch), vec![Some(true), Some(true), None]);
        // A row the left side leaves open still fails.
        let unguarded = bin(
            bin(x(), ast::BinaryOp::NotEq, s("12")),
            ast::BinaryOp::And,
            cast_gt_0,
        );
        assert!(evaluate(&unguarded, &batch, None).is_err());
    }

    /// However a chain is nested, its terms are evaluated from the left, at
    /// most twice each, and a guard protects all the terms after it.
    #[test]
    fn a_chain_evaluates_each_term_at_most_twice_however_it_is_nested() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        /// Whether a text is a positive number. Fails on other texts.
        #[derive(Debug, Default)]
        struct IsPositive(AtomicUsize);

        impl crate::functions::ScalarFunction for IsPositive {
            fn name(&self) -> &str {
                "IS_POSITIVE"
            }

            fn return_type(
                &self,
                _: &[arneb_common::types::DataType],
            ) -> Result<arneb_common::types::DataType, ExecutionError> {
                Ok(arneb_common::types::DataType::Boolean)
            }

            fn evaluate(&self, args: &[ArrayRef]) -> Result<ArrayRef, ExecutionError> {
                self.0.fetch_add(1, Ordering::Relaxed);
                let texts = args[0].as_any().downcast_ref::<StringArray>().unwrap();
                let values: Result<BooleanArray, _> = texts
                    .iter()
                    .map(|text| {
                        text.map(|text| text.parse::<i64>().map(|n| n > 0))
                            .transpose()
                    })
                    .collect();
                match values {
                    Ok(values) => Ok(Arc::new(values)),
                    Err(e) => Err(ExecutionError::InvalidOperation(e.to_string())),
                }
            }
        }

        let batch = single_column_batch(Arc::new(StringArray::from(vec![
            Some("12"),
            Some("abc"),
            Some("-1"),
            None,
        ])));
        let x = || PlanExpr::Column {
            index: 0,
            name: "x".to_string(),
            span: None,
        };
        let positive = PlanExpr::Function {
            name: "IS_POSITIVE".to_string(),
            args: vec![x()],
            distinct: false,
            order_by: None,
            span: None,
        };
        const TERMS: usize = 300;
        for (op, join, guard_op, expected) in [
            (
                ast::BinaryOp::And,
                PlanExpr::conjunction as fn(_) -> _,
                ast::BinaryOp::NotEq,
                [Some(true), Some(false), Some(false), None],
            ),
            (
                ast::BinaryOp::Or,
                PlanExpr::disjunction,
                ast::BinaryOp::Eq,
                [Some(true), Some(true), Some(false), None],
            ),
        ] {
            let guard = bin(x(), guard_op, lit(ScalarValue::Utf8("abc".to_string())));
            let terms = || vec![positive.clone(); TERMS];
            let on_the_left = terms()
                .into_iter()
                .fold(guard.clone(), |chain, term| bin(chain, op, term));
            let on_the_right = terms()
                .into_iter()
                .reduce(|chain, term| bin(term, op, chain))
                .map(|chain| bin(guard.clone(), op, chain))
                .unwrap();
            let on_both_sides = join([vec![guard], terms()].concat()).unwrap();
            for chain in [on_the_left, on_the_right, on_both_sides] {
                let function = Arc::new(IsPositive::default());
                let mut registry = FunctionRegistry::new();
                registry.register(function.clone());
                let result = evaluate(&chain, &batch, Some(&registry)).unwrap();
                let result = result.as_any().downcast_ref::<BooleanArray>().unwrap();
                assert_eq!(result.iter().collect::<Vec<_>>(), expected, "{op}");
                assert_eq!(function.0.load(Ordering::Relaxed), 2 * TERMS, "{op}");
            }
        }
    }

    /// Runs on the 2 MiB of a test thread, like those of a server.
    #[test]
    fn a_deep_expression_is_evaluated_with_room() {
        let batch = single_column_batch(Arc::new(Int64Array::from(vec![Some(5), None])));
        let x = PlanExpr::Column {
            index: 0,
            name: "x".to_string(),
            span: None,
        };
        let deep = (0..3000).fold(x, |sum, _| {
            bin(sum, ast::BinaryOp::Plus, lit(ScalarValue::Int64(1)))
        });
        let result = evaluate(&deep, &batch, None).unwrap();
        let result = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(result.iter().collect::<Vec<_>>(), [Some(3005), None]);
    }

    #[test]
    fn eval_cast() {
        let batch = make_batch();
        // CAST(a AS BIGINT)
        let expr = PlanExpr::Cast {
            expr: Box::new(PlanExpr::Column {
                index: 0,
                name: "a".to_string(),
                span: None,
            }),
            data_type: arneb_common::types::DataType::Int64,
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(arr.values(), &[1, 2, 3]);
    }

    #[test]
    fn eval_decimal128_literal() {
        let batch = make_batch();
        let expr = PlanExpr::Literal {
            value: ScalarValue::Decimal128 {
                value: 12345,
                precision: 10,
                scale: 2,
            },
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        assert_eq!(arr.value(0), 12345);
        assert_eq!(arr.len(), 3);
    }

    #[test]
    fn eval_decimal128_comparison() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "price",
            ArrowDataType::Decimal128(10, 2),
            false,
        )]));
        let arr = arrow::array::Decimal128Array::from(vec![1000, 2000, 3000])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        // price > 20.00 (2000 in scale=2)
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "price".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Gt,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Decimal128 {
                    value: 2000,
                    precision: 10,
                    scale: 2,
                },
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let bool_arr = result.as_any().downcast_ref::<BooleanArray>().unwrap();
        assert!(!bool_arr.value(0)); // 10.00 not > 20.00
        assert!(!bool_arr.value(1)); // 20.00 not > 20.00
        assert!(bool_arr.value(2)); // 30.00 > 20.00
    }

    #[test]
    fn eval_decimal128_arithmetic() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "price",
            ArrowDataType::Decimal128(10, 2),
            false,
        )]));
        let arr = arrow::array::Decimal128Array::from(vec![1000, 2000, 3000])
            .with_precision_and_scale(10, 2)
            .unwrap();
        let batch = RecordBatch::try_new(schema, vec![Arc::new(arr)]).unwrap();

        // price + 5.00
        let expr = PlanExpr::BinaryOp {
            left: Box::new(PlanExpr::Column {
                index: 0,
                name: "price".to_string(),
                span: None,
            }),
            op: ast::BinaryOp::Plus,
            right: Box::new(PlanExpr::Literal {
                value: ScalarValue::Decimal128 {
                    value: 500,
                    precision: 10,
                    scale: 2,
                },
                span: None,
            }),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let dec_arr = result
            .as_any()
            .downcast_ref::<arrow::array::Decimal128Array>()
            .unwrap();
        assert_eq!(dec_arr.value(0), 1500); // 10.00 + 5.00 = 15.00
        assert_eq!(dec_arr.value(1), 2500);
        assert_eq!(dec_arr.value(2), 3500);
    }

    #[test]
    fn eval_timestamp_literal() {
        let batch = make_batch();
        let expr = PlanExpr::Literal {
            value: ScalarValue::Timestamp {
                value: 1000000,
                unit: arneb_common::types::TimeUnit::Microsecond,
                timezone: None,
            },
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        assert_eq!(
            *result.data_type(),
            ArrowDataType::Timestamp(arrow::datatypes::TimeUnit::Microsecond, None)
        );
        assert_eq!(result.len(), 3);
    }

    #[test]
    fn eval_binary_literal() {
        let batch = make_batch();
        let expr = PlanExpr::Literal {
            value: ScalarValue::Binary(vec![0x01, 0x02, 0x03]),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result
            .as_any()
            .downcast_ref::<arrow::array::BinaryArray>()
            .unwrap();
        assert_eq!(arr.value(0), &[0x01, 0x02, 0x03]);
        assert_eq!(arr.len(), 3);
    }

    #[test]
    fn eval_column_out_of_bounds() {
        let batch = make_batch();
        let expr = PlanExpr::Column {
            index: 99,
            name: "z".to_string(),
            span: None,
        };
        assert!(evaluate(&expr, &batch, None).is_err());
    }

    // -- CASE expression tests --

    #[test]
    fn eval_searched_case() {
        let batch = make_batch(); // a = [1, 2, 3]
                                  // CASE WHEN a > 2 THEN 'big' WHEN a > 1 THEN 'medium' ELSE 'small' END
        let expr = PlanExpr::CaseExpr {
            operand: None,
            when_clauses: vec![
                (
                    PlanExpr::BinaryOp {
                        left: Box::new(PlanExpr::Column {
                            index: 0,
                            name: "a".into(),
                            span: None,
                        }),
                        op: ast::BinaryOp::Gt,
                        right: Box::new(PlanExpr::Literal {
                            value: ScalarValue::Int32(2),
                            span: None,
                        }),
                        span: None,
                    },
                    PlanExpr::Literal {
                        value: ScalarValue::Utf8("big".into()),
                        span: None,
                    },
                ),
                (
                    PlanExpr::BinaryOp {
                        left: Box::new(PlanExpr::Column {
                            index: 0,
                            name: "a".into(),
                            span: None,
                        }),
                        op: ast::BinaryOp::Gt,
                        right: Box::new(PlanExpr::Literal {
                            value: ScalarValue::Int32(1),
                            span: None,
                        }),
                        span: None,
                    },
                    PlanExpr::Literal {
                        value: ScalarValue::Utf8("medium".into()),
                        span: None,
                    },
                ),
            ],
            else_result: Some(Box::new(PlanExpr::Literal {
                value: ScalarValue::Utf8("small".into()),
                span: None,
            })),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "small"); // a=1
        assert_eq!(arr.value(1), "medium"); // a=2
        assert_eq!(arr.value(2), "big"); // a=3
    }

    #[test]
    fn eval_simple_case() {
        let batch = make_batch(); // a = [1, 2, 3]
                                  // CASE a WHEN 1 THEN 'one' WHEN 3 THEN 'three' ELSE 'other' END
        let expr = PlanExpr::CaseExpr {
            operand: Some(Box::new(PlanExpr::Column {
                index: 0,
                name: "a".into(),
                span: None,
            })),
            when_clauses: vec![
                (
                    PlanExpr::Literal {
                        value: ScalarValue::Int32(1),
                        span: None,
                    },
                    PlanExpr::Literal {
                        value: ScalarValue::Utf8("one".into()),
                        span: None,
                    },
                ),
                (
                    PlanExpr::Literal {
                        value: ScalarValue::Int32(3),
                        span: None,
                    },
                    PlanExpr::Literal {
                        value: ScalarValue::Utf8("three".into()),
                        span: None,
                    },
                ),
            ],
            else_result: Some(Box::new(PlanExpr::Literal {
                value: ScalarValue::Utf8("other".into()),
                span: None,
            })),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(arr.value(0), "one");
        assert_eq!(arr.value(1), "other");
        assert_eq!(arr.value(2), "three");
    }

    #[test]
    fn eval_case_no_else_returns_null() {
        let batch = make_batch(); // a = [1, 2, 3]
                                  // CASE WHEN a > 10 THEN 'big' END → all NULL
        let expr = PlanExpr::CaseExpr {
            operand: None,
            when_clauses: vec![(
                PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "a".into(),
                        span: None,
                    }),
                    op: ast::BinaryOp::Gt,
                    right: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Int32(10),
                        span: None,
                    }),
                    span: None,
                },
                PlanExpr::Literal {
                    value: ScalarValue::Utf8("big".into()),
                    span: None,
                },
            )],
            else_result: None,
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        assert!(result.is_null(0));
        assert!(result.is_null(1));
        assert!(result.is_null(2));
    }

    #[test]
    fn eval_coalesce_desugared() {
        // Simulate COALESCE(x, 0) where x = [NULL, 2, NULL]
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int32,
            true,
        )]));
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(Int32Array::from(vec![None, Some(2), None]))],
        )
        .unwrap();

        // CASE WHEN x IS NOT NULL THEN x ELSE 0 END
        let expr = PlanExpr::CaseExpr {
            operand: None,
            when_clauses: vec![(
                PlanExpr::IsNotNull {
                    expr: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "x".into(),
                        span: None,
                    }),
                    span: None,
                },
                PlanExpr::Column {
                    index: 0,
                    name: "x".into(),
                    span: None,
                },
            )],
            else_result: Some(Box::new(PlanExpr::Literal {
                value: ScalarValue::Int32(0),
                span: None,
            })),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.value(0), 0);
        assert_eq!(arr.value(1), 2);
        assert_eq!(arr.value(2), 0);
    }

    #[test]
    fn eval_nullif_desugared() {
        let batch = make_batch(); // a = [1, 2, 3]
                                  // NULLIF(a, 2) → CASE WHEN a = 2 THEN NULL ELSE a END
        let expr = PlanExpr::CaseExpr {
            operand: None,
            when_clauses: vec![(
                PlanExpr::BinaryOp {
                    left: Box::new(PlanExpr::Column {
                        index: 0,
                        name: "a".into(),
                        span: None,
                    }),
                    op: ast::BinaryOp::Eq,
                    right: Box::new(PlanExpr::Literal {
                        value: ScalarValue::Int32(2),
                        span: None,
                    }),
                    span: None,
                },
                PlanExpr::Literal {
                    value: ScalarValue::Null,
                    span: None,
                },
            )],
            else_result: Some(Box::new(PlanExpr::Column {
                index: 0,
                name: "a".into(),
                span: None,
            })),
            span: None,
        };
        let result = evaluate(&expr, &batch, None).unwrap();
        let arr = result.as_any().downcast_ref::<Int32Array>().unwrap();
        assert_eq!(arr.value(0), 1);
        assert!(arr.is_null(1)); // NULLIF(2, 2) = NULL
        assert_eq!(arr.value(2), 3);
    }

    // -- TRY / nullary functions (trino-functions-batch1) --

    fn func(name: &str, args: Vec<PlanExpr>) -> PlanExpr {
        PlanExpr::Function {
            order_by: None,
            name: name.to_string(),
            args,
            distinct: false,
            span: None,
        }
    }

    fn col(index: usize) -> PlanExpr {
        PlanExpr::Column {
            index,
            name: format!("c{index}"),
            span: None,
        }
    }

    fn codepoint_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int64,
            false,
        )]));
        RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![65, -1, 66]))]).unwrap()
    }

    #[test]
    fn try_nulls_only_failing_rows() {
        let batch = codepoint_batch();
        // CHR(-1) is an error; without TRY the whole batch fails.
        assert!(evaluate(&func("CHR", vec![col(0)]), &batch, None).is_err());
        let out = evaluate(&func("TRY", vec![func("CHR", vec![col(0)])]), &batch, None).unwrap();
        let out = out.as_any().downcast_ref::<StringArray>().unwrap();
        assert_eq!(out.value(0), "A");
        assert!(out.is_null(1));
        assert_eq!(out.value(2), "B");
    }

    #[test]
    fn try_passes_through_successful_batches() {
        let batch = make_batch();
        let out = evaluate(&func("try", vec![col(1)]), &batch, None).unwrap();
        let out = out.as_any().downcast_ref::<Int64Array>().unwrap();
        assert_eq!(out.values(), &[10, 20, 30]);
    }

    #[test]
    fn try_all_rows_failing_yields_all_nulls() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "x",
            ArrowDataType::Int64,
            false,
        )]));
        let batch =
            RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![-1, -2]))]).unwrap();
        let out = evaluate(&func("TRY", vec![func("CHR", vec![col(0)])]), &batch, None).unwrap();
        assert_eq!(out.len(), 2);
        assert_eq!(out.logical_null_count(), 2);
    }

    #[test]
    fn nullary_functions_produce_one_value_per_row() {
        let batch = make_batch();
        for name in ["PI", "CURRENT_DATE", "NOW", "CURRENT_TIMESTAMP", "RANDOM"] {
            let out = evaluate(&func(name, vec![]), &batch, None).unwrap();
            assert_eq!(out.len(), batch.num_rows(), "{name}");
        }
    }
}
