//! Which data files a scan's filters rule out, from what the manifests say
//! about them: partition values and column statistics. And which whole
//! manifests, from the lowest and highest partition values in the manifest
//! list.
//!
//! All are brought to one form, the range of values a column can have in the
//! file or files ([`ColumnRange`]); a partition transform is turned back into
//! the range of source values it stands for. `bucket` has no range: it only
//! tells whether a value can be in them.
//!
//! A filter is NULL or false for every row, or the file is read. Anything
//! not understood here keeps the file, and the filters still run above the
//! scan.

use std::cmp::Ordering;
use std::ops::RangeInclusive;

use arneb_common::stack::with_room;
use arneb_common::types::{DataType, ScalarValue, TimeUnit};
use arneb_common::Domain;
use arneb_execution::ScanContext;
use arneb_planner::PlanExpr;
use arneb_sql_parser::ast::BinaryOp;

use crate::manifest::{ColumnStats, ManifestFile, PartitionValue};
use crate::manifest_writer::FieldSummary;
use crate::metadata::PartitionField;

/// What a manifest says about the rows of a data file.
#[derive(Debug)]
pub(crate) struct FileContents {
    pub spec_id: i32,
    partition: Vec<PartitionValue>,
    /// Sorted by field ID.
    stats: Vec<ColumnStats>,
}

/// The values a column can have in a file.
#[derive(Debug, Default, PartialEq)]
struct ColumnRange {
    /// Whether every row is NULL.
    all_null: bool,
    /// Whether no row is NULL.
    no_nulls: bool,
    /// No value is less.
    lower: Option<ScalarValue>,
    /// No value is greater.
    upper: Option<ScalarValue>,
    /// Number of buckets and the ones every value, of this type, is in.
    buckets: Vec<(DataType, u32, RangeInclusive<i64>)>,
}

impl FileContents {
    pub(crate) fn new(
        (spec_id, partition): (i32, Vec<PartitionValue>),
        stats: Vec<ColumnStats>,
    ) -> Self {
        Self {
            spec_id,
            partition,
            stats,
        }
    }

    /// Whether no row of the file passes the filters and dynamic filter
    /// domains of `ctx`. `columns` are the field ID and type of the table's
    /// columns, `spec` the partition spec the file was written with.
    pub(crate) fn rule_out(
        &self,
        ctx: &ScanContext,
        columns: &dyn Fn(usize) -> Option<(i32, DataType)>,
        spec: &[PartitionField],
    ) -> bool {
        let range = |index: usize| {
            let (id, data_type) = columns(index)?;
            Some(self.range(id, &data_type, spec))
        };
        no_row_passes(ctx, &range)
    }

    fn range(&self, id: i32, data_type: &DataType, spec: &[PartitionField]) -> ColumnRange {
        let mut range = match self.stats.binary_search_by_key(&id, |s| s.field_id) {
            Ok(i) => ColumnRange::from_stats(&self.stats[i], data_type),
            Err(_) => ColumnRange::default(),
        };
        if spec.len() == self.partition.len() {
            for (field, value) in spec.iter().zip(&self.partition) {
                if field.source_id == id {
                    range.narrow(&field.transform, value, data_type);
                }
            }
        }
        range
    }
}

/// Whether no live file of `manifest` has a row that passes the filters and
/// dynamic filter domains of `ctx`, going by the manifest list. `columns` and
/// `spec` are those of [`FileContents::rule_out`].
pub(crate) fn manifest_ruled_out(
    manifest: &ManifestFile,
    ctx: &ScanContext,
    columns: &dyn Fn(usize) -> Option<(i32, DataType)>,
    spec: &[PartitionField],
) -> bool {
    if spec.is_empty() || spec.len() != manifest.partitions.len() {
        return false;
    }
    no_row_passes(ctx, &|index| {
        let (id, data_type) = columns(index)?;
        let mut range = ColumnRange::default();
        for (field, summary) in spec.iter().zip(&manifest.partitions) {
            if field.source_id == id {
                range.narrow_to_summary(&field.transform, summary, &data_type);
            }
        }
        Some(range)
    })
}

fn no_row_passes(ctx: &ScanContext, range: &dyn Fn(usize) -> Option<ColumnRange>) -> bool {
    ctx.filters
        .iter()
        .chain(ctx.skip_filters.iter())
        .any(|f| never_true(f, range))
        || ctx
            .dynamic_filter_domains
            .iter()
            .any(|d| range(d.column_index).is_some_and(|r| r.outside(&d.domain)))
}

/// Whether `filter` is false or NULL for every row.
fn never_true(filter: &PlanExpr, range: &dyn Fn(usize) -> Option<ColumnRange>) -> bool {
    let column = |e: &PlanExpr| match e {
        PlanExpr::Column { index, .. } => range(*index),
        _ => None,
    };
    with_room(|| match filter {
        PlanExpr::Literal {
            value: ScalarValue::Boolean(false) | ScalarValue::Null,
            ..
        } => true,
        PlanExpr::BinaryOp {
            left, op, right, ..
        } => match (op, &**left, &**right) {
            (BinaryOp::And, l, r) => never_true(l, range) || never_true(r, range),
            (BinaryOp::Or, l, r) => never_true(l, range) && never_true(r, range),
            (op, c, PlanExpr::Literal { value, .. }) => {
                column(c).is_some_and(|c| c.excludes(*op, value))
            }
            (op, PlanExpr::Literal { value, .. }, c) => {
                flip(*op).is_some_and(|op| column(c).is_some_and(|c| c.excludes(op, value)))
            }
            _ => false,
        },
        PlanExpr::Between {
            expr,
            negated: false,
            low,
            high,
            ..
        } => match (column(expr), &**low, &**high) {
            (
                Some(c),
                PlanExpr::Literal { value: low, .. },
                PlanExpr::Literal { value: high, .. },
            ) => c.excludes(BinaryOp::GtEq, low) || c.excludes(BinaryOp::LtEq, high),
            _ => false,
        },
        PlanExpr::InList {
            expr,
            list,
            negated: false,
            ..
        } => column(expr).is_some_and(|c| {
            list.iter().all(|e| match e {
                PlanExpr::Literal { value, .. } => c.excludes(BinaryOp::Eq, value),
                _ => false,
            })
        }),
        PlanExpr::IsNull { expr, .. } => column(expr).is_some_and(|c| c.no_nulls),
        PlanExpr::IsNotNull { expr, .. } => column(expr).is_some_and(|c| c.all_null),
        _ => false,
    })
}

/// The operator that gives `b op' a` the value of `a op b`.
fn flip(op: BinaryOp) -> Option<BinaryOp> {
    Some(match op {
        BinaryOp::Eq | BinaryOp::NotEq => op,
        BinaryOp::Lt => BinaryOp::Gt,
        BinaryOp::LtEq => BinaryOp::GtEq,
        BinaryOp::Gt => BinaryOp::Lt,
        BinaryOp::GtEq => BinaryOp::LtEq,
        _ => return None,
    })
}

impl ColumnRange {
    fn from_stats(stats: &ColumnStats, data_type: &DataType) -> Self {
        let all_null = stats.nulls.is_some() && stats.nulls == stats.values;
        let no_nulls = stats.nulls == Some(0);
        // The bounds leave NaN out, and it takes part in comparisons.
        let float = matches!(data_type, DataType::Float32 | DataType::Float64);
        if float && stats.nans != Some(0) {
            return Self {
                all_null,
                no_nulls,
                ..Default::default()
            };
        }
        let decode = |b: &Option<Box<[u8]>>| decode_bound(b.as_deref()?, data_type);
        Self {
            all_null,
            no_nulls,
            lower: decode(&stats.lower),
            upper: decode(&stats.upper),
            buckets: Vec::new(),
        }
    }

    /// Take into account that `transform` of every value is `value`.
    fn narrow(&mut self, transform: &str, value: &PartitionValue, data_type: &DataType) {
        if transform == "void" {
            return;
        }
        if *value == PartitionValue::Null {
            // Every transform gives NULL for NULL and nothing else.
            self.all_null |= known_transform(transform);
            return;
        }
        self.no_nulls |= known_transform(transform);
        self.narrow_between(transform, Some(value), Some(value), data_type);
    }

    /// Take into account what the manifest list says about `transform` of
    /// the values.
    fn narrow_to_summary(&mut self, transform: &str, summary: &FieldSummary, data_type: &DataType) {
        // The bounds leave NaN out, and it takes part in comparisons.
        let float = matches!(data_type, DataType::Float32 | DataType::Float64);
        if float || !known_transform(transform) {
            return;
        }
        self.no_nulls |= !summary.contains_null;
        // Without a bound, every value is NULL.
        let (lower, upper) = (&summary.lower_bound, &summary.upper_bound);
        self.all_null |= summary.contains_null && lower.is_none() && upper.is_none();
        let decode = |b: &Option<Vec<u8>>| partition_bound(b.as_deref()?, transform, data_type);
        let (lower, upper) = (decode(lower), decode(upper));
        self.narrow_between(transform, lower.as_ref(), upper.as_ref(), data_type);
    }

    /// Take into account that `transform` of every value that is not NULL is
    /// from `lower` to `upper`. Every transform but `bucket` keeps the order.
    fn narrow_between(
        &mut self,
        transform: &str,
        lower: Option<&PartitionValue>,
        upper: Option<&PartitionValue>,
        data_type: &DataType,
    ) {
        if let Some(n) = parameter(transform, "bucket") {
            if let (Some(PartitionValue::Integer(l)), Some(PartitionValue::Integer(u))) =
                (lower, upper)
            {
                self.buckets.push((data_type.clone(), n, *l..=*u));
            }
            return;
        }
        let range = |value: &PartitionValue| source_range(transform, value, data_type);
        let tighter = |old: &Option<ScalarValue>, new: &ScalarValue, than: Ordering| {
            old.as_ref()
                .is_none_or(|old| compare(new, old) == Some(than))
        };
        let lower = lower
            .filter(|_| !may_have_wrapped(transform, lower, upper, data_type))
            .and_then(|v| range(v).0);
        if let Some(lower) = lower.filter(|l| tighter(&self.lower, l, Ordering::Greater)) {
            self.lower = Some(lower);
        }
        let upper = upper.and_then(|v| range(v).1);
        if let Some(upper) = upper.filter(|u| tighter(&self.upper, u, Ordering::Less)) {
            self.upper = Some(upper);
        }
    }

    /// Whether `value op literal` is false or NULL for every value.
    fn excludes(&self, op: BinaryOp, literal: &ScalarValue) -> bool {
        use Ordering::{Equal, Greater, Less};
        let comparison = matches!(
            op,
            BinaryOp::Eq
                | BinaryOp::NotEq
                | BinaryOp::Lt
                | BinaryOp::LtEq
                | BinaryOp::Gt
                | BinaryOp::GtEq
        );
        if !comparison {
            return false;
        }
        if self.all_null || *literal == ScalarValue::Null {
            return true;
        }
        let lower = self.lower.as_ref().and_then(|l| compare(l, literal));
        let upper = self.upper.as_ref().and_then(|u| compare(u, literal));
        // -0.0 and 0.0 are equal here but may not be to the filter, so an
        // equal float bound settles nothing.
        let float = matches!(literal, ScalarValue::Float32(_) | ScalarValue::Float64(_));
        let equal = |o: Option<Ordering>| o == Some(Equal) && !float;
        match op {
            BinaryOp::Eq => {
                lower == Some(Greater)
                    || upper == Some(Less)
                    || self.buckets.iter().any(|(t, n, bucket)| {
                        bucket_of(literal, t, *n).is_some_and(|b| !bucket.contains(&b))
                    })
            }
            BinaryOp::NotEq => equal(lower) && equal(upper),
            BinaryOp::Lt => lower == Some(Greater) || equal(lower),
            BinaryOp::LtEq => lower == Some(Greater),
            BinaryOp::Gt => upper == Some(Less) || equal(upper),
            BinaryOp::GtEq => upper == Some(Less),
            _ => false,
        }
    }

    /// Whether no value is in a join's bloom filter. The other domains also
    /// reach the scan as filters.
    fn outside(&self, domain: &Domain) -> bool {
        let Domain::Bloom(bloom) = domain else {
            return false;
        };
        if self.all_null {
            return true; // NULL matches no join key
        }
        match (&self.lower, &self.upper) {
            (Some(lower), Some(upper)) if lower == upper => {
                matches!(
                    lower,
                    ScalarValue::Int32(_)
                        | ScalarValue::Int64(_)
                        | ScalarValue::Date32(_)
                        | ScalarValue::Utf8(_)
                ) && !bloom.contains(lower)
            }
            _ => false,
        }
    }
}

/// The number in `name[number]`.
fn parameter(transform: &str, name: &str) -> Option<u32> {
    let inner = transform.strip_prefix(name)?.strip_prefix('[')?;
    inner.strip_suffix(']')?.parse().ok().filter(|n| *n > 0)
}

/// Whether a value near the least of its type may be among those that
/// `transform` turned into `lower` to `upper`. Truncating one wraps around to
/// near the greatest, so `lower` then says nothing about it (`upper` holds).
fn may_have_wrapped(
    transform: &str,
    lower: Option<&PartitionValue>,
    upper: Option<&PartitionValue>,
    data_type: &DataType,
) -> bool {
    let Some(width) = parameter(transform, "truncate") else {
        return false;
    };
    // A `long` may have been an `int` when the file was written.
    let greatest: &[i64] = match data_type {
        DataType::Int32 => &[i32::MAX as i64],
        DataType::Int64 => &[i32::MAX as i64, i64::MAX],
        _ => return false,
    };
    let (Some(PartitionValue::Integer(lower)), Some(PartitionValue::Integer(upper))) =
        (lower, upper)
    else {
        return true;
    };
    greatest
        .iter()
        .any(|max| lower <= max && *upper > max - i64::from(width))
}

/// The values of a column that `transform` turns into `value`.
fn source_range(transform: &str, value: &PartitionValue, data_type: &DataType) -> Bounds {
    if let Some(width) = parameter(transform, "truncate") {
        truncated_range(value, width, data_type)
    } else if transform == "identity" {
        let value = identity_value(value, data_type);
        (value.clone(), value)
    } else {
        time_range(transform, value, data_type)
    }
}

/// Decode a bound in the manifest list: `transform` of a value of a column
/// whose type is now `data_type`. A string is whole, unlike in the bounds of
/// a file's column.
fn partition_bound(bytes: &[u8], transform: &str, data_type: &DataType) -> Option<PartitionValue> {
    let same_type = transform == "identity" || transform.starts_with("truncate[");
    Some(match data_type {
        DataType::Utf8 if same_type => {
            PartitionValue::String(std::str::from_utf8(bytes).ok()?.to_string())
        }
        DataType::Decimal128 { .. } if same_type => PartitionValue::Bytes(bytes.to_vec()),
        DataType::Boolean if same_type => PartitionValue::Integer((*bytes.first()? != 0).into()),
        // Not a date, from before a promotion.
        DataType::Timestamp { .. } if same_type => {
            PartitionValue::Integer(i64::from_le_bytes(bytes.try_into().ok()?))
        }
        // Buckets and periods are four bytes, as were values before a
        // promotion.
        _ => PartitionValue::Integer(match <[u8; 4]>::try_from(bytes) {
            Ok(b) => i32::from_le_bytes(b).into(),
            Err(_) => i64::from_le_bytes(bytes.try_into().ok()?),
        }),
    })
}

fn known_transform(transform: &str) -> bool {
    matches!(transform, "identity" | "year" | "month" | "day" | "hour")
        || transform.starts_with("bucket[")
        || transform.starts_with("truncate[")
}

/// Order of two values, `None` when they are not of one kind. Integers and
/// decimals compare by value; floats only within their own type, as a filter
/// may round one to the other.
fn compare(a: &ScalarValue, b: &ScalarValue) -> Option<Ordering> {
    use ScalarValue::*;
    match (a, b) {
        (Utf8(a), Utf8(b)) => Some(a.as_bytes().cmp(b.as_bytes())),
        (Boolean(a), Boolean(b)) => Some(a.cmp(b)),
        (Date32(a), Date32(b)) => Some(a.cmp(b)),
        (Float32(a), Float32(b)) => a.partial_cmp(b),
        (Float64(a), Float64(b)) => a.partial_cmp(b),
        (
            Timestamp {
                value: a,
                unit: ua,
                timezone: za,
            },
            Timestamp {
                value: b,
                unit: ub,
                timezone: zb,
            },
        ) => (za.is_some() == zb.is_some()).then(|| {
            let nanos = |v: i64, unit| i128::from(v) * i128::from(1_000_000_000 / per_second(unit));
            nanos(*a, ua).cmp(&nanos(*b, ub))
        }),
        _ => {
            let ((a, sa), (b, sb)) = (number(a)?, number(b)?);
            let scale = sa.max(sb);
            let to = |v: i128, s: i8| {
                let factor =
                    10i128.checked_pow(u32::try_from(i16::from(scale) - i16::from(s)).ok()?)?;
                v.checked_mul(factor)
            };
            Some(to(a, sa)?.cmp(&to(b, sb)?))
        }
    }
}

/// An integer or decimal as an unscaled value and its scale.
fn number(v: &ScalarValue) -> Option<(i128, i8)> {
    match v {
        ScalarValue::Int32(v) => Some(((*v).into(), 0)),
        ScalarValue::Int64(v) => Some(((*v).into(), 0)),
        ScalarValue::Decimal128 { value, scale, .. } => Some((*value, *scale)),
        _ => None,
    }
}

fn per_second(unit: &TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

/// A big-endian two's complement integer.
fn big_endian(bytes: &[u8]) -> Option<i128> {
    if bytes.is_empty() || bytes.len() > 16 {
        return None;
    }
    let negative = bytes[0] >= 0x80;
    let mut out = [if negative { 0xFF } else { 0 }; 16];
    out[16 - bytes.len()..].copy_from_slice(bytes);
    Some(i128::from_be_bytes(out))
}

/// Decode a bound (the specification's single-value serialization) of a
/// column whose type is now `data_type`; the file may have a narrower one.
fn decode_bound(bytes: &[u8], data_type: &DataType) -> Option<ScalarValue> {
    let four = || <[u8; 4]>::try_from(bytes).ok();
    let eight = || <[u8; 8]>::try_from(bytes).ok();
    Some(match data_type {
        DataType::Boolean => ScalarValue::Boolean(*bytes.first()? != 0),
        DataType::Int32 => ScalarValue::Int32(i32::from_le_bytes(four()?)),
        DataType::Int64 => ScalarValue::Int64(match four() {
            Some(b) => i32::from_le_bytes(b).into(),
            None => i64::from_le_bytes(eight()?),
        }),
        DataType::Float32 => ScalarValue::Float32(f32::from_le_bytes(four()?)),
        DataType::Float64 => ScalarValue::Float64(match four() {
            Some(b) => f32::from_le_bytes(b).into(),
            None => f64::from_le_bytes(eight()?),
        }),
        DataType::Date32 => ScalarValue::Date32(i32::from_le_bytes(four()?)),
        DataType::Timestamp { unit, timezone } => ScalarValue::Timestamp {
            value: i64::from_le_bytes(eight()?),
            unit: *unit,
            timezone: timezone.clone(),
        },
        DataType::Decimal128 { precision, scale } => ScalarValue::Decimal128 {
            value: big_endian(bytes)?,
            precision: *precision,
            scale: *scale,
        },
        DataType::Utf8 => ScalarValue::Utf8(std::str::from_utf8(bytes).ok()?.to_string()),
        _ => return None,
    })
}

/// A partition value of the column's own type.
fn identity_value(value: &PartitionValue, data_type: &DataType) -> Option<ScalarValue> {
    Some(match (value, data_type) {
        (PartitionValue::Integer(v), DataType::Boolean) => ScalarValue::Boolean(*v != 0),
        (PartitionValue::Integer(v), DataType::Int32) => ScalarValue::Int32((*v).try_into().ok()?),
        (PartitionValue::Integer(v), DataType::Int64) => ScalarValue::Int64(*v),
        (PartitionValue::Integer(v), DataType::Date32) => {
            ScalarValue::Date32((*v).try_into().ok()?)
        }
        (PartitionValue::Integer(v), DataType::Timestamp { unit, timezone }) => {
            ScalarValue::Timestamp {
                value: *v,
                unit: *unit,
                timezone: timezone.clone(),
            }
        }
        (PartitionValue::Bytes(b), DataType::Decimal128 { precision, scale }) => {
            ScalarValue::Decimal128 {
                value: big_endian(b)?,
                precision: *precision,
                scale: *scale,
            }
        }
        (PartitionValue::String(s), DataType::Utf8) => ScalarValue::Utf8(s.clone()),
        _ => return None,
    })
}

type Bounds = (Option<ScalarValue>, Option<ScalarValue>);

/// The values `truncate[width]` turns into `value`.
fn truncated_range(value: &PartitionValue, width: u32, data_type: &DataType) -> Bounds {
    let lower = identity_value(value, data_type);
    let last = i128::from(width) - 1;
    let upper = match &lower {
        Some(ScalarValue::Int32(v)) => {
            let v = i128::from(*v) + last;
            Some(ScalarValue::Int32(v.min(i32::MAX.into()) as i32))
        }
        Some(ScalarValue::Int64(v)) => {
            let v = i128::from(*v) + last;
            Some(ScalarValue::Int64(v.min(i64::MAX.into()) as i64))
        }
        Some(ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        }) => value
            .checked_add(last)
            .map(|value| ScalarValue::Decimal128 {
                value,
                precision: *precision,
                scale: *scale,
            }),
        // A shorter string is whole; the others start with it.
        Some(ScalarValue::Utf8(s)) if s.chars().count() < width as usize => lower.clone(),
        Some(ScalarValue::Utf8(s)) => after_prefix(s).map(ScalarValue::Utf8),
        _ => return (None, None),
    };
    (lower, upper)
}

/// A string greater than every string that starts with `prefix`.
pub(crate) fn after_prefix(prefix: &str) -> Option<String> {
    let mut chars: Vec<char> = prefix.chars().collect();
    while let Some(last) = chars.pop() {
        // Past the surrogates, which are not characters.
        let next = match last {
            '\u{D7FF}' => Some('\u{E000}'),
            c => char::from_u32(c as u32 + 1),
        };
        if let Some(next) = next {
            chars.push(next);
            return Some(chars.into_iter().collect());
        }
    }
    None
}

/// The dates or timestamps that fall in the year, month, day or hour `value`
/// (counted from 1970).
fn time_range(transform: &str, value: &PartitionValue, data_type: &DataType) -> Bounds {
    let PartitionValue::Integer(value) = value else {
        return (None, None);
    };
    // First day, or for `hour` first second, of a period.
    let start = |period: i64| -> Option<i64> {
        const DAY: i64 = 86_400;
        match transform {
            "hour" => period.checked_mul(3_600),
            "day" => period.checked_mul(DAY),
            "month" => days_before_month(period)?.checked_mul(DAY),
            "year" => days_before_month(period.checked_mul(12)?)?.checked_mul(DAY),
            _ => None,
        }
    };
    // Before 1970 old writers rounded towards it, so a value may be one
    // period late.
    let first = if *value <= 0 { *value - 1 } else { *value };
    let at = |seconds: i64, before: i64| -> Option<ScalarValue> {
        Some(match data_type {
            DataType::Date32 => {
                ScalarValue::Date32((seconds.div_euclid(86_400) - before).try_into().ok()?)
            }
            DataType::Timestamp { unit, timezone } => ScalarValue::Timestamp {
                value: seconds.checked_mul(per_second(unit))?.checked_sub(before)?,
                unit: *unit,
                timezone: timezone.clone(),
            },
            _ => return None,
        })
    };
    let end = value.checked_add(1).and_then(start);
    (
        start(first).and_then(|s| at(s, 0)),
        end.and_then(|s| at(s, 1)),
    )
}

/// Days from 1970-01-01 to the first day of a month, counted from 1970-01.
fn days_before_month(month: i64) -> Option<i64> {
    if month.abs() > 12 * 1_000_000 {
        return None;
    }
    // The civil calendar, in years that start in March.
    let (year, month) = (1970 + month.div_euclid(12), month.rem_euclid(12) + 1);
    let year = if month <= 2 { year - 1 } else { year };
    let day_of_year = (153 * ((month + 9) % 12) + 2) / 5;
    let (era, year) = (year.div_euclid(400), year.rem_euclid(400));
    Some(era * 146_097 + year * 365 + year / 4 - year / 100 + day_of_year - 719_468)
}

/// The bucket a column of type `data_type` has `value` in, `None` when the
/// two differ in kind or the hash is not known here.
fn bucket_of(value: &ScalarValue, data_type: &DataType, buckets: u32) -> Option<i64> {
    let same_kind = match (value, data_type) {
        (ScalarValue::Int32(_) | ScalarValue::Int64(_), DataType::Int32 | DataType::Int64)
        | (ScalarValue::Date32(_), DataType::Date32)
        | (ScalarValue::Utf8(_), DataType::Utf8) => true,
        (ScalarValue::Timestamp { timezone: a, .. }, DataType::Timestamp { timezone: b, .. }) => {
            a.is_some() == b.is_some()
        }
        _ => false,
    };
    if !same_kind {
        return None;
    }
    let long = |v: i64| murmur3(&v.to_le_bytes());
    let hash = match value {
        ScalarValue::Int32(v) | ScalarValue::Date32(v) => long((*v).into()),
        ScalarValue::Int64(v) => long(*v),
        ScalarValue::Timestamp { value, unit, .. } => long(match unit {
            TimeUnit::Nanosecond => value.div_euclid(1_000),
            _ => value.checked_mul(1_000_000 / per_second(unit))?,
        }),
        ScalarValue::Utf8(s) => murmur3(s.as_bytes()),
        _ => return None,
    };
    Some(i64::from((hash & 0x7FFF_FFFF) % buckets))
}

/// Murmur3, 32 bits, x86 variant, seed 0.
pub(crate) fn murmur3(bytes: &[u8]) -> u32 {
    let mix = |k: u32| {
        k.wrapping_mul(0xCC9E_2D51)
            .rotate_left(15)
            .wrapping_mul(0x1B87_3593)
    };
    let mut hash = 0u32;
    let (chunks, rest) = bytes.as_chunks::<4>();
    for chunk in chunks {
        hash ^= mix(u32::from_le_bytes(*chunk));
        hash = hash
            .rotate_left(13)
            .wrapping_mul(5)
            .wrapping_add(0xE654_6B64);
    }
    let mut tail = 0u32;
    for (i, &byte) in rest.iter().enumerate() {
        tail |= u32::from(byte) << (8 * i);
    }
    hash ^= mix(tail);
    hash ^= bytes.len() as u32;
    hash = (hash ^ (hash >> 16)).wrapping_mul(0x85EB_CA6B);
    hash = (hash ^ (hash >> 13)).wrapping_mul(0xC2B2_AE35);
    hash ^ (hash >> 16)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn micros(value: i64) -> ScalarValue {
        ScalarValue::Timestamp {
            value,
            unit: TimeUnit::Microsecond,
            timezone: None,
        }
    }

    /// The examples of the specification's appendix B.
    #[test]
    fn hashes_match_the_specification() {
        let hash = |v: ScalarValue| {
            let long = |v: i64| murmur3(&v.to_le_bytes()) as i32;
            match v {
                ScalarValue::Utf8(s) => murmur3(s.as_bytes()) as i32,
                ScalarValue::Int32(v) | ScalarValue::Date32(v) => long(v.into()),
                ScalarValue::Int64(v) | ScalarValue::Timestamp { value: v, .. } => long(v),
                _ => unreachable!(),
            }
        };
        assert_eq!(hash(ScalarValue::Int32(34)), 2017239379);
        assert_eq!(hash(ScalarValue::Int64(34)), 2017239379);
        assert_eq!(hash(ScalarValue::Date32(17_486)), -653330422);
        assert_eq!(hash(micros(1_510_871_468_000_000)), -2047944441);
        assert_eq!(hash(ScalarValue::Utf8("iceberg".into())), 1210000089);
        assert_eq!(murmur3(&[0, 1, 2, 3]) as i32, -188683207);
    }

    #[test]
    fn months_start_on_the_right_day() {
        for (month, days) in [
            (0, 0),
            (1, 31),
            (2, 59),
            (-1, -31),
            (-12, -365),
            (26, 790),
            (360, 10_957),
            (362, 11_017),
            (12 * (2017 - 1970) + 10, 17_471),
        ] {
            assert_eq!(days_before_month(month), Some(days), "{month}");
        }
    }

    #[test]
    fn transforms_become_ranges() {
        let date = DataType::Date32;
        let int = |v| PartitionValue::Integer(v);
        let day = |a, b| (Some(ScalarValue::Date32(a)), Some(ScalarValue::Date32(b)));
        assert_eq!(time_range("month", &int(1), &date), day(31, 58));
        assert_eq!(time_range("year", &int(1), &date), day(365, 729));
        assert_eq!(time_range("day", &int(5), &date), day(5, 5));
        // Possibly written one period late.
        assert_eq!(time_range("day", &int(-5), &date), day(-6, -5));
        assert_eq!(time_range("month", &int(0), &date), day(-31, 30));
        let timestamp = DataType::Timestamp {
            unit: TimeUnit::Microsecond,
            timezone: None,
        };
        assert_eq!(
            time_range("hour", &int(2), &timestamp),
            (Some(micros(7_200_000_000)), Some(micros(10_799_999_999)))
        );
        assert_eq!(time_range("week", &int(2), &timestamp), (None, None));

        let long = |v| Some(ScalarValue::Int64(v));
        let truncated = |v, w| truncated_range(&int(v), w, &DataType::Int64);
        assert_eq!(truncated(-10, 10), (long(-10), long(-1)));
        assert_eq!(truncated(i64::MAX - 2, 10).1, long(i64::MAX));
        let text = |s: &str| Some(ScalarValue::Utf8(s.into()));
        let truncated =
            |s: &str| truncated_range(&PartitionValue::String(s.into()), 3, &DataType::Utf8);
        assert_eq!(truncated("ab"), (text("ab"), text("ab")));
        assert_eq!(truncated("abc"), (text("abc"), text("abd")));
        assert_eq!(truncated("ab\u{10FFFF}").1, text("ac"));
        assert_eq!(truncated("a\u{D7FF}\u{D7FF}").1, text("a\u{D7FF}\u{E000}"));
        assert_eq!(truncated("\u{10FFFF}\u{10FFFF}\u{10FFFF}").1, None);
    }

    #[test]
    fn bounds_decode_as_the_type_they_were_written_with() {
        let long = DataType::Int64;
        assert_eq!(
            decode_bound(&(-3i32).to_le_bytes(), &long),
            Some(ScalarValue::Int64(-3))
        );
        assert_eq!(decode_bound(&[1], &long), None);
        assert_eq!(decode_bound(&3i64.to_le_bytes(), &DataType::Int32), None);
        assert_eq!(
            decode_bound(&1.5f32.to_le_bytes(), &DataType::Float64),
            Some(ScalarValue::Float64(1.5))
        );
        assert_eq!(decode_bound(&[0xFF, 0xFE], &DataType::Utf8), None);
        let decimal = DataType::Decimal128 {
            precision: 10,
            scale: 2,
        };
        let value = |b: &[u8]| match decode_bound(b, &decimal) {
            Some(ScalarValue::Decimal128 { value, .. }) => value,
            other => panic!("{other:?}"),
        };
        assert_eq!(value(&[0xFF]), -1);
        assert_eq!(value(&[0x00, 0x80]), 128);
        assert_eq!(value(&[0xFF, 0x7F]), -129);
    }

    /// Every operator over a range of integers, against each value in it.
    #[test]
    fn a_file_is_ruled_out_only_when_no_value_passes() {
        type Holds = fn(i64, i64) -> bool;
        let ops: [(BinaryOp, Holds); 6] = [
            (BinaryOp::Eq, |a, b| a == b),
            (BinaryOp::NotEq, |a, b| a != b),
            (BinaryOp::Lt, |a, b| a < b),
            (BinaryOp::LtEq, |a, b| a <= b),
            (BinaryOp::Gt, |a, b| a > b),
            (BinaryOp::GtEq, |a, b| a >= b),
        ];
        for lower in 0..4i64 {
            for upper in lower..4 {
                let range = ColumnRange {
                    lower: Some(ScalarValue::Int64(lower)),
                    upper: Some(ScalarValue::Int64(upper)),
                    ..Default::default()
                };
                for literal in -1..5i64 {
                    for (op, holds) in ops {
                        let any = (lower..=upper).any(|v| holds(v, literal));
                        for l in [
                            ScalarValue::Int64(literal),
                            ScalarValue::Int32(literal as i32),
                            ScalarValue::Decimal128 {
                                value: i128::from(literal) * 100,
                                precision: 10,
                                scale: 2,
                            },
                        ] {
                            assert_eq!(range.excludes(op, &l), !any, "{range:?} {op:?} {l:?}");
                        }
                    }
                }
            }
        }
    }

    /// The single-value encoding of what `transform` gives.
    fn encoded(transform: &str, value: &PartitionValue, data_type: &DataType) -> Vec<u8> {
        let same_type = transform == "identity" || transform.starts_with("truncate");
        match value {
            PartitionValue::Integer(v) if same_type && *data_type == DataType::Int64 => {
                v.to_le_bytes().into()
            }
            PartitionValue::Integer(v) => (*v as i32).to_le_bytes().into(),
            PartitionValue::String(s) => s.as_bytes().into(),
            PartitionValue::Bytes(b) => b.clone(),
            other => panic!("{other:?}"),
        }
    }

    /// What a manifest list says about files with these partition values.
    fn summary(transform: &str, values: &[&PartitionValue], data_type: &DataType) -> FieldSummary {
        let order = |a: &&&PartitionValue, b: &&&PartitionValue| match (a, b) {
            (PartitionValue::Integer(a), PartitionValue::Integer(b)) => a.cmp(b),
            (PartitionValue::String(a), PartitionValue::String(b)) => a.cmp(b),
            (PartitionValue::Bytes(a), PartitionValue::Bytes(b)) => {
                big_endian(a).cmp(&big_endian(b))
            }
            other => panic!("{other:?}"),
        };
        let some = || values.iter().filter(|v| ***v != PartitionValue::Null);
        let encoded = |v: &&PartitionValue| encoded(transform, v, data_type);
        FieldSummary {
            contains_null: some().count() < values.len(),
            contains_nan: Some(false),
            lower_bound: some().min_by(order).map(encoded),
            upper_bound: some().max_by(order).map(encoded),
        }
    }

    /// Values grouped into files by each transform, as a writer would, and
    /// the files into manifests: no filter rules out a file or a manifest
    /// with a row that passes it, and equality rules out most of the others.
    #[test]
    fn every_transform_rules_out_files_without_a_match() {
        const HOUR: i64 = 3_600_000_000;
        let text = |v: i64| format!("{}{}", ["a", "ab\u{E9}", "zz"][v as usize % 3], v / 3);
        let date = |v: i64| ScalarValue::Date32(v as i32);
        let long = ScalarValue::Int64;
        let decimal = |v: i64| ScalarValue::Decimal128 {
            value: v.into(),
            precision: 12,
            scale: 2,
        };
        let integer = |v: i64| Some(PartitionValue::Integer(v));
        let bytes = |v: i64| Some(PartitionValue::Bytes(v.to_be_bytes().to_vec()));
        type Value<'a> = &'a dyn Fn(i64) -> ScalarValue;
        type Transform<'a> = &'a dyn Fn(i64) -> Option<PartitionValue>;
        type Case<'a> = (&'a str, Value<'a>, Transform<'a>);
        let cases: [Case; 13] = [
            ("identity", &long, &integer),
            ("identity", &date, &integer),
            ("identity", &decimal, &bytes),
            ("truncate[10]", &long, &|v| integer(v - v.rem_euclid(10))),
            ("truncate[10]", &decimal, &|v| bytes(v - v.rem_euclid(10))),
            ("truncate[2]", &|v| ScalarValue::Utf8(text(v)), &|v| {
                let cut = text(v).chars().take(2).collect();
                Some(PartitionValue::String(cut))
            }),
            ("bucket[7]", &long, &|v| {
                integer(i64::from((murmur3(&v.to_le_bytes()) & 0x7FFF_FFFF) % 7))
            }),
            ("bucket[7]", &|v| ScalarValue::Utf8(text(v)), &|v| {
                integer(i64::from((murmur3(text(v).as_bytes()) & 0x7FFF_FFFF) % 7))
            }),
            ("day", &|v| micros(v * HOUR * 5 - 1), &|v| {
                integer((v * 5 * HOUR - 1).div_euclid(24 * HOUR))
            }),
            // As old writers did it: towards 1970.
            ("day", &|v| micros(v * HOUR * 5 - 1), &|v| {
                integer((v * 5 * HOUR - 1) / (24 * HOUR))
            }),
            ("hour", &|v| micros(v * HOUR / 3), &|v| {
                integer((v * HOUR / 3).div_euclid(HOUR))
            }),
            ("month", &date, &|v| {
                integer((-60..60).rfind(|m| days_before_month(*m).unwrap() <= v)?)
            }),
            ("year", &date, &|v| {
                let year = |y: &i64| days_before_month(*y * 12).unwrap() <= v;
                integer((-5..5).rfind(year)?)
            }),
        ];
        let ops = [
            BinaryOp::Eq,
            BinaryOp::NotEq,
            BinaryOp::Lt,
            BinaryOp::LtEq,
            BinaryOp::Gt,
            BinaryOp::GtEq,
        ];
        for (case, (transform, value, partition)) in cases.into_iter().enumerate() {
            let input = if transform.starts_with(['b', 't']) && case != 3 && case != 4 {
                0..60
            } else {
                -60..60
            };
            let mut files: Vec<(PartitionValue, Vec<ScalarValue>)> = Vec::new();
            for v in input.clone() {
                let p = partition(v).unwrap();
                match files.iter_mut().find(|(q, _)| *q == p) {
                    Some((_, values)) => values.push(value(v)),
                    None => files.push((p, vec![value(v)])),
                }
            }
            assert!(files.len() > 1, "{transform}");
            let data_type = value(0).data_type();
            let mut ranges = Vec::new();
            for (p, values) in &files {
                let mut range = ColumnRange::default();
                range.narrow(transform, p, &data_type);
                ranges.push((false, range, values.clone()));
            }
            for files in files.chunks(3) {
                let partitions: Vec<_> = files.iter().map(|(p, _)| p).collect();
                let summary = summary(transform, &partitions, &data_type);
                let mut range = ColumnRange::default();
                range.narrow_to_summary(transform, &summary, &data_type);
                let values = files.iter().flat_map(|(_, v)| v.clone()).collect();
                ranges.push((true, range, values));
            }
            // For files and for manifests.
            let (mut ruled_out, mut without) = ([0; 2], [0; 2]);
            for (manifest, range, values) in &ranges {
                assert!(range.no_nulls && !range.all_null);
                for literal in input.clone().map(value) {
                    for op in ops {
                        let excluded = range.excludes(op, &literal);
                        let passes = values.iter().any(|v| {
                            let order = compare(v, &literal).unwrap();
                            match op {
                                BinaryOp::Eq => order.is_eq(),
                                BinaryOp::NotEq => order.is_ne(),
                                BinaryOp::Lt => order.is_lt(),
                                BinaryOp::LtEq => order.is_le(),
                                BinaryOp::Gt => order.is_gt(),
                                _ => order.is_ge(),
                            }
                        });
                        assert!(
                            !(excluded && passes),
                            "{transform} {range:?} {op:?} {literal:?}"
                        );
                        if op == BinaryOp::Eq && !passes {
                            without[usize::from(*manifest)] += 1;
                            ruled_out[usize::from(*manifest)] += usize::from(excluded);
                        }
                    }
                }
            }
            assert!(
                ruled_out[0] * 10 >= without[0] * 5,
                "{transform}: {ruled_out:?} of {without:?}"
            );
            // The files of neighboring values are in neighboring buckets
            // only by chance.
            assert!(
                ruled_out[1] * 10 >= without[1] * 5 || transform.starts_with("bucket"),
                "{transform}: {ruled_out:?} of {without:?}"
            );
        }
    }

    #[test]
    fn nulls_decide_null_tests_and_comparisons() {
        let stats = |nulls| ColumnStats {
            field_id: 1,
            values: Some(3),
            nulls: Some(nulls),
            ..Default::default()
        };
        let excludes = |spec: &str, value, nulls: i64| {
            let spec = [PartitionField {
                source_id: 1,
                transform: spec.into(),
            }];
            let file = FileContents::new((0, vec![value]), vec![stats(nulls)]);
            let test = |filter| {
                let ctx = ScanContext::default().with_filters(vec![filter]);
                file.rule_out(&ctx, &|_| Some((1, DataType::Int64)), &spec)
            };
            let column = || {
                Box::new(PlanExpr::Column {
                    index: 0,
                    name: String::new(),
                    span: None,
                })
            };
            let literal = PlanExpr::Literal {
                value: ScalarValue::Int64(5),
                span: None,
            };
            [
                test(PlanExpr::IsNull {
                    expr: column(),
                    span: None,
                }),
                test(PlanExpr::IsNotNull {
                    expr: column(),
                    span: None,
                }),
                test(PlanExpr::BinaryOp {
                    left: Box::new(literal),
                    op: BinaryOp::Lt,
                    right: column(),
                    span: None,
                }),
            ]
        };
        let null = PartitionValue::Null;
        assert_eq!(excludes("void", null.clone(), 0), [true, false, false]);
        assert_eq!(excludes("void", null.clone(), 1), [false, false, false]);
        assert_eq!(excludes("void", null.clone(), 3), [false, true, true]);
        assert_eq!(excludes("bucket[4]", null, 3), [false, true, true]);
        let five = PartitionValue::Integer(5);
        assert_eq!(excludes("identity", five, 1), [true, false, true]);
    }

    #[test]
    fn unclear_values_keep_the_file() {
        let float = |lower: f64, upper: f64, nans| {
            ColumnRange::from_stats(
                &ColumnStats {
                    lower: Some(lower.to_le_bytes().into()),
                    upper: Some(upper.to_le_bytes().into()),
                    values: Some(3),
                    nulls: Some(0),
                    nans,
                    ..Default::default()
                },
                &DataType::Float64,
            )
        };
        let ten = ScalarValue::Float64(10.0);
        assert!(float(0.0, 5.0, Some(0)).excludes(BinaryOp::Gt, &ten));
        assert!(!float(0.0, 5.0, Some(1)).excludes(BinaryOp::Gt, &ten));
        assert!(!float(0.0, 5.0, None).excludes(BinaryOp::Gt, &ten));
        let zero = ScalarValue::Float64(-0.0);
        assert!(!float(0.0, 0.0, Some(0)).excludes(BinaryOp::Gt, &zero));
        assert!(!float(0.0, 1.0, Some(0)).excludes(BinaryOp::Gt, &ScalarValue::Float64(f64::NAN)));
        // Another type, another time zone kind.
        assert!(!float(0.0, 5.0, Some(0)).excludes(BinaryOp::Gt, &ScalarValue::Float32(10.0)));
        assert_eq!(
            compare(
                &micros(1),
                &ScalarValue::Timestamp {
                    value: 1,
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into())
                }
            ),
            None
        );
        // A string that a filter would have to parse first.
        let text = ScalarValue::Utf8("5".into());
        assert_eq!(bucket_of(&text, &DataType::Int64, 4), None);
        let mut unknown = ColumnRange::default();
        unknown.narrow("zorder", &PartitionValue::Null, &DataType::Int64);
        assert_eq!(unknown, ColumnRange::default());
    }

    #[test]
    fn a_manifest_is_ruled_out_by_its_partition_summaries() {
        let long = DataType::Int64;
        let range = |transform: &str, summary: &FieldSummary, data_type: &DataType| {
            let mut range = ColumnRange::default();
            range.narrow_to_summary(transform, summary, data_type);
            range
        };
        let of = |transform, values: &[&PartitionValue]| {
            range(transform, &summary(transform, values, &long), &long)
        };
        let (null, two, five) = (
            &PartitionValue::Null,
            &PartitionValue::Integer(2),
            &PartitionValue::Integer(5),
        );
        let eq = |r: &ColumnRange, v| r.excludes(BinaryOp::Eq, &ScalarValue::Int64(v));

        let mixed = of("identity", &[null, two, five]);
        assert!(!mixed.no_nulls && !mixed.all_null);
        assert_eq!(
            [1, 2, 4, 6].map(|v| eq(&mixed, v)),
            [true, false, false, true]
        );
        assert!(of("identity", &[null]).all_null);
        assert_eq!(of("void", &[null]), ColumnRange::default());
        assert_eq!(of("zorder", &[two]), ColumnRange::default());

        // 34 is in bucket 3 of 16.
        assert_eq!(bucket_of(&ScalarValue::Int64(34), &long, 16), Some(3));
        assert!(!eq(&of("bucket[16]", &[two, five]), 34));
        assert!(eq(&of("bucket[16]", &[five]), 34));

        // Written before the column was widened, and a bound nobody can read.
        let bounds = |lower: &[u8], upper: &[u8]| FieldSummary {
            contains_null: false,
            contains_nan: None,
            lower_bound: Some(lower.into()),
            upper_bound: Some(upper.into()),
        };
        let four = |v: i32| v.to_le_bytes();
        let widened = range("identity", &bounds(&four(-3), &four(4)), &long);
        assert_eq!(
            [-4, -3, 4, 5].map(|v| eq(&widened, v)),
            [true, false, false, true]
        );
        let odd = range("identity", &bounds(&[1, 2, 3], &four(4)), &long);
        assert_eq!([-4, 5].map(|v| eq(&odd, v)), [false, true]);
        // An empty string is a bound too.
        let text = range("identity", &bounds(b"", b""), &DataType::Utf8);
        assert!(!text.all_null);
        assert!(text.excludes(BinaryOp::Eq, &ScalarValue::Utf8("a".into())));
        // NaN is in no bound.
        let nan = FieldSummary {
            contains_null: true,
            contains_nan: Some(true),
            lower_bound: None,
            upper_bound: None,
        };
        let nan = range("identity", &nan, &DataType::Float64);
        assert_eq!(nan, ColumnRange::default());
    }

    /// Truncation wraps around at the least integer. The value it gives need
    /// not be the greatest of the manifest: with 7, that of `i32::MAX` is.
    #[test]
    fn integers_that_wrapped_around_are_not_ruled_out() {
        let truncate = |v: i32, w: i32| i64::from(v.wrapping_sub(v.rem_euclid(w)));
        let sources = [i32::MIN, i32::MIN + 8, -5, 0, i32::MAX];
        for width in [1, 7, 8, 10] {
            for data_type in [DataType::Int32, DataType::Int64] {
                for a in sources {
                    for b in sources {
                        let values = [a, b].map(|v| PartitionValue::Integer(truncate(v, width)));
                        let transform = format!("truncate[{width}]");
                        let summary = summary(&transform, &[&values[0], &values[1]], &data_type);
                        let mut manifest = ColumnRange::default();
                        manifest.narrow_to_summary(&transform, &summary, &data_type);
                        let mut file = ColumnRange::default();
                        file.narrow(&transform, &values[0], &data_type);
                        for (range, v) in [(&manifest, a), (&manifest, b), (&file, a)] {
                            for op in [BinaryOp::Eq, BinaryOp::LtEq, BinaryOp::GtEq] {
                                assert!(
                                    !range.excludes(op, &ScalarValue::Int32(v)),
                                    "{transform} {data_type:?} {a} {b}: {v}"
                                );
                            }
                        }
                    }
                }
            }
        }
    }
}
