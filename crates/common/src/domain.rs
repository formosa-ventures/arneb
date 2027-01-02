//! Per-column dynamic-filter value sets.
//!
//! A [`Domain`] describes the set of possible values for a single column on the
//! build side of a join. It is the payload of a cross-fragment dynamic filter:
//! the join's build phase produces one Domain per equi-key per partition, the
//! coordinator unions partition Domains into a per-join Domain, and the probe
//! side's scan applies the result as an additional predicate.
//!
//! The tiered representation keeps exact distinct values under the cap, uses
//! a fixed bloom filter for over-cap discrete keys, and keeps range/all
//! fallbacks for domains that are already range-shaped or unfilterable.

use crate::types::{DataType, ScalarValue};
#[cfg(not(test))]
use std::sync::OnceLock;

/// Default maximum number of distinct values to retain before degrading to a
/// min/max range. Mirrors Trino's `partitioned_max_distinct_values_per_driver`
/// (DynamicFilterConfig.java:145).
pub const DEFAULT_MAX_DISTINCT_VALUES: usize = 20_000;

/// Fixed bloom-filter bit count used for dynamic filters (8 MiB).
pub const BLOOM_FILTER_NUM_BITS: u64 = 1 << 26;

/// Fixed bloom-filter hash count used for dynamic filters.
pub const BLOOM_FILTER_K: u32 = 6;

/// Fixed bloom-filter seed used so partition-local blooms can be unioned.
pub const BLOOM_FILTER_SEED: u64 = 0;

/// Returns whether bloom dynamic filters are enabled.
#[cfg(not(test))]
pub fn bloom_dynamic_filter_enabled() -> bool {
    static ENABLED: OnceLock<bool> = OnceLock::new();
    *ENABLED.get_or_init(read_and_log_bloom_dynamic_filter_enabled)
}

/// Returns whether bloom dynamic filters are enabled.
#[cfg(test)]
pub fn bloom_dynamic_filter_enabled() -> bool {
    read_and_log_bloom_dynamic_filter_enabled()
}

fn read_and_log_bloom_dynamic_filter_enabled() -> bool {
    let enabled = std::env::var("ARNEB_BLOOM_DF")
        .map(|v| v == "1")
        .unwrap_or(false);
    tracing::info!(
        target: "arneb::config",
        bloom_dynamic_filter = enabled,
        "ARNEB_BLOOM_DF effective value (default off; =1 to enable)"
    );
    enabled
}

/// Bloom filter used as the over-cap dynamic-filter representation.
///
/// All production instances use the fixed parameters above so partition
/// blooms from the same dynamic-filter id are union-compatible.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct BloomFilter {
    /// Packed bloom bits.
    pub bits: Vec<u64>,
    /// Number of usable bits.
    pub num_bits: u64,
    /// Number of hash probes.
    pub k: u32,
    /// Hash seed.
    pub seed: u64,
}

impl BloomFilter {
    /// Creates an empty bloom filter with arneb's fixed DF parameters.
    pub fn with_fixed_params() -> Self {
        let words = BLOOM_FILTER_NUM_BITS.div_ceil(64) as usize;
        Self {
            bits: vec![0; words],
            num_bits: BLOOM_FILTER_NUM_BITS,
            k: BLOOM_FILTER_K,
            seed: BLOOM_FILTER_SEED,
        }
    }

    /// Inserts one scalar value.
    pub fn insert(&mut self, value: &ScalarValue) {
        let bytes = scalar_canonical_bytes(value);
        for bit in bloom_positions(&bytes, self.num_bits, self.k, self.seed) {
            let word = (bit / 64) as usize;
            let offset = bit % 64;
            self.bits[word] |= 1u64 << offset;
        }
    }

    /// Returns true when the scalar may have been inserted.
    pub fn contains(&self, value: &ScalarValue) -> bool {
        self.contains_bytes(&scalar_canonical_bytes(value))
    }

    /// Allocation-free `contains(&ScalarValue::Int32(v))`, for per-row scan
    /// filtering.
    pub fn contains_int32(&self, v: i32) -> bool {
        self.contains_tagged(2, &v.to_le_bytes())
    }

    /// Allocation-free `contains(&ScalarValue::Int64(v))`, for per-row scan
    /// filtering.
    pub fn contains_int64(&self, v: i64) -> bool {
        self.contains_tagged(3, &v.to_le_bytes())
    }

    /// Allocation-free `contains(&ScalarValue::Date32(v))`, for per-row scan
    /// filtering.
    pub fn contains_date32(&self, v: i32) -> bool {
        self.contains_tagged(9, &v.to_le_bytes())
    }

    /// Allocation-free `contains(&ScalarValue::Decimal128 { .. })`, for
    /// per-row scan filtering.
    pub fn contains_decimal128(&self, v: i128, precision: u8, scale: i8) -> bool {
        // Laid out as in `scalar_canonical_bytes`.
        let mut buf = [0u8; 19];
        buf[0] = 8;
        buf[1..17].copy_from_slice(&v.to_le_bytes());
        buf[17] = precision;
        buf[18] = scale.to_le_bytes()[0];
        self.contains_bytes(&buf)
    }

    /// Builds the canonical bytes (type tag + little-endian value, as in
    /// `scalar_canonical_bytes`) on the stack.
    fn contains_tagged<const N: usize>(&self, tag: u8, value_le: &[u8; N]) -> bool {
        let mut buf = [0u8; 9];
        buf[0] = tag;
        buf[1..=N].copy_from_slice(value_le);
        self.contains_bytes(&buf[..=N])
    }

    fn contains_bytes(&self, bytes: &[u8]) -> bool {
        bloom_positions(bytes, self.num_bits, self.k, self.seed).all(|bit| {
            let word = (bit / 64) as usize;
            let offset = bit % 64;
            self.bits
                .get(word)
                .map(|w| (w & (1u64 << offset)) != 0)
                .unwrap_or(false)
        })
    }

    fn union_with(&mut self, other: &BloomFilter) {
        assert_eq!(self.num_bits, other.num_bits);
        assert_eq!(self.k, other.k);
        assert_eq!(self.seed, other.seed);
        for (dst, src) in self.bits.iter_mut().zip(&other.bits) {
            *dst |= *src;
        }
    }
}

/// `tracing` target of every dynamic-filter event, so
/// `RUST_LOG=arneb::dynamic_filter=debug` follows a filter end to end.
pub const DYNAMIC_FILTER_LOG_TARGET: &str = "arneb::dynamic_filter";

/// A [`Domain`]'s kind (and size, for distinct values) for log lines,
/// without its values: `DistinctValues(len=3)`, `Range`, `Bloom`, `All`.
#[derive(Debug, Clone, Copy)]
pub struct DomainSummary<'a>(&'a Domain);

impl std::fmt::Display for DomainSummary<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self.0 {
            Domain::DistinctValues(values) => write!(f, "DistinctValues(len={})", values.len()),
            Domain::Range { .. } => f.write_str("Range"),
            Domain::Bloom(_) => f.write_str("Bloom"),
            Domain::All => f.write_str("All"),
        }
    }
}

/// Per-column dynamic-filter value set.
///
/// `Eq` and `Hash` are intentionally NOT implemented because `ScalarValue`
/// contains float variants; comparison happens through explicit helpers.
#[derive(Debug, Clone, PartialEq, serde::Serialize, serde::Deserialize)]
pub enum Domain {
    /// A small set of discrete values. Empty means "matches nothing" — the
    /// probe side can skip the entire scan.
    DistinctValues(Vec<ScalarValue>),
    /// A min/max range (inclusive on both ends). Used when the distinct count
    /// exceeded the cap. `nullable` tracks whether NULL is permitted.
    Range {
        /// Inclusive lower bound.
        min: ScalarValue,
        /// Inclusive upper bound.
        max: ScalarValue,
        /// Whether the underlying column may contain NULL.
        nullable: bool,
    },
    /// Fixed-size bloom filter for over-cap discrete build-side keys.
    /// May admit false positives, but never false negatives.
    Bloom(BloomFilter),
    /// No filter — all values pass. Used when both distinct-values and
    /// min/max representations would be larger than worthwhile, when the
    /// build side is empty enough that the filter wouldn't help, or when
    /// any incoming comparison returns `None` (e.g. a float NaN).
    All,
}

impl Domain {
    /// The domain's kind for log lines; see [`DomainSummary`].
    pub fn summary(&self) -> DomainSummary<'_> {
        DomainSummary(self)
    }

    /// Returns a Domain that filters out all rows (empty distinct values).
    pub fn none() -> Self {
        Domain::DistinctValues(Vec::new())
    }

    /// Returns a Domain that admits all rows.
    pub fn all() -> Self {
        Domain::All
    }

    /// Returns true if this Domain is the no-op filter.
    pub fn is_all(&self) -> bool {
        matches!(self, Domain::All)
    }

    /// Returns true if this Domain represents the empty set
    /// (DistinctValues with no entries). A probe-side scan that sees an
    /// empty Domain can skip all rows entirely.
    pub fn is_empty(&self) -> bool {
        matches!(self, Domain::DistinctValues(v) if v.is_empty())
    }

    /// Merges two Domains by union — the result admits any value admitted
    /// by either input. This is the per-partition merge applied on the
    /// coordinator when N tasks of one stage have each reported their
    /// partition's slice of the build-side key set.
    ///
    /// Cap policy: if the union of `DistinctValues` exceeds
    /// `max_distinct_values`, degrade to a fixed bloom filter. If a `Range`
    /// computation needs a comparison that returns `None` (e.g. NaN), degrade
    /// further to `All`.
    pub fn union(self, other: Domain, max_distinct_values: usize) -> Domain {
        use Domain::*;
        match (self, other) {
            (All, _) | (_, All) => All,
            (Bloom(mut a), Bloom(b)) => {
                a.union_with(&b);
                Bloom(a)
            }
            (Bloom(mut bloom), DistinctValues(values))
            | (DistinctValues(values), Bloom(mut bloom)) => {
                for value in values {
                    bloom.insert(&value);
                }
                Bloom(bloom)
            }
            (Bloom(_), Range { .. }) | (Range { .. }, Bloom(_)) => All,
            (DistinctValues(a), DistinctValues(b)) => {
                let mut merged = a;
                merged.extend(b);
                dedupe_in_place(&mut merged);
                if merged.len() <= max_distinct_values {
                    DistinctValues(merged)
                } else if bloom_dynamic_filter_enabled() {
                    let mut bloom = BloomFilter::with_fixed_params();
                    for value in &merged {
                        bloom.insert(value);
                    }
                    Bloom(bloom)
                } else {
                    distinct_to_range(merged).unwrap_or(All)
                }
            }
            (DistinctValues(values), Range { min, max, nullable })
            | (Range { min, max, nullable }, DistinctValues(values)) => {
                let mut new_min = min;
                let mut new_max = max;
                for v in values {
                    match scalar_min(&new_min, &v) {
                        Some(m) => new_min = m,
                        None => return All,
                    }
                    match scalar_max(&new_max, &v) {
                        Some(m) => new_max = m,
                        None => return All,
                    }
                }
                Range {
                    min: new_min,
                    max: new_max,
                    nullable,
                }
            }
            (
                Range {
                    min: amin,
                    max: amax,
                    nullable: an,
                },
                Range {
                    min: bmin,
                    max: bmax,
                    nullable: bn,
                },
            ) => {
                let new_min = match scalar_min(&amin, &bmin) {
                    Some(m) => m,
                    None => return All,
                };
                let new_max = match scalar_max(&amax, &bmax) {
                    Some(m) => m,
                    None => return All,
                };
                Range {
                    min: new_min,
                    max: new_max,
                    nullable: an || bn,
                }
            }
        }
    }

    /// This domain of a join's `from` keys as a filter on a column of type
    /// `to` that the join compares with them by value.
    ///
    /// A key the column's type cannot hold equals none of its values, so it
    /// is left out. Becomes [`Domain::All`] when the keys cannot be written in
    /// the column's type.
    pub fn for_column(self, from: &DataType, to: &DataType) -> Domain {
        match self {
            Domain::DistinctValues(values) => match key_values_for_column(values, to) {
                Some(values) => Domain::DistinctValues(values),
                None => Domain::All,
            },
            other if from == to => other,
            _ => Domain::All,
        }
    }

    /// Returns true if this domain admits `value`.
    pub fn contains(&self, value: &ScalarValue) -> bool {
        match self {
            Domain::DistinctValues(values) => values.iter().any(|v| v == value),
            Domain::Range { min, max, nullable } => {
                if matches!(value, ScalarValue::Null) {
                    return *nullable;
                }
                matches!(
                    (
                        scalar_partial_cmp(value, min),
                        scalar_partial_cmp(value, max)
                    ),
                    (
                        Some(std::cmp::Ordering::Greater | std::cmp::Ordering::Equal),
                        Some(std::cmp::Ordering::Less | std::cmp::Ordering::Equal)
                    )
                )
            }
            Domain::Bloom(bloom) => bloom.contains(value),
            Domain::All => true,
        }
    }
}

/// The join keys `values`, each written as a value of type `to`, without
/// those that type cannot hold exactly: no value of such a column equals
/// them. `None` when the keys or `to` are not integers or decimals, unless
/// the keys have that type already.
pub fn key_values_for_column(values: Vec<ScalarValue>, to: &DataType) -> Option<Vec<ScalarValue>> {
    if values.iter().all(|v| v.data_type() == *to) {
        return Some(values);
    }
    let scale_of_target = match to {
        DataType::Int32 | DataType::Int64 => 0,
        DataType::Decimal128 { scale, .. } => *scale,
        _ => return None,
    };
    let mut out = Vec::with_capacity(values.len());
    for value in values {
        let (unscaled, scale) = match value {
            ScalarValue::Int32(v) => (i128::from(v), 0),
            ScalarValue::Int64(v) => (i128::from(v), 0),
            ScalarValue::Decimal128 { value, scale, .. } => (value, scale),
            _ => return None,
        };
        let shift = i16::from(scale_of_target) - i16::from(scale);
        // More than 38 digits only hold 0.
        let factor = 10i128.checked_pow(u32::from(shift.unsigned_abs()));
        let rescaled = match (unscaled, factor) {
            (0, _) => Some(0),
            (_, None) => None,
            (v, Some(f)) if shift >= 0 => v.checked_mul(f),
            (v, Some(f)) => (v % f == 0).then_some(v / f),
        };
        out.extend(rescaled.and_then(|v| match to {
            DataType::Int32 => i32::try_from(v).ok().map(ScalarValue::Int32),
            DataType::Int64 => i64::try_from(v).ok().map(ScalarValue::Int64),
            DataType::Decimal128 { precision, scale } => {
                let limit = 10i128.checked_pow(u32::from(*precision))?;
                (v.unsigned_abs() < limit.unsigned_abs()).then_some(ScalarValue::Decimal128 {
                    value: v,
                    precision: *precision,
                    scale: *scale,
                })
            }
            _ => None,
        }));
    }
    Some(out)
}

fn bloom_positions<'a>(
    bytes: &'a [u8],
    num_bits: u64,
    k: u32,
    seed: u64,
) -> impl Iterator<Item = u64> + 'a {
    let h1 = stable_hash(bytes, seed);
    let h2 = stable_hash(bytes, seed ^ 0x9e37_79b9_7f4a_7c15) | 1;
    (0..k).map(move |i| h1.wrapping_add((i as u64).wrapping_mul(h2)) % num_bits)
}

fn stable_hash(bytes: &[u8], seed: u64) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64 ^ seed;
    for b in bytes {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    hash
}

fn scalar_canonical_bytes(value: &ScalarValue) -> Vec<u8> {
    let mut out = Vec::new();
    match value {
        ScalarValue::Null => out.push(0),
        ScalarValue::Boolean(v) => {
            out.push(1);
            out.push(u8::from(*v));
        }
        ScalarValue::Int32(v) => {
            out.push(2);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Int64(v) => {
            out.push(3);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Float32(v) => {
            out.push(4);
            out.extend_from_slice(&crate::float_zero::f32_key_bits(*v).to_le_bytes());
        }
        ScalarValue::Float64(v) => {
            out.push(5);
            out.extend_from_slice(&crate::float_zero::f64_key_bits(*v).to_le_bytes());
        }
        ScalarValue::Utf8(v) => {
            out.push(6);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v.as_bytes());
        }
        ScalarValue::Binary(v) => {
            out.push(7);
            out.extend_from_slice(&(v.len() as u64).to_le_bytes());
            out.extend_from_slice(v);
        }
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        } => {
            out.push(8);
            out.extend_from_slice(&value.to_le_bytes());
            out.push(*precision);
            out.extend_from_slice(&scale.to_le_bytes());
        }
        ScalarValue::Date32(v) => {
            out.push(9);
            out.extend_from_slice(&v.to_le_bytes());
        }
        ScalarValue::Timestamp {
            value,
            unit,
            timezone,
        } => {
            out.push(10);
            out.extend_from_slice(&value.to_le_bytes());
            out.push(match unit {
                crate::types::TimeUnit::Second => 0,
                crate::types::TimeUnit::Millisecond => 1,
                crate::types::TimeUnit::Microsecond => 2,
                crate::types::TimeUnit::Nanosecond => 3,
            });
            match timezone {
                Some(tz) => {
                    out.push(1);
                    out.extend_from_slice(&(tz.len() as u64).to_le_bytes());
                    out.extend_from_slice(tz.as_bytes());
                }
                None => out.push(0),
            }
        }
        ScalarValue::List { values, .. } => {
            out.push(11);
            out.extend_from_slice(&(values.len() as u64).to_le_bytes());
            for v in values {
                out.extend_from_slice(&scalar_canonical_bytes(v));
            }
        }
    }
    out
}

/// Removes duplicate values, keeping each value's first occurrence.
///
/// Uses the same canonical bytes as the bloom filter. This also merges NaNs
/// regardless of sign or payload, which is harmless for a filter domain
/// because NaN never matches a join key.
fn dedupe_in_place(v: &mut Vec<ScalarValue>) {
    let mut seen = std::collections::HashSet::with_capacity(v.len());
    v.retain(|value| seen.insert(scalar_canonical_bytes(value)));
}

/// Returns the smaller of two ScalarValues using `partial_cmp`. Returns
/// `None` if comparison is undefined (e.g. NaN float, type mismatch).
fn scalar_min(a: &ScalarValue, b: &ScalarValue) -> Option<ScalarValue> {
    match scalar_partial_cmp(a, b)? {
        std::cmp::Ordering::Greater => Some(b.clone()),
        _ => Some(a.clone()),
    }
}

/// Returns the larger of two ScalarValues using `partial_cmp`. Returns
/// `None` if comparison is undefined.
fn scalar_max(a: &ScalarValue, b: &ScalarValue) -> Option<ScalarValue> {
    match scalar_partial_cmp(a, b)? {
        std::cmp::Ordering::Less => Some(b.clone()),
        _ => Some(a.clone()),
    }
}

/// Defines a partial ordering across `ScalarValue` variants. Only same-typed
/// pairs are comparable; cross-type comparison returns `None`. NaN floats
/// also return `None`.
fn scalar_partial_cmp(a: &ScalarValue, b: &ScalarValue) -> Option<std::cmp::Ordering> {
    use ScalarValue::*;
    match (a, b) {
        (Boolean(x), Boolean(y)) => Some(x.cmp(y)),
        (Int32(x), Int32(y)) => Some(x.cmp(y)),
        (Int64(x), Int64(y)) => Some(x.cmp(y)),
        (Float32(x), Float32(y)) => x.partial_cmp(y),
        (Float64(x), Float64(y)) => x.partial_cmp(y),
        (Utf8(x), Utf8(y)) => Some(x.cmp(y)),
        (Date32(x), Date32(y)) => Some(x.cmp(y)),
        (
            Decimal128 {
                value: xv,
                precision: xp,
                scale: xs,
            },
            Decimal128 {
                value: yv,
                precision: yp,
                scale: ys,
            },
        ) if xp == yp && xs == ys => Some(xv.cmp(yv)),
        _ => None,
    }
}

/// Computes a Range Domain summarising a Vec<ScalarValue>. Returns `None`
/// if any element comparison yields `None` (e.g. mixed types or NaN).
fn distinct_to_range(values: Vec<ScalarValue>) -> Option<Domain> {
    let mut iter = values.into_iter();
    let first = iter.next()?;
    let mut min = first.clone();
    let mut max = first;
    for v in iter {
        min = scalar_min(&min, &v)?;
        max = scalar_max(&max, &v)?;
    }
    Some(Domain::Range {
        min,
        max,
        nullable: false,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn domain_none_is_empty() {
        let d = Domain::none();
        assert!(d.is_empty());
        assert!(!d.is_all());
    }

    #[test]
    fn domain_all_is_all() {
        let d = Domain::all();
        assert!(d.is_all());
        assert!(!d.is_empty());
    }

    #[test]
    fn union_distinct_distinct_below_cap() {
        let a = Domain::DistinctValues(vec![ScalarValue::Int64(1), ScalarValue::Int64(2)]);
        let b = Domain::DistinctValues(vec![ScalarValue::Int64(2), ScalarValue::Int64(3)]);
        let merged = a.union(b, 10);
        match merged {
            Domain::DistinctValues(mut v) => {
                v.sort_by(|x, y| scalar_partial_cmp(x, y).unwrap());
                assert_eq!(
                    v,
                    vec![
                        ScalarValue::Int64(1),
                        ScalarValue::Int64(2),
                        ScalarValue::Int64(3),
                    ]
                );
            }
            other => panic!("expected DistinctValues, got {other:?}"),
        }
    }

    #[test]
    fn union_distinct_overflow_degrades_to_bloom() {
        std::env::set_var("ARNEB_BLOOM_DF", "1");
        let a = Domain::DistinctValues((0..30i64).map(ScalarValue::Int64).collect());
        let b = Domain::DistinctValues((30..70i64).map(ScalarValue::Int64).collect());
        // cap = 50, union has 70 unique entries → must degrade
        let merged = a.union(b, 50);
        match merged {
            Domain::Bloom(bloom) => {
                for v in 0..70i64 {
                    assert!(bloom.contains(&ScalarValue::Int64(v)));
                }
            }
            other => panic!("expected Bloom, got {other:?}"),
        }
        std::env::remove_var("ARNEB_BLOOM_DF");
    }

    #[test]
    fn bloom_filter_insert_contains_has_no_false_negatives() {
        let mut bloom = BloomFilter::with_fixed_params();
        for v in 0..1000i64 {
            bloom.insert(&ScalarValue::Int64(v));
        }
        for v in 0..1000i64 {
            assert!(bloom.contains(&ScalarValue::Int64(v)));
        }
    }

    #[test]
    fn union_bloom_bloom_bitwise_or_finds_inserted_keys() {
        let mut a = BloomFilter::with_fixed_params();
        let mut b = BloomFilter::with_fixed_params();
        a.insert(&ScalarValue::Int64(11));
        b.insert(&ScalarValue::Int64(22));

        let merged = Domain::Bloom(a).union(Domain::Bloom(b), 10);
        match merged {
            Domain::Bloom(bloom) => {
                assert!(bloom.contains(&ScalarValue::Int64(11)));
                assert!(bloom.contains(&ScalarValue::Int64(22)));
            }
            other => panic!("expected Bloom, got {other:?}"),
        }
    }

    #[test]
    fn union_bloom_distinct_values_inserts_distinct_values() {
        let mut bloom = BloomFilter::with_fixed_params();
        bloom.insert(&ScalarValue::Int64(11));
        let merged = Domain::Bloom(bloom).union(
            Domain::DistinctValues(vec![ScalarValue::Int64(33), ScalarValue::Int64(44)]),
            10,
        );
        match merged {
            Domain::Bloom(bloom) => {
                assert!(bloom.contains(&ScalarValue::Int64(11)));
                assert!(bloom.contains(&ScalarValue::Int64(33)));
                assert!(bloom.contains(&ScalarValue::Int64(44)));
            }
            other => panic!("expected Bloom, got {other:?}"),
        }
    }

    fn dec(value: i128, precision: u8, scale: i8) -> ScalarValue {
        ScalarValue::Decimal128 {
            value,
            precision,
            scale,
        }
    }

    #[test]
    fn keys_are_written_in_the_columns_type_or_left_out() {
        let decimal = |precision, scale| DataType::Decimal128 { precision, scale };
        // 5, 5.50, -7, 120 as DECIMAL(10,2).
        let keys = vec![
            dec(500, 10, 2),
            dec(550, 10, 2),
            dec(-700, 10, 2),
            dec(12000, 10, 2),
        ];
        let convert = |to: &DataType| key_values_for_column(keys.clone(), to);
        assert_eq!(convert(&decimal(10, 2)), Some(keys.clone()));
        assert_eq!(
            convert(&DataType::Int64),
            Some(vec![
                ScalarValue::Int64(5),
                ScalarValue::Int64(-7),
                ScalarValue::Int64(120)
            ])
        );
        assert_eq!(
            convert(&decimal(3, 1)),
            Some(vec![dec(50, 3, 1), dec(55, 3, 1), dec(-70, 3, 1)])
        );
        // A negative scale: hundreds.
        assert_eq!(convert(&decimal(5, -1)), Some(vec![dec(12, 5, -1)]));
        assert_eq!(convert(&DataType::Float64), None);
        assert_eq!(convert(&DataType::Int16), None);

        let big = vec![ScalarValue::Int64(i64::MAX), ScalarValue::Int64(1)];
        assert_eq!(
            key_values_for_column(big.clone(), &DataType::Int32),
            Some(vec![ScalarValue::Int32(1)])
        );
        assert_eq!(
            key_values_for_column(big, &decimal(38, 30)),
            Some(vec![dec(10i128.pow(30), 38, 30)])
        );
        assert_eq!(
            key_values_for_column(vec![dec(0, 38, 38), dec(1, 38, 38)], &decimal(38, 0)),
            Some(vec![dec(0, 38, 0)])
        );
        assert_eq!(
            key_values_for_column(vec![ScalarValue::Utf8("5".into())], &DataType::Int64),
            None
        );
    }

    #[test]
    fn a_domain_of_another_type_only_converts_its_distinct_values() {
        let keys = Domain::DistinctValues(vec![ScalarValue::Int32(5)]);
        assert_eq!(
            keys.clone().for_column(&DataType::Int32, &DataType::Int64),
            Domain::DistinctValues(vec![ScalarValue::Int64(5)])
        );
        assert!(keys.for_column(&DataType::Int32, &DataType::Utf8).is_all());
        let bloom = || Domain::Bloom(BloomFilter::with_fixed_params());
        assert!(bloom()
            .for_column(&DataType::Int32, &DataType::Int64)
            .is_all());
        assert!(!bloom()
            .for_column(&DataType::Int32, &DataType::Int32)
            .is_all());
    }

    #[test]
    fn bloom_finds_decimals_without_building_a_scalar() {
        let mut bloom = BloomFilter::with_fixed_params();
        for v in [-3i128, 0, 99, 10i128.pow(37)] {
            bloom.insert(&dec(v, 38, 10));
            assert!(bloom.contains_decimal128(v, 38, 10));
        }
        assert!(!bloom.contains_decimal128(98, 38, 10));
    }

    #[test]
    fn domain_contains_bloom_positive_and_negative() {
        let mut bloom = BloomFilter::with_fixed_params();
        bloom.insert(&ScalarValue::Int64(123));
        let domain = Domain::Bloom(bloom);
        assert!(domain.contains(&ScalarValue::Int64(123)));
        assert!(!domain.contains(&ScalarValue::Int64(9_876_543_210)));
    }

    #[test]
    fn union_with_all_is_all() {
        let a = Domain::DistinctValues(vec![ScalarValue::Int64(1)]);
        assert!(a.union(Domain::All, 10).is_all());
        let b = Domain::DistinctValues(vec![ScalarValue::Int64(1)]);
        assert!(Domain::All.union(b, 10).is_all());
    }

    #[test]
    fn union_range_range() {
        let a = Domain::Range {
            min: ScalarValue::Int64(5),
            max: ScalarValue::Int64(10),
            nullable: false,
        };
        let b = Domain::Range {
            min: ScalarValue::Int64(7),
            max: ScalarValue::Int64(15),
            nullable: true,
        };
        match a.union(b, 10) {
            Domain::Range { min, max, nullable } => {
                assert_eq!(min, ScalarValue::Int64(5));
                assert_eq!(max, ScalarValue::Int64(15));
                assert!(nullable);
            }
            other => panic!("expected Range, got {other:?}"),
        }
    }

    #[test]
    fn union_nan_degrades_to_all() {
        let a = Domain::Range {
            min: ScalarValue::Float64(0.0),
            max: ScalarValue::Float64(1.0),
            nullable: false,
        };
        let b = Domain::Range {
            min: ScalarValue::Float64(f64::NAN),
            max: ScalarValue::Float64(2.0),
            nullable: false,
        };
        assert!(a.union(b, 10).is_all());
    }

    #[test]
    fn dedupe_basic() {
        let mut v = vec![
            ScalarValue::Int64(1),
            ScalarValue::Int64(2),
            ScalarValue::Int64(1),
            ScalarValue::Int64(3),
            ScalarValue::Int64(2),
        ];
        dedupe_in_place(&mut v);
        v.sort_by(|x, y| scalar_partial_cmp(x, y).unwrap());
        assert_eq!(
            v,
            vec![
                ScalarValue::Int64(1),
                ScalarValue::Int64(2),
                ScalarValue::Int64(3),
            ]
        );
    }

    #[test]
    fn bloom_typed_contains_matches_scalar_contains() {
        let mut bloom = BloomFilter::with_fixed_params();
        for v in [1_i64, 42, -7, i64::MAX] {
            bloom.insert(&ScalarValue::Int64(v));
        }
        for v in [3_i32, -9] {
            bloom.insert(&ScalarValue::Int32(v));
            bloom.insert(&ScalarValue::Date32(v + 100));
        }
        for v in [1_i64, 42, -7, i64::MAX, 2, 43, 0, i64::MIN] {
            assert_eq!(
                bloom.contains_int64(v),
                bloom.contains(&ScalarValue::Int64(v))
            );
        }
        for v in [3_i32, -9, 4, 0, 103, 91] {
            assert_eq!(
                bloom.contains_int32(v),
                bloom.contains(&ScalarValue::Int32(v))
            );
            assert_eq!(
                bloom.contains_date32(v),
                bloom.contains(&ScalarValue::Date32(v))
            );
        }
        assert!(bloom.contains_int64(42));
        assert!(bloom.contains_int32(3));
        assert!(bloom.contains_date32(103));
    }

    #[test]
    fn union_dedupes_large_distinct_sets_in_linear_time() {
        // Two overlapping 300K-value sets: the old pairwise dedupe took
        // minutes here; the canonical-bytes dedupe is linear.
        let a: Vec<ScalarValue> = (0..300_000).map(ScalarValue::Int64).collect();
        let b: Vec<ScalarValue> = (150_000..450_000).map(ScalarValue::Int64).collect();
        let merged = Domain::DistinctValues(a).union(Domain::DistinctValues(b), 1_000_000);
        let Domain::DistinctValues(values) = merged else {
            panic!("expected DistinctValues under the cap");
        };
        assert_eq!(values.len(), 450_000);
        assert_eq!(values[0], ScalarValue::Int64(0));
        assert_eq!(values[449_999], ScalarValue::Int64(449_999));
    }
}
