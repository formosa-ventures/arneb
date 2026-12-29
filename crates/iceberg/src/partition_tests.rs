use super::*;
use arrow::array::{
    BooleanArray, Date32Array, Decimal128Array, FixedSizeBinaryArray, Float64Array, Int64Array,
    TimestampMicrosecondArray,
};

fn apply(transform: &str, column: impl Array + 'static) -> Vec<PartitionValue> {
    let column: ArrayRef = Arc::new(column);
    let out = Transform::parse(transform).unwrap().apply(&column).unwrap();
    (0..out.len()).map(|i| value_at(&out, i).unwrap()).collect()
}

fn integers(values: &[i64]) -> Vec<PartitionValue> {
    values.iter().map(|v| PartitionValue::Integer(*v)).collect()
}

/// The hashes in the specification's appendix B, by a modulus that keeps
/// all of a positive one.
#[test]
fn buckets_follow_the_specification() {
    const N: &str = "bucket[2147483647]";
    let hash = |signed: i32| i64::from(signed & 0x7FFF_FFFF) % 2_147_483_647;
    let one = |signed: i32| integers(&[hash(signed)]);
    assert_eq!(apply(N, Int32Array::from(vec![34])), one(2_017_239_379));
    assert_eq!(apply(N, Int64Array::from(vec![34])), one(2_017_239_379));
    let decimal = Decimal128Array::from(vec![1420])
        .with_precision_and_scale(9, 2)
        .unwrap();
    assert_eq!(apply(N, decimal), one(-500_754_589));
    let day = Date32Array::from(vec![17_486]);
    assert_eq!(apply(N, day), one(-653_330_422));
    let time = TimestampMicrosecondArray::from(vec![1_510_871_468_000_000]);
    assert_eq!(apply(N, time), one(-2_047_944_441));
    assert_eq!(
        apply(N, StringArray::from(vec!["iceberg"])),
        one(1_210_000_089)
    );
    let uuid = uuid::Uuid::parse_str("f79c3e09-677c-4bbd-a479-3f349cb785e7").unwrap();
    let uuid = FixedSizeBinaryArray::try_from_iter([uuid.as_bytes()].into_iter()).unwrap();
    assert_eq!(apply(N, uuid), one(1_488_055_340));
    let binary = BinaryArray::from(vec![[0u8, 1, 2, 3].as_slice()]);
    assert_eq!(apply(N, binary), one(-188_683_207));
}

#[test]
fn truncation_rounds_down() {
    let ints = Int32Array::from(vec![1, -1, 10, i32::MIN]);
    let wrapped = i64::from(i32::MIN.wrapping_sub(2));
    assert_eq!(
        apply("truncate[10]", ints),
        integers(&[0, -10, 10, wrapped])
    );
    let decimal = Decimal128Array::from(vec![1065, -1])
        .with_precision_and_scale(4, 2)
        .unwrap();
    let bytes = |v: i16| PartitionValue::Bytes(minimal_twos_complement(&v.to_be_bytes()).to_vec());
    assert_eq!(apply("truncate[50]", decimal), [bytes(1050), bytes(-50)]);
    let strings = StringArray::from(vec!["iceberg", "\u{6f22}\u{5b57}\u{1F600}\u{1F600}", "a"]);
    let expected = ["ice", "\u{6f22}\u{5b57}\u{1F600}", "a"];
    let expected = expected.map(|s| PartitionValue::String(s.into()));
    assert_eq!(apply("truncate[3]", strings), expected);
    let binary = BinaryArray::from(vec![[1u8, 2, 3].as_slice()]);
    assert_eq!(
        apply("truncate[2]", binary),
        [PartitionValue::Bytes(vec![1, 2])]
    );
}

#[test]
fn periods_are_counted_from_1970() {
    let days = || Date32Array::from(vec![Some(0), Some(-1), Some(17_501), None]);
    let with_null = |values: &[i64]| {
        let mut out = integers(values);
        out.push(PartitionValue::Null);
        out
    };
    assert_eq!(apply("year", days()), with_null(&[0, -1, 47]));
    assert_eq!(apply("month", days()), with_null(&[0, -1, 575]));
    assert_eq!(apply("day", days()), with_null(&[0, -1, 17_501]));
    let times = || TimestampMicrosecondArray::from(vec![0, -1, HOUR_MICROS * 25]);
    assert_eq!(apply("year", times()), integers(&[0, -1, 0]));
    assert_eq!(apply("month", times()), integers(&[0, -1, 0]));
    assert_eq!(apply("day", times()), integers(&[0, -1, 1]));
    assert_eq!(apply("hour", times()), integers(&[0, -1, 25]));

    // The calendar, against another implementation of it.
    use arrow::compute::{date_part, DatePart};
    let days = Date32Array::from_iter_values((-800_000..800_000).step_by(7));
    let parts = |part| date_part(&days, part).unwrap();
    let (years, months) = (parts(DatePart::Year), parts(DatePart::Month));
    let (years, months) = (
        years.as_primitive::<Int32Type>(),
        months.as_primitive::<Int32Type>(),
    );
    for (i, day) in days.values().iter().enumerate() {
        let expected = (years.value(i).into(), months.value(i).into());
        assert_eq!(year_and_month((*day).into()), expected, "{day}");
    }

    // An hour that does not fit is not another one.
    let far: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![i64::MAX]));
    assert!(Transform::Hour.apply(&far).is_err());
}

fn columns() -> Vec<IcebergField> {
    let of = |id: i32, field_type: &str| json!({"id": id, "name": format!("c{id}"), "required": false, "type": field_type});
    let columns = json!([
        of(1, "long"),
        of(2, "string"),
        of(3, "uuid"),
        of(4, "double")
    ]);
    serde_json::from_value(columns).unwrap()
}

fn spec(fields: &[(i32, &str)]) -> Result<Partitioning, String> {
    let fields: Vec<Value> = fields
        .iter()
        .map(|(source, transform)| {
            json!({"source-id": source, "field-id": 1000, "name": "p", "transform": transform})
        })
        .collect();
    Partitioning::new(&json!({"spec-id": 0, "fields": fields}), &columns())
}

#[test]
fn specs_that_cannot_be_written_with_are_refused() {
    for (source, transform, reason) in [
        (1, "zorder", "not supported"),
        (1, "bucket[0]", "not supported"),
        (1, "bucket[-1]", "not supported"),
        (1, "day", "Long"),
        (2, "hour", "String"),
        (3, "identity", "Uuid"),
        (4, "bucket[4]", "Double"),
        (9, "identity", "does not have"),
    ] {
        let e = spec(&[(source, transform)]).unwrap_err();
        assert!(e.contains(reason), "{transform}: {e}");
    }
    let several = json!({"fields": [
        {"source-ids": [1, 2], "field-id": 1000, "name": "p", "transform": "bucket[4]"}
    ]});
    assert!(Partitioning::new(&several, &columns()).is_err());
    for fine in [(3, "bucket[4]"), (4, "identity"), (9, "void")] {
        spec(&[fine]).unwrap();
    }
}

#[test]
fn a_batch_is_split_in_order() {
    let batch = RecordBatch::try_from_iter_with_nullable([
        (
            "a",
            Arc::new(Int64Array::from(vec![
                Some(1),
                None,
                Some(2),
                Some(1),
                None,
            ])) as ArrayRef,
            true,
        ),
        (
            "b",
            Arc::new(StringArray::from(vec!["x", "x", "x", "x", "y"])) as ArrayRef,
            true,
        ),
    ])
    .unwrap();
    let string = |s: &str| PartitionValue::String(s.into());
    let (one, two, null) = (
        PartitionValue::Integer(1),
        PartitionValue::Integer(2),
        PartitionValue::Null,
    );
    let parts = spec(&[(1, "identity"), (2, "void"), (2, "identity")])
        .unwrap()
        .split(batch.clone())
        .unwrap();
    let keys: Vec<_> = parts.iter().map(|(key, _)| key.clone()).collect();
    assert_eq!(
        keys,
        [
            [one, null.clone(), string("x")],
            [null.clone(), null.clone(), string("x")],
            [two, null.clone(), string("x")],
            [null.clone(), null.clone(), string("y")],
        ]
    );
    assert_eq!(parts[0].1.num_rows(), 2);

    let parts = spec(&[]).unwrap().split(batch).unwrap();
    assert_eq!(
        (parts.len(), parts[0].0.len(), parts[0].1.num_rows()),
        (1, 0, 5)
    );
}

/// Zeros of both signs are two partitions, all NaNs are one.
#[test]
fn floats_keep_their_sign() {
    let values = Float64Array::from(vec![0.0, -0.0, f64::NAN, -f64::NAN]);
    let found = apply("identity", values);
    assert_ne!(found[0], found[1]);
    assert_eq!(found[2], found[3]);
    assert_eq!(
        apply("identity", BooleanArray::from(vec![true])),
        integers(&[1])
    );
}

#[test]
fn names_are_escaped_as_java_does() {
    for (name, expected) in [
        ("ts_day", "ts_day"),
        ("9lives", "_9lives"),
        ("a b", "a_x20b"),
        ("\u{6f22}", "_x6F22"),
        ("\u{1F600}", "_xD83D_xDE00"),
    ] {
        assert_eq!(avro_name(name), expected);
    }
}
