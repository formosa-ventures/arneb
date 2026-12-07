//! Text of a timestamp cast to VARCHAR, as Trino prints it.

use arrow::array::{Array, ArrayRef, AsArray, GenericStringArray, OffsetSizeTrait};
use arrow::compute::CastOptions;
use arrow::datatypes::DataType;
use arrow::error::ArrowError;
use std::sync::Arc;

/// Casts a timestamp without time zone to VARCHAR the way Trino writes it:
/// a space between the date and the time (`2020-01-01 00:00:02`), not
/// Arrow's ISO `T`. Fractional seconds are printed only when not zero, with
/// the fewest of 3, 6 or 9 digits that hold them (`.500`, `.123456`).
/// Trino follows the type's precision instead, which Arneb does not track
/// (#464). Returns `None` when the source or target is outside this cast.
pub fn cast_timestamp_to_text(
    array: &ArrayRef,
    target: &DataType,
    options: &CastOptions<'_>,
) -> Result<Option<ArrayRef>, ArrowError> {
    if !matches!(array.data_type(), DataType::Timestamp(_, None)) {
        return Ok(None);
    }
    let iso = match target {
        DataType::Utf8 | DataType::LargeUtf8 => {
            arrow::compute::cast_with_options(array, target, options)?
        }
        _ => return Ok(None),
    };
    Ok(Some(match target {
        DataType::Utf8 => with_space(iso.as_string::<i32>()),
        _ => with_space(iso.as_string::<i64>()),
    }))
}

fn with_space<O: OffsetSizeTrait>(iso: &GenericStringArray<O>) -> ArrayRef {
    let out: GenericStringArray<O> = iso
        .iter()
        .map(|text| text.map(|text| text.replacen('T', " ", 1)))
        .collect();
    debug_assert_eq!(out.len(), iso.len());
    Arc::new(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::array::{StringArray, TimestampMicrosecondArray, TimestampSecondArray};

    fn text(array: ArrayRef) -> Vec<Option<String>> {
        let out = cast_timestamp_to_text(&array, &DataType::Utf8, &CastOptions::default())
            .unwrap()
            .unwrap();
        out.as_string::<i32>()
            .iter()
            .map(|s| s.map(str::to_string))
            .collect()
    }

    #[test]
    fn prints_a_space_and_only_the_digits_it_needs() {
        let micros = TimestampMicrosecondArray::from(vec![
            Some(1_577_836_802_000_000),
            Some(1_577_836_802_500_000),
            Some(1_577_836_802_123_456),
            None,
        ]);
        assert_eq!(
            text(Arc::new(micros)),
            vec![
                Some("2020-01-01 00:00:02".to_string()),
                Some("2020-01-01 00:00:02.500".to_string()),
                Some("2020-01-01 00:00:02.123456".to_string()),
                None,
            ]
        );
        let seconds = TimestampSecondArray::from(vec![0]);
        assert_eq!(
            text(Arc::new(seconds)),
            vec![Some("1970-01-01 00:00:00".to_string())]
        );
    }

    #[test]
    fn leaves_other_casts_alone() {
        let zoned: ArrayRef =
            Arc::new(TimestampMicrosecondArray::from(vec![0]).with_timezone("UTC"));
        let options = CastOptions::default();
        assert!(cast_timestamp_to_text(&zoned, &DataType::Utf8, &options)
            .unwrap()
            .is_none());
        let plain: ArrayRef = Arc::new(TimestampMicrosecondArray::from(vec![0]));
        assert!(cast_timestamp_to_text(&plain, &DataType::Int64, &options)
            .unwrap()
            .is_none());
        let strings: ArrayRef = Arc::new(StringArray::from(vec!["x"]));
        assert!(cast_timestamp_to_text(&strings, &DataType::Utf8, &options)
            .unwrap()
            .is_none());
    }
}
