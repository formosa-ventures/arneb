//! Default values of columns (format v3): what a row has for a field that
//! was added after its data file was written.

use std::sync::Arc;

use arrow::array::{new_null_array, ArrayRef, BinaryArray, StringArray, StructArray};
use arrow::compute::{cast_with_options, CastOptions};
use arrow::datatypes::DataType as ArrowDataType;
use serde_json::Value;

use crate::metadata::{IcebergField, IcebergType};

/// One row with the field's `initial-default`, in the type Arneb reads the
/// field as; `None` if that is NULL.
pub(crate) fn initial_default(field: &IcebergField) -> Result<Option<ArrayRef>, String> {
    let Some(value) = &field.initial_default else {
        return Ok(None);
    };
    let array = one_row(value, &field.field_type).map_err(|e| {
        format!(
            "cannot read the default value {value} of field '{}': {e}",
            field.name
        )
    })?;
    Ok(Some(array))
}

/// The field with this ID among the parts of a nested type, at any level.
pub(crate) fn find_part(field_type: &IcebergType, id: i32) -> Option<&IcebergField> {
    match field_type {
        IcebergType::Struct(fields) => fields.iter().find_map(|f| {
            (f.id == id)
                .then_some(f)
                .or_else(|| find_part(&f.field_type, id))
        }),
        IcebergType::List(element) => find_part(element, id),
        IcebergType::Map(key, value) => find_part(key, id).or_else(|| find_part(value, id)),
        _ => None,
    }
}

/// `value`, in the specification's JSON single-value serialization.
fn one_row(value: &Value, field_type: &IcebergType) -> Result<ArrayRef, String> {
    let data_type: ArrowDataType = field_type
        .to_arneb()
        .ok_or_else(|| format!("unsupported type {field_type:?}"))?
        .into();
    let text = match (field_type, value) {
        (_, Value::Null) => return Ok(new_null_array(&data_type, 1)),
        (IcebergType::Struct(parts), Value::Object(values)) => {
            let ArrowDataType::Struct(fields) = &data_type else {
                return Err("not a struct".to_string());
            };
            // Parts it leaves out, usually all, have their own defaults.
            let columns = parts.iter().map(|part| {
                let given = values.get(&part.id.to_string());
                let value = given.or(part.initial_default.as_ref());
                one_row(value.unwrap_or(&Value::Null), &part.field_type)
            });
            let columns = columns.collect::<Result<_, _>>()?;
            let row = StructArray::try_new_with_length(fields.clone(), columns, None, 1);
            return Ok(Arc::new(row.map_err(|e| e.to_string())?));
        }
        (t, _) if t.is_nested() => return Err("not supported for this type".to_string()),
        (IcebergType::Uuid, Value::String(s)) => {
            let uuid = uuid::Uuid::parse_str(s).map_err(|e| e.to_string())?;
            return Ok(Arc::new(BinaryArray::from(vec![&uuid.as_bytes()[..]])));
        }
        (IcebergType::Binary | IcebergType::Fixed(_), Value::String(s)) => {
            let bytes = unhex(s).ok_or("not hexadecimal")?;
            return Ok(Arc::new(BinaryArray::from(vec![&bytes[..]])));
        }
        (_, Value::String(s)) => s.clone(),
        (_, Value::Bool(_) | Value::Number(_)) => value.to_string(),
        _ => return Err("not a value of this type".to_string()),
    };
    let strict = CastOptions {
        safe: false,
        ..Default::default()
    };
    cast_with_options(&StringArray::from(vec![text]), &data_type, &strict)
        .map_err(|e| e.to_string())
}

fn unhex(s: &str) -> Option<Vec<u8>> {
    let digits: Option<Vec<u8>> = s.chars().map(|c| c.to_digit(16).map(|d| d as u8)).collect();
    let digits = digits.filter(|d| d.len() % 2 == 0)?;
    Some(digits.chunks(2).map(|d| d[0] << 4 | d[1]).collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use arrow::util::display::array_value_to_string;
    use serde_json::json;

    fn default(field_type: Value, value: Value) -> Result<String, String> {
        let field: IcebergField = serde_json::from_value(json!({
            "id": 1, "name": "c", "required": true, "type": field_type, "initial-default": value
        }))
        .unwrap();
        let Some(array) = initial_default(&field)? else {
            return Ok("none".to_string());
        };
        let wanted: ArrowDataType = field.field_type.to_arneb().unwrap().into();
        assert_eq!((array.data_type(), array.len()), (&wanted, 1));
        Ok(array_value_to_string(&array, 0).unwrap())
    }

    #[test]
    fn defaults_of_every_type_are_read() {
        let part = |id: i32, value: Value| json!({"id": id, "name": format!("f{id}"), "type": "int", "initial-default": value});
        let parts = json!({"type": "struct", "fields": [part(2, json!(5)), part(3, json!(null))]});
        for (field_type, value, expected) in [
            (json!("boolean"), json!(true), "true"),
            (json!("int"), json!(-7), "-7"),
            (json!("long"), json!(i64::MAX), "9223372036854775807"),
            (json!("float"), json!(1.1), "1.1"),
            (json!("double"), json!(1e300), "1e300"),
            (json!("decimal(9, 2)"), json!("-14.20"), "-14.20"),
            (
                json!("decimal(38, 0)"),
                json!("2E+20"),
                "200000000000000000000",
            ),
            (json!("date"), json!("2017-11-16"), "2017-11-16"),
            (
                json!("timestamp"),
                json!("2017-11-16T22:31:08.123456"),
                "2017-11-16T22:31:08.123456",
            ),
            (
                json!("timestamptz_ns"),
                json!("2017-11-16T22:31:08.123456789+00:00"),
                "2017-11-16T22:31:08.123456789Z",
            ),
            (json!("string"), json!("a \"b\""), "a \"b\""),
            (json!("binary"), json!("00fF"), "00ff"),
            (json!("fixed[2]"), json!("000a"), "000a"),
            (
                json!("uuid"),
                json!("f79c3e09-677c-4bbd-a479-3f349cb785e7"),
                "f79c3e09677c4bbda4793f349cb785e7",
            ),
            (parts.clone(), json!({}), "{f2: 5, f3: }"),
            (parts, json!({"3": 1}), "{f2: 5, f3: 1}"),
            (json!("int"), json!(null), "none"),
        ] {
            assert_eq!(default(field_type, value).unwrap(), expected);
        }
    }

    #[test]
    fn a_default_that_does_not_fit_is_an_error() {
        let list = json!({"type": "list", "element-id": 2, "element": "int"});
        for (field_type, value) in [
            (json!("int"), json!(3_000_000_000_i64)),
            (json!("int"), json!("x")),
            (json!("int"), json!([1])),
            (json!("binary"), json!("abc")),
            (json!("binary"), json!("é")),
            (list, json!([1])),
        ] {
            let error = default(field_type, value).unwrap_err();
            assert!(error.contains("field 'c'"), "{error}");
        }
    }
}
