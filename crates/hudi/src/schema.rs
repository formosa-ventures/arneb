//! The columns of a table, from the Avro schema its commits record.

use std::collections::HashMap;

use serde_json::Value;

use arneb_common::error::ConnectorError;
use arneb_common::types::{ColumnInfo, DataType, TimeUnit};

use crate::config::TableConfig;

/// The columns Hudi adds to every table. They come first, as in Spark and
/// Trino, and are NULL in a file that does not have them.
const META_COLUMNS: [&str; 5] = [
    "_hoodie_commit_time",
    "_hoodie_commit_seqno",
    "_hoodie_record_key",
    "_hoodie_partition_path",
    "_hoodie_file_name",
];

/// Structs in structs deeper than this are not read.
const MAX_DEPTH: usize = 64;

/// A column of the table.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HudiColumn {
    pub info: ColumnInfo,
    /// Its values are only in the paths of partitions: the position in
    /// [`TableConfig::partition_fields`].
    pub in_path: Option<usize>,
}

/// The columns Arneb can read, and the names of the others with their types.
pub(crate) fn columns(
    config: &TableConfig,
    schema: Option<&str>,
) -> Result<(Vec<HudiColumn>, Vec<String>), ConnectorError> {
    let created = config.create_schema.as_deref();
    let schema = schema.or(created).ok_or_else(|| {
        ConnectorError::ReadError("no commit of the Hudi table has its schema".to_string())
    })?;
    let fields = fields(schema)?;
    let mut columns: Vec<HudiColumn> = META_COLUMNS
        .iter()
        .map(|name| column(name, DataType::Utf8, None))
        .collect();
    let mut skipped = Vec::new();
    let in_path = |name: &str| {
        let mut fields = config.partition_fields.iter();
        fields
            .position(|f| f.name == name)
            .filter(|_| config.partition_columns_dropped)
    };
    for (name, data_type) in &fields {
        if META_COLUMNS.contains(&name.as_str()) {
            continue;
        }
        match data_type {
            Ok(data_type) => columns.push(column(name, data_type.clone(), in_path(name))),
            Err(what) => skipped.push(format!("{name} ({what})")),
        }
    }
    if config.partition_columns_dropped {
        // Commits leave them out of the schema too.
        let created = match created {
            Some(created) => self::fields(created)?,
            None => Vec::new(),
        };
        for (i, field) in config.partition_fields.iter().enumerate() {
            if fields.iter().any(|(name, _)| *name == field.name) {
                continue;
            }
            let created = created.iter().find(|(name, _)| *name == field.name);
            let data_type = match created {
                // What is in the path is not a value of the column's type.
                Some((_, Ok(data_type))) if field.plain => data_type.clone(),
                _ => DataType::Utf8,
            };
            columns.push(column(&field.name, data_type, Some(i)));
        }
    }
    Ok((columns, skipped))
}

/// Always nullable: files written before a column was added have NULL there,
/// whatever the schema says.
fn column(name: &str, data_type: DataType, in_path: Option<usize>) -> HudiColumn {
    HudiColumn {
        info: ColumnInfo {
            name: name.to_string(),
            data_type,
            nullable: true,
        },
        in_path,
    }
}

type Field = (String, Result<DataType, String>);

/// The fields of a record schema; those of a type Arneb does not have with
/// its name.
fn fields(schema: &str) -> Result<Vec<Field>, ConnectorError> {
    let invalid =
        |e: String| ConnectorError::ReadError(format!("bad schema of the Hudi table: {e}"));
    let schema: Value = serde_json::from_str(schema).map_err(|e| invalid(e.to_string()))?;
    let mut types = AvroTypes::default();
    let record = schema["fields"]
        .as_array()
        .ok_or_else(|| invalid("it is not a record".to_string()))?;
    let namespace = namespace(&schema, "");
    record
        .iter()
        .map(|field| {
            let name = field["name"].as_str();
            let name = name.ok_or_else(|| invalid("a field has no name".to_string()))?;
            let data_type = types.data_type(&field["type"], &namespace, 0);
            Ok((name.to_string(), data_type))
        })
        .collect()
}

/// The namespace of names inside the named type `schema`.
fn namespace(schema: &Value, outer: &str) -> String {
    let in_name = schema["name"].as_str().and_then(|n| n.rsplit_once('.'));
    let namespace = in_name
        .map(|(namespace, _)| namespace)
        .or_else(|| schema["namespace"].as_str());
    namespace.unwrap_or(outer).to_string()
}

/// Avro types as SQL types. A named type is spelled out once, and after that
/// it is only its name.
#[derive(Default)]
struct AvroTypes {
    named: HashMap<String, Result<DataType, String>>,
}

impl AvroTypes {
    fn data_type(&mut self, schema: &Value, outer: &str, depth: usize) -> Result<DataType, String> {
        if depth > MAX_DEPTH {
            return Err("too deep".to_string());
        }
        let name = match schema {
            Value::String(name) => name.as_str(),
            Value::Array(union) => {
                let mut types = union.iter().filter(|t| *t != "null");
                return match (types.next(), types.next()) {
                    (Some(one), None) => self.data_type(one, outer, depth + 1),
                    _ => Err("union".to_string()),
                };
            }
            Value::Object(object) => match object.get("type") {
                Some(Value::String(name)) => name.as_str(),
                // `{"type": {"type": ...}}`
                Some(inner) if !object.contains_key("logicalType") => {
                    return self.data_type(inner, outer, depth + 1)
                }
                _ => return Err(schema.to_string()),
            },
            _ => return Err(schema.to_string()),
        };
        // What an unknown logical type means is not known, so neither is the
        // value: Hudi has its vectors, blobs and variants this way.
        if let Some(logical) = schema["logicalType"].as_str() {
            let data_type = logical_type(name, logical, schema);
            return self.register(schema, name, outer, data_type.ok_or(logical.to_string()));
        }
        Ok(match name {
            "boolean" => DataType::Boolean,
            "int" => DataType::Int32,
            "long" => DataType::Int64,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "string" => DataType::Utf8,
            "bytes" => DataType::Binary,
            "fixed" => return self.register(schema, name, outer, Ok(DataType::Binary)),
            "enum" => return self.register(schema, name, outer, Ok(DataType::Utf8)),
            "array" => {
                let element = self.data_type(&schema["items"], outer, depth + 1)?;
                DataType::List(Box::new(element))
            }
            "map" => {
                let value = self.data_type(&schema["values"], outer, depth + 1)?;
                DataType::Map(Box::new(DataType::Utf8), Box::new(value))
            }
            "record" => {
                let inner = namespace(schema, outer);
                let fields = schema["fields"].as_array().map(Vec::as_slice);
                let fields = fields.unwrap_or_default().iter().map(|field| {
                    let name = field["name"].as_str().unwrap_or_default().to_string();
                    Ok((name, self.data_type(&field["type"], &inner, depth + 1)?))
                });
                let fields = fields.collect::<Result<_, String>>().map(DataType::Struct);
                return self.register(schema, name, outer, fields);
            }
            name => {
                let full = full_name(name, outer);
                let known = self.named.get(&full).or_else(|| self.named.get(name));
                return known.cloned().unwrap_or_else(|| Err(name.to_string()));
            }
        })
    }

    /// Keeps the type of `schema` for when only its name follows.
    fn register(
        &mut self,
        schema: &Value,
        kind: &str,
        outer: &str,
        data_type: Result<DataType, String>,
    ) -> Result<DataType, String> {
        if ["fixed", "enum", "record"].contains(&kind) {
            if let Some(name) = schema["name"].as_str() {
                let name = full_name(name, &namespace(schema, outer));
                self.named.insert(name, data_type.clone());
            }
        }
        data_type
    }
}

fn full_name(name: &str, namespace: &str) -> String {
    if namespace.is_empty() || name.contains('.') {
        name.to_string()
    } else {
        format!("{namespace}.{name}")
    }
}

fn logical_type(physical: &str, logical: &str, schema: &Value) -> Option<DataType> {
    let timestamp = |unit: TimeUnit, zone: Option<&str>| DataType::Timestamp {
        unit,
        timezone: zone.map(str::to_string),
    };
    let utc = Some("UTC");
    Some(match (physical, logical) {
        ("int", "date") => DataType::Date32,
        ("long", "timestamp-millis") => timestamp(TimeUnit::Millisecond, utc),
        ("long", "timestamp-micros") => timestamp(TimeUnit::Microsecond, utc),
        ("long", "local-timestamp-millis") => timestamp(TimeUnit::Millisecond, None),
        ("long", "local-timestamp-micros") => timestamp(TimeUnit::Microsecond, None),
        ("bytes" | "fixed", "decimal") => {
            let precision = u8::try_from(schema["precision"].as_u64()?).ok()?;
            let scale = i8::try_from(schema["scale"].as_u64().unwrap_or(0)).ok()?;
            if !(1..=38).contains(&precision) {
                return None;
            }
            DataType::Decimal128 { precision, scale }
        }
        ("string", "uuid") => DataType::Utf8,
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn types(fields: &str) -> Vec<String> {
        let schema = format!(
            r#"{{"type": "record", "name": "t", "namespace": "a.b", "fields": [{fields}]}}"#
        );
        let fields = super::fields(&schema).unwrap().into_iter();
        fields
            .map(|(name, t)| match t {
                Ok(t) => format!("{name} {t}"),
                Err(e) => format!("{name} ! {e}"),
            })
            .collect()
    }

    #[test]
    fn named_types_are_found_again() {
        let types = types(
            r#"{"name": "x", "type": ["null", {"type": "record", "name": "s", "fields": [
                 {"name": "d", "type": {"type": "fixed", "name": "f", "namespace": "a.b.s", "size": 4,
                  "logicalType": "decimal", "precision": 9, "scale": 2}}]}]},
               {"name": "y", "type": ["null", "s"]},
               {"name": "z", "type": {"type": "array", "items": "a.b.s.f"}},
               {"name": "u", "type": "nope"}"#,
        );
        assert_eq!(types[0].replacen('x', "y", 1), types[1]);
        assert!(types[1].contains("Decimal"), "{types:?}");
        assert!(types[2].starts_with("z List(Decimal"), "{types:?}");
        assert_eq!(types[3], "u ! nope");
    }

    #[test]
    fn a_type_that_is_not_known_is_left_out() {
        let types = types(
            r#"{"name": "v", "type": {"type": "fixed", "name": "v", "size": 8, "logicalType": "vector"}},
               {"name": "t", "type": {"type": "int", "logicalType": "time-millis"}},
               {"name": "m", "type": {"type": "map", "values": {"type": "array", "items": "v"}}},
               {"name": "u", "type": ["int", "string"]},
               {"name": "r", "type": {"type": "record", "name": "r", "fields": [
                 {"name": "r", "type": ["null", "r"]}]}},
               {"name": "ok", "type": [{"type": "long", "logicalType": "timestamp-micros"}, "null"]}"#,
        );
        for (got, want) in types
            .iter()
            .zip(["v !", "t !", "m !", "u !", "r !", "ok T"])
        {
            assert!(got.starts_with(want), "{types:?}");
        }
    }

    #[test]
    fn dropped_partition_columns_come_back() {
        let config = TableConfig::parse(
            "hoodie.table.version=6\nhoodie.table.partition.fields=p,q,r\n\
             hoodie.table.keygenerator.type=COMPLEX\n\
             hoodie.datasource.write.drop.partition.columns=true\n\
             hoodie.table.create.schema={\"type\":\"record\",\"name\":\"t\",\"fields\":[\
             {\"name\":\"p\",\"type\":\"int\"},{\"name\":\"a\",\"type\":\"int\"}]}",
        )
        .unwrap();
        let commit = r#"{"type":"record","name":"t","fields":[
            {"name":"_hoodie_record_key","type":"string"},
            {"name":"q","type":"long"},{"name":"a","type":"int"}]}"#;
        let (columns, _) = columns(&config, Some(commit)).unwrap();
        let columns: Vec<_> = columns[META_COLUMNS.len()..]
            .iter()
            .map(|c| (c.info.name.as_str(), c.info.data_type.clone(), c.in_path))
            .collect();
        assert_eq!(
            columns,
            [
                ("q", DataType::Int64, Some(1)),
                ("a", DataType::Int32, None),
                ("p", DataType::Int32, Some(0)),
                ("r", DataType::Utf8, Some(2)),
            ]
        );
    }
}
