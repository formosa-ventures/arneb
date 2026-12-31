//! Column types: from a sample of documents, or as declared.
//!
//! A field whose values have several types, or a type SQL has none for, is
//! read as JSON: nothing is lost, and the query decides what to make of it.
//! Only numbers combine, where every value is exact in the wider type.

use std::collections::HashSet;

use arneb_common::types::{ColumnInfo, DataType, TimeUnit};
use bson::raw::{RawArray, RawBsonRef, RawDocument};
use bson::spec::ElementType;
use indexmap::IndexMap;
use serde::{Deserialize, Serialize};

use crate::decimal::Decimal;

/// An object with more fields than this in the sample is JSON: its keys are
/// data, not names.
const MAX_ROW_FIELDS: usize = 256;
/// Objects and arrays nested deeper than this are JSON.
const MAX_DEPTH: usize = 16;
/// Digits of a DECIMAL.
const DECIMAL_DIGITS: u8 = 38;

/// What a column holds.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Kind {
    Boolean,
    TinyInt,
    SmallInt,
    Integer,
    BigInt,
    Real,
    Double,
    Decimal {
        precision: u8,
        scale: u8,
    },
    Varchar,
    Varbinary,
    Date,
    Timestamp,
    /// An `ObjectId`, as its 24 hexadecimal digits.
    ObjectId,
    /// Any value, as relaxed extended JSON.
    Json,
    Array(Box<Kind>),
    Row(Vec<Field>),
}

/// A column, or a field of a [`Kind::Row`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Field {
    pub(crate) name: String,
    pub(crate) kind: Kind,
}

impl Field {
    pub(crate) fn info(&self) -> ColumnInfo {
        ColumnInfo {
            name: self.name.clone(),
            data_type: self.kind.data_type(),
            nullable: true,
        }
    }
}

impl Kind {
    pub(crate) fn data_type(&self) -> DataType {
        match self {
            Kind::Boolean => DataType::Boolean,
            Kind::TinyInt => DataType::Int8,
            Kind::SmallInt => DataType::Int16,
            Kind::Integer => DataType::Int32,
            Kind::BigInt => DataType::Int64,
            Kind::Real => DataType::Float32,
            Kind::Double => DataType::Float64,
            Kind::Decimal { precision, scale } => DataType::Decimal128 {
                precision: *precision,
                scale: *scale as i8,
            },
            Kind::Varchar | Kind::ObjectId => DataType::Utf8,
            Kind::Varbinary => DataType::Binary,
            Kind::Date => DataType::Date32,
            Kind::Timestamp => DataType::Timestamp {
                unit: TimeUnit::Microsecond,
                timezone: None,
            },
            Kind::Json => DataType::Json,
            Kind::Array(element) => DataType::List(Box::new(element.data_type())),
            Kind::Row(fields) => DataType::Struct(
                fields
                    .iter()
                    .map(|f| (f.name.clone(), f.kind.data_type()))
                    .collect(),
            ),
        }
    }

    /// The type's name in SQL, for messages.
    pub(crate) fn sql_name(&self) -> String {
        match self {
            Kind::Boolean => "BOOLEAN".into(),
            Kind::TinyInt => "TINYINT".into(),
            Kind::SmallInt => "SMALLINT".into(),
            Kind::Integer => "INTEGER".into(),
            Kind::BigInt => "BIGINT".into(),
            Kind::Real => "REAL".into(),
            Kind::Double => "DOUBLE".into(),
            Kind::Decimal { precision, scale } => format!("DECIMAL({precision},{scale})"),
            Kind::Varchar => "VARCHAR".into(),
            Kind::ObjectId => "ObjectId".into(),
            Kind::Varbinary => "VARBINARY".into(),
            Kind::Date => "DATE".into(),
            Kind::Timestamp => "TIMESTAMP".into(),
            Kind::Json => "JSON".into(),
            Kind::Array(_) => "ARRAY".into(),
            Kind::Row(_) => "ROW".into(),
        }
    }
}

/// What is known of a field's type.
#[derive(Debug, Clone, PartialEq)]
enum Shape {
    /// Only NULLs so far.
    Unknown,
    Boolean,
    /// Whole numbers; whether each is exact as a double.
    Int {
        exact: bool,
    },
    Double,
    /// The digits before and after the point.
    Decimal(u32, u32),
    Varchar,
    Varbinary,
    Timestamp,
    ObjectId,
    Array(Box<Shape>),
    Row(IndexMap<String, Shape>),
    Json,
}

impl Shape {
    fn of(value: RawBsonRef<'_>, depth: usize) -> bson::error::Result<Self> {
        Ok(match value {
            RawBsonRef::Null | RawBsonRef::Undefined => Shape::Unknown,
            RawBsonRef::Boolean(_) => Shape::Boolean,
            RawBsonRef::Int32(_) => Shape::Int { exact: true },
            RawBsonRef::Int64(v) => Shape::Int {
                exact: double_from_int(v).is_some(),
            },
            RawBsonRef::Double(_) => Shape::Double,
            RawBsonRef::Decimal128(v) => match Decimal::from_bson(v).map(Decimal::size) {
                Some((whole, scale)) => Shape::Decimal(whole, scale),
                None => Shape::Json,
            },
            RawBsonRef::String(_) => Shape::Varchar,
            RawBsonRef::Binary(_) => Shape::Varbinary,
            RawBsonRef::DateTime(_) => Shape::Timestamp,
            RawBsonRef::ObjectId(_) => Shape::ObjectId,
            RawBsonRef::Array(_) | RawBsonRef::Document(_) if depth == MAX_DEPTH => Shape::Json,
            RawBsonRef::Array(array) => Shape::of_array(array, depth)?,
            RawBsonRef::Document(document) => {
                let mut fields = IndexMap::new();
                add_fields(&mut fields, document, depth + 1)?;
                Shape::Row(fields).limited()
            }
            _ => Shape::Json,
        })
    }

    fn of_array(array: &RawArray, depth: usize) -> bson::error::Result<Self> {
        let mut element = Shape::Unknown;
        for value in array {
            element = element.merge(Shape::of(value?, depth + 1)?);
        }
        Ok(Shape::Array(Box::new(element)))
    }

    fn merge(self, other: Shape) -> Shape {
        match (self, other) {
            (Shape::Unknown, s) | (s, Shape::Unknown) => s,
            (Shape::Int { exact: a }, Shape::Int { exact: b }) => Shape::Int { exact: a && b },
            (Shape::Int { exact: true }, Shape::Double)
            | (Shape::Double, Shape::Int { exact: true }) => Shape::Double,
            (Shape::Int { .. }, Shape::Decimal(whole, scale))
            | (Shape::Decimal(whole, scale), Shape::Int { .. }) => {
                Shape::Decimal(whole.max(19), scale)
            }
            (Shape::Decimal(w1, s1), Shape::Decimal(w2, s2)) => {
                Shape::Decimal(w1.max(w2), s1.max(s2))
            }
            (Shape::Array(a), Shape::Array(b)) => Shape::Array(Box::new(a.merge(*b))),
            (Shape::Row(mut a), Shape::Row(b)) => {
                for (name, shape) in b {
                    add(&mut a, &name, shape);
                }
                Shape::Row(a).limited()
            }
            (a, b) if a == b => a,
            _ => Shape::Json,
        }
    }

    fn limited(self) -> Shape {
        match self {
            Shape::Row(fields) if fields.len() > MAX_ROW_FIELDS => Shape::Json,
            other => other,
        }
    }

    fn kind(self) -> Kind {
        match self {
            Shape::Boolean => Kind::Boolean,
            Shape::Int { .. } => Kind::BigInt,
            Shape::Double => Kind::Double,
            // With room for more digits before the point than were seen.
            Shape::Decimal(whole, scale) if whole + scale <= DECIMAL_DIGITS.into() => {
                Kind::Decimal {
                    precision: DECIMAL_DIGITS,
                    scale: scale as u8,
                }
            }
            Shape::Varchar => Kind::Varchar,
            Shape::Varbinary => Kind::Varbinary,
            Shape::Timestamp => Kind::Timestamp,
            Shape::ObjectId => Kind::ObjectId,
            Shape::Array(element) => Kind::Array(Box::new(element.kind())),
            Shape::Row(fields) if !fields.is_empty() => Kind::Row(kinds(fields)),
            // JSON holds whatever a field without values turns out to have.
            Shape::Unknown | Shape::Decimal(..) | Shape::Row(_) | Shape::Json => Kind::Json,
        }
    }
}

fn add(fields: &mut IndexMap<String, Shape>, name: &str, shape: Shape) {
    match fields.get_mut(name) {
        Some(known) => *known = std::mem::replace(known, Shape::Unknown).merge(shape),
        None => {
            fields.insert(name.to_string(), shape);
        }
    }
}

fn add_fields(
    fields: &mut IndexMap<String, Shape>,
    document: &RawDocument,
    depth: usize,
) -> bson::error::Result<()> {
    for element in document {
        let (name, value) = element?;
        add(fields, name.as_str(), Shape::of(value, depth)?);
    }
    Ok(())
}

fn kinds(fields: IndexMap<String, Shape>) -> Vec<Field> {
    fields
        .into_iter()
        .map(|(name, shape)| Field {
            name,
            kind: shape.kind(),
        })
        .collect()
}

/// Collects the columns of a collection from some of its documents.
#[derive(Debug, Default)]
pub(crate) struct Sample {
    fields: IndexMap<String, Shape>,
}

impl Sample {
    pub(crate) fn add(&mut self, document: &RawDocument) -> bson::error::Result<()> {
        add_fields(&mut self.fields, document, 0)
    }

    /// The columns, in the order in which the fields were first seen.
    pub(crate) fn columns(self) -> Vec<Field> {
        kinds(self.fields)
    }
}

/// `v` as a double, if that is the same number.
pub(crate) fn double_from_int(v: i64) -> Option<f64> {
    let double = v as f64;
    // Up to 2^63 itself, which `as i64` would turn into the largest i64.
    (double as i128 == i128::from(v)).then_some(double)
}

/// The name of a BSON type, as `$type` takes it.
pub(crate) fn type_name(element_type: ElementType) -> &'static str {
    match element_type {
        ElementType::Double => "double",
        ElementType::String => "string",
        ElementType::EmbeddedDocument => "object",
        ElementType::Array => "array",
        ElementType::Binary => "binData",
        ElementType::Undefined => "undefined",
        ElementType::ObjectId => "objectId",
        ElementType::Boolean => "bool",
        ElementType::DateTime => "date",
        ElementType::Null => "null",
        ElementType::RegularExpression => "regex",
        ElementType::DbPointer => "dbPointer",
        ElementType::JavaScriptCode => "javascript",
        ElementType::Symbol => "symbol",
        ElementType::JavaScriptCodeWithScope => "javascriptWithScope",
        ElementType::Int32 => "int",
        ElementType::Timestamp => "timestamp",
        ElementType::Int64 => "long",
        ElementType::Decimal128 => "decimal",
        ElementType::MaxKey => "maxKey",
        ElementType::MinKey => "minKey",
    }
}

/// A document of the collection `_schema`, where Trino keeps what it knows
/// of the collections in a database.
#[derive(Debug, Deserialize)]
pub(crate) struct Declared {
    fields: Vec<DeclaredField>,
}

#[derive(Debug, Deserialize)]
struct DeclaredField {
    name: String,
    #[serde(rename = "type")]
    sql_type: String,
    #[serde(default)]
    hidden: bool,
}

impl Declared {
    /// The declared columns. Hidden ones are left out, but not `_id`: Trino
    /// writes it as hidden and still lets queries name it.
    pub(crate) fn columns(self) -> Result<Vec<Field>, String> {
        let mut names = HashSet::new();
        if let Some(twice) = self.fields.iter().find(|f| !names.insert(&f.name)) {
            return Err(format!("_schema declares field '{}' twice", twice.name));
        }
        self.fields
            .into_iter()
            .filter(|f| !f.hidden || f.name == "_id")
            .map(|f| {
                let kind = parse_type(&f.sql_type).ok_or_else(|| {
                    format!(
                        "field '{}' is declared as '{}' in _schema, a type Arneb does not read \
                         from MongoDB",
                        f.name, f.sql_type
                    )
                })?;
                Ok(Field { name: f.name, kind })
            })
            .collect()
    }
}

/// A type as Trino writes it, such as `row("a" bigint, tags array(varchar))`.
fn parse_type(text: &str) -> Option<Kind> {
    let mut parser = Parser { rest: text };
    let kind = parser.kind(0)?;
    parser.rest.trim().is_empty().then_some(kind)
}

struct Parser<'a> {
    rest: &'a str,
}

impl Parser<'_> {
    fn eat(&mut self, token: char) -> bool {
        self.rest = self.rest.trim_start();
        match self.rest.strip_prefix(token) {
            Some(rest) => {
                self.rest = rest;
                true
            }
            None => false,
        }
    }

    /// A name, in double quotes or not.
    fn word(&mut self) -> Option<String> {
        if self.eat('"') {
            let mut word = String::new();
            loop {
                let (part, rest) = self.rest.split_once('"')?;
                word += part;
                self.rest = rest;
                match rest.strip_prefix('"') {
                    // A doubled quote stands for one.
                    Some(rest) => {
                        word.push('"');
                        self.rest = rest;
                    }
                    None => return Some(word),
                }
            }
        }
        let end = self
            .rest
            .find(|c: char| !c.is_alphanumeric() && c != '_' && c != '$')
            .unwrap_or(self.rest.len());
        let (word, rest) = self.rest.split_at(end);
        self.rest = rest;
        (!word.is_empty()).then(|| word.to_string())
    }

    fn number(&mut self) -> Option<u8> {
        self.rest = self.rest.trim_start();
        self.word()?.parse().ok()
    }

    /// `(n)`, which changes nothing about the values read.
    fn length(&mut self) -> Option<()> {
        if self.eat('(') {
            self.rest = self.rest.trim_start();
            self.word()?.parse::<u32>().ok()?;
            return self.eat(')').then_some(());
        }
        Some(())
    }

    fn kind(&mut self, depth: usize) -> Option<Kind> {
        if depth > MAX_DEPTH {
            return None;
        }
        self.rest = self.rest.trim_start();
        Some(match self.word()?.to_ascii_lowercase().as_str() {
            "boolean" => Kind::Boolean,
            "tinyint" => Kind::TinyInt,
            "smallint" => Kind::SmallInt,
            "integer" | "int" => Kind::Integer,
            "bigint" => Kind::BigInt,
            "real" => Kind::Real,
            "double" => Kind::Double,
            "decimal" => {
                if !self.eat('(') {
                    return None;
                }
                let precision = self.number()?;
                let scale = if self.eat(',') { self.number()? } else { 0 };
                let valid = self.eat(')') && (1..=38).contains(&precision) && scale <= precision;
                if !valid {
                    return None;
                }
                Kind::Decimal { precision, scale }
            }
            "varchar" => {
                self.length()?;
                Kind::Varchar
            }
            "varbinary" => Kind::Varbinary,
            "date" => Kind::Date,
            "timestamp" => {
                self.length()?;
                Kind::Timestamp
            }
            "objectid" => Kind::ObjectId,
            "json" => Kind::Json,
            "array" => {
                if !self.eat('(') {
                    return None;
                }
                let element = self.kind(depth + 1)?;
                self.eat(')').then(|| Kind::Array(Box::new(element)))?
            }
            "row" => {
                if !self.eat('(') {
                    return None;
                }
                let mut fields = Vec::new();
                loop {
                    self.rest = self.rest.trim_start();
                    let name = self.word()?;
                    let kind = self.kind(depth + 1)?;
                    fields.push(Field { name, kind });
                    if !self.eat(',') {
                        break;
                    }
                }
                self.eat(')').then_some(Kind::Row(fields))?
            }
            _ => return None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bson::{rawdoc, Bson, RawDocumentBuf};

    fn sampled(documents: &[RawDocumentBuf]) -> Vec<(String, Kind)> {
        let mut sample = Sample::default();
        for document in documents {
            sample.add(document).unwrap();
        }
        sample
            .columns()
            .into_iter()
            .map(|f| (f.name, f.kind))
            .collect()
    }

    fn kind_of(values: &[Bson]) -> Kind {
        let documents: Vec<RawDocumentBuf> = values
            .iter()
            .map(|v| RawDocumentBuf::try_from(bson::doc! {"v": v.clone()}).unwrap())
            .collect();
        sampled(&documents).remove(0).1
    }

    fn decimal(text: &str) -> Bson {
        Bson::Decimal128(text.parse().unwrap())
    }

    #[test]
    fn numbers_combine_only_where_every_value_stays_exact() {
        let big = Bson::Int64((1 << 53) + 1);
        assert_eq!(kind_of(&[1i32.into(), 2i64.into()]), Kind::BigInt);
        assert_eq!(
            kind_of(&[1i32.into(), Bson::Null, 2.5.into()]),
            Kind::Double
        );
        assert_eq!(kind_of(&[2.5.into(), big.clone()]), Kind::Json);
        assert_eq!(kind_of(&[big.clone(), 2.5.into()]), Kind::Json);
        let with_scale = |scale| Kind::Decimal {
            precision: 38,
            scale,
        };
        assert_eq!(kind_of(&[decimal("1.5"), decimal("2.25")]), with_scale(2));
        assert_eq!(kind_of(&[big, decimal("2.25")]), with_scale(2));
        assert_eq!(kind_of(&[2.5.into(), decimal("2.25")]), Kind::Json);
        assert_eq!(kind_of(&[decimal("1E-30"), decimal("1E+20")]), Kind::Json);
        assert_eq!(kind_of(&[decimal("NaN")]), Kind::Json);
    }

    #[test]
    fn other_mixtures_and_unknown_types_are_json() {
        assert_eq!(kind_of(&[1i32.into(), "a".into()]), Kind::Json);
        assert_eq!(kind_of(&["a".into(), Bson::Null]), Kind::Varchar);
        assert_eq!(kind_of(&[Bson::Null]), Kind::Json);
        assert_eq!(kind_of(&[Bson::MaxKey]), Kind::Json);
        assert_eq!(kind_of(&[bson::doc! {}.into()]), Kind::Json);
        let id = bson::oid::ObjectId::new();
        assert_eq!(kind_of(&[id.into(), "a".into()]), Kind::Json);
        assert_eq!(kind_of(&[bson::doc! {"a": 1}.into(), 1.into()]), Kind::Json);
    }

    #[test]
    fn fields_of_all_documents_are_collected() {
        let columns = sampled(&[
            rawdoc! {"_id": 1, "a": {"x": 1}, "tags": []},
            rawdoc! {"_id": 2, "b": true, "a": {"y": "s", "x": 0.5}, "tags": ["t", null]},
        ]);
        let field = |name: &str, kind| Field {
            name: name.into(),
            kind,
        };
        assert_eq!(
            columns,
            [
                ("_id".into(), Kind::BigInt),
                (
                    "a".into(),
                    Kind::Row(vec![field("x", Kind::Double), field("y", Kind::Varchar)])
                ),
                ("tags".into(), Kind::Array(Box::new(Kind::Varchar))),
                ("b".into(), Kind::Boolean),
            ]
        );
    }

    #[test]
    fn objects_with_data_as_keys_and_deep_ones_are_json() {
        let documents: Vec<RawDocumentBuf> = (0..=MAX_ROW_FIELDS)
            .map(|i| {
                let user = format!("user{i}");
                RawDocumentBuf::try_from(bson::doc! {"votes": {user: 1}}).unwrap()
            })
            .collect();
        assert_eq!(sampled(&documents)[0].1, Kind::Json);
        assert!(matches!(
            sampled(&documents[..MAX_ROW_FIELDS])[0].1,
            Kind::Row(_)
        ));

        let mut deep = Bson::Int32(1);
        for _ in 0..90 {
            deep = Bson::Array(vec![deep]);
        }
        let mut kind = kind_of(&[deep]);
        let mut levels = 0;
        while let Kind::Array(element) = kind {
            kind = *element;
            levels += 1;
        }
        assert_eq!((kind, levels), (Kind::Json, MAX_DEPTH));
    }

    #[test]
    fn largest_integers_are_not_exact_doubles() {
        assert_eq!(double_from_int(i64::MAX), None);
        assert_eq!(double_from_int(i64::MIN), Some(i64::MIN as f64));
        assert_eq!(double_from_int(1 << 60), Some((1u64 << 60) as f64));
    }

    #[test]
    fn trino_types() {
        let row = |fields: &[(&str, Kind)]| {
            Kind::Row(
                fields
                    .iter()
                    .map(|(name, kind)| Field {
                        name: name.to_string(),
                        kind: kind.clone(),
                    })
                    .collect(),
            )
        };
        for (text, wanted) in [
            ("bigint", Kind::BigInt),
            ("ObjectId", Kind::ObjectId),
            ("varchar(20)", Kind::Varchar),
            ("timestamp(3)", Kind::Timestamp),
            (
                "decimal(10, 2)",
                Kind::Decimal {
                    precision: 10,
                    scale: 2,
                },
            ),
            (
                "array(row(\"a b\" double,c array(json)))",
                Kind::Array(Box::new(row(&[
                    ("a b", Kind::Double),
                    ("c", Kind::Array(Box::new(Kind::Json))),
                ]))),
            ),
            (
                "row(\"say \"\"hi\"\"\" boolean)",
                row(&[("say \"hi\"", Kind::Boolean)]),
            ),
        ] {
            assert_eq!(parse_type(text), Some(wanted), "{text}");
        }
        for text in [
            "",
            "char(3)",
            "map(varchar, bigint)",
            "bigint x",
            "decimal(39,0)",
            "decimal(3,4)",
            "array(bigint",
            "row()",
            "row(bigint)",
            "timestamp(3) with time zone",
            "varchar(",
        ] {
            assert_eq!(parse_type(text), None, "{text}");
        }
    }

    #[test]
    fn declared_columns() {
        let declared = |fields: Vec<Bson>| -> Declared {
            bson::deserialize_from_document(bson::doc! {"table": "t", "fields": fields}).unwrap()
        };
        let columns = declared(vec![
            bson::doc! {"name": "_id", "type": "ObjectId", "hidden": true}.into(),
            bson::doc! {"name": "secret", "type": "varchar", "hidden": true}.into(),
            bson::doc! {"name": "n", "type": "bigint", "hidden": false}.into(),
        ])
        .columns()
        .unwrap();
        let names: Vec<&str> = columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, ["_id", "n"]);
        let e = declared(vec![bson::doc! {"name": "n", "type": "ipaddress"}.into()])
            .columns()
            .unwrap_err();
        assert!(e.contains("'n'") && e.contains("ipaddress"), "{e}");
    }
}
