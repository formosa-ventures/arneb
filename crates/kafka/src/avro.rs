//! Avro: from a schema to columns, and from bytes to values.
//!
//! A message is read with the schema it was written with. Which of its
//! fields go where, and how, is worked out once for each such schema
//! ([`Plan::new`]) and then followed for every message.

use std::borrow::Cow;
use std::collections::HashMap;
use std::sync::Arc;

use arneb_common::types::{DataType, TimeUnit};
use serde_json::Value as Json;

use crate::value::Value;

/// The largest schema read, counting a type again wherever it is used: types
/// that use each other twice grow without limit.
const MAX_NODES: usize = 20_000;
/// The deepest nesting of types that have a column.
const MAX_DEPTH: usize = 100;
/// Most items without any bytes that one array may have, and most steps
/// without any when passing over a value.
const MAX_EMPTY_ITEMS: u64 = 1 << 20;

/// A type in a schema. Named types are in [`Schema::names`].
#[derive(Debug, Clone, PartialEq)]
enum Type {
    Null,
    Boolean,
    Int,
    Long,
    Float,
    Double,
    Bytes,
    String,
    Array(Box<Type>),
    Map(Box<Type>),
    Union(Vec<Type>),
    Named(String),
    Logical(Logical, Box<Type>),
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Logical {
    Decimal { precision: u8, scale: i8 },
    Uuid,
    Date,
    Time(TimeUnit),
    Timestamp { unit: TimeUnit, instant: bool },
}

#[derive(Debug, PartialEq)]
enum Named {
    Record {
        aliases: Vec<String>,
        fields: Vec<Field>,
    },
    Enum(Vec<Arc<str>>),
    Fixed(usize),
}

#[derive(Debug, PartialEq)]
struct Field {
    name: String,
    aliases: Vec<String>,
    default: Option<Json>,
    data_type: Type,
}

/// A parsed schema.
#[derive(Debug)]
pub(crate) struct Schema {
    names: HashMap<String, Named>,
    root: Type,
}

impl Schema {
    /// `references` are the schemas that `schema` uses types of, each after
    /// those that it uses itself.
    pub(crate) fn parse(schema: &str, references: &[String]) -> Result<Self, String> {
        let mut names = HashMap::new();
        let mut parse = |text: &str| {
            let json: Json = serde_json::from_str(text).map_err(|e| format!("Avro schema: {e}"))?;
            parse_type(&json, "", &mut names).map_err(|e| format!("Avro schema: {e}"))
        };
        for reference in references {
            parse(reference)?;
        }
        let root = parse(schema)?;
        Ok(Self { names, root })
    }

    fn named(&self, name: &str) -> &Named {
        // Parsing refuses a name that is not defined.
        &self.names[name]
    }
}

fn primitive(name: &str) -> Option<Type> {
    Some(match name {
        "null" => Type::Null,
        "boolean" => Type::Boolean,
        "int" => Type::Int,
        "long" => Type::Long,
        "float" => Type::Float,
        "double" => Type::Double,
        "bytes" => Type::Bytes,
        "string" => Type::String,
        _ => return None,
    })
}

/// The full name of `name` where names without one are in `namespace`.
fn full_name(name: &str, namespace: &str) -> String {
    if name.contains('.') || namespace.is_empty() {
        name.to_string()
    } else {
        format!("{namespace}.{name}")
    }
}

fn simple_name(full: &str) -> &str {
    full.rsplit('.').next().unwrap_or(full)
}

fn strings(json: Option<&Json>) -> Vec<String> {
    json.and_then(Json::as_array)
        .into_iter()
        .flatten()
        .filter_map(|v| v.as_str().map(str::to_string))
        .collect()
}

/// Named types that are being read are in `names` as an empty enum already,
/// so they can refer to themselves.
fn parse_type(
    json: &Json,
    namespace: &str,
    names: &mut HashMap<String, Named>,
) -> Result<Type, String> {
    match json {
        Json::String(name) => {
            if let Some(found) = primitive(name) {
                return Ok(found);
            }
            let full = full_name(name, namespace);
            // Older schemas leave out the namespace for a name that has none.
            [full, name.clone()]
                .into_iter()
                .find(|n| names.contains_key(n))
                .map(Type::Named)
                .ok_or_else(|| format!("type '{name}' is not defined"))
        }
        Json::Array(branches) => branches
            .iter()
            .map(|b| parse_type(b, namespace, names))
            .collect::<Result<_, _>>()
            .map(Type::Union),
        Json::Object(object) => {
            let kind = object.get("type").ok_or("a type without \"type\"")?;
            let Some(kind) = kind.as_str() else {
                // {"type": {"type": "string"}} and {"type": [...]}
                return parse_type(kind, namespace, names);
            };
            let part = |key: &str| {
                object
                    .get(key)
                    .ok_or_else(|| format!("{kind} without \"{key}\""))
            };
            let data_type = match kind {
                "array" => Type::Array(Box::new(parse_type(part("items")?, namespace, names)?)),
                "map" => Type::Map(Box::new(parse_type(part("values")?, namespace, names)?)),
                "record" | "error" | "enum" | "fixed" => {
                    let name = part("name")?.as_str().ok_or("a name that is no text")?;
                    let namespace = match (name.rsplit_once('.'), object.get("namespace")) {
                        (Some((space, _)), _) => space,
                        (None, Some(space)) => space.as_str().unwrap_or(""),
                        (None, None) => namespace,
                    };
                    let full = full_name(name, namespace);
                    if names
                        .insert(full.clone(), Named::Enum(Vec::new()))
                        .is_some()
                    {
                        return Err(format!("type '{full}' is defined twice"));
                    }
                    let named = match kind {
                        "enum" => Named::Enum(
                            strings(object.get("symbols"))
                                .into_iter()
                                .map(Arc::from)
                                .collect(),
                        ),
                        "fixed" => Named::Fixed(
                            part("size")?
                                .as_u64()
                                .and_then(|s| s.try_into().ok())
                                .ok_or("fixed with an invalid size")?,
                        ),
                        _ => Named::Record {
                            aliases: strings(object.get("aliases")),
                            fields: part("fields")?
                                .as_array()
                                .ok_or("record fields that are no list")?
                                .iter()
                                .map(|f| parse_field(f, namespace, names))
                                .collect::<Result<_, _>>()?,
                        },
                    };
                    names.insert(full.clone(), named);
                    Type::Named(full)
                }
                name => parse_type(&Json::String(name.into()), namespace, names)?,
            };
            Ok(match logical(object, &data_type, names) {
                Some(logical) => Type::Logical(logical, Box::new(data_type)),
                None => data_type,
            })
        }
        _ => Err("a type that is neither text, list nor object".into()),
    }
}

fn parse_field(
    json: &Json,
    namespace: &str,
    names: &mut HashMap<String, Named>,
) -> Result<Field, String> {
    let name = json["name"].as_str().ok_or("a field without a name")?;
    let data_type = json
        .get("type")
        .ok_or_else(|| format!("field '{name}' without a type"))?;
    Ok(Field {
        name: name.to_string(),
        aliases: strings(json.get("aliases")),
        default: json.get("default").cloned(),
        data_type: parse_type(data_type, namespace, names)?,
    })
}

/// The logical type, if it is known and fits: one that does not is ignored,
/// as Avro asks.
fn logical(
    object: &serde_json::Map<String, Json>,
    data_type: &Type,
    names: &HashMap<String, Named>,
) -> Option<Logical> {
    let number = |key: &str| object.get(key).and_then(Json::as_u64);
    let fixed = match data_type {
        Type::Named(name) => match names.get(name) {
            Some(Named::Fixed(size)) => Some(*size),
            _ => None,
        },
        _ => None,
    };
    let timestamp = |unit, instant| Logical::Timestamp { unit, instant };
    use TimeUnit::*;
    Some(match (object.get("logicalType")?.as_str()?, data_type) {
        ("decimal", Type::Bytes | Type::Named(_)) => {
            if *data_type != Type::Bytes && fixed.is_none() {
                return None;
            }
            let precision = number("precision").filter(|p| (1..=38).contains(p))?;
            let scale = number("scale").unwrap_or(0);
            if scale > precision {
                return None;
            }
            Logical::Decimal {
                precision: precision as u8,
                scale: scale as i8,
            }
        }
        ("uuid", Type::Named(_)) if fixed == Some(16) => Logical::Uuid,
        ("date", Type::Int) => Logical::Date,
        ("time-millis", Type::Int) => Logical::Time(Millisecond),
        ("time-micros", Type::Long) => Logical::Time(Microsecond),
        ("timestamp-millis", Type::Long) => timestamp(Millisecond, true),
        ("timestamp-micros", Type::Long) => timestamp(Microsecond, true),
        ("timestamp-nanos", Type::Long) => timestamp(Nanosecond, true),
        ("local-timestamp-millis", Type::Long) => timestamp(Millisecond, false),
        ("local-timestamp-micros", Type::Long) => timestamp(Microsecond, false),
        ("local-timestamp-nanos", Type::Long) => timestamp(Nanosecond, false),
        _ => return None,
    })
}

/// A field of the table: a column, or a field in one.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Target {
    pub(crate) name: String,
    pub(crate) data_type: DataType,
    aliases: Vec<String>,
    default: Option<Json>,
    shape: Shape,
}

/// What [`Target::data_type`] does not say.
#[derive(Debug, Clone, PartialEq)]
enum Shape {
    Plain,
    /// Time of day as text, written in this unit.
    Time(TimeUnit),
    /// Text that is 16 bytes in Avro.
    Uuid,
    List(Box<Shape>),
    Map(Box<Shape>),
    Struct(Vec<Target>),
}

/// The columns of a table whose messages have a schema.
#[derive(Debug)]
pub(crate) struct Columns {
    /// Name of the record type; `None` if the schema is no record.
    record: Option<(String, Vec<String>)>,
    pub(crate) targets: Vec<Target>,
    /// Fields left out because SQL has no type for them, with the reason.
    pub(crate) left_out: Vec<String>,
}

impl Columns {
    /// The fields of the record `schema` is. A schema that is no record
    /// gives one column, `single`.
    pub(crate) fn new(schema: &Schema, single: &str) -> Result<Self, String> {
        let mut mapper = Mapper {
            schema,
            stack: Vec::new(),
            path: Vec::new(),
            nodes: 0,
            depth: 0,
            left_out: Vec::new(),
        };
        let record = match &schema.root {
            Type::Named(name) => match schema.named(name) {
                Named::Record { aliases, .. } => Some((name.clone(), aliases.clone())),
                _ => None,
            },
            _ => None,
        };
        let mapped = mapper.map(&schema.root)?;
        let targets = match (&record, mapped) {
            (Some(_), Some((_, Shape::Struct(fields)))) => fields,
            (Some(_), _) => Vec::new(),
            (None, Some((data_type, shape))) => vec![Target {
                name: single.to_string(),
                data_type,
                aliases: Vec::new(),
                default: None,
                shape,
            }],
            (None, None) => Vec::new(),
        };
        Ok(Self {
            record,
            targets,
            left_out: mapper.left_out,
        })
    }
}

struct Mapper<'a> {
    schema: &'a Schema,
    /// The records around the current type.
    stack: Vec<&'a str>,
    path: Vec<&'a str>,
    nodes: usize,
    depth: usize,
    left_out: Vec<String>,
}

impl<'a> Mapper<'a> {
    /// The SQL type; `None` if there is none.
    fn map(&mut self, data_type: &'a Type) -> Result<Option<(DataType, Shape)>, String> {
        if self.depth == MAX_DEPTH {
            return self.leave_out("it is nested too deeply");
        }
        self.depth += 1;
        let mapped = self.map_inner(data_type);
        self.depth -= 1;
        mapped
    }

    fn map_inner(&mut self, data_type: &'a Type) -> Result<Option<(DataType, Shape)>, String> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err("the Avro schema is too large".into());
        }
        let plain = |t| Ok(Some((t, Shape::Plain)));
        match data_type {
            Type::Null => self.leave_out("it is always null"),
            Type::Boolean => plain(DataType::Boolean),
            Type::Int => plain(DataType::Int32),
            Type::Long => plain(DataType::Int64),
            Type::Float => plain(DataType::Float32),
            Type::Double => plain(DataType::Float64),
            Type::Bytes => plain(DataType::Binary),
            Type::String => plain(DataType::Utf8),
            Type::Logical(logical, _) => match *logical {
                Logical::Decimal { precision, scale } => {
                    plain(DataType::Decimal128 { precision, scale })
                }
                Logical::Uuid => Ok(Some((DataType::Utf8, Shape::Uuid))),
                Logical::Date => plain(DataType::Date32),
                Logical::Time(unit) => Ok(Some((DataType::Utf8, Shape::Time(unit)))),
                Logical::Timestamp { unit, instant } => plain(DataType::Timestamp {
                    unit,
                    timezone: instant.then(|| "UTC".to_string()),
                }),
            },
            Type::Array(item) => Ok(self
                .map(item)?
                .map(|(t, s)| (DataType::List(Box::new(t)), Shape::List(Box::new(s))))),
            Type::Map(value) => Ok(self.map(value)?.map(|(t, s)| {
                (
                    DataType::Map(Box::new(DataType::Utf8), Box::new(t)),
                    Shape::Map(Box::new(s)),
                )
            })),
            Type::Union(branches) => {
                let some: Vec<&Type> = branches.iter().filter(|b| **b != Type::Null).collect();
                match some.as_slice() {
                    [] => self.leave_out("it is always null"),
                    [one] => self.map(one),
                    many if many.iter().all(|t| matches!(t, Type::Int | Type::Long)) => {
                        plain(DataType::Int64)
                    }
                    many if many.iter().all(|t| matches!(t, Type::Float | Type::Double)) => {
                        plain(DataType::Float64)
                    }
                    _ => self.leave_out("it is a union of several types"),
                }
            }
            Type::Named(name) => match self.schema.named(name) {
                Named::Enum(_) => plain(DataType::Utf8),
                Named::Fixed(_) => plain(DataType::Binary),
                Named::Record { .. } if self.stack.contains(&name.as_str()) => {
                    self.leave_out("its type contains itself")
                }
                Named::Record { fields, .. } => {
                    self.stack.push(name);
                    let mut targets = Vec::with_capacity(fields.len());
                    for field in fields {
                        self.path.push(&field.name);
                        if let Some((data_type, shape)) = self.map(&field.data_type)? {
                            targets.push(Target {
                                name: field.name.clone(),
                                data_type,
                                aliases: field.aliases.clone(),
                                default: field.default.clone(),
                                shape,
                            });
                        }
                        self.path.pop();
                    }
                    self.stack.pop();
                    if targets.is_empty() {
                        return self.leave_out("it has no fields that can be read");
                    }
                    let types = targets
                        .iter()
                        .map(|t| (t.name.clone(), t.data_type.clone()))
                        .collect();
                    Ok(Some((DataType::Struct(types), Shape::Struct(targets))))
                }
            },
        }
    }

    fn leave_out(&mut self, why: &str) -> Result<Option<(DataType, Shape)>, String> {
        let path = if self.path.is_empty() {
            "the message".to_string()
        } else {
            self.path.join(".")
        };
        self.left_out.push(format!("{path} ({why})"));
        Ok(None)
    }
}

/// How to read messages of one schema as the columns of a table.
#[derive(Debug)]
pub(crate) struct Plan {
    writer: Arc<Schema>,
    step: Step,
    /// How many columns there are, and what those not in the schema are.
    columns: usize,
    single: bool,
}

/// How to read one value.
#[derive(Debug)]
enum Step {
    Null,
    Boolean,
    /// `int` and `long`.
    Integer {
        int: bool,
        to: Integer,
    },
    Float {
        double: bool,
    },
    Double,
    Text,
    Bytes(Bytes),
    Fixed(usize, Bytes),
    Enum(Vec<Arc<str>>),
    List(Box<Step>),
    Map(Box<Step>),
    Record {
        fields: Vec<FieldStep>,
        /// The fields that were not written have their default here.
        defaults: Vec<Value<'static>>,
    },
    Union(Vec<Step>),
    /// A branch of a union that does not fit the column.
    Mismatch(String),
}

/// A field as written.
#[derive(Debug)]
enum FieldStep {
    /// Goes to this field of the table.
    Read(usize, Step),
    Skip(Type),
}

#[derive(Debug, Clone, Copy)]
enum Integer {
    Same,
    Float,
    Double,
    Time(TimeUnit),
    Times(i64),
    DividedBy(i64),
}

/// What bytes stand for.
#[derive(Debug, Clone, Copy)]
enum Bytes {
    Raw,
    Text,
    /// With at most this many digits.
    Decimal(u8),
    Uuid,
}

/// Why a message could not be read.
#[derive(Debug, PartialEq)]
pub(crate) enum Failure {
    /// The bytes are not a message of the schema.
    Corrupt,
    /// They are, but the table's column has no place for a value.
    Mismatch(String),
}

fn units_per_second(unit: TimeUnit) -> i64 {
    match unit {
        TimeUnit::Second => 1,
        TimeUnit::Millisecond => 1_000,
        TimeUnit::Microsecond => 1_000_000,
        TimeUnit::Nanosecond => 1_000_000_000,
    }
}

impl Plan {
    /// The error says why messages of `writer` cannot be read as `columns`.
    pub(crate) fn new(writer: Arc<Schema>, columns: &Columns) -> Result<Self, String> {
        let mut nodes = 0;
        let (step, single) = match &columns.record {
            Some((name, aliases)) => {
                let written = match &writer.root {
                    Type::Named(n) => match writer.named(n) {
                        Named::Record { .. } => Some(n.as_str()),
                        _ => None,
                    },
                    _ => None,
                };
                let same = |w: &str| {
                    simple_name(w) == simple_name(name)
                        || aliases.iter().any(|a| simple_name(a) == simple_name(w))
                };
                let Some(written) = written.filter(|w| same(w)) else {
                    return Err(match written {
                        Some(w) => format!("it is for the record '{w}', not '{name}'"),
                        None => format!("it is not for the record '{name}'"),
                    });
                };
                (
                    record(&writer, written, &columns.targets, &mut nodes)?,
                    false,
                )
            }
            None => match columns.targets.first() {
                Some(t) => (
                    step(&writer, &writer.root, &t.data_type, &t.shape, &mut nodes)?,
                    true,
                ),
                None => (Step::Null, true),
            },
        };
        Ok(Self {
            writer,
            step,
            columns: columns.targets.len(),
            single,
        })
    }

    /// The columns' values in `bytes`, which must hold one message exactly.
    pub(crate) fn decode<'a>(&'a self, bytes: &'a [u8]) -> Result<Vec<Value<'a>>, Failure> {
        let mut reader = Reader {
            bytes,
            schema: &self.writer,
        };
        let value = reader.read(&self.step)?;
        if !reader.bytes.is_empty() {
            return Err(Failure::Corrupt);
        }
        Ok(match value {
            value if self.single && self.columns == 1 => vec![value],
            Value::Struct(values) => values,
            _ => Vec::new(),
        })
    }
}

/// Reads the record `name` of `writer` as `targets`.
fn record(
    writer: &Schema,
    name: &str,
    targets: &[Target],
    nodes: &mut usize,
) -> Result<Step, String> {
    let Named::Record { fields, .. } = writer.named(name) else {
        return Err(format!("'{name}' is no record"));
    };
    let mut defaults = Vec::with_capacity(targets.len());
    // By position in the writer's record.
    let mut wanted: HashMap<usize, (usize, Step)> = HashMap::new();
    for (i, target) in targets.iter().enumerate() {
        let find = |name: &String| fields.iter().position(|f| f.name == *name);
        let found = std::iter::once(&target.name)
            .chain(&target.aliases)
            .find_map(find);
        match (found, &target.default) {
            (Some(position), _) => {
                let step = step(
                    writer,
                    &fields[position].data_type,
                    &target.data_type,
                    &target.shape,
                    nodes,
                )
                .map_err(|e| format!("field '{}': {e}", target.name))?;
                if wanted.insert(position, (i, step)).is_some() {
                    return Err(format!(
                        "two fields of the table are its field '{}'",
                        fields[position].name
                    ));
                }
                defaults.push(Value::Null);
            }
            (None, Some(default)) => defaults.push(
                default_value(default, &target.data_type, &target.shape).ok_or_else(|| {
                    format!("the default of the field '{}' is invalid", target.name)
                })?,
            ),
            (None, None) => {
                return Err(format!(
                    "it lacks the field '{}', which has no default",
                    target.name
                ))
            }
        }
    }
    Ok(Step::Record {
        fields: fields
            .iter()
            .enumerate()
            .map(|(i, f)| match wanted.remove(&i) {
                Some((target, step)) => FieldStep::Read(target, step),
                None => FieldStep::Skip(f.data_type.clone()),
            })
            .collect(),
        defaults,
    })
}

fn step(
    writer: &Schema,
    written: &Type,
    target: &DataType,
    shape: &Shape,
    nodes: &mut usize,
) -> Result<Step, String> {
    use DataType as T;
    *nodes += 1;
    if *nodes > MAX_NODES {
        return Err("the Avro schema is too large".into());
    }
    let integer = |int, to| Ok(Step::Integer { int, to });
    let mismatch = || Err(format!("{} is not {target}", describe(writer, written)));
    let (logical, plain) = match written {
        Type::Logical(logical, plain) => (Some(*logical), &**plain),
        plain => (None, plain),
    };
    let bytes = |what| {
        Ok(match plain {
            Type::Named(name) => match writer.named(name) {
                Named::Fixed(size) => Step::Fixed(*size, what),
                _ => return mismatch(),
            },
            Type::Bytes | Type::String => Step::Bytes(what),
            _ => return mismatch(),
        })
    };
    let is_text = matches!(shape, Shape::Plain | Shape::Uuid);
    match (plain, logical, target) {
        (Type::Null, ..) => Ok(Step::Null),
        (Type::Union(branches), ..) => Ok(Step::Union(
            branches
                .iter()
                .map(|b| step(writer, b, target, shape, nodes).unwrap_or_else(Step::Mismatch))
                .collect(),
        )),
        (Type::Boolean, _, T::Boolean) => Ok(Step::Boolean),
        // Times and dates are read as such even if one side has no logical
        // type: that is what the numbers are.
        (Type::Int, Some(Logical::Time(unit)), T::Utf8)
        | (Type::Long, Some(Logical::Time(unit)), T::Utf8)
            if matches!(shape, Shape::Time(_)) =>
        {
            integer(*plain == Type::Int, Integer::Time(unit))
        }
        (Type::Int, None | Some(Logical::Date), T::Date32) => integer(true, Integer::Same),
        (
            Type::Long,
            Some(Logical::Timestamp { unit: from, .. }),
            T::Timestamp { unit: to, .. },
        ) => {
            let (from, to) = (units_per_second(from), units_per_second(*to));
            integer(
                false,
                match to.cmp(&from) {
                    std::cmp::Ordering::Equal => Integer::Same,
                    std::cmp::Ordering::Greater => Integer::Times(to / from),
                    std::cmp::Ordering::Less => Integer::DividedBy(from / to),
                },
            )
        }
        (Type::Long, None, T::Timestamp { .. }) => integer(false, Integer::Same),
        (Type::Int, _, T::Int32 | T::Int64) => integer(true, Integer::Same),
        (Type::Long, _, T::Int64) => integer(false, Integer::Same),
        (Type::Int, None, T::Float32) => integer(true, Integer::Float),
        (Type::Long, None, T::Float32) => integer(false, Integer::Float),
        (Type::Int, None, T::Float64) => integer(true, Integer::Double),
        (Type::Long, None, T::Float64) => integer(false, Integer::Double),
        (Type::Float, _, T::Float32) => Ok(Step::Float { double: false }),
        (Type::Float, _, T::Float64) => Ok(Step::Float { double: true }),
        (Type::Double, _, T::Float64) => Ok(Step::Double),
        (Type::String, _, T::Utf8) if is_text => Ok(Step::Text),
        (Type::Bytes, None, T::Utf8) if is_text => bytes(Bytes::Text),
        (_, Some(Logical::Uuid), T::Utf8) if is_text => bytes(Bytes::Uuid),
        (
            _,
            Some(Logical::Decimal { precision, scale }),
            T::Decimal128 {
                precision: p,
                scale: s,
            },
        ) => {
            // Avro allows no other scale, and more digits may not fit.
            if scale == *s && precision <= *p {
                bytes(Bytes::Decimal(*p))
            } else {
                mismatch()
            }
        }
        (Type::Bytes | Type::String, _, T::Binary) => bytes(Bytes::Raw),
        (Type::Array(item), _, T::List(t)) => {
            let Shape::List(s) = shape else {
                return mismatch();
            };
            Ok(Step::List(Box::new(step(writer, item, t, s, nodes)?)))
        }
        (Type::Map(value), _, T::Map(_, t)) => {
            let Shape::Map(s) = shape else {
                return mismatch();
            };
            Ok(Step::Map(Box::new(step(writer, value, t, s, nodes)?)))
        }
        (Type::Named(name), ..) => match (writer.named(name), target, shape) {
            (Named::Enum(symbols), T::Utf8, Shape::Plain) => Ok(Step::Enum(symbols.clone())),
            (Named::Fixed(size), T::Binary, _) => Ok(Step::Fixed(*size, Bytes::Raw)),
            (Named::Record { .. }, _, Shape::Struct(fields)) => record(writer, name, fields, nodes),
            _ => mismatch(),
        },
        _ => mismatch(),
    }
}

fn describe(schema: &Schema, data_type: &Type) -> String {
    match data_type {
        Type::Null => "null".into(),
        Type::Boolean => "boolean".into(),
        Type::Int => "int".into(),
        Type::Long => "long".into(),
        Type::Float => "float".into(),
        Type::Double => "double".into(),
        Type::Bytes => "bytes".into(),
        Type::String => "string".into(),
        Type::Array(_) => "array".into(),
        Type::Map(_) => "map".into(),
        Type::Union(_) => "union".into(),
        Type::Named(name) => match schema.named(name) {
            Named::Record { .. } => format!("record '{name}'"),
            Named::Enum(_) => format!("enum '{name}'"),
            Named::Fixed(_) => format!("fixed '{name}'"),
        },
        Type::Logical(logical, _) => match logical {
            Logical::Decimal { precision, scale } => format!("decimal({precision}, {scale})"),
            Logical::Uuid => "uuid".into(),
            Logical::Date => "date".into(),
            Logical::Time(_) => "time".into(),
            Logical::Timestamp { .. } => "timestamp".into(),
        },
    }
}

/// The value a default in a schema stands for. `None` if it is invalid.
fn default_value(json: &Json, target: &DataType, shape: &Shape) -> Option<Value<'static>> {
    use DataType as T;
    if json.is_null() {
        return Some(Value::Null);
    }
    // Bytes are written as text with one character for each.
    let bytes = || -> Option<Vec<u8>> {
        json.as_str()?
            .chars()
            .map(|c| u8::try_from(u32::from(c)).ok())
            .collect()
    };
    Some(match (target, shape) {
        (T::Boolean, _) => Value::Bool(json.as_bool()?),
        (T::Int32 | T::Date32, _) => Value::Int(i32::try_from(json.as_i64()?).ok()?.into()),
        (T::Int64 | T::Timestamp { .. }, _) => Value::Int(json.as_i64()?),
        (T::Float32, _) => Value::Float(json.as_f64()? as f32),
        (T::Float64, _) => Value::Double(json.as_f64()?),
        (T::Decimal128 { precision, .. }, _) => Value::Decimal(decimal(&bytes()?, *precision)?),
        (T::Utf8, Shape::Time(unit)) => Value::Text(time_of_day(json.as_i64()?, *unit)?.into()),
        (T::Utf8, Shape::Uuid) => {
            Value::Text(uuid::Uuid::from_slice(&bytes()?).ok()?.to_string().into())
        }
        (T::Utf8, _) => Value::Text(Cow::Owned(json.as_str()?.to_string())),
        (T::Binary, _) => Value::Bytes(Cow::Owned(bytes()?)),
        (T::List(item), Shape::List(shape)) => Value::List(
            json.as_array()?
                .iter()
                .map(|v| default_value(v, item, shape))
                .collect::<Option<_>>()?,
        ),
        (T::Map(_, value), Shape::Map(shape)) => Value::Map(
            json.as_object()?
                .iter()
                .map(|(k, v)| {
                    let key = Value::Text(Cow::Owned(k.clone()));
                    Some((key, default_value(v, value, shape)?))
                })
                .collect::<Option<_>>()?,
        ),
        (_, Shape::Struct(fields)) => {
            let object = json.as_object()?;
            Value::Struct(
                fields
                    .iter()
                    .map(|f| {
                        let json = object.get(&f.name).or(f.default.as_ref())?;
                        default_value(json, &f.data_type, &f.shape)
                    })
                    .collect::<Option<_>>()?,
            )
        }
        _ => return None,
    })
}

/// Two's complement, the highest byte first.
fn decimal(bytes: &[u8], precision: u8) -> Option<i128> {
    let negative = bytes.first()? & 0x80 != 0;
    let fill = if negative { 0xff } else { 0 };
    let split = bytes.len().saturating_sub(16);
    let (extra, low) = bytes.split_at(split);
    if extra.iter().any(|b| *b != fill) {
        return None;
    }
    let mut whole = [fill; 16];
    whole[16 - low.len()..].copy_from_slice(low);
    let value = i128::from_be_bytes(whole);
    let limit = 10u128.pow(precision.into());
    // The sign may have been in the bytes cut off.
    ((value < 0) == negative && value.unsigned_abs() < limit).then_some(value)
}

fn time_of_day(value: i64, unit: TimeUnit) -> Option<String> {
    let per_second = units_per_second(unit);
    let digits = per_second.ilog10() as usize;
    if !(0..86_400 * per_second).contains(&value) {
        return None;
    }
    let (seconds, rest) = (value / per_second, value % per_second);
    let (h, m, s) = (seconds / 3600, seconds / 60 % 60, seconds % 60);
    Some(format!("{h:02}:{m:02}:{s:02}.{rest:0digits$}"))
}

struct Reader<'a> {
    /// What is left of the message.
    bytes: &'a [u8],
    schema: &'a Schema,
}

impl<'a> Reader<'a> {
    fn take(&mut self, count: usize) -> Result<&'a [u8], Failure> {
        let (taken, rest) = self.bytes.split_at_checked(count).ok_or(Failure::Corrupt)?;
        self.bytes = rest;
        Ok(taken)
    }

    /// A zigzag varint.
    fn long(&mut self) -> Result<i64, Failure> {
        let mut value = 0u64;
        for (i, byte) in self.bytes.iter().take(10).enumerate() {
            let bits = u64::from(byte & 0x7f);
            if i == 9 && bits > 1 {
                break;
            }
            value |= bits << (7 * i);
            if byte & 0x80 == 0 {
                self.bytes = &self.bytes[i + 1..];
                return Ok((value >> 1) as i64 ^ -((value & 1) as i64));
            }
        }
        Err(Failure::Corrupt)
    }

    fn int(&mut self) -> Result<i64, Failure> {
        let value = self.long()?;
        i32::try_from(value).map_err(|_| Failure::Corrupt)?;
        Ok(value)
    }

    fn counted(&mut self) -> Result<&'a [u8], Failure> {
        let length = usize::try_from(self.long()?).map_err(|_| Failure::Corrupt)?;
        self.take(length)
    }

    fn index<T>(&mut self, of: &'a [T]) -> Result<&'a T, Failure> {
        let index = usize::try_from(self.int()?).map_err(|_| Failure::Corrupt)?;
        of.get(index).ok_or(Failure::Corrupt)
    }

    /// How many items the next block has; the last one has none.
    fn block(&mut self) -> Result<u64, Failure> {
        let count = self.long()?;
        if count < 0 {
            // The size of the block in bytes, for those who skip it.
            self.long()?;
        }
        Ok(count.unsigned_abs())
    }

    /// Runs `item` for each item of an array or map.
    fn blocks(
        &mut self,
        mut item: impl FnMut(&mut Self) -> Result<(), Failure>,
    ) -> Result<(), Failure> {
        let mut empty = 0;
        loop {
            let count = self.block()?;
            if count == 0 {
                return Ok(());
            }
            for _ in 0..count {
                let before = self.bytes.len();
                item(self)?;
                if self.bytes.len() == before {
                    empty += 1;
                    if empty > MAX_EMPTY_ITEMS {
                        return Err(Failure::Corrupt);
                    }
                }
            }
        }
    }

    fn read(&mut self, step: &'a Step) -> Result<Value<'a>, Failure> {
        Ok(match step {
            Step::Null => Value::Null,
            Step::Boolean => match self.take(1)? {
                [0] => Value::Bool(false),
                [1] => Value::Bool(true),
                _ => return Err(Failure::Corrupt),
            },
            Step::Integer { int, to } => {
                let value = if *int { self.int()? } else { self.long()? };
                match to {
                    Integer::Same => Value::Int(value),
                    Integer::Float => Value::Float(value as f32),
                    Integer::Double => Value::Double(value as f64),
                    Integer::Times(by) => Value::Int(value.checked_mul(*by).ok_or_else(|| {
                        Failure::Mismatch(format!("timestamp {value} is out of range"))
                    })?),
                    Integer::DividedBy(by) => Value::Int(value.div_euclid(*by)),
                    Integer::Time(unit) => Value::Text(
                        time_of_day(value, *unit)
                            .ok_or_else(|| {
                                Failure::Mismatch(format!("{value} is not a time of day"))
                            })?
                            .into(),
                    ),
                }
            }
            Step::Float { double } => {
                let value = f32::from_le_bytes(self.array()?);
                if *double {
                    Value::Double(value.into())
                } else {
                    Value::Float(value)
                }
            }
            Step::Double => Value::Double(f64::from_le_bytes(self.array()?)),
            Step::Text => Value::Text(text(self.counted()?)?.into()),
            Step::Bytes(what) => {
                let bytes = self.counted()?;
                what.value(bytes)?
            }
            Step::Fixed(size, what) => {
                let bytes = self.take(*size)?;
                what.value(bytes)?
            }
            Step::Enum(symbols) => Value::Text(Cow::Borrowed(&**self.index(symbols)?)),
            Step::List(item) => {
                let mut items = Vec::new();
                self.blocks(|r| {
                    items.push(r.read(item)?);
                    Ok(())
                })?;
                Value::List(items)
            }
            Step::Map(value) => {
                let mut entries = Vec::new();
                self.blocks(|r| {
                    let key = Value::Text(text(r.counted()?)?.into());
                    entries.push((key, r.read(value)?));
                    Ok(())
                })?;
                Value::Map(entries)
            }
            Step::Record { fields, defaults } => {
                let mut values: Vec<Value<'a>> = defaults.clone();
                for field in fields {
                    match field {
                        FieldStep::Read(target, step) => values[*target] = self.read(step)?,
                        FieldStep::Skip(data_type) => self.skip(data_type)?,
                    }
                }
                Value::Struct(values)
            }
            Step::Union(branches) => {
                let branch = self.index(branches)?;
                self.read(branch)?
            }
            Step::Mismatch(why) => return Err(Failure::Mismatch(why.clone())),
        })
    }

    fn array<const N: usize>(&mut self) -> Result<[u8; N], Failure> {
        self.take(N)?.try_into().map_err(|_| Failure::Corrupt)
    }

    /// Passes over a value. A type that contains itself can be nested as
    /// deep as the message is long, so this does not call itself.
    fn skip(&mut self, data_type: &'a Type) -> Result<(), Failure> {
        /// What is left to pass over.
        enum Left<'a> {
            One(&'a Type),
            Fields(std::slice::Iter<'a, Field>),
            /// This many items of a block, then more blocks.
            Items(u64, &'a Type, bool),
        }
        let mut stack = vec![Left::One(data_type)];
        // Steps since the last byte. A record of itself, which no message can
        // hold, has no end.
        let mut idle = 0;
        while let Some(left) = stack.pop() {
            let before = self.bytes.len();
            let data_type = match left {
                Left::One(data_type) => data_type,
                Left::Fields(mut fields) => match fields.next() {
                    Some(field) => {
                        stack.push(Left::Fields(fields));
                        &field.data_type
                    }
                    None => continue,
                },
                Left::Items(0, item, map) => {
                    match self.block()? {
                        0 => {}
                        count => stack.push(Left::Items(count, item, map)),
                    }
                    idle = 0;
                    continue;
                }
                Left::Items(count, item, map) => {
                    stack.push(Left::Items(count - 1, item, map));
                    if map {
                        self.counted()?;
                    }
                    item
                }
            };
            match data_type {
                Type::Null => {}
                Type::Boolean => drop(self.take(1)?),
                Type::Int | Type::Long => drop(self.long()?),
                Type::Float => drop(self.take(4)?),
                Type::Double => drop(self.take(8)?),
                Type::Bytes | Type::String => drop(self.counted()?),
                Type::Array(item) => stack.push(Left::Items(0, item, false)),
                Type::Map(value) => stack.push(Left::Items(0, value, true)),
                Type::Union(branches) => stack.push(Left::One(self.index(branches)?)),
                Type::Named(name) => match self.schema.named(name) {
                    Named::Enum(_) => drop(self.int()?),
                    Named::Fixed(size) => drop(self.take(*size)?),
                    Named::Record { fields, .. } => stack.push(Left::Fields(fields.iter())),
                },
                Type::Logical(_, plain) => stack.push(Left::One(plain)),
            }
            idle = if self.bytes.len() == before {
                idle + 1
            } else {
                0
            };
            if idle > MAX_EMPTY_ITEMS {
                return Err(Failure::Corrupt);
            }
        }
        Ok(())
    }
}

fn text(bytes: &[u8]) -> Result<&str, Failure> {
    std::str::from_utf8(bytes).map_err(|_| Failure::Corrupt)
}

impl Bytes {
    fn value(self, bytes: &[u8]) -> Result<Value<'_>, Failure> {
        Ok(match self {
            Self::Raw => Value::Bytes(bytes.into()),
            Self::Text => Value::Text(text(bytes)?.into()),
            Self::Decimal(precision) => {
                Value::Decimal(decimal(bytes, precision).ok_or_else(|| {
                    Failure::Mismatch(format!("a decimal has more than {precision} digits"))
                })?)
            }
            Self::Uuid => Value::Text(
                uuid::Uuid::from_slice(bytes)
                    .map_err(|_| Failure::Corrupt)?
                    .to_string()
                    .into(),
            ),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use apache_avro::types::Value as Written;
    use apache_avro::writer::datum::GenericDatumWriter;
    use apache_avro::{Decimal, Schema as OtherSchema};

    /// Encodes with another implementation of Avro.
    fn encode(schema: &str, fields: Vec<(&str, Written)>) -> Vec<u8> {
        let fields = fields.into_iter().map(|(n, v)| (n.into(), v)).collect();
        encode_value(schema, Written::Record(fields))
    }

    fn encode_value(schema: &str, value: Written) -> Vec<u8> {
        let schema = OtherSchema::parse_str(schema).unwrap();
        GenericDatumWriter::builder(&schema)
            .build()
            .and_then(|w| w.write_value_to_vec(value))
            .unwrap()
    }

    fn columns(schema: &str) -> Columns {
        Columns::new(&Schema::parse(schema, &[]).unwrap(), "single").unwrap()
    }

    fn plan(writer: &str, reader: &str) -> Result<Plan, String> {
        Plan::new(
            Arc::new(Schema::parse(writer, &[]).unwrap()),
            &columns(reader),
        )
    }

    fn record_of(fields: &str) -> String {
        format!(r#"{{"type": "record", "name": "a.R", "fields": [{fields}]}}"#)
    }

    /// One value written as `writer` and read as `reader`, both types in
    /// JSON.
    fn convert(writer: &str, value: Written, reader: &str) -> Result<Value<'static>, String> {
        let field = |t: &str| record_of(&format!(r#"{{"name": "x", "type": {t}}}"#));
        let bytes = encode(&field(writer), vec![("x", value)]);
        let plan = plan(&field(writer), &field(reader))?;
        let mut values = plan.decode(&bytes).map_err(|e| format!("{e:?}"))?;
        Ok(owned(values.remove(0)))
    }

    fn owned(value: Value<'_>) -> Value<'static> {
        match value {
            Value::Null => Value::Null,
            Value::Bool(v) => Value::Bool(v),
            Value::Int(v) => Value::Int(v),
            Value::Float(v) => Value::Float(v),
            Value::Double(v) => Value::Double(v),
            Value::Decimal(v) => Value::Decimal(v),
            Value::Text(v) => Value::Text(v.into_owned().into()),
            Value::Bytes(v) => Value::Bytes(v.into_owned().into()),
            Value::List(v) => Value::List(v.into_iter().map(owned).collect()),
            Value::Map(v) => Value::Map(v.into_iter().map(|(k, v)| (owned(k), owned(v))).collect()),
            Value::Struct(v) => Value::Struct(v.into_iter().map(owned).collect()),
        }
    }

    fn text(value: &str) -> Value<'static> {
        Value::Text(value.to_string().into())
    }

    fn same(data_type: &str, value: Written) -> Value<'static> {
        convert(data_type, value, data_type).unwrap()
    }

    #[test]
    fn every_type_is_read() {
        assert_eq!(
            same("\"boolean\"", Written::Boolean(true)),
            Value::Bool(true)
        );
        for v in [0, 1, -1, 63, 64, -64, -65, i32::MAX, i32::MIN] {
            assert_eq!(same("\"int\"", Written::Int(v)), Value::Int(v.into()));
        }
        for v in [0, 1 << 40, i64::MAX, i64::MIN] {
            assert_eq!(same("\"long\"", Written::Long(v)), Value::Int(v));
        }
        assert_eq!(same("\"float\"", Written::Float(1.5)), Value::Float(1.5));
        assert_eq!(
            same("\"double\"", Written::Double(-0.1)),
            Value::Double(-0.1)
        );
        assert_eq!(same("\"string\"", Written::String("né".into())), text("né"));
        let raw = Value::Bytes(vec![0, 255].into());
        assert_eq!(same("\"bytes\"", Written::Bytes(vec![0, 255])), raw);
        let fixed = r#"{"type": "fixed", "name": "F", "size": 2}"#;
        assert_eq!(same(fixed, Written::Fixed(2, vec![0, 255])), raw);
        let choice = r#"{"type": "enum", "name": "E", "symbols": ["A", "B"]}"#;
        assert_eq!(same(choice, Written::Enum(1, "B".into())), text("B"));
        let list = r#"{"type": "array", "items": "int"}"#;
        assert_eq!(
            same(list, Written::Array(vec![Written::Int(1), Written::Int(2)])),
            Value::List(vec![Value::Int(1), Value::Int(2)])
        );
        assert_eq!(same(list, Written::Array(vec![])), Value::List(vec![]));
        let map = r#"{"type": "map", "values": ["null", "int"]}"#;
        let entry = Written::Union(1, Box::new(Written::Int(7)));
        assert_eq!(
            same(map, Written::Map([("k".to_string(), entry)].into())),
            Value::Map(vec![(text("k"), Value::Int(7))])
        );
        let null = Written::Union(0, Box::new(Written::Null));
        assert_eq!(same(r#"["null", "string"]"#, null), Value::Null);
    }

    #[test]
    fn logical_types_are_read() {
        let logical = |t: &str, l: &str| format!(r#"{{"type": "{t}", "logicalType": "{l}"}}"#);
        assert_eq!(
            same(&logical("int", "date"), Written::Date(-1)),
            Value::Int(-1)
        );
        assert_eq!(
            same(
                &logical("int", "time-millis"),
                Written::TimeMillis(3_723_004)
            ),
            text("01:02:03.004")
        );
        assert_eq!(
            same(
                &logical("long", "time-micros"),
                Written::TimeMicros(86_399_999_999)
            ),
            text("23:59:59.999999")
        );
        let millis = logical("long", "timestamp-millis");
        let micros = logical("long", "timestamp-micros");
        assert_eq!(same(&millis, Written::TimestampMillis(-1)), Value::Int(-1));
        assert_eq!(
            convert(&millis, Written::TimestampMillis(-1), &micros),
            Ok(Value::Int(-1000))
        );
        // Rounded down, so also before 1970.
        assert_eq!(
            convert(&micros, Written::TimestampMicros(-1), &millis),
            Ok(Value::Int(-1))
        );
        assert!(convert(&millis, Written::TimestampMillis(i64::MAX), &micros).is_err());

        let id = "0191d2a1-0000-7000-8000-00000000abcd";
        let uuid = Written::Uuid(id.parse().unwrap());
        assert_eq!(same(&logical("string", "uuid"), uuid.clone()), text(id));
        let fixed = r#"{"type": "fixed", "name": "U", "size": 16, "logicalType": "uuid"}"#;
        assert_eq!(same(fixed, uuid), text(id));

        let decimal = |p: u8, s: u8| {
            format!(
                r#"{{"type": "bytes", "logicalType": "decimal", "precision": {p}, "scale": {s}}}"#
            )
        };
        let value = |bytes: Vec<u8>| Written::Decimal(Decimal::new(bytes).unwrap());
        assert_eq!(
            same(&decimal(5, 2), value(vec![0xff, 0x85])),
            Value::Decimal(-123)
        );
        assert_eq!(
            convert(&decimal(5, 2), value(vec![1]), &decimal(9, 2)),
            Ok(Value::Decimal(1))
        );
        // Another scale is another type, and 1000 has more than 3 digits.
        assert!(convert(&decimal(5, 2), value(vec![1]), &decimal(5, 3)).is_err());
        assert!(convert(&decimal(3, 0), value(vec![0x03, 0xe8]), &decimal(3, 0)).is_err());
    }

    #[test]
    fn decimals_of_any_length() {
        let max = 10i128.pow(38) - 1;
        assert_eq!(decimal(&max.to_be_bytes(), 38), Some(max));
        assert_eq!(decimal(&(-max).to_be_bytes(), 38), Some(-max));
        assert_eq!(decimal(&(max + 1).to_be_bytes(), 38), None);
        let mut long = vec![0xff; 30];
        assert_eq!(decimal(&long, 1), Some(-1));
        long[0] = 0x80;
        assert_eq!(decimal(&long, 38), None);
        // 2^127: the sign bit of the last 16 bytes is not the sign.
        let mut wide = vec![0];
        wide.extend(i128::MIN.to_be_bytes());
        assert_eq!(decimal(&wide, 38), None);
        assert_eq!(decimal(&[], 5), None);
    }

    #[test]
    fn types_widen_as_avro_says() {
        let int = || Written::Int(3);
        assert_eq!(convert("\"int\"", int(), "\"long\""), Ok(Value::Int(3)));
        assert_eq!(
            convert("\"int\"", int(), "\"float\""),
            Ok(Value::Float(3.0))
        );
        assert_eq!(
            convert("\"int\"", int(), "\"double\""),
            Ok(Value::Double(3.0))
        );
        assert_eq!(
            convert("\"float\"", Written::Float(0.5), "\"double\""),
            Ok(Value::Double(0.5))
        );
        assert_eq!(
            convert("\"bytes\"", Written::Bytes(b"ab".to_vec()), "\"string\""),
            Ok(text("ab"))
        );
        // A field that became nullable, and one that is no longer.
        assert_eq!(
            convert("\"int\"", int(), r#"["null", "int"]"#),
            Ok(Value::Int(3))
        );
        let written = Written::Union(0, Box::new(Written::Null));
        assert_eq!(
            convert(r#"["null", "int"]"#, written, "\"int\""),
            Ok(Value::Null)
        );
        for (from, value, to) in [
            ("\"long\"", Written::Long(1), "\"int\""),
            ("\"double\"", Written::Double(1.0), "\"float\""),
            ("\"int\"", Written::Int(1), "\"string\""),
            ("\"string\"", Written::String("1".into()), "\"int\""),
        ] {
            assert!(convert(from, value, to).is_err(), "{from} to {to}");
        }
        // Only the branch that does not fit is an error.
        let either = r#"["int", "string"]"#;
        let branch = |i, v| Written::Union(i, Box::new(v));
        assert_eq!(
            convert(either, branch(0, int()), "\"int\""),
            Ok(Value::Int(3))
        );
        assert!(
            convert(either, branch(1, Written::String("x".into())), "\"int\"")
                .unwrap_err()
                .contains("string is not")
        );
    }

    #[test]
    fn fields_are_matched_by_name() {
        let writer = record_of(
            r#"{"name": "gone", "type": {"type": "array", "items": "string"}},
               {"name": "b", "type": "int"}, {"name": "old", "type": "string"}"#,
        );
        let reader = r#"{"type": "record", "name": "R", "namespace": "other", "fields": [
            {"name": "new", "type": "string", "aliases": ["old"]},
            {"name": "b", "type": "long"},
            {"name": "added", "type": {"type": "array", "items": "int"}, "default": [1]},
            {"name": "raw", "type": "bytes", "default": "\u00ff"}]}"#;
        let bytes = encode(
            &writer,
            vec![
                ("gone", Written::Array(vec![Written::String("x".into())])),
                ("b", Written::Int(5)),
                ("old", Written::String("y".into())),
            ],
        );
        let plan = plan(&writer, reader).unwrap();
        assert_eq!(
            plan.decode(&bytes).unwrap(),
            vec![
                text("y"),
                Value::Int(5),
                Value::List(vec![Value::Int(1)]),
                Value::Bytes(vec![255].into()),
            ]
        );
    }

    /// Bytes are text with one character for each in a default, also those of
    /// a UUID or a decimal.
    #[test]
    fn defaults_of_logical_types() {
        let old = record_of(r#"{"name": "a", "type": "int"}"#);
        let new = |size: usize| {
            record_of(&format!(
                r#"{{"name": "id", "default": "K\u00ad763\u00fd\u00ffNN\u009f\u000f\u00b5\u00c0m\u00b9\u0086",
                    "type": {{"type": "fixed", "name": "U", "size": {size}, "logicalType": "uuid"}}}},
                   {{"name": "text", "default": "4bad3736-33fd-ff4e-4e9f-0fb5c06db986",
                    "type": {{"type": "string", "logicalType": "uuid"}}}},
                   {{"name": "n", "default": "\u00ff\u0085", "type":
                    {{"type": "bytes", "logicalType": "decimal", "precision": 5, "scale": 2}}}},
                   {{"name": "at", "default": 1000,
                    "type": {{"type": "int", "logicalType": "time-millis"}}}}"#
            ))
        };
        let id = text("4bad3736-33fd-ff4e-4e9f-0fb5c06db986");
        assert_eq!(
            plan(&old, &new(16)).unwrap().decode(&[2]),
            Ok(vec![
                id.clone(),
                id,
                Value::Decimal(-123),
                text("00:00:01.000")
            ])
        );
        // Not a UUID with another size, so its bytes.
        let plan = plan(&old, &new(15)).unwrap();
        assert!(matches!(plan.decode(&[2]).unwrap()[0], Value::Bytes(_)));
    }

    #[test]
    fn schemas_that_do_not_fit_are_refused() {
        let a = record_of(r#"{"name": "a", "type": "int"}"#);
        let ab = record_of(r#"{"name": "a", "type": "int"}, {"name": "b", "type": "int"}"#);
        assert!(plan(&ab, &a).is_ok());
        let e = plan(&a, &ab).unwrap_err();
        assert!(e.contains("lacks the field 'b'"), "{e}");
        let e = plan(&a.replace("a.R", "a.S"), &a).unwrap_err();
        assert!(e.contains("'a.S'"), "{e}");
        assert!(plan("\"int\"", &a).is_err());
        assert!(plan(&a, "\"int\"").is_err());
    }

    #[test]
    fn columns_of_a_schema() {
        let c = columns(&record_of(
            r#"{"name": "n", "type": ["null", {"type": "record", "name": "N", "fields": [
                    {"name": "next", "type": ["null", "N"]}, {"name": "v", "type": "int"}]}]},
               {"name": "u", "type": ["int", "string"]},
               {"name": "num", "type": ["null", "int", "long"]},
               {"name": "nothing", "type": "null"},
               {"name": "at", "type": {"type": "long", "logicalType": "timestamp-millis"}},
               {"name": "local", "type": {"type": "long", "logicalType": "local-timestamp-micros"}},
               {"name": "odd", "type": {"type": "int", "logicalType": "timestamp-millis"}}"#,
        ));
        let found: Vec<_> = c
            .targets
            .iter()
            .map(|t| format!("{} {}", t.name, t.data_type))
            .collect();
        let timestamp = |unit, timezone: Option<&str>| DataType::Timestamp {
            unit,
            timezone: timezone.map(Into::into),
        };
        let expected = [
            ("n", DataType::Struct(vec![("v".into(), DataType::Int32)])),
            ("num", DataType::Int64),
            ("at", timestamp(TimeUnit::Millisecond, Some("UTC"))),
            ("local", timestamp(TimeUnit::Microsecond, None)),
            ("odd", DataType::Int32),
        ];
        let expected: Vec<_> = expected.iter().map(|(n, t)| format!("{n} {t}")).collect();
        assert_eq!(found, expected);
        assert_eq!(c.left_out.len(), 3, "{:?}", c.left_out);
        assert!(c.left_out[0].starts_with("n.next ("), "{:?}", c.left_out);

        let single = columns("\"long\"");
        assert_eq!(single.targets[0].name, "single");
        assert_eq!(
            plan("\"int\"", "\"long\"").unwrap().decode(&[6]),
            Ok(vec![Value::Int(3)])
        );
    }

    #[test]
    fn a_recursive_field_is_passed_over() {
        let schema =
            record_of(r#"{"name": "next", "type": ["null", "a.R"]}, {"name": "v", "type": "int"}"#);
        let node =
            |next, v| Written::Record(vec![("next".into(), next), ("v".into(), Written::Int(v))]);
        let end = Written::Union(0, Box::new(Written::Null));
        let inner = Written::Union(1, Box::new(node(end, 1)));
        let bytes = encode_value(&schema, node(inner, 2));
        let plan = plan(&schema, &schema).unwrap();
        assert_eq!(plan.decode(&bytes), Ok(vec![Value::Int(2)]));
        // As deep as the message is long.
        let nested = |depth: usize| {
            let mut bytes = vec![2; depth];
            bytes.push(0);
            bytes.extend(vec![6; depth + 1]);
            bytes
        };
        for depth in [50, 51, 100_000] {
            assert_eq!(plan.decode(&nested(depth)), Ok(vec![Value::Int(3)]));
        }
        assert_eq!(plan.decode(&[2; 10_000]), Err(Failure::Corrupt));
        // Nothing can hold itself without a way to end.
        let endless = record_of(r#"{"name": "x", "type": "a.R"}, {"name": "v", "type": "int"}"#);
        let plan = super::tests::plan(&endless, &endless).unwrap();
        assert_eq!(plan.decode(&[6]), Err(Failure::Corrupt));
    }

    /// Everything that is written but has no column.
    #[test]
    fn values_without_a_column_are_passed_over() {
        let fields = r#"{"name": "l", "type": {"type": "array", "items": {"type": "map", "values": "string"}}},
            {"name": "n", "type": {"type": "array", "items": "null"}},
            {"name": "u", "type": ["null", {"type": "record", "name": "S", "fields": [
                {"name": "e", "type": {"type": "enum", "name": "E", "symbols": ["A"]}},
                {"name": "f", "type": {"type": "fixed", "name": "F", "size": 3}},
                {"name": "d", "type": {"type": "int", "logicalType": "date"}},
                {"name": "x", "type": "double"}, {"name": "y", "type": "float"},
                {"name": "b", "type": "boolean"}]}]}"#;
        let last = r#"{"name": "v", "type": "int"}"#;
        let writer = record_of(&format!("{fields}, {last}"));
        let text = || Written::String("t".into());
        let map =
            |keys: &[&str]| Written::Map(keys.iter().map(|k| (k.to_string(), text())).collect());
        let inner = Written::Record(vec![
            ("e".into(), Written::Enum(0, "A".into())),
            ("f".into(), Written::Fixed(3, vec![1, 2, 3])),
            ("d".into(), Written::Date(5)),
            ("x".into(), Written::Double(1.0)),
            ("y".into(), Written::Float(1.0)),
            ("b".into(), Written::Boolean(true)),
        ]);
        let bytes = encode(
            &writer,
            vec![
                (
                    "l",
                    Written::Array(vec![map(&["a", "b"]), map(&[]), map(&["c"])]),
                ),
                ("n", Written::Array(vec![Written::Null; 1000])),
                ("u", Written::Union(1, Box::new(inner))),
                ("v", Written::Int(9)),
            ],
        );
        let plan = plan(&writer, &record_of(last)).unwrap();
        assert_eq!(plan.decode(&bytes), Ok(vec![Value::Int(9)]));
        for end in 0..bytes.len() {
            assert_eq!(plan.decode(&bytes[..end]), Err(Failure::Corrupt), "{end}");
        }
    }

    #[test]
    fn types_of_other_schemas() {
        let address = r#"{"type": "record", "name": "x.Address", "fields": [{"name": "city", "type": "string"}]}"#;
        let schema = record_of(r#"{"name": "home", "type": "x.Address"}"#);
        assert!(Schema::parse(&schema, &[])
            .unwrap_err()
            .contains("x.Address"));
        let schema = Schema::parse(&schema, &[address.into()]).unwrap();
        let c = Columns::new(&schema, "single").unwrap();
        let plan = Plan::new(Arc::new(schema), &c).unwrap();
        assert_eq!(
            plan.decode(b"\x04ab"),
            Ok(vec![Value::Struct(vec![text("ab")])])
        );
    }

    /// Schemas come from outside, so their size has to have a limit.
    #[test]
    fn schemas_have_limits() {
        // Each type holds two of the one before.
        let mut fields = r#"{"name": "l", "type": "int"}"#.to_string();
        let mut names = vec![record_of(&fields).replace("a.R", "T0")];
        for i in 1..40 {
            let of = format!("T{}", i - 1);
            fields = format!(r#"{{"name": "l", "type": "{of}"}}, {{"name": "r", "type": "{of}"}}"#);
            names.push(record_of(&fields).replace("a.R", &format!("T{i}")));
        }
        let root = names.pop().unwrap();
        let schema = Schema::parse(&root, &names).unwrap();
        assert!(Columns::new(&schema, "s")
            .unwrap_err()
            .contains("too large"));
        // A chain of 10,000 types.
        let mut names = vec![record_of(r#"{"name": "l", "type": "int"}"#).replace("a.R", "T0")];
        for i in 1..10_000 {
            let field = format!(r#"{{"name": "l", "type": "T{}"}}"#, i - 1);
            names.push(record_of(&field).replace("a.R", &format!("T{i}")));
        }
        let root = names.pop().unwrap();
        let schema = Schema::parse(&root, &names).unwrap();
        let c = Columns::new(&schema, "s").unwrap();
        assert!(c.targets.is_empty());
        assert!(c.left_out[0].contains("too deeply"));
    }

    /// Whatever the bytes, no panic, no endless loop and no huge allocation.
    #[test]
    fn damaged_messages_are_corrupt() {
        let schema = record_of(
            r#"{"name": "l", "type": {"type": "array", "items": "null"}},
               {"name": "m", "type": {"type": "map", "values": "string"}},
               {"name": "a", "type": {"type": "array", "items": "string"}},
               {"name": "u", "type": ["null", "long"]}"#,
        );
        let plan = plan(&schema, &schema).unwrap();
        let entry = Written::String("value".into());
        let good = encode(
            &schema,
            vec![
                ("l", Written::Array(vec![Written::Null; 3])),
                (
                    "m",
                    Written::Map([("key".to_string(), entry.clone())].into()),
                ),
                ("a", Written::Array(vec![entry; 3])),
                ("u", Written::Union(1, Box::new(Written::Long(i64::MIN)))),
            ],
        );
        assert!(plan.decode(&good).is_ok());
        for end in 0..good.len() {
            assert_eq!(plan.decode(&good[..end]), Err(Failure::Corrupt), "{end}");
        }
        let mut longer = good.clone();
        longer.push(0);
        assert_eq!(plan.decode(&longer), Err(Failure::Corrupt));
        for at in 0..good.len() {
            for byte in 0..=255 {
                let mut bad = good.clone();
                bad[at] = byte;
                let _ = plan.decode(&bad);
            }
        }
        // 2^62 nulls take no bytes.
        let mut many = vec![0xfe, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x7f, 0];
        many.extend_from_slice(&good);
        assert_eq!(plan.decode(&many), Err(Failure::Corrupt));
        // Blocks may give their size in bytes.
        let list = record_of(r#"{"name": "l", "type": {"type": "array", "items": "int"}}"#);
        let sized = super::tests::plan(&list, &list).unwrap();
        assert_eq!(
            sized.decode(&[3, 4, 2, 4, 0]),
            Ok(vec![Value::List(vec![Value::Int(1), Value::Int(2)])])
        );
    }
}
