//! Protobuf: from a schema to columns, and from bytes to values.
//!
//! `protox` and `prost-reflect` read the schema. Messages have a decoder of
//! their own: the one of `prost-reflect` looks up the type of each field of
//! each message again, which takes about twenty times as long.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};
use std::ops::RangeInclusive;
use std::sync::Arc;

use arneb_common::types::{DataType, TimeUnit};
use prost_reflect::{FieldDescriptor, Kind, MessageDescriptor};
use protox::file::{ChainFileResolver, File, FileResolver, GoogleFileResolver};

use crate::registry::Registered;
use crate::value::{Failure, Value};

/// The largest message type read, counting a type again wherever it is used:
/// types that use each other twice grow without limit.
const MAX_NODES: usize = 20_000;
/// The deepest nesting of types.
const MAX_DEPTH: usize = 100;
/// What the schema itself is called; what it imports has other names.
const SCHEMA_FILE: &str = "arneb-schema.proto";

/// Files that schema registries know without a reference (`proto/README.md`).
const BUILT_IN: &[(&str, &str)] = &[
    (
        "confluent/meta.proto",
        include_str!("../proto/confluent/meta.proto"),
    ),
    (
        "confluent/type/decimal.proto",
        include_str!("../proto/confluent/type/decimal.proto"),
    ),
    (
        "google/type/calendar_period.proto",
        include_str!("../proto/google/type/calendar_period.proto"),
    ),
    (
        "google/type/color.proto",
        include_str!("../proto/google/type/color.proto"),
    ),
    (
        "google/type/date.proto",
        include_str!("../proto/google/type/date.proto"),
    ),
    (
        "google/type/datetime.proto",
        include_str!("../proto/google/type/datetime.proto"),
    ),
    (
        "google/type/dayofweek.proto",
        include_str!("../proto/google/type/dayofweek.proto"),
    ),
    (
        "google/type/decimal.proto",
        include_str!("../proto/google/type/decimal.proto"),
    ),
    (
        "google/type/expr.proto",
        include_str!("../proto/google/type/expr.proto"),
    ),
    (
        "google/type/fraction.proto",
        include_str!("../proto/google/type/fraction.proto"),
    ),
    (
        "google/type/interval.proto",
        include_str!("../proto/google/type/interval.proto"),
    ),
    (
        "google/type/latlng.proto",
        include_str!("../proto/google/type/latlng.proto"),
    ),
    (
        "google/type/localized_text.proto",
        include_str!("../proto/google/type/localized_text.proto"),
    ),
    (
        "google/type/money.proto",
        include_str!("../proto/google/type/money.proto"),
    ),
    (
        "google/type/month.proto",
        include_str!("../proto/google/type/month.proto"),
    ),
    (
        "google/type/phone_number.proto",
        include_str!("../proto/google/type/phone_number.proto"),
    ),
    (
        "google/type/postal_address.proto",
        include_str!("../proto/google/type/postal_address.proto"),
    ),
    (
        "google/type/quaternion.proto",
        include_str!("../proto/google/type/quaternion.proto"),
    ),
    (
        "google/type/timeofday.proto",
        include_str!("../proto/google/type/timeofday.proto"),
    ),
];

/// The files that a schema imports.
struct Imports(Registered);

impl FileResolver for Imports {
    fn open_file(&self, name: &str) -> Result<File, protox::Error> {
        if name == SCHEMA_FILE {
            return File::from_source(name, &self.0.text);
        }
        let given = self.0.references.iter().map(|r| (&*r.name, &*r.text));
        given
            .chain(BUILT_IN.iter().copied())
            .find(|(n, _)| *n == name)
            .map(|(_, text)| File::from_source(name, text))
            .unwrap_or_else(|| Err(protox::Error::file_not_found(name)))
    }
}

/// Fails if brackets in `text` are nested more than [`MAX_DEPTH`] deep. Those
/// in comments and texts are not brackets, and could hide others. In options,
/// `<` can stand for `{`.
fn check_nesting(text: &str) -> Result<(), String> {
    let mut depth = 0usize;
    let mut rest = text.as_bytes();
    let line = |rest: &[u8]| rest.iter().position(|b| *b == b'\n').unwrap_or(rest.len());
    while let [byte, after @ ..] = rest {
        rest = after;
        match byte {
            b'{' | b'<' => depth += 1,
            b'}' | b'>' => depth = depth.saturating_sub(1),
            b'#' => rest = &rest[line(rest)..],
            b'/' if rest.first() == Some(&b'/') => rest = &rest[line(rest)..],
            b'/' if rest.first() == Some(&b'*') => {
                rest = &rest[1..];
                let end = rest.windows(2).position(|w| w == b"*/");
                let end = end.ok_or("the Protobuf schema has a comment without an end")?;
                if rest[..=end].windows(2).any(|w| w == b"/*") {
                    return Err("the Protobuf schema has a comment in a comment".into());
                }
                rest = &rest[end + 2..];
            }
            b'"' | b'\'' => {
                // Up to the same quote, or the end of the line.
                while let [next, after @ ..] = rest {
                    rest = match (next, after) {
                        (b'\\', [escaped, after @ ..]) if *escaped != b'\n' => after,
                        _ => after,
                    };
                    if next == byte || *next == b'\n' {
                        break;
                    }
                }
            }
            _ => {}
        }
        if depth > MAX_DEPTH {
            return Err("the Protobuf schema is nested too deeply".into());
        }
    }
    Ok(())
}

/// The messages that a schema defines, in order.
fn messages(schema: &Registered) -> Result<Vec<MessageDescriptor>, String> {
    // The parser calls itself for each nested message.
    for text in std::iter::once(&schema.text).chain(schema.references.iter().map(|r| &r.text)) {
        check_nesting(text)?;
    }
    let bad = |e: protox::Error| format!("Protobuf schema: {e}");
    // The registry's files first: they may bring their own copy of Google's.
    let mut resolver = ChainFileResolver::new();
    resolver.add(Imports(schema.clone()));
    resolver.add(GoogleFileResolver::new());
    let mut compiler = protox::Compiler::with_file_resolver(resolver);
    compiler.include_imports(true);
    compiler.open_file(SCHEMA_FILE).map_err(bad)?;
    let messages = compiler
        .descriptor_pool()
        .get_file_by_name(SCHEMA_FILE)
        .map(|f| f.messages().collect())
        .unwrap_or_default();
    Ok(messages)
}

/// How to read a message: its fields that have a column, or a place in one.
#[derive(Debug)]
struct Message {
    fields: Vec<Field>,
    /// Positions in `fields` by field number.
    numbers: HashMap<u32, usize>,
}

#[derive(Debug)]
struct Field {
    shape: Shape,
    /// Whether "not set" differs from the default.
    presence: bool,
    /// The members of the `oneof` it is in, this one too. Only one is set.
    oneof: Vec<usize>,
}

#[derive(Debug)]
enum Shape {
    One(Type),
    List(Type),
    Map(Type, Type),
}

/// How one value is encoded, and what it becomes.
#[derive(Debug)]
enum Type {
    Bool,
    Int32,
    Int64,
    Uint32,
    Uint64,
    Sint32,
    Sint64,
    Fixed32,
    Fixed64,
    Sfixed32,
    Sfixed64,
    Float,
    Double,
    String,
    Bytes,
    Enum {
        default: i32,
        names: HashMap<i32, String>,
    },
    Timestamp,
    Message(Message),
    Group(Message),
    /// Written as a number type that has values which the latest one lacks.
    Changed(Box<Changed>),
}

#[derive(Debug)]
struct Changed {
    field: String,
    written: Type,
    written_kind: Kind,
    read: Type,
    read_kind: Kind,
    range: RangeInclusive<i128>,
}

/// How numbers of this kind are read, and which there are; `None` for what is
/// not an integer.
fn integer(kind: &Kind) -> Option<(Type, RangeInclusive<i128>)> {
    let i32s = i32::MIN.into()..=i32::MAX.into();
    let i64s = i64::MIN.into()..=i64::MAX.into();
    let u32s = 0..=u32::MAX.into();
    let u64s = 0..=u64::MAX.into();
    Some(match kind {
        Kind::Bool => (Type::Bool, 0..=1),
        Kind::Int32 | Kind::Enum(_) => (Type::Int32, i32s),
        Kind::Sint32 => (Type::Sint32, i32s),
        Kind::Sfixed32 => (Type::Sfixed32, i32s),
        Kind::Int64 => (Type::Int64, i64s),
        Kind::Sint64 => (Type::Sint64, i64s),
        Kind::Sfixed64 => (Type::Sfixed64, i64s),
        Kind::Uint32 => (Type::Uint32, u32s),
        Kind::Fixed32 => (Type::Fixed32, u32s),
        Kind::Uint64 => (Type::Uint64, u64s),
        Kind::Fixed64 => (Type::Fixed64, u64s),
        _ => return None,
    })
}

impl Changed {
    /// `read` as it is if it can hold all that was written.
    fn wrap(read: Type, field: &FieldDescriptor, written: &FieldDescriptor) -> Type {
        let (read_kind, written_kind) = (field.kind(), written.kind());
        match (integer(&written_kind), integer(&read_kind)) {
            (Some((written, from)), Some((_, range)))
                if !(range.contains(from.start()) && range.contains(from.end())) =>
            {
                Type::Changed(Box::new(Self {
                    field: field.full_name().to_string(),
                    written,
                    written_kind,
                    read,
                    read_kind,
                    range,
                }))
            }
            _ => read,
        }
    }

    fn convert(&self, value: Value<'_>) -> Result<Value<'_>, Failure> {
        let number = match value {
            Value::Bool(b) => b.into(),
            Value::Int(n) => n.into(),
            Value::Decimal(n) => n,
            _ => return Err(Failure::Corrupt),
        };
        if !self.range.contains(&number) {
            return Err(Failure::Mismatch(format!(
                "{number} in field '{}', written as {:?}, does not fit {:?}",
                self.field, self.written_kind, self.read_kind,
            )));
        }
        Ok(match &self.read {
            Type::Bool => Value::Bool(number == 1),
            Type::Uint64 | Type::Fixed64 => Value::Decimal(number),
            Type::Enum { names, .. } => enum_name(names, number as i32),
            _ => Value::Int(number as i64),
        })
    }
}

/// The columns of a table whose messages have a schema.
#[derive(Debug)]
pub(crate) struct Columns {
    /// The schema's ID and the type of the messages read.
    id: i32,
    descriptor: MessageDescriptor,
    message: Message,
    pub(crate) targets: Vec<(String, DataType)>,
    /// Fields left out because SQL has no type for them, with the reason.
    pub(crate) left_out: Vec<String>,
}

impl Columns {
    /// The fields of the first message that `schema` defines.
    pub(crate) fn new(schema: &Registered) -> Result<Self, String> {
        let descriptor = messages(schema)?
            .into_iter()
            .next()
            .ok_or("the Protobuf schema has no message")?;
        let mut mapper = Mapper::default();
        let (targets, message) = mapper.message(&descriptor, None)?;
        Ok(Self {
            id: schema.id,
            descriptor,
            message,
            targets,
            left_out: mapper.left_out,
        })
    }
}

#[derive(Default)]
struct Mapper {
    /// The messages around the current type.
    stack: Vec<String>,
    path: Vec<String>,
    nodes: usize,
    left_out: Vec<String>,
}

/// Fields with their SQL types.
type Fields = Vec<(String, DataType)>;

impl Mapper {
    /// How to read `message` if it was written as `written`, which is
    /// [`compatible`]; `None` if as itself.
    fn message(
        &mut self,
        message: &MessageDescriptor,
        written: Option<&MessageDescriptor>,
    ) -> Result<(Fields, Message), String> {
        self.stack.push(message.full_name().to_string());
        let mut types = Vec::new();
        let mut fields = Vec::new();
        let mut numbers = HashMap::new();
        let mut oneofs: HashMap<String, Vec<usize>> = HashMap::new();
        // In the order of the schema, not of the numbers.
        for proto in &message.descriptor_proto().field {
            let Some(field) = message.get_field_by_name(proto.name()) else {
                continue;
            };
            self.path.push(field.name().to_string());
            let written = written.and_then(|w| w.get_field(field.number()));
            if let Some((data_type, shape)) = self.field(&field, written.as_ref())? {
                let position = fields.len();
                types.push((field.name().to_string(), data_type));
                numbers.insert(field.number(), position);
                if let Some(oneof) = field.containing_oneof() {
                    let members = oneofs.entry(oneof.full_name().to_string()).or_default();
                    members.push(position);
                }
                fields.push(Field {
                    shape,
                    presence: field.supports_presence(),
                    oneof: Vec::new(),
                });
            }
            self.path.pop();
        }
        for members in oneofs.into_values().filter(|m| m.len() > 1) {
            for member in &members {
                fields[*member].oneof = members.clone();
            }
        }
        self.stack.pop();
        Ok((types, Message { fields, numbers }))
    }

    /// The SQL type; `None` if there is none.
    fn field(
        &mut self,
        field: &FieldDescriptor,
        written: Option<&FieldDescriptor>,
    ) -> Result<Option<(DataType, Shape)>, String> {
        if let (true, Kind::Message(entry)) = (field.is_map(), field.kind()) {
            let written = written.and_then(|w| w.kind().as_message().cloned());
            let (k, v) = written
                .map(|w| (w.map_entry_key_field(), w.map_entry_value_field()))
                .unzip();
            let key = self.kind(&entry.map_entry_key_field(), k.as_ref())?;
            let value = self.kind(&entry.map_entry_value_field(), v.as_ref())?;
            return Ok(key.zip(value).map(|((k, key), (v, value))| {
                let data_type = DataType::Map(Box::new(k), Box::new(v));
                (data_type, Shape::Map(key, value))
            }));
        }
        let one = self.kind(field, written)?;
        Ok(one.map(|(data_type, one)| {
            if field.is_list() {
                (DataType::List(Box::new(data_type)), Shape::List(one))
            } else {
                (data_type, Shape::One(one))
            }
        }))
    }

    fn kind(
        &mut self,
        field: &FieldDescriptor,
        written: Option<&FieldDescriptor>,
    ) -> Result<Option<(DataType, Type)>, String> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err("the Protobuf schema is too large".into());
        }
        let unsigned = DataType::Decimal128 {
            precision: 20,
            scale: 0,
        };
        let (data_type, read) = match field.kind() {
            Kind::Bool => (DataType::Boolean, Type::Bool),
            Kind::Int32 => (DataType::Int32, Type::Int32),
            Kind::Sint32 => (DataType::Int32, Type::Sint32),
            Kind::Sfixed32 => (DataType::Int32, Type::Sfixed32),
            Kind::Int64 => (DataType::Int64, Type::Int64),
            Kind::Sint64 => (DataType::Int64, Type::Sint64),
            Kind::Sfixed64 => (DataType::Int64, Type::Sfixed64),
            Kind::Uint32 => (DataType::Int64, Type::Uint32),
            Kind::Fixed32 => (DataType::Int64, Type::Fixed32),
            Kind::Uint64 => (unsigned, Type::Uint64),
            Kind::Fixed64 => (unsigned, Type::Fixed64),
            Kind::Float => (DataType::Float32, Type::Float),
            Kind::Double => (DataType::Float64, Type::Double),
            Kind::String => (DataType::Utf8, Type::String),
            Kind::Bytes => (DataType::Binary, Type::Bytes),
            Kind::Enum(e) => {
                let mut names = HashMap::new();
                for value in e.values() {
                    // With aliases, the first name.
                    let name = || value.name().to_string();
                    names.entry(value.number()).or_insert_with(name);
                }
                let default = e.default_value().number();
                (DataType::Utf8, Type::Enum { default, names })
            }
            Kind::Message(m) if m.full_name() == "google.protobuf.Timestamp" => {
                let data_type = DataType::Timestamp {
                    unit: TimeUnit::Microsecond,
                    timezone: Some("UTC".into()),
                };
                (data_type, Type::Timestamp)
            }
            Kind::Message(m) => {
                if self.stack.iter().any(|n| n == m.full_name()) {
                    return self.leave_out("its type contains itself");
                }
                if self.stack.len() == MAX_DEPTH {
                    return self.leave_out("it is nested too deeply");
                }
                let written = written.and_then(|w| w.kind().as_message().cloned());
                let (types, message) = self.message(&m, written.as_ref())?;
                if types.is_empty() {
                    return self.leave_out("it has no fields that can be read");
                }
                let read = if field.is_group() {
                    Type::Group(message)
                } else {
                    Type::Message(message)
                };
                (DataType::Struct(types), read)
            }
        };
        let read = match written {
            Some(written) => Changed::wrap(read, field, written),
            None => read,
        };
        Ok(Some((data_type, read)))
    }

    fn leave_out<T>(&mut self, why: &str) -> Result<Option<T>, String> {
        self.left_out
            .push(format!("{} ({why})", self.path.join(".")));
        Ok(None)
    }
}

/// How to read messages of one schema as the columns of a table.
#[derive(Debug)]
pub(crate) struct Plan {
    columns: Arc<Columns>,
    /// Instead of that of `columns`, for messages written with another schema.
    message: Option<Message>,
    /// The types of the schema the messages were written with.
    written: Vec<MessageDescriptor>,
}

impl Plan {
    pub(crate) fn new(schema: &Registered, columns: Arc<Columns>) -> Result<Self, String> {
        let written = messages(schema)?;
        let mut message = None;
        // An ID that is not the latest one: the numbers of the fields say
        // which is which, and only their types can be in the way.
        if schema.id != columns.id {
            let same = written
                .iter()
                .find(|m| m.full_name() == columns.descriptor.full_name());
            if let Some(same) = same {
                compatible(same, &columns.descriptor)?;
                let mut mapper = Mapper::default();
                message = Some(mapper.message(&columns.descriptor, Some(same))?.1);
            }
        }
        Ok(Self {
            columns,
            message,
            written,
        })
    }

    /// The columns' values in `bytes`: which message it is, then the message.
    pub(crate) fn decode<'a>(&'a self, mut bytes: &'a [u8]) -> Result<Vec<Value<'a>>, Failure> {
        let written = self.message_type(&mut bytes)?;
        let wanted = self.columns.descriptor.full_name();
        if written.full_name() != wanted {
            return Err(Failure::Mismatch(format!(
                "it is a '{}', not a '{wanted}'",
                written.full_name()
            )));
        }
        let message = self.message.as_ref().unwrap_or(&self.columns.message);
        message.read_all(bytes)
    }

    /// Reads the position of the message's type in the schema: how many
    /// numbers there are, then the position at each level. All are zigzag
    /// varints, and a single 0 stands for the first message.
    fn message_type(&self, bytes: &mut &[u8]) -> Result<MessageDescriptor, Failure> {
        let mut next = || {
            let value = varint(bytes)?;
            // Zigzag: odd numbers are negative.
            if value & 1 == 1 {
                return Err(Failure::Corrupt);
            }
            usize::try_from(value >> 1).map_err(|_| Failure::Corrupt)
        };
        let count = next()?;
        let first = if count == 0 { 0 } else { next()? };
        let mut found = self.written.get(first).cloned().ok_or(Failure::Corrupt)?;
        for _ in 1..count {
            let position = next()?;
            let name = found
                .descriptor_proto()
                .nested_type
                .get(position)
                .map(|m| m.name().to_string())
                .ok_or(Failure::Corrupt)?;
            let nested = found.child_messages().find(|m| m.name() == name);
            found = nested.ok_or(Failure::Corrupt)?;
        }
        Ok(found)
    }
}

/// Checks that fields with the same number have types that are encoded the
/// same way, also in the messages that these messages use.
fn compatible(written: &MessageDescriptor, read: &MessageDescriptor) -> Result<(), String> {
    // Numbers of the same group can be read as each other.
    let group = |kind: &Kind| match kind {
        Kind::Int32 | Kind::Int64 | Kind::Uint32 | Kind::Uint64 | Kind::Bool | Kind::Enum(_) => 0,
        Kind::Sint32 | Kind::Sint64 => 1,
        Kind::Fixed32 | Kind::Sfixed32 => 2,
        Kind::Fixed64 | Kind::Sfixed64 => 3,
        Kind::Float => 4,
        Kind::Double => 5,
        Kind::String | Kind::Bytes => 6,
        Kind::Message(_) => 7,
    };
    let mut left = vec![(written.clone(), read.clone())];
    let mut seen = HashSet::new();
    while let Some((written, read)) = left.pop() {
        let pair = (
            written.full_name().to_string(),
            read.full_name().to_string(),
        );
        if !seen.insert(pair) {
            continue;
        }
        if seen.len() > MAX_NODES {
            return Err("the Protobuf schema is too large".into());
        }
        for r in read.fields() {
            let Some(w) = written.get_field(r.number()) else {
                continue;
            };
            let (from, to) = (w.kind(), r.kind());
            if group(&from) != group(&to)
                || w.is_list() != r.is_list()
                || w.is_map() != r.is_map()
                || w.is_group() != r.is_group()
            {
                return Err(format!(
                    "the types of field {}, '{}' there and '{}' in the latest, do not match",
                    r.number(),
                    w.full_name(),
                    r.full_name(),
                ));
            }
            if let (Kind::Message(from), Kind::Message(to)) = (from, to) {
                left.push((from, to));
            }
        }
    }
    Ok(())
}

// Wire types.
const VARINT: u64 = 0;
const EIGHT_BYTES: u64 = 1;
const COUNTED: u64 = 2;
const GROUP: u64 = 3;
const END_GROUP: u64 = 4;
const FOUR_BYTES: u64 = 5;

fn varint(bytes: &mut &[u8]) -> Result<u64, Failure> {
    let mut value = 0u64;
    for (i, byte) in bytes.iter().take(10).enumerate() {
        let bits = u64::from(byte & 0x7f);
        if i == 9 && bits > 1 {
            break;
        }
        value |= bits << (7 * i);
        if byte & 0x80 == 0 {
            *bytes = &bytes[i + 1..];
            return Ok(value);
        }
    }
    Err(Failure::Corrupt)
}

fn take<'a>(bytes: &mut &'a [u8], count: usize) -> Result<&'a [u8], Failure> {
    let (taken, rest) = bytes.split_at_checked(count).ok_or(Failure::Corrupt)?;
    *bytes = rest;
    Ok(taken)
}

fn array<const N: usize>(bytes: &mut &[u8]) -> Result<[u8; N], Failure> {
    take(bytes, N)?.try_into().map_err(|_| Failure::Corrupt)
}

fn counted<'a>(bytes: &mut &'a [u8]) -> Result<&'a [u8], Failure> {
    let length = usize::try_from(varint(bytes)?).map_err(|_| Failure::Corrupt)?;
    take(bytes, length)
}

/// The number and the wire type of the next field.
fn tag(bytes: &mut &[u8]) -> Result<(u32, u64), Failure> {
    let tag = varint(bytes)?;
    match u32::try_from(tag) {
        Ok(small) if small >> 3 != 0 => Ok((small >> 3, tag & 7)),
        _ => Err(Failure::Corrupt),
    }
}

/// Passes over a field without a column. Groups can be nested as deep as the
/// message is long, so this does not call itself.
fn skip(bytes: &mut &[u8], mut number: u32, mut wire: u64) -> Result<(), Failure> {
    let mut groups = Vec::new();
    loop {
        match wire {
            VARINT => drop(varint(bytes)?),
            EIGHT_BYTES => drop(take(bytes, 8)?),
            FOUR_BYTES => drop(take(bytes, 4)?),
            COUNTED => drop(counted(bytes)?),
            GROUP => groups.push(number),
            END_GROUP if groups.pop() == Some(number) => {}
            _ => return Err(Failure::Corrupt),
        }
        if groups.is_empty() {
            return Ok(());
        }
        (number, wire) = tag(bytes)?;
    }
}

impl Message {
    /// The values of the fields that are not set.
    fn defaults(&self) -> Vec<Value<'_>> {
        self.fields
            .iter()
            .map(|field| match &field.shape {
                Shape::List(_) => Value::List(Vec::new()),
                Shape::Map(..) => Value::Map(Vec::new()),
                Shape::One(_) if field.presence => Value::Null,
                Shape::One(one) => one.default(),
            })
            .collect()
    }

    fn read_all<'a>(&'a self, mut bytes: &'a [u8]) -> Result<Vec<Value<'a>>, Failure> {
        let mut values = self.defaults();
        self.read(&mut bytes, &mut values, None)?;
        Ok(values)
    }

    /// Sets the fields that are in `bytes`, up to the end of the group with
    /// this number or, without one, of the bytes.
    fn read<'a>(
        &'a self,
        bytes: &mut &'a [u8],
        values: &mut [Value<'a>],
        group: Option<u32>,
    ) -> Result<(), Failure> {
        loop {
            if bytes.is_empty() && group.is_none() {
                break;
            }
            let (number, wire) = tag(bytes)?;
            if wire == END_GROUP {
                if group == Some(number) {
                    break;
                }
                return Err(Failure::Corrupt);
            }
            let Some(position) = self.numbers.get(&number).copied() else {
                skip(bytes, number, wire)?;
                continue;
            };
            let field = &self.fields[position];
            // The last one counts.
            for other in field.oneof.iter().filter(|o| **o != position) {
                values[*other] = Value::Null;
            }
            let value = &mut values[position];
            match (&field.shape, value) {
                (Shape::One(one), value) => one.read(bytes, number, wire, value)?,
                (Shape::List(item), Value::List(items)) => {
                    if wire == COUNTED && item.wire() != COUNTED && item.wire() != GROUP {
                        // Packed.
                        let mut packed = counted(bytes)?;
                        while !packed.is_empty() {
                            let mut value = Value::Null;
                            item.read(&mut packed, number, item.wire(), &mut value)?;
                            items.push(value);
                        }
                    } else {
                        let mut value = Value::Null;
                        item.read(bytes, number, wire, &mut value)?;
                        items.push(value);
                    }
                }
                (Shape::Map(key, value), Value::Map(entries)) if wire == COUNTED => {
                    let mut entry = counted(bytes)?;
                    let (mut k, mut v) = (key.default(), value.default());
                    while !entry.is_empty() {
                        match tag(&mut entry)? {
                            (1, wire) => key.read(&mut entry, 1, wire, &mut k)?,
                            (2, wire) => value.read(&mut entry, 2, wire, &mut v)?,
                            (number, wire) => skip(&mut entry, number, wire)?,
                        }
                    }
                    entries.push((k, v));
                }
                _ => return Err(Failure::Corrupt),
            }
        }
        for value in values {
            if let Value::Map(entries) = value {
                unique_keys(entries);
            }
        }
        Ok(())
    }
}

/// Sorts the entries. Of those with the same key the last one counts.
fn unique_keys(entries: &mut Vec<(Value<'_>, Value<'_>)>) {
    fn compare(a: &Value<'_>, b: &Value<'_>) -> Ordering {
        match (a, b) {
            (Value::Bool(a), Value::Bool(b)) => a.cmp(b),
            (Value::Int(a), Value::Int(b)) => a.cmp(b),
            (Value::Decimal(a), Value::Decimal(b)) => a.cmp(b),
            (Value::Text(a), Value::Text(b)) => a.cmp(b),
            // A map has keys of one type.
            _ => Ordering::Equal,
        }
    }
    // The last one first, which is the one that stays.
    entries.reverse();
    entries.sort_by(|a, b| compare(&a.0, &b.0));
    entries.dedup_by(|a, b| compare(&a.0, &b.0).is_eq());
}

impl Type {
    fn wire(&self) -> u64 {
        match self {
            Self::Bool
            | Self::Int32
            | Self::Int64
            | Self::Uint32
            | Self::Uint64
            | Self::Sint32
            | Self::Sint64
            | Self::Enum { .. } => VARINT,
            Self::Fixed32 | Self::Sfixed32 | Self::Float => FOUR_BYTES,
            Self::Fixed64 | Self::Sfixed64 | Self::Double => EIGHT_BYTES,
            Self::String | Self::Bytes | Self::Timestamp | Self::Message(_) => COUNTED,
            Self::Group(_) => GROUP,
            Self::Changed(changed) => changed.read.wire(),
        }
    }

    fn default(&self) -> Value<'_> {
        match self {
            Self::Bool => Value::Bool(false),
            Self::Uint64 | Self::Fixed64 => Value::Decimal(0),
            Self::Float => Value::Float(0.0),
            Self::Double => Value::Double(0.0),
            Self::String => Value::Text("".into()),
            Self::Bytes => Value::Bytes([][..].into()),
            Self::Enum { default, names } => enum_name(names, *default),
            Self::Message(m) | Self::Group(m) => Value::Struct(m.defaults()),
            Self::Changed(changed) => changed.read.default(),
            _ => Value::Int(0),
        }
    }

    /// Reads one value of the field `number`. `value` is what it was before:
    /// a message that comes twice is one, with the fields of both.
    fn read<'a>(
        &'a self,
        bytes: &mut &'a [u8],
        number: u32,
        wire: u64,
        value: &mut Value<'a>,
    ) -> Result<(), Failure> {
        if wire != self.wire() {
            return Err(Failure::Corrupt);
        }
        let zigzag = |v: u64| (v >> 1) as i64 ^ -((v & 1) as i64);
        *value = match self {
            Self::Bool => Value::Bool(varint(bytes)? != 0),
            // Only a damaged message has longer numbers. They are cut off, as
            // every reader does.
            Self::Int32 => Value::Int((varint(bytes)? as i32).into()),
            Self::Int64 => Value::Int(varint(bytes)? as i64),
            Self::Uint32 => Value::Int((varint(bytes)? as u32).into()),
            Self::Uint64 => Value::Decimal(varint(bytes)?.into()),
            Self::Sint32 => Value::Int(zigzag((varint(bytes)? as u32).into())),
            Self::Sint64 => Value::Int(zigzag(varint(bytes)?)),
            Self::Fixed32 => Value::Int(u32::from_le_bytes(array(bytes)?).into()),
            Self::Sfixed32 => Value::Int(i32::from_le_bytes(array(bytes)?).into()),
            Self::Fixed64 => Value::Decimal(u64::from_le_bytes(array(bytes)?).into()),
            Self::Sfixed64 => Value::Int(i64::from_le_bytes(array(bytes)?)),
            Self::Float => Value::Float(f32::from_le_bytes(array(bytes)?)),
            Self::Double => Value::Double(f64::from_le_bytes(array(bytes)?)),
            Self::String => Value::Text(
                std::str::from_utf8(counted(bytes)?)
                    .map_err(|_| Failure::Corrupt)?
                    .into(),
            ),
            Self::Bytes => Value::Bytes(counted(bytes)?.into()),
            Self::Enum { names, .. } => enum_name(names, varint(bytes)? as i32),
            Self::Timestamp => {
                let before = match value {
                    Value::Int(micros) => *micros,
                    _ => 0,
                };
                Value::Int(timestamp(counted(bytes)?, before)?)
            }
            Self::Changed(changed) => {
                changed.written.read(bytes, number, wire, value)?;
                changed.convert(std::mem::replace(value, Value::Null))?
            }
            Self::Message(message) | Self::Group(message) => {
                if !matches!(value, Value::Struct(_)) {
                    *value = Value::Struct(message.defaults());
                }
                if let Value::Struct(values) = value {
                    if wire == GROUP {
                        message.read(bytes, values, Some(number))?;
                    } else {
                        message.read(&mut counted(bytes)?, values, None)?;
                    }
                }
                return Ok(());
            }
        };
        Ok(())
    }
}

fn enum_name(names: &HashMap<i32, String>, number: i32) -> Value<'_> {
    Value::Text(match names.get(&number) {
        Some(name) => name.as_str().into(),
        // Added to the enum after the latest schema.
        None => number.to_string().into(),
    })
}

/// Microseconds of a `google.protobuf.Timestamp`. A part that is not set is
/// that of `before`, also in microseconds.
fn timestamp(mut bytes: &[u8], before: i64) -> Result<i64, Failure> {
    let mut seconds = before.div_euclid(1_000_000);
    let mut nanos = before.rem_euclid(1_000_000) as i32 * 1_000;
    while !bytes.is_empty() {
        match tag(&mut bytes)? {
            (1, VARINT) => seconds = varint(&mut bytes)? as i64,
            (2, VARINT) => nanos = varint(&mut bytes)? as i32,
            (1 | 2, _) => return Err(Failure::Corrupt),
            (number, wire) => skip(&mut bytes, number, wire)?,
        }
    }
    seconds
        .checked_mul(1_000_000)
        .and_then(|s| s.checked_add(nanos.div_euclid(1_000).into()))
        .ok_or_else(|| Failure::Mismatch(format!("a timestamp of {seconds} s is out of range")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::registry::{Kind as SchemaKind, Reference};
    use prost_reflect::{DynamicMessage, ReflectMessage, Value as Decoded};

    fn schema(id: i32, text: &str) -> Registered {
        Registered {
            id,
            kind: SchemaKind::Protobuf,
            text: format!("syntax = \"proto3\";\n{text}"),
            references: Vec::new(),
        }
    }

    fn plan(writer: &Registered, reader: &Registered) -> Result<Plan, String> {
        Plan::new(writer, Arc::new(Columns::new(reader).unwrap()))
    }

    /// What the other decoder read, as values.
    fn convert_fields(message: DynamicMessage) -> Vec<Value<'static>> {
        let descriptor = message.descriptor();
        let fields = descriptor.descriptor_proto().field.clone();
        fields
            .iter()
            .map(|f| descriptor.get_field_by_name(f.name()).unwrap())
            .map(|f| match f.supports_presence() && !message.has_field(&f) {
                true => Value::Null,
                false => convert(message.get_field(&f).into_owned(), &f.kind()),
            })
            .collect()
    }

    fn convert(value: Decoded, kind: &Kind) -> Value<'static> {
        match value {
            Decoded::Bool(v) => Value::Bool(v),
            Decoded::I32(v) => Value::Int(v.into()),
            Decoded::I64(v) => Value::Int(v),
            Decoded::U32(v) => Value::Int(v.into()),
            Decoded::U64(v) => Value::Decimal(v.into()),
            Decoded::F32(v) => Value::Float(v),
            Decoded::F64(v) => Value::Double(v),
            Decoded::String(v) => Value::Text(v.into()),
            Decoded::Bytes(v) => Value::Bytes(v.to_vec().into()),
            Decoded::EnumNumber(v) => {
                let name = kind.as_enum().unwrap().get_value(v);
                text(&name.map_or(v.to_string(), |n| n.name().to_string()))
            }
            Decoded::Message(m) if m.descriptor().name() == "Timestamp" => {
                let part = |n| m.get_field_by_number(n).unwrap().into_owned();
                let nanos = part(2).as_i32().unwrap().div_euclid(1000);
                Value::Int(part(1).as_i64().unwrap() * 1_000_000 + i64::from(nanos))
            }
            Decoded::Message(m) => Value::Struct(convert_fields(m)),
            Decoded::List(v) => Value::List(v.into_iter().map(|v| convert(v, kind)).collect()),
            Decoded::Map(v) => {
                let value = kind.as_message().unwrap().map_entry_value_field().kind();
                let mut entries: Vec<_> = v.into_iter().collect();
                entries.sort_by(|a, b| a.0.cmp(&b.0));
                let entry = |(k, v)| (convert(Decoded::from(k), &value), convert(v, &value));
                Value::Map(entries.into_iter().map(entry).collect())
            }
        }
    }

    fn text(value: &str) -> Value<'static> {
        Value::Text(value.to_string().into())
    }

    /// The bytes of `message`, after the index of the first message type.
    fn encode(message: &impl prost::Message) -> Vec<u8> {
        let mut bytes = vec![0];
        message.encode(&mut bytes).unwrap();
        bytes
    }

    const EVERY: &str = r#"
        import "google/protobuf/timestamp.proto";
        message Every {
            bool b = 1; int32 i32 = 2; sint64 s64 = 3; fixed32 f32 = 4; uint64 u64 = 5;
            float f = 6; double d = 7; string s = 8; bytes raw = 9; Color color = 10;
            google.protobuf.Timestamp at = 11; Inner inner = 12; repeated int32 packed = 13;
            repeated Inner list = 14; map<string, int64> counts = 15; optional int32 maybe = 16;
            oneof either { string left = 17; int32 right = 18; }
        }
        message Inner { string name = 1; }
        enum Color { RED = 0; GREEN = 1; }"#;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Every {
        #[prost(bool, tag = "1")]
        b: bool,
        #[prost(int32, tag = "2")]
        i32: i32,
        #[prost(sint64, tag = "3")]
        s64: i64,
        #[prost(fixed32, tag = "4")]
        f32: u32,
        #[prost(uint64, tag = "5")]
        u64: u64,
        #[prost(float, tag = "6")]
        f: f32,
        #[prost(double, tag = "7")]
        d: f64,
        #[prost(string, tag = "8")]
        s: String,
        #[prost(bytes = "vec", tag = "9")]
        raw: Vec<u8>,
        #[prost(int32, tag = "10")]
        color: i32,
        #[prost(message, optional, tag = "11")]
        at: Option<Timestamp>,
        #[prost(message, optional, tag = "12")]
        inner: Option<Inner>,
        #[prost(int32, repeated, tag = "13")]
        packed: Vec<i32>,
        #[prost(message, repeated, tag = "14")]
        list: Vec<Inner>,
        #[prost(map = "string, int64", tag = "15")]
        counts: std::collections::HashMap<String, i64>,
        #[prost(int32, optional, tag = "16")]
        maybe: Option<i32>,
        #[prost(int32, optional, tag = "18")]
        right: Option<i32>,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Inner {
        #[prost(string, tag = "1")]
        name: String,
    }

    #[derive(Clone, PartialEq, prost::Message)]
    struct Timestamp {
        #[prost(int64, tag = "1")]
        seconds: i64,
        #[prost(int32, tag = "2")]
        nanos: i32,
    }

    #[test]
    fn every_type_is_read() {
        let every = schema(1, EVERY);
        let plan = plan(&every, &every).unwrap();
        let inner = |name: &str| Inner { name: name.into() };
        let bytes = encode(&Every {
            b: true,
            i32: -5,
            s64: i64::MIN,
            f32: u32::MAX,
            u64: u64::MAX,
            f: 1.5,
            d: -0.1,
            s: "né".into(),
            raw: vec![0, 255],
            color: 1,
            at: Some(Timestamp {
                seconds: -1,
                nanos: 999_999_999,
            }),
            inner: Some(inner("x")),
            packed: vec![1, -1],
            list: vec![inner("y"), inner("")],
            counts: [("b".into(), 2), ("a".into(), 1)].into(),
            maybe: Some(0),
            right: Some(7),
        });
        let named = |name: &str| Value::Struct(vec![text(name)]);
        assert_eq!(
            plan.decode(&bytes).unwrap(),
            vec![
                Value::Bool(true),
                Value::Int(-5),
                Value::Int(i64::MIN),
                Value::Int(u32::MAX.into()),
                Value::Decimal(u64::MAX.into()),
                Value::Float(1.5),
                Value::Double(-0.1),
                text("né"),
                Value::Bytes(vec![0, 255].into()),
                text("GREEN"),
                Value::Int(-1),
                named("x"),
                Value::List(vec![Value::Int(1), Value::Int(-1)]),
                Value::List(vec![named("y"), named("")]),
                Value::Map(vec![(text("a"), Value::Int(1)), (text("b"), Value::Int(2))]),
                Value::Int(0),
                Value::Null,
                Value::Int(7),
            ]
        );
        // Damaged in any way, it is read as another decoder reads it.
        let descriptor = messages(&every).unwrap().remove(0);
        let check = |bytes: &[u8]| {
            let expected = DynamicMessage::decode(descriptor.clone(), &bytes[1..]);
            match (plan.decode(bytes), expected) {
                (Ok(values), Ok(expected)) => {
                    {
                        // As text, since NaN is not equal to itself.
                        let expected = format!("{:?}", convert_fields(expected));
                        assert_eq!(format!("{values:?}"), expected, "{bytes:?}")
                    }
                }
                (Err(Failure::Mismatch(e)), Ok(_)) => assert!(e.contains("timestamp"), "{e}"),
                (Err(Failure::Corrupt), Err(_)) => {}
                // The other one does not check the wire type of a map, which
                // is field 15.
                (Err(Failure::Corrupt), Ok(_))
                    if bytes.iter().any(|b| b >> 3 == 15 && b & 7 != 2) => {}
                (found, expected) => panic!("{bytes:?}: {found:?}, not {expected:?}"),
            }
        };
        check(&bytes);
        for end in 1..bytes.len() {
            check(&bytes[..end]);
        }
        for at in 1..bytes.len() {
            for byte in 0..=255 {
                let mut bad = bytes.clone();
                bad[at] = byte;
                check(&bad);
            }
        }
        // Everything twice: messages are merged, lists get longer.
        check(&[&bytes[..], &bytes[1..]].concat());
        assert_eq!(plan.decode(&[]), Err(Failure::Corrupt));
        // Field 8 with more bytes than there are.
        assert_eq!(plan.decode(&[0, 0x42, 9, b'x']), Err(Failure::Corrupt));
        // Text that is not UTF-8.
        assert_eq!(plan.decode(&[0, 0x42, 1, 0xff]), Err(Failure::Corrupt));
    }

    /// Without presence, "not set" is the default, as every reader sees it.
    #[test]
    fn fields_that_are_not_set() {
        let every = schema(1, EVERY);
        let plan = plan(&every, &every).unwrap();
        let values = plan.decode(&[0]).unwrap();
        assert_eq!(values[1], Value::Int(0));
        assert_eq!(values[7], text(""));
        assert_eq!(values[9], text("RED"));
        assert_eq!(values[10..12], [Value::Null, Value::Null]);
        assert_eq!(values[12], Value::List(vec![]));
        assert_eq!(values[14], Value::Map(vec![]));
        assert_eq!(values[15..], [Value::Null, Value::Null, Value::Null]);
        // A number that the enum does not name.
        let values = plan.decode(&[0, 0x50, 9]).unwrap();
        assert_eq!(values[9], text("9"));
    }

    #[test]
    fn columns_of_a_schema() {
        let c = Columns::new(&schema(
            1,
            "message T { T next = 5; uint32 n = 4; Holder h = 1; map<int32, Leaf> m = 3; Void v = 2;
                message Leaf { bool on = 1; } }
             message Holder { T back = 1; int64 x = 2; }
             message Void {}",
        ))
        .unwrap();
        let found: Vec<_> = c.targets.iter().map(|(n, t)| (n.as_str(), t)).collect();
        let leaf = DataType::Struct(vec![("on".into(), DataType::Boolean)]);
        assert_eq!(
            found,
            [
                ("n", &DataType::Int64),
                ("h", &DataType::Struct(vec![("x".into(), DataType::Int64)])),
                (
                    "m",
                    &DataType::Map(Box::new(DataType::Int32), Box::new(leaf))
                ),
            ]
        );
        assert_eq!(c.left_out.len(), 3, "{:?}", c.left_out);
        assert!(c.left_out[1].starts_with("h.back ("), "{:?}", c.left_out);

        assert!(Columns::new(&schema(1, "")).is_err());
        assert!(Columns::new(&schema(1, "message {")).is_err());
        let mut edition = schema(1, "");
        edition.text = "edition = \"2023\"; message M { int32 x = 1; }".into();
        assert!(Columns::new(&edition).is_err());
        let deep = format!("{}{}", "message M {".repeat(5_000), "}".repeat(5_000));
        assert!(Columns::new(&schema(1, &deep))
            .unwrap_err()
            .contains("deeply"));
        // Each type holds two of the next.
        let wide: String = (0..40)
            .map(|i| format!("message T{i} {{ T{0} a = 1; T{0} b = 2; }}\n", i + 1))
            .collect();
        let wide = format!("{wide} message T40 {{ int32 x = 1; }}");
        assert!(Columns::new(&schema(1, &wide))
            .unwrap_err()
            .contains("too large"));
    }

    /// Groups are how Protobuf 2 nested messages at first.
    #[test]
    fn groups_and_map_keys() {
        let mut s = schema(1, "");
        s.text = r#"syntax = "proto2";
            message M { optional group G = 1 { optional int32 a = 2; } repeated int32 n = 3;
                map<bool, G> m = 4; }"#
            .into();
        let plan = plan(&s, &s).unwrap();
        let g = |a| Value::Struct(vec![a]);
        // The group twice (another field only in the first), a list that is
        // not packed, one key twice and an entry without a key or value.
        let bytes = [
            0, 0x0b, 0x10, 7, 0x0c, 0x0b, 0x2b, 0x08, 1, 0x2c, 0x0c, 0x18, 1, 0x18, 2, 0x22, 2, 8,
            1, 0x22, 6, 8, 1, 0x12, 2, 0x10, 5, 0x22, 0,
        ];
        assert_eq!(
            plan.decode(&bytes).unwrap(),
            vec![
                g(Value::Int(7)),
                Value::List(vec![Value::Int(1), Value::Int(2)]),
                Value::Map(vec![
                    (Value::Bool(false), g(Value::Null)),
                    (Value::Bool(true), g(Value::Int(5))),
                ]),
            ]
        );
        // Not ended, ended by another number, and nested without end.
        for bad in [&[0, 0x0b][..], &[0, 0x0b, 0x14], &[0, 0x0c]] {
            assert_eq!(plan.decode(bad), Err(Failure::Corrupt), "{bad:?}");
        }
        let mut deep = vec![0x2b; 10_000];
        deep[0] = 0;
        assert_eq!(plan.decode(&deep), Err(Failure::Corrupt));
        deep.extend(vec![0x2c; 9_999]);
        deep.extend([0x18, 3]);
        assert_eq!(
            plan.decode(&deep).unwrap()[1],
            Value::List(vec![Value::Int(3)])
        );
    }

    #[test]
    fn older_messages_are_read_by_number() {
        let old = schema(
            1,
            "message M { int32 id = 1; string gone = 2; Sub s = 3; } message Sub { int32 a = 1; }",
        );
        let new = schema(
            2,
            "message M { int64 key = 1; Sub s = 3; string added = 4; } message Sub { int32 a = 1; int32 b = 2; }",
        );
        let bytes = [0, 0x08, 5, 0x12, 1, b'x', 0x1a, 2, 0x08, 9];
        assert_eq!(
            plan(&old, &new).unwrap().decode(&bytes).unwrap(),
            vec![
                Value::Int(5),
                Value::Struct(vec![Value::Int(9), Value::Int(0)]),
                text(""),
            ]
        );
        for other in [
            "message M { string id = 1; }",
            "message M { repeated int32 id = 1; }",
            "message M { Sub s = 3; } message Sub { string a = 1; }",
        ] {
            let e = plan(&schema(3, other), &new).unwrap_err();
            assert!(e.contains("do not match"), "{e}");
        }
    }

    /// A type can be changed as long as the numbers fit the new one. Generated
    /// code cuts them off, which nobody would see in a query.
    #[test]
    fn numbers_that_do_not_fit_the_latest_type() {
        // Field 1 with the number as a varint of a 64-bit writer.
        let number = |n: i64| {
            let mut bytes = vec![0, 0x08];
            prost::encoding::encode_varint(n as u64, &mut bytes);
            bytes
        };
        let read = |from: &str, to: &str, bytes: &[u8]| {
            let one = |id, t: &str| {
                let e = "enum E { ZERO = 0; ONE = 1; }";
                schema(id, &format!("message M {{ {t} x = 1; }} {e}"))
            };
            plan(&one(1, from), &one(2, to))
                .unwrap()
                .decode(bytes)
                .map(|mut v| format!("{:?}", v.remove(0)))
        };
        let refused = |from: &str, to: &str, bytes: &[u8], number: &str| {
            let found = read(from, to, bytes);
            let Err(Failure::Mismatch(e)) = &found else {
                panic!("{from} as {to}: {found:?}");
            };
            assert!(e.starts_with(&format!("{number} in field 'M.x'")), "{e}");
            let kind = |t: &str| t.trim_start_matches("repeated ").to_string();
            assert!(e.contains(&kind(from)) && e.contains(&kind(to)), "{e}");
        };
        let big = 5_000_000_000;
        for (from, to, n) in [
            ("int64", "int32", big),
            ("int64", "uint32", big),
            ("int64", "bool", 2),
            ("int32", "uint32", -1),
            ("int32", "uint64", -1),
            ("int64", "uint64", -1),
            ("uint32", "int32", 4_294_967_295),
        ] {
            refused(from, to, &number(n), &n.to_string());
        }
        assert!(matches!(
            read("int64", "E", &number(big)),
            Err(Failure::Mismatch(_))
        ));
        refused("uint64", "int64", &number(-1), "18446744073709551615");
        refused("sint64", "sint32", &number(big), "2500000000");
        refused(
            "fixed32",
            "sfixed32",
            &[0, 0x0d, 255, 255, 255, 255],
            "4294967295",
        );
        refused(
            "sfixed64",
            "fixed64",
            &[&[0, 0x09][..], &[255; 8]].concat(),
            "-1",
        );
        // In a list, packed.
        refused(
            "repeated int64",
            "repeated int32",
            &[0, 0x0a, 6, 1, 0x80, 0x80, 0x80, 0x80, 8],
            "2147483648",
        );

        for (from, to, n, value) in [
            ("int64", "int32", -7, "Int(-7)"),
            ("int32", "int64", -7, "Int(-7)"),
            ("int64", "uint32", 7, "Int(7)"),
            ("int64", "uint64", 7, "Decimal(7)"),
            ("int64", "bool", 1, "Bool(true)"),
            ("bool", "int32", 1, "Int(1)"),
            ("int64", "E", 1, "Text(\"ONE\")"),
            ("E", "uint32", 1, "Int(1)"),
        ] {
            assert_eq!(
                read(from, to, &number(n)).as_deref(),
                Ok(value),
                "{from} as {to}"
            );
            // Not set: the default of the latest type.
            assert_eq!(read(from, to, &[0]), read(to, to, &[0]));
        }
    }

    /// The same in a map and in a message in it.
    #[test]
    fn numbers_that_do_not_fit_further_down() {
        let text = "message M { map<int64, In> m = 1; } message In { int64 x = 1; }";
        let new = schema(2, &text.replace("int64", "int32"));
        let plan = plan(&schema(1, text), &new).unwrap();
        let entry = |key: &[u8], x: &[u8]| {
            let inner = [&[0x12, x.len() as u8 + 1, 0x08], x].concat();
            let entry = [&[0x08], key, &inner].concat();
            [&[0, 0x0a, entry.len() as u8], &entry[..]].concat()
        };
        let big = [0x80, 0x80, 0x80, 0x80, 8];
        assert_eq!(
            plan.decode(&entry(&[1], &[2])).unwrap(),
            vec![Value::Map(vec![(
                Value::Int(1),
                Value::Struct(vec![Value::Int(2)])
            )])]
        );
        for (bytes, field) in [(entry(&big, &[2]), ".key'"), (entry(&[1], &big), "'In.x'")] {
            let Err(Failure::Mismatch(e)) = plan.decode(&bytes) else {
                panic!("{field}");
            };
            assert!(e.contains(field), "{e}");
        }
    }

    /// The parser calls itself, and would end the process.
    #[test]
    fn deep_nesting_is_refused() {
        let nested = |n: usize| {
            let option = format!("{}{}", "b: [ < ".repeat(n), "> ]".repeat(n));
            format!("option (o) = {{ {option} }}; message M {{ int32 x = 1; }}")
        };
        let deep = |text: &str| check_nesting(text).unwrap_err().contains("deeply");
        assert!(deep(&nested(5_000)));
        assert!(check_nesting(&nested(50)).is_ok());
        for hidden in ["// }}\n", "/* }} */", "# }}\n", "'}}'", "\"\\\"}}\""] {
            assert!(
                deep(&format!("message M {{ {hidden} ").repeat(200)),
                "{hidden}"
            );
        }
        assert!(check_nesting("/* /* */ }").is_err());
        assert!(check_nesting("/* {").is_err());
        // What is not a bracket does not count.
        assert!(check_nesting(&"// a < b {\n/* < */ '{' ".repeat(200)).is_ok());
    }

    #[test]
    fn the_message_type_is_found_by_position() {
        let s = schema(
            1,
            "message A { int32 x = 1; message In { int32 y = 1; } } message B {}",
        );
        let plan = plan(&s, &s).unwrap();
        let value = Ok(vec![Value::Int(5)]);
        assert_eq!(plan.decode(&[0, 0x08, 5]), value);
        // The same, written out: one number, and it is 0.
        assert_eq!(plan.decode(&[2, 0, 0x08, 5]), value);
        for (bytes, name) in [(&[2, 2][..], "'B'"), (&[4, 0, 0], "'A.In'")] {
            let Err(Failure::Mismatch(e)) = plan.decode(bytes) else {
                panic!("{name}");
            };
            assert!(e.contains(name), "{e}");
        }
        for bad in [&[2][..], &[2, 9], &[1], &[4, 2, 0], &[0xff; 12]] {
            assert_eq!(plan.decode(bad), Err(Failure::Corrupt), "{bad:?}");
        }
    }

    #[test]
    fn imports_are_found() {
        let mut s = schema(
            1,
            r#"import "shop/money.proto"; import "google/type/date.proto";
               import "confluent/meta.proto"; import "confluent/type/decimal.proto";
               message M {
                   shop.Money price = 1; google.type.Date day = 2;
                   confluent.type.Decimal exact = 3 [(confluent.field_meta).doc = "x"];
               }"#,
        );
        let e = Columns::new(&s).unwrap_err();
        assert!(e.contains("shop/money.proto"), "{e}");
        s.references.push(Reference {
            name: "shop/money.proto".into(),
            text: "syntax = \"proto3\"; package shop; message Money { int64 cents = 1; }".into(),
        });
        assert_eq!(Columns::new(&s).unwrap().targets.len(), 3);
        for (name, _) in BUILT_IN {
            let one = schema(
                1,
                &format!("import \"{name}\"; message M {{ int32 x = 1; }}"),
            );
            assert_eq!(Columns::new(&one).unwrap().targets.len(), 1, "{name}");
        }
    }
}
