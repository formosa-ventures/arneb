//! Columns that come from the messages' schema, and how a scan fills them.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use arneb_common::types::ColumnInfo;
use bytes::Bytes;
use kafka_protocol::records::Record;
use serde::{Deserialize, Serialize};

use crate::avro;
use crate::records::{columns, Source};
use crate::registry::{Kind, Registered, Registry};
use crate::value::Value;

/// The latest schemas of a topic's key and value when the query was planned.
#[derive(Debug, Default, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Schemas {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) key: Option<Registered>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) message: Option<Registered>,
}

impl Schemas {
    /// Looks up the subjects of a topic, named `<topic>-key` and
    /// `<topic>-value`.
    pub(crate) async fn look_up(registry: &Registry, topic: &str) -> Result<Self, String> {
        let (key, message) = (format!("{topic}-key"), format!("{topic}-value"));
        let (key, message) = futures::try_join!(registry.latest(&key), registry.latest(&message))?;
        Ok(Self { key, message })
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.key.is_none() && self.message.is_none()
    }
}

/// The columns of a topic: those every topic has, then one for each field of
/// the message and of the key.
#[derive(Debug)]
pub(crate) struct Table {
    pub(crate) columns: Vec<ColumnInfo>,
    pub(crate) message: Format,
    pub(crate) key: Format,
}

/// How the bytes of the keys or of the messages are read.
#[derive(Debug, Clone)]
pub(crate) enum Format {
    /// As text.
    Text,
    /// As text after the ID of its schema.
    Json,
    Avro {
        columns: Arc<avro::Columns>,
        /// Position of the first of them in the table.
        first: usize,
    },
}

impl Table {
    /// Every node gets the same columns from the same schemas. `left_out` is
    /// called with the schema and the fields that are not columns.
    pub(crate) fn new(
        schemas: &Schemas,
        mut left_out: impl FnMut(&Registered, &[String]),
    ) -> Result<Self, String> {
        let mut all = columns();
        let mut formats = Vec::with_capacity(2);
        // The message first: its fields keep their names if the key has some
        // of the same.
        for (schema, prefix) in [(&schemas.message, "_message_"), (&schemas.key, "_key_")] {
            let Some(schema) = schema else {
                formats.push(Format::Text);
                continue;
            };
            formats.push(match schema.kind {
                Kind::Json => Format::Json,
                Kind::Protobuf => Format::Text,
                Kind::Avro => {
                    let texts: Vec<String> =
                        schema.references.iter().map(|r| r.text.clone()).collect();
                    let columns = avro::Schema::parse(&schema.text, &texts)
                        .and_then(|s| avro::Columns::new(&s, &format!("{prefix}value")))
                        .map_err(|e| format!("schema {}: {e}", schema.id))?;
                    if !columns.left_out.is_empty() {
                        left_out(schema, &columns.left_out);
                    }
                    let first = all.len();
                    for target in &columns.targets {
                        let name = unused_name(&all, &target.name, prefix);
                        all.push(ColumnInfo {
                            name,
                            data_type: target.data_type.clone(),
                            // A tombstone has no fields at all.
                            nullable: true,
                        });
                    }
                    Format::Avro {
                        columns: Arc::new(columns),
                        first,
                    }
                }
            });
        }
        let mut formats = formats.into_iter();
        let mut next = || formats.next().unwrap_or(Format::Text);
        Ok(Self {
            message: next(),
            key: next(),
            columns: all,
        })
    }

    pub(crate) fn format(&self, source: Source) -> &Format {
        match source {
            Source::Key => &self.key,
            Source::Message => &self.message,
        }
    }

    /// Where the values of a column after the first ones come from: the key
    /// or the message, and which field.
    pub(crate) fn field(&self, column: usize) -> Option<(Source, usize)> {
        [Source::Message, Source::Key]
            .into_iter()
            .find_map(|source| match self.format(source) {
                Format::Avro { columns, first } => column
                    .checked_sub(*first)
                    .filter(|i| *i < columns.targets.len())
                    .map(|i| (source, i)),
                _ => None,
            })
    }
}

fn unused_name(taken: &[ColumnInfo], name: &str, prefix: &str) -> String {
    let is_taken = |n: &str| taken.iter().any(|c| c.name.eq_ignore_ascii_case(n));
    let mut name = name.to_string();
    if is_taken(&name) {
        name = format!("{prefix}{name}");
    }
    while is_taken(&name) {
        name.push('_');
    }
    name
}

/// Splits off the ID of the schema that a serializer writes before a message.
fn schema_id(bytes: &[u8]) -> Option<(i32, &[u8])> {
    let (head, rest) = bytes.split_first_chunk::<5>()?;
    let [0, id @ ..] = head else {
        return None;
    };
    Some((i32::from_be_bytes(*id), rest))
}

/// The text of a JSON message, which may have a schema ID before it.
pub(crate) fn json_text(bytes: &[u8]) -> &[u8] {
    // No JSON text starts with the zero byte that the ID starts with.
    schema_id(bytes).map_or(bytes, |(_, rest)| rest)
}

/// Decodes the keys or the messages of one scan partition.
pub(crate) struct Decoder {
    source: Source,
    columns: Arc<avro::Columns>,
    registry: Arc<Registry>,
    /// By schema ID.
    plans: HashMap<i32, avro::Plan>,
}

impl Decoder {
    pub(crate) fn new(
        source: Source,
        columns: Arc<avro::Columns>,
        registry: Arc<Registry>,
    ) -> Self {
        Self {
            source,
            columns,
            registry,
            plans: HashMap::new(),
        }
    }

    pub(crate) fn source(&self) -> Source {
        self.source
    }

    /// Looks up the schemas of `records` that were not seen yet.
    pub(crate) async fn prepare(
        &mut self,
        records: impl Iterator<Item = &Record>,
    ) -> Result<(), String> {
        let mut new: HashSet<i32> = HashSet::new();
        for record in records {
            let id = self.source.of(record).and_then(|b| schema_id(b));
            if let Some((id, _)) = id.filter(|(id, _)| !self.plans.contains_key(id)) {
                if new.insert(id) {
                    let plan = self.plan(id).await.map_err(|e| {
                        format!("{} at offset {}: {e}", self.source.as_str(), record.offset)
                    })?;
                    self.plans.insert(id, plan);
                }
            }
        }
        Ok(())
    }

    async fn plan(&self, id: i32) -> Result<avro::Plan, String> {
        let schema = self.registry.by_id(id).await?;
        let cannot = |e: String| {
            format!("messages with schema {id} cannot be read as the latest schema: {e}")
        };
        if schema.kind != Kind::Avro {
            return Err(cannot(format!("it is a {} schema", schema.kind.as_str())));
        }
        let texts: Vec<String> = schema.references.iter().map(|r| r.text.clone()).collect();
        let writer = avro::Schema::parse(&schema.text, &texts).map_err(cannot)?;
        avro::Plan::new(Arc::new(writer), &self.columns).map_err(cannot)
    }

    /// The fields of a record that [`prepare`](Self::prepare) has seen;
    /// `None` if it cannot be decoded, and no fields if it has no bytes.
    pub(crate) fn decode<'a>(
        &'a self,
        record: &'a Record,
    ) -> Result<Option<Vec<Value<'a>>>, String> {
        let Some(bytes) = self.source.of(record).map(Bytes::as_ref) else {
            return Ok(Some(Vec::new()));
        };
        let Some((plan, rest)) =
            schema_id(bytes).and_then(|(id, rest)| Some((self.plans.get(&id)?, rest)))
        else {
            return Ok(None);
        };
        match plan.decode(rest) {
            Ok(values) => Ok(Some(values)),
            Err(avro::Failure::Corrupt) => Ok(None),
            Err(avro::Failure::Mismatch(e)) => Err(format!(
                "{} at offset {} cannot be read as the latest schema: {e}",
                self.source.as_str(),
                record.offset
            )),
        }
    }
}
