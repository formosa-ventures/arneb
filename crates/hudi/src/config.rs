//! `hoodie.properties`: what kind of table it is.

use std::collections::HashMap;

use arneb_common::error::ConnectorError;

/// How a partition column's value is written in the path of a partition.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct PartitionField {
    pub name: String,
    /// The path has the column's value as it is. Otherwise a key generator
    /// made something else of it, the day of a timestamp, for example.
    pub plain: bool,
}

/// The properties of a table that reading it depends on.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct TableConfig {
    /// The directory of the timeline, below the table's.
    pub timeline: String,
    /// Names in the timeline have the time an action completed.
    pub completion_times: bool,
    pub partition_fields: Vec<PartitionField>,
    /// Path segments of partitions are `column=value`.
    pub hive_style: bool,
    pub url_encoded: bool,
    /// Data files do not have the partition columns.
    pub partition_columns_dropped: bool,
    /// The schema the table was created with, for when no commit has one.
    pub create_schema: Option<String>,
}

fn unsupported(what: String) -> ConnectorError {
    ConnectorError::UnsupportedOperation(what)
}

impl TableConfig {
    /// Reads the text of `hoodie.properties`. Fails for a table that Arneb
    /// cannot read.
    pub(crate) fn parse(text: &str) -> Result<Self, ConnectorError> {
        let properties = parse_properties(text);
        let get = |key: &str| {
            let value = properties.get(key).map(|v| v.trim());
            value.filter(|v| !v.is_empty())
        };
        let is = |key: &str| get(key).is_some_and(|v| v.eq_ignore_ascii_case("true"));

        let table_type = get("hoodie.table.type").unwrap_or("COPY_ON_WRITE");
        if !table_type.eq_ignore_ascii_case("COPY_ON_WRITE") {
            return Err(unsupported(format!(
                "Hudi tables of type {table_type} cannot be read, only COPY_ON_WRITE: \
                 their latest changes are in log files"
            )));
        }
        let version = get("hoodie.table.version").unwrap_or("0");
        if !["6", "8", "9"].contains(&version) {
            return Err(unsupported(format!(
                "Hudi table version {version} cannot be read, only 6, 8 and 9"
            )));
        }
        let format = get("hoodie.table.base.file.format").unwrap_or("PARQUET");
        if !format.eq_ignore_ascii_case("PARQUET")
            || is("hoodie.table.multiple.base.file.formats.enable")
        {
            return Err(unsupported(
                "Hudi tables with data files that are not Parquet cannot be read".to_string(),
            ));
        }
        if get("hoodie.bootstrap.base.path").is_some() {
            return Err(unsupported(
                "bootstrapped Hudi tables cannot be read: they have data in another table's files"
                    .to_string(),
            ));
        }
        if let Some(format) = get("hoodie.table.format") {
            if !format.eq_ignore_ascii_case("native") {
                return Err(unsupported(format!(
                    "Hudi tables kept in the format '{format}' cannot be read"
                )));
            }
        }

        let layout = match get("hoodie.timeline.layout.version") {
            Some(layout) => layout,
            None if version == "6" => "1",
            None => "2",
        };
        let (completion_times, timeline) = match layout {
            "1" => (false, ".hoodie".to_string()),
            "2" => {
                let directory = get("hoodie.timeline.path").unwrap_or("timeline");
                (true, format!(".hoodie/{directory}"))
            }
            other => {
                return Err(unsupported(format!(
                    "Hudi timeline layout version {other} cannot be read"
                )))
            }
        };

        let keys = KeyGenerator::of(
            get("hoodie.table.keygenerator.type"),
            get("hoodie.table.keygenerator.class"),
        );
        let fields = get("hoodie.table.partition.fields").unwrap_or_default();
        let fields = fields.split(',').map(str::trim).filter(|f| !f.is_empty());
        Ok(Self {
            timeline,
            completion_times,
            partition_fields: fields.map(|f| keys.field(f)).collect(),
            hive_style: is("hoodie.datasource.write.hive_style_partitioning"),
            url_encoded: is("hoodie.datasource.write.partitionpath.urlencode"),
            partition_columns_dropped: is("hoodie.datasource.write.drop.partition.columns"),
            create_schema: get("hoodie.table.create.schema").map(str::to_string),
        })
    }
}

/// What the table's key generator puts in partition paths.
#[derive(Debug, Clone, Copy, PartialEq)]
enum KeyGenerator {
    /// Values as they are.
    Plain,
    /// What is said with each field.
    Custom,
    Other,
}

impl KeyGenerator {
    fn of(key_type: Option<&str>, class: Option<&str>) -> Self {
        if let Some(key_type) = key_type {
            return match key_type.to_ascii_uppercase().trim_end_matches("_AVRO") {
                "SIMPLE" | "COMPLEX" => Self::Plain,
                "CUSTOM" => Self::Custom,
                _ => Self::Other,
            };
        }
        match class.and_then(|c| c.rsplit('.').next()) {
            Some(
                "SimpleKeyGenerator"
                | "ComplexKeyGenerator"
                | "SimpleAvroKeyGenerator"
                | "ComplexAvroKeyGenerator",
            ) => Self::Plain,
            Some("CustomKeyGenerator" | "CustomAvroKeyGenerator") => Self::Custom,
            _ => Self::Other,
        }
    }

    /// The partition field `field`, with a custom key generator `name:type`.
    fn field(self, field: &str) -> PartitionField {
        let (name, kind) = match field.rsplit_once(':') {
            Some((name, kind)) => (name, Some(kind)),
            None => (field, None),
        };
        PartitionField {
            name: name.to_string(),
            plain: match self {
                Self::Plain => kind.is_none(),
                Self::Custom => kind.is_some_and(|k| k.eq_ignore_ascii_case("simple")),
                Self::Other => false,
            },
        }
    }
}

/// The entries of a Java properties file, as Hudi writes it: one per line,
/// with `\` before characters that mean something.
fn parse_properties(text: &str) -> HashMap<String, String> {
    let mut entries = HashMap::new();
    for line in text.lines() {
        let line = line.trim_start();
        if line.is_empty() || line.starts_with(['#', '!']) {
            continue;
        }
        let (mut key, mut value) = (String::new(), None::<String>);
        let mut chars = line.chars();
        while let Some(c) = chars.next() {
            let c = match c {
                '=' | ':' if value.is_none() => {
                    value = Some(String::new());
                    continue;
                }
                '\\' => match chars.next() {
                    Some('u') => {
                        let digits: String = chars.by_ref().take(4).collect();
                        let unit = u32::from_str_radix(&digits, 16).ok();
                        unit.and_then(char::from_u32)
                            .unwrap_or(char::REPLACEMENT_CHARACTER)
                    }
                    Some('n') => '\n',
                    Some('t') => '\t',
                    Some('r') => '\r',
                    Some('f') => '\u{c}',
                    Some(c) => c,
                    None => break,
                },
                c => c,
            };
            value.as_mut().unwrap_or(&mut key).push(c);
        }
        let value = value.unwrap_or_default().trim_start().to_string();
        entries.insert(key.trim_end().to_string(), value);
    }
    entries
}

#[cfg(test)]
mod tests {
    use super::*;

    const BASE: &str = "#comment\nhoodie.table.type=COPY_ON_WRITE\nhoodie.table.version=6\n";

    fn parse(more: &str) -> Result<TableConfig, String> {
        TableConfig::parse(&format!("{BASE}{more}")).map_err(|e| e.to_string())
    }

    #[test]
    fn escapes_are_undone() {
        let entries = parse_properties("a\\:b=c\\=d\\u00e9:e\n  k = v=w\nempty=\n!x=y\nbare");
        let get = |k: &str| entries.get(k).map(String::as_str);
        assert_eq!(get("a:b"), Some("c=dé:e"));
        assert_eq!(get("k"), Some("v=w"));
        assert_eq!(get("empty"), Some(""));
        assert_eq!(get("bare"), Some(""));
        assert_eq!(entries.len(), 4);
    }

    #[test]
    fn tables_that_need_more_are_refused() {
        for (more, says) in [
            ("hoodie.table.type=MERGE_ON_READ", "MERGE_ON_READ"),
            ("hoodie.table.version=5", "version 5"),
            ("hoodie.table.version=10", "version 10"),
            ("hoodie.table.base.file.format=ORC", "not Parquet"),
            (
                "hoodie.table.multiple.base.file.formats.enable=true",
                "not Parquet",
            ),
            ("hoodie.bootstrap.base.path=/other", "bootstrapped"),
            ("hoodie.table.format=iceberg", "'iceberg'"),
            ("hoodie.timeline.layout.version=3", "layout version 3"),
        ] {
            let e = parse(more).unwrap_err();
            assert!(e.contains(says), "{more}: {e}");
        }
        parse("hoodie.table.base.file.format=PARQUET\nhoodie.table.format=native").unwrap();
    }

    #[test]
    fn the_timeline_moved_in_layout_2() {
        let config = parse("").unwrap();
        assert_eq!(
            (config.timeline.as_str(), config.completion_times),
            (".hoodie", false)
        );
        let config = parse("hoodie.table.version=8\nhoodie.timeline.path=t").unwrap();
        assert_eq!(
            (config.timeline.as_str(), config.completion_times),
            (".hoodie/t", true)
        );
    }

    #[test]
    fn only_some_key_generators_keep_values() {
        let plain = |more: &str| -> Vec<bool> {
            let config = parse(&format!("hoodie.table.partition.fields={more}")).unwrap();
            config.partition_fields.iter().map(|f| f.plain).collect()
        };
        let class = "hoodie.table.keygenerator.class=org.apache.hudi.keygen";
        assert_eq!(
            plain("a,b\nhoodie.table.keygenerator.type=COMPLEX"),
            [true; 2]
        );
        assert_eq!(plain(&format!("a\n{class}.SimpleKeyGenerator")), [true]);
        assert_eq!(
            plain(&format!("a\n{class}.TimestampBasedKeyGenerator")),
            [false]
        );
        assert_eq!(
            plain("a\\:SIMPLE,b\\:TIMESTAMP\nhoodie.table.keygenerator.type=CUSTOM"),
            [true, false]
        );
        assert_eq!(plain(&format!("a\n{class}.CustomKeyGenerator")), [false]);
        assert_eq!(plain("a"), [false]);
    }
}
