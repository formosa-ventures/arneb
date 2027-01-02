//! Apache Hive Metastore adapter over Thrift.

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;

use async_trait::async_trait;
use hive_metastore::{
    ColumnStatisticsData, Database, GetTableRequest, MetaException, PartitionsRequest,
    TableStatsRequest, ThriftHiveMetastoreClient, ThriftHiveMetastoreClientBuilder,
    ThriftHiveMetastoreGetAllDatabasesException, ThriftHiveMetastoreGetAllTablesException,
    ThriftHiveMetastoreGetDatabaseException, ThriftHiveMetastoreGetPartitionsReqException,
    ThriftHiveMetastoreGetTableReqException,
};
use pilota::FastStr;
use tracing::debug;
use volo_thrift::MaybeException;

use arneb_catalog::ColumnStatistics;
use arneb_common::error::ConnectorError;
use arneb_common::types::ColumnInfo;

use crate::datasource::{HiveFileFormat, HivePartition};
use crate::metastore::{
    data_columns, delta_location, extract_table_stats, partition_column, HiveTableMeta, Metastore,
};

/// Thin wrapper around the Volo-based `hive_metastore` Thrift client.
///
/// All methods translate Thrift errors and HMS exceptions into
/// [`ConnectorError`] for uniform error handling.
pub struct HmsClient {
    pub(crate) client: ThriftHiveMetastoreClient,
}

impl fmt::Debug for HmsClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HmsClient").finish_non_exhaustive()
    }
}

impl HmsClient {
    /// Connect to a Hive Metastore at the given `host:port` address.
    /// Accepts either a literal `IP:port` (e.g. `127.0.0.1:9083`) or a
    /// DNS hostname (e.g. `hive-metastore:9083` for docker-compose
    /// service names, k8s service DNS, or any other resolvable host).
    pub async fn new(uri: &str) -> Result<Self, ConnectorError> {
        // `volo`'s ThriftClient `.address()` takes a `SocketAddr`,
        // which `<str>::parse()` only accepts as an IP literal. To
        // support hostnames we resolve via tokio's async resolver
        // first and pick the first address — matches the behaviour
        // of `TcpStream::connect("host:port")`.
        let addr: SocketAddr = tokio::net::lookup_host(uri)
            .await
            .map_err(|e: std::io::Error| {
                ConnectorError::ConnectionFailed(format!("invalid HMS address '{uri}': {e}"))
            })?
            .next()
            .ok_or_else(|| {
                ConnectorError::ConnectionFailed(format!(
                    "HMS address '{uri}' resolved to zero addresses"
                ))
            })?;

        let client = ThriftHiveMetastoreClientBuilder::new("hive_metastore")
            .make_codec(volo_thrift::codec::default::DefaultMakeCodec::buffered())
            .address(addr)
            .build();

        debug!("connected to Hive Metastore at {addr}");
        Ok(Self { client })
    }

    /// Return all database names from HMS.
    pub async fn get_all_databases(&self) -> Result<Vec<String>, ConnectorError> {
        let result =
            self.client
                .get_all_databases()
                .await
                .map_err(|e: volo_thrift::ClientError| {
                    ConnectorError::ConnectionFailed(format!("HMS get_all_databases failed: {e}"))
                })?;

        match result {
            MaybeException::Ok(dbs) => {
                Ok(dbs.into_iter().map(|s: FastStr| s.to_string()).collect())
            }
            // Refused by an authorization plugin: nothing this user may
            // see, as for `get_database` and `get_all_tables`.
            MaybeException::Exception(ThriftHiveMetastoreGetAllDatabasesException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_all_databases: {ex:?}");
                Ok(Vec::new())
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_all_databases exception: {ex:?}"
            ))),
        }
    }

    /// Database `name` as HMS returns it, or `None` when HMS answers
    /// that it does not exist. HMS normalizes the identifier it is given
    /// (trims and lowercases it, and reads a leading `@catalog#db` as a
    /// catalog-qualified name), so the returned name can differ from
    /// `name`. A malformed `@` name, and an authorization plugin's refusal
    /// (see [`is_authorization_denial`]), also read as `None`. Any other
    /// failure (transport, timeout, other `MetaException`) is an error,
    /// never "missing", for `@catalog#db` names too.
    pub async fn get_database(&self, name: &str) -> Result<Option<Database>, ConnectorError> {
        if name.starts_with('@') && !well_formed_catalog_qualified(name) {
            return Ok(None);
        }
        // The plain call, not `get_database_req`: HMS resolves the default
        // catalog for it exactly as it does for `get_all_tables`, which
        // this schema then lists with.
        let result = self
            .client
            .get_database(FastStr::from(name.to_string()))
            .await
            .map_err(|e: volo_thrift::ClientError| {
                ConnectorError::ConnectionFailed(format!("HMS get_database({name}) failed: {e}"))
            })?;
        match result {
            MaybeException::Ok(db) => Ok(Some(db)),
            MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O1(_)) => Ok(None),
            MaybeException::Exception(ThriftHiveMetastoreGetDatabaseException::O2(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_database({name}): {ex:?}");
                Ok(None)
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_database({name}) exception: {ex:?}"
            ))),
        }
    }

    /// Return all table names in the given database.
    pub async fn get_all_tables(&self, db: &str) -> Result<Vec<String>, ConnectorError> {
        let result = self
            .client
            .get_all_tables(FastStr::from(db.to_string()))
            .await
            .map_err(|e: volo_thrift::ClientError| {
                ConnectorError::ConnectionFailed(format!("HMS get_all_tables({db}) failed: {e}"))
            })?;

        match result {
            MaybeException::Ok(tables) => {
                Ok(tables.into_iter().map(|s: FastStr| s.to_string()).collect())
            }
            // Refused by an authorization plugin: nothing this user may see.
            MaybeException::Exception(ThriftHiveMetastoreGetAllTablesException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                debug!("HMS refused get_all_tables({db}): {ex:?}");
                Ok(Vec::new())
            }
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_all_tables({db}) exception: {ex:?}"
            ))),
        }
    }

    /// Fetch full table metadata and convert HMS column types to Arneb types.
    ///
    /// Uses `get_table_req` (the `_req` variant introduced in Hive 3.x). The
    /// legacy `get_table(dbname, tbl_name)` method was removed in HMS 4.0
    /// (HIVE-26537), so Arneb must use this form to support HMS 4.x and 5.x.
    pub async fn get_table(&self, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError> {
        let hms_table = self.fetch_table(db, table).await?;

        // The stored names are the identity access rules are checked on:
        // refuse a response without them rather than guess at how HMS
        // normalized the requested ones.
        let stored = |name: Option<&FastStr>, what: &str| {
            name.map(|n: &FastStr| n.to_string())
                .filter(|n: &String| !n.is_empty())
                .ok_or_else(|| {
                    ConnectorError::ReadError(format!(
                        "HMS table {db}.{table} came back without a {what}"
                    ))
                })
        };
        let db_name = stored(hms_table.db_name.as_ref(), "db_name")?;
        let table_name = stored(hms_table.table_name.as_ref(), "tbl_name")?;
        let parameters = hms_table.parameters;
        let sd = hms_table.sd.ok_or_else(|| {
            ConnectorError::ReadError(format!("table {db}.{table} has no storage descriptor"))
        })?;

        let location = sd
            .location
            .map(|s: FastStr| s.to_string())
            .unwrap_or_default();
        let input_format = sd
            .input_format
            .map(|s: FastStr| s.to_string())
            .unwrap_or_default();
        let serde_lib = sd
            .serde_info
            .as_ref()
            .and_then(|s: &hive_metastore::SerDeInfo| s.serialization_lib.as_ref())
            .map(|s: &FastStr| s.to_string())
            .unwrap_or_default();

        let hms_cols = sd.cols.unwrap_or_default();
        let (columns, data_ordinals) = convert_field_schemas(&hms_cols, db, table);

        let parameters = parameters
            .unwrap_or_default()
            .into_iter()
            .map(|(key, value): (FastStr, FastStr)| (key.to_string(), value.to_string()))
            .collect();
        let (row_count, size_bytes) = extract_table_stats(&parameters);
        let path = sd
            .serde_info
            .as_ref()
            .and_then(|serde: &hive_metastore::SerDeInfo| serde.parameters.as_ref()?.get("path"))
            .map(|path: &FastStr| path.as_str());
        let delta_location = delta_location(&parameters, path, &location);

        let partition_columns =
            if delta_location.is_some() || arneb_iceberg::is_iceberg_table(&parameters) {
                Vec::new()
            } else {
                partition_keys(&hms_table.partition_keys.unwrap_or_default())?
            };

        Ok(HiveTableMeta {
            delta_location,
            db_name,
            table_name,
            columns,
            data_ordinals,
            location,
            input_format,
            serde_lib,
            partition_columns,
            row_count,
            size_bytes,
            column_stats: HashMap::new(),
            parameters,
        })
    }

    /// Fetch the raw HMS table, including the parameters needed for Iceberg commits.
    pub(crate) async fn fetch_table(
        &self,
        db: &str,
        table: &str,
    ) -> Result<hive_metastore::Table, ConnectorError> {
        let req = GetTableRequest {
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            capabilities: None,
            cat_name: None,
            valid_write_id_list: None,
            get_column_stats: None,
            processor_capabilities: None,
            processor_identifier: None,
            engine: None,
            id: None,
        };

        let result =
            self.client
                .get_table_req(req)
                .await
                .map_err(|e: volo_thrift::ClientError| {
                    ConnectorError::ConnectionFailed(format!(
                        "HMS get_table_req({db}.{table}) failed: {e}"
                    ))
                })?;

        match result {
            MaybeException::Ok(resp) => Ok(resp.table),
            MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O2(ex)) => Err(
                ConnectorError::TableNotFound(format!("HMS get_table_req({db}.{table}): {ex:?}")),
            ),
            MaybeException::Exception(ThriftHiveMetastoreGetTableReqException::O1(ex))
                if is_authorization_denial(&ex) =>
            {
                Err(ConnectorError::TableNotFound(format!(
                    "HMS refused get_table_req({db}.{table}): {ex:?}"
                )))
            }
            // Any other `MetaException`: HMS failed to answer, which is
            // not a missing table.
            MaybeException::Exception(ex) => Err(ConnectorError::ConnectionFailed(format!(
                "HMS get_table_req({db}.{table}) exception: {ex:?}"
            ))),
        }
    }

    /// Fetch each partition's ordered values, storage location and format.
    ///
    /// Uses `get_partitions_req`, the request form HMS 4.x serves, and skips
    /// the per-partition column schema to keep the response small.
    pub async fn get_partitions(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Vec<HivePartition>, ConnectorError> {
        let req = PartitionsRequest {
            cat_name: None,
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            max_parts: Some(-1),
            valid_write_id_list: None,
            id: None,
            skip_column_schema_for_partition: Some(true),
            include_param_key_pattern: None,
            exclude_param_key_pattern: None,
        };
        let result =
            self.client
                .get_partitions_req(req)
                .await
                .map_err(|e: volo_thrift::ClientError| {
                    ConnectorError::ConnectionFailed(format!(
                        "HMS get_partitions_req({db}.{table}) failed: {e}"
                    ))
                })?;
        // Classified as `get_table` is: the table dropped since (or a
        // refusal) reads as missing, any other failure is an outage, never
        // a missing table.
        let partitions = match result {
            MaybeException::Ok(resp) => resp.partitions,
            MaybeException::Exception(ThriftHiveMetastoreGetPartitionsReqException::O1(ex)) => {
                return Err(ConnectorError::TableNotFound(format!(
                    "HMS get_partitions_req({db}.{table}): {ex:?}"
                )));
            }
            MaybeException::Exception(ThriftHiveMetastoreGetPartitionsReqException::O2(ex))
                if is_authorization_denial(&ex) =>
            {
                return Err(ConnectorError::TableNotFound(format!(
                    "HMS refused get_partitions_req({db}.{table}): {ex:?}"
                )));
            }
            MaybeException::Exception(ex) => {
                return Err(ConnectorError::ConnectionFailed(format!(
                    "HMS get_partitions_req({db}.{table}) exception: {ex:?}"
                )));
            }
        };

        Ok(partitions.into_iter().map(hive_partition).collect())
    }
}

fn hive_partition(partition: hive_metastore::Partition) -> HivePartition {
    let descriptor = partition.sd.unwrap_or_default();
    let serde_lib = descriptor
        .serde_info
        .as_ref()
        .and_then(|info: &hive_metastore::SerDeInfo| info.serialization_lib.as_deref());

    HivePartition {
        values: partition
            .values
            .unwrap_or_default()
            .into_iter()
            .map(|value: FastStr| value.to_string())
            .collect(),
        location: descriptor.location.unwrap_or_default().to_string(),
        format: HiveFileFormat::declared_format(descriptor.input_format.as_deref(), serde_lib),
    }
}

#[async_trait]
impl Metastore for HmsClient {
    /// The stored name of the default-catalog database `name` resolves
    /// to; `None` when there is none.
    async fn resolve_database(&self, name: &str) -> Result<Option<String>, ConnectorError> {
        let Some(db) = self.get_database(name).await? else {
            return Ok(None);
        };
        let stored = stored_database_name(&db).ok_or_else(|| {
            ConnectorError::ReadError(format!("HMS database {name} came back without a name"))
        })?;

        // HMS read a catalog out of an `@catalog#db` name, but this schema
        // lists and reads its tables from the default catalog. Serve such a
        // name only when it names the default catalog's own database;
        // another catalog's reads as missing.
        if name.contains('@') {
            let plain = self.get_database(&stored).await?;
            if !same_catalog(&db, plain.as_ref()) {
                return Ok(None);
            }
        }

        Ok(Some(stored))
    }

    async fn get_all_databases(&self) -> Result<Vec<String>, ConnectorError> {
        HmsClient::get_all_databases(self).await
    }

    async fn get_all_tables(&self, db: &str) -> Result<Vec<String>, ConnectorError> {
        HmsClient::get_all_tables(self, db).await
    }

    async fn get_table(&self, db: &str, table: &str) -> Result<HiveTableMeta, ConnectorError> {
        HmsClient::get_table(self, db, table).await
    }

    async fn get_partitions(
        &self,
        db: &str,
        table: &str,
    ) -> Result<Vec<HivePartition>, ConnectorError> {
        HmsClient::get_partitions(self, db, table).await
    }

    async fn get_table_column_stats(
        &self,
        db: &str,
        table: &str,
        columns: &[ColumnInfo],
    ) -> Result<HashMap<String, ColumnStatistics>, ConnectorError> {
        if columns.is_empty() {
            return Ok(HashMap::new());
        }

        let col_names: Vec<FastStr> = columns
            .iter()
            .map(|c: &ColumnInfo| FastStr::from(c.name.clone()))
            .collect();
        let req = TableStatsRequest {
            db_name: FastStr::from(db.to_string()),
            tbl_name: FastStr::from(table.to_string()),
            col_names,
            cat_name: None,
            valid_write_id_list: None,
            engine: None,
            id: None,
        };

        let result = self.client.get_table_statistics_req(req).await.map_err(
            |e: volo_thrift::ClientError| {
                ConnectorError::ConnectionFailed(format!(
                    "HMS get_table_statistics_req({db}.{table}) failed: {e}"
                ))
            },
        )?;
        let stats_objs = match result {
            MaybeException::Ok(resp) => resp.table_stats,
            MaybeException::Exception(_) => return Ok(HashMap::new()),
        };

        let mut out = HashMap::with_capacity(stats_objs.len());
        for obj in stats_objs {
            let name = obj.col_name.to_string();
            let cs = convert_column_stats(&obj.stats_data);
            out.insert(name, cs);
        }

        Ok(out)
    }
}

/// HMS reports a null count but no row count in the column statistics.
/// Only a count of zero determines the fraction without a denominator.
fn convert_column_stats(data: &ColumnStatisticsData) -> ColumnStatistics {
    use ColumnStatisticsData::*;

    let (ndv, null_count) = match data {
        BooleanStats(s) => (Some(2), s.num_nulls),
        BinaryStats(s) => (None, s.num_nulls),
        LongStats(s) => (Some(s.num_d_vs), s.num_nulls),
        DoubleStats(s) => (Some(s.num_d_vs), s.num_nulls),
        StringStats(s) => (Some(s.num_d_vs), s.num_nulls),
        DecimalStats(s) => (Some(s.num_d_vs), s.num_nulls),
        DateStats(s) => (Some(s.num_d_vs), s.num_nulls),
        TimestampStats(s) => (Some(s.num_d_vs), s.num_nulls),
    };

    ColumnStatistics {
        ndv: ndv.map(|count: i64| count.max(0) as u64),
        null_fraction: (null_count == 0).then_some(0.0),
        ..Default::default()
    }
}

fn partition_keys(
    fields: &[hive_metastore::FieldSchema],
) -> Result<Vec<ColumnInfo>, ConnectorError> {
    fields
        .iter()
        .map(|field: &hive_metastore::FieldSchema| {
            partition_column(
                field.name.as_deref().unwrap_or_default().to_owned(),
                field.r#type.as_deref().unwrap_or_default(),
            )
        })
        .collect()
}

/// Convert a list of HMS `FieldSchema` to Arneb `ColumnInfo`.
///
/// Columns whose Hive type cannot be mapped are skipped with a warning
/// rather than failing the entire table.
fn convert_field_schemas(
    fields: &[hive_metastore::FieldSchema],
    db: &str,
    table: &str,
) -> (Vec<ColumnInfo>, Vec<usize>) {
    let fields = fields.iter().map(|field: &hive_metastore::FieldSchema| {
        let name = field.name.as_deref().unwrap_or_default().to_owned();
        let ty = field.r#type.as_deref().unwrap_or_default();

        (name, ty)
    });

    data_columns(fields, db, table)
}

/// Whether a `MetaException` is an HMS authorization plugin refusing the
/// request (Apache Ranger, storage-based or SQL-standard authorization)
/// rather than HMS failing to answer. Such an object reads as missing to
/// this user (a refused listing as empty), as it did before outages were
/// told apart from missing objects; any other `MetaException` (a
/// backing-database failure, an expired Kerberos ticket or token, ...) is
/// an outage.
///
/// HMS has no typed exception for a refusal, so it is recognized by the
/// explicit refusal phrases the plugins put in the message (a
/// case-insensitive substring match, since the phrase may follow a
/// wrapping exception's class name). Kept narrow on purpose: a bare
/// `AccessControlException` is not enough, because Hadoop raises it for
/// credential failures too (`Client cannot authenticate via:[TOKEN,
/// KERBEROS]`), and those are cluster-wide outages, not per-object
/// refusals. A refusal worded otherwise reads as an outage (the statement
/// fails loudly, nothing is read).
fn is_authorization_denial(ex: &MetaException) -> bool {
    let Some(message) = &ex.message else {
        return false;
    };
    let message = message.to_ascii_lowercase();
    // Authentication failures, never a refusal, whatever else they say.
    let authentication = [
        "cannot authenticate",
        "gssexception",
        "token is expired",
        "token has expired",
        "invalidtoken",
    ];
    if authentication.iter().any(|m: &&str| message.contains(m)) {
        return false;
    }
    [
        // Ranger: `Permission denied: user [alice] does not have [SELECT]
        // privilege on [db]`; HDFS/storage-based: `Permission denied:
        // user=alice, access=READ, ...`.
        "permission denied: user",
        // SQL-standard authorization (`HiveAccessControlException`):
        // `Permission denied: Principal [name=alice, type=USER] does not
        // have following privileges ...`.
        "permission denied: principal",
    ]
    .iter()
    .any(|phrase: &&str| message.contains(phrase))
}

/// Whether an `@`-prefixed database name is one HMS reads as
/// `@catalog#db` with both parts present. HMS rejects any other `@` name
/// with a `MetaException` (no `#`), or reads a trailing `#` / `!` as a
/// null / empty database: such a name names nothing, so it is answered
/// locally and every exception HMS raises for a well-formed one keeps its
/// meaning (missing, refused, or an outage).
fn well_formed_catalog_qualified(name: &str) -> bool {
    let Some((catalog, db)) = name.strip_prefix('@').and_then(|n: &str| n.split_once('#')) else {
        return false;
    };
    !catalog.is_empty() && !db.is_empty() && !name.ends_with('!')
}

/// The stored name of a database HMS returned; `None` (refused) when HMS
/// leaves it out, rather than guessing at its normalization.
fn stored_database_name(db: &Database) -> Option<String> {
    db.name
        .as_ref()
        .map(|n: &FastStr| n.to_string())
        .filter(|n: &String| !n.is_empty())
}

/// Whether `requested` (looked up as `@catalog#db`) is the database the
/// default catalog serves under the same name (`plain`). Refused when
/// either leaves its catalog out.
fn same_catalog(requested: &Database, plain: Option<&Database>) -> bool {
    match (
        requested.catalog_name.as_ref(),
        plain.and_then(|p: &Database| p.catalog_name.as_ref()),
    ) {
        (Some(requested), Some(default)) => requested == default,
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::catalog::HiveCatalogProvider;
    use arneb_catalog::CatalogProvider;
    use arneb_common::error::CatalogError;
    use arneb_common::types::DataType;
    use arneb_connectors::storage::StorageRegistry;
    use std::sync::Arc;

    #[test]
    fn null_count_without_row_count_does_not_imply_zero_fraction() {
        for (num_nulls, expected) in [(0, Some(0.0)), (7, None)] {
            let data = ColumnStatisticsData::LongStats(hive_metastore::LongColumnStatsData {
                num_nulls,
                num_d_vs: 12,
                ..Default::default()
            });

            let stats = convert_column_stats(&data);
            assert_eq!(stats.ndv, Some(12));
            assert_eq!(stats.null_fraction, expected);
        }
    }

    #[test]
    fn partition_keys_preserve_every_position() {
        let key = |name: &str, ty: &str| hive_metastore::FieldSchema {
            name: Some(name.to_owned().into()),
            r#type: Some(ty.to_owned().into()),
            comment: None,
        };

        assert!(partition_keys(&[key("p", "unknown")]).is_err());
        assert!(partition_keys(&[key("p", "int"), key("day", "unknown")]).is_err());
        assert_eq!(
            partition_keys(&[key("p", "int"), key("day", "date")])
                .unwrap()
                .len(),
            2
        );
    }

    /// However HMS normalized the requested name (`HR`, `"hr "`,
    /// `@hive#hr`), the schema is served and checked under the name HMS
    /// returned; a response without a name is refused.
    #[test]
    fn database_identity_is_the_name_hms_returned() {
        let returned = |name: Option<&str>| Database {
            name: name.map(|n: &str| FastStr::from(n.to_string())),
            ..Default::default()
        };
        // What HMS answers for `HR`, `"hr "` and `@hive#hr` alike.
        assert_eq!(
            stored_database_name(&returned(Some("hr"))).as_deref(),
            Some("hr")
        );
        assert_eq!(stored_database_name(&returned(None)), None);
        assert_eq!(stored_database_name(&returned(Some(""))), None);
    }

    #[test]
    fn hms_partition_preserves_format_and_default_location() {
        let partition = hive_partition(hive_metastore::Partition::default());
        assert!(partition.location.is_empty());
        assert_eq!(partition.format, None);

        let descriptor = hive_metastore::StorageDescriptor {
            location: Some("s3://lake/custom".into()),
            serde_info: Some(hive_metastore::SerDeInfo {
                serialization_lib: Some("OrcSerde".into()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let partition = hive_partition(hive_metastore::Partition {
            values: Some(vec!["1".into()]),
            sd: Some(descriptor),
            ..Default::default()
        });

        assert_eq!(partition.values, ["1"]);
        assert_eq!(partition.location, "s3://lake/custom");
        assert_eq!(partition.format, Some(HiveFileFormat::Orc));

        let text = hive_partition(hive_metastore::Partition {
            sd: Some(hive_metastore::StorageDescriptor {
                input_format: Some("TextInputFormat".into()),
                ..Default::default()
            }),
            ..Default::default()
        });

        assert!(matches!(text.format, Some(HiveFileFormat::Unsupported(_))));
    }

    #[test]
    fn convert_field_schemas_basic() {
        let fields = vec![
            hive_metastore::FieldSchema {
                name: Some("id".into()),
                r#type: Some("bigint".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("name".into()),
                r#type: Some("string".into()),
                comment: Some("user name".into()),
            },
            hive_metastore::FieldSchema {
                name: Some("amount".into()),
                r#type: Some("decimal(10,2)".into()),
                comment: None,
            },
        ];

        let (columns, _) = convert_field_schemas(&fields, "test_db", "test_table");
        assert_eq!(columns.len(), 3);
        assert_eq!(columns[0].name, "id");
        assert_eq!(columns[0].data_type, DataType::Int64);
        assert!(columns[0].nullable); // Hive default
        assert_eq!(columns[1].name, "name");
        assert_eq!(columns[1].data_type, DataType::Utf8);
        assert_eq!(columns[2].name, "amount");
        assert_eq!(
            columns[2].data_type,
            DataType::Decimal128 {
                precision: 10,
                scale: 2
            }
        );
    }

    #[test]
    fn convert_field_schemas_skips_unsupported() {
        let fields = vec![
            hive_metastore::FieldSchema {
                name: Some("id".into()),
                r#type: Some("int".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("tags".into()),
                r#type: Some("uniontype<int,string>".into()),
                comment: None,
            },
            hive_metastore::FieldSchema {
                name: Some("value".into()),
                r#type: Some("double".into()),
                comment: None,
            },
        ];

        let (columns, ordinals) = convert_field_schemas(&fields, "db", "tbl");
        assert_eq!(ordinals, [0, 2]);
        assert_eq!(columns.len(), 2);
        assert_eq!(columns[0].name, "id");
        assert_eq!(columns[0].data_type, DataType::Int32);
        assert_eq!(columns[1].name, "value");
        assert_eq!(columns[1].data_type, DataType::Float64);
    }

    #[test]
    fn convert_field_schemas_empty() {
        let (columns, _) = convert_field_schemas(&[], "db", "tbl");
        assert!(columns.is_empty());
    }

    /// Only an authorization plugin's refusal reads as missing; any other
    /// `MetaException` is an outage.
    #[test]
    fn only_authorization_refusals_read_as_missing() {
        let meta = |m: &str| MetaException {
            message: Some(FastStr::from(m.to_string())),
        };
        for refused in [
            "Permission denied: user [alice] does not have [SELECT] privilege on [restricted]",
            "Permission denied: Principal [name=alice, type=USER] does not have following \
             privileges for operation QUERY",
            "java.security.AccessControlException: Permission denied: user=alice, access=READ",
            "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAccessControlException: \
             Permission denied: Principal [name=alice, type=USER] does not have privileges",
        ] {
            assert!(is_authorization_denial(&meta(refused)), "{refused}");
        }
        for outage in [
            "Unable to fetch database: org.postgresql.util.PSQLException: Connection refused",
            "javax.jdo.JDOFatalDataStoreException: Communications link failure",
            "ERROR: permission denied for table DBS",
            // Credential failures: cluster-wide outages, not refusals.
            "org.apache.hadoop.security.AccessControlException: Client cannot authenticate \
             via:[TOKEN, KERBEROS]",
            "java.io.IOException: org.apache.hadoop.security.AccessControlException: \
             Permission denied: user=hive, Client cannot authenticate via:[TOKEN, KERBEROS]",
            "org.apache.hadoop.security.token.SecretManager$InvalidToken: token is expired",
            "javax.security.sasl.SaslException: GSS initiate failed [Caused by GSSException]",
            "org.apache.hadoop.hive.ql.security.authorization.plugin.HiveAuthzPluginException",
            "",
        ] {
            assert!(!is_authorization_denial(&meta(outage)), "{outage}");
        }
        assert!(!is_authorization_denial(&MetaException { message: None }));
    }

    /// A malformed `@` name is missing without asking HMS (the metastore
    /// here is unreachable); a well-formed one is asked, so an outage on
    /// it is an error, not a missing database.
    #[tokio::test]
    async fn catalog_qualified_names_are_missing_only_when_malformed() {
        for malformed in ["@", "@x", "@#", "@#db", "@hive#", "@hive#!"] {
            assert!(!well_formed_catalog_qualified(malformed), "{malformed:?}");
        }
        assert!(well_formed_catalog_qualified("@hive#sales"));
        let provider = HiveCatalogProvider::new(
            Arc::new(HmsClient::new("127.0.0.1:1").await.unwrap()),
            Arc::new(StorageRegistry::new()),
        );
        for malformed in ["@", "@x", "@hive#"] {
            assert!(
                provider.try_schema(malformed).await.unwrap().is_none(),
                "{malformed:?}"
            );
        }
        let err = provider.try_schema("@hive#sales").await.unwrap_err();
        assert!(matches!(err, CatalogError::Unavailable(_)), "{err}");
    }

    /// `@catalog#db` is served only when HMS puts it in the same catalog as
    /// the plain name `db` (the default catalog the tables are read from).
    #[test]
    fn catalog_qualified_names_must_name_the_default_catalog() {
        let db = |catalog: Option<&str>| Database {
            name: Some(FastStr::from("hr")),
            catalog_name: catalog.map(|c: &str| FastStr::from(c.to_string())),
            ..Default::default()
        };
        assert!(same_catalog(&db(Some("hive")), Some(&db(Some("hive")))));
        // `@spark#hr` while the default catalog's `hr` is in `hive`.
        assert!(!same_catalog(&db(Some("spark")), Some(&db(Some("hive")))));
        // The default catalog has no `hr`.
        assert!(!same_catalog(&db(Some("spark")), None));
        // A server that leaves the catalog out is refused.
        assert!(!same_catalog(&db(None), Some(&db(None))));
        assert!(!same_catalog(&db(Some("hive")), Some(&db(None))));
    }

    /// Smoke test: connect to real HMS and call get_all_databases.
    /// Requires: docker compose up -d (HMS on localhost:9083).
    #[tokio::test]
    #[ignore]
    async fn smoke_test_hms_connection() {
        let client = HmsClient::new("127.0.0.1:9083")
            .await
            .expect("failed to connect to HMS");
        let dbs = client
            .get_all_databases()
            .await
            .expect("get_all_databases failed");
        println!("HMS databases: {dbs:?}");
        assert!(
            !dbs.is_empty(),
            "HMS should have at least one database (default)"
        );
    }

    #[test]
    fn convert_all_primitive_hive_types() {
        let type_pairs = vec![
            ("tinyint", DataType::Int8),
            ("smallint", DataType::Int16),
            ("int", DataType::Int32),
            ("bigint", DataType::Int64),
            ("float", DataType::Float32),
            ("double", DataType::Float64),
            ("boolean", DataType::Boolean),
            ("string", DataType::Utf8),
            ("binary", DataType::Binary),
            ("date", DataType::Date32),
        ];

        for (hive_type, expected_dt) in type_pairs {
            let fields = vec![hive_metastore::FieldSchema {
                name: Some("col".into()),
                r#type: Some(hive_type.into()),
                comment: None,
            }];
            let (cols, _) = convert_field_schemas(&fields, "db", "tbl");
            assert_eq!(
                cols[0].data_type, expected_dt,
                "Hive type '{hive_type}' should map to {expected_dt:?}"
            );
        }
    }
}
