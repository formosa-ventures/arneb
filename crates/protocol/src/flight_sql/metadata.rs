//! Metadata is resolved against the caller's current access rules on every fetch.
use super::{encode, execution_status};
use arneb_common::error::CatalogError;
use arneb_common::memory_pool::{batch_memory_size, MemoryConsumer, MemoryPool, MemoryReservation};
use arneb_common::types::TableReference;
use arneb_engine::{Engine, Session};
use arrow::array::StringArray;
use arrow::compute::kernels::comparison::like;
use arrow::datatypes::{Schema, SchemaRef};
use arrow_flight::sql::{
    metadata::{SqlInfoData, SqlInfoDataBuilder},
    Command, SqlInfo,
};
use arrow_flight::FlightData;
use futures::stream::{self, BoxStream};
use std::sync::{Arc, LazyLock};
use tonic::Status;

// Estimates per copy. Row overhead covers Arrow offsets, validity and sort indices.
const INITIAL_BUILDER_BYTES: usize = 512;
const CATALOG_ROW_BYTES: usize = 16;
const SCHEMA_ROW_BYTES: usize = 24;
const TABLE_ROW_BYTES: usize = 48;
const IPC_SCHEMA_BYTES: usize = 256;
const IPC_FIELD_BYTES: usize = 128;

static SQL_INFO: LazyLock<SqlInfoData> = LazyLock::new(|| {
    let mut data = SqlInfoDataBuilder::new();
    data.append(SqlInfo::FlightSqlServerName, "Arneb");
    data.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
    data.append(SqlInfo::FlightSqlServerReadOnly, true);
    data.append(SqlInfo::FlightSqlServerSql, true);
    data.append(SqlInfo::FlightSqlServerTransaction, 0i32);

    data.build().expect("static Flight SQL server capabilities")
});

pub(super) fn schema(command: Command) -> Result<SchemaRef, Status> {
    Ok(match command {
        Command::CommandGetCatalogs(q) => q.into_builder().schema(),
        Command::CommandGetDbSchemas(q) => q.into_builder().schema(),
        Command::CommandGetTables(q) => q.into_builder().schema(),
        Command::CommandGetTableTypes(q) => q.into_builder().schema(),
        Command::CommandGetSqlInfo(q) => q.into_builder(&SQL_INFO).schema(),
        _ => return Err(Status::unimplemented("unsupported Flight SQL command")),
    })
}

// Budget the builder and its sorted output before appending rows. IPC encoding
// takes over the finished batch when the consumer polls past the schema.
fn reserve(memory: &mut MemoryReservation, bytes: usize) -> Result<(), Status> {
    memory
        .try_grow(bytes.saturating_mul(2))
        .map_err(|err: arneb_common::error::ExecutionError| {
            Status::resource_exhausted(err.to_string())
        })
}

fn matching(
    mut names: Vec<String>,
    pattern: Option<&str>,
    memory: &mut MemoryReservation,
) -> Result<Vec<String>, Status> {
    let Some(pattern) = pattern else {
        return Ok(names);
    };

    let saved = memory.size();
    let bytes = names
        .iter()
        .map(|name: &String| name.len() + size_of::<i32>() + 1)
        .sum::<usize>();
    reserve(memory, bytes)?;

    // Apply the same Arrow LIKE kernel as GetTablesBuilder before visiting providers.
    let values = StringArray::from_iter_values(&names);
    let keep = like(&values, &StringArray::new_scalar(pattern)).map_err(
        |_: arrow::error::ArrowError| Status::invalid_argument("invalid metadata pattern"),
    )?;

    let mut matches = keep.values().iter();
    names.retain(|_: &String| matches.next().unwrap_or(false));

    memory.shrink(memory.size() - saved);

    Ok(names)
}

pub(super) async fn fetch(
    engine: &Engine,
    session: &Session,
    command: Command,
    pool: Arc<dyn MemoryPool>,
    limits: super::Limits,
) -> Result<BoxStream<'static, Result<FlightData, Status>>, Status> {
    let root = engine.session_catalogs(session).map_err(execution_status)?;
    let mut memory = MemoryConsumer::new("flight-sql-metadata").register(pool.clone());

    // Account for the initial Arrow builders even for an empty result.
    reserve(&mut memory, INITIAL_BUILDER_BYTES)?;

    let catalogs = |filter: &Option<String>| {
        root.visible_catalog_names()
            .into_iter()
            .filter(|name: &String| filter.as_ref().is_none_or(|f: &String| f == name))
            .collect::<Vec<_>>()
    };
    let error = |e: arneb_common::error::CatalogError| execution_status(e.into());

    let batch = match command {
        Command::CommandGetCatalogs(q) => {
            let mut b = q.into_builder();

            for name in root.visible_catalog_names() {
                reserve(&mut memory, name.len() + CATALOG_ROW_BYTES)?;
                b.append(name);
            }

            b.build()
        }
        Command::CommandGetDbSchemas(mut q) => {
            let names = catalogs(&q.catalog);
            q.catalog = None;
            let pattern = q.db_schema_filter_pattern.take();
            let mut b = q.into_builder();

            for name in names {
                let schemas = root.try_visible_schema_names(&name).await.map_err(error)?;

                for schema in matching(schemas, pattern.as_deref(), &mut memory)? {
                    reserve(&mut memory, name.len() + schema.len() + SCHEMA_ROW_BYTES)?;
                    b.append(&name, schema);
                }
            }

            b.build()
        }
        Command::CommandGetTableTypes(q) => {
            let mut b = q.into_builder();
            b.append("TABLE");
            b.build()
        }
        Command::CommandGetTables(mut q) => {
            let names = if q.table_types.is_empty()
                || q.table_types.iter().any(|t: &String| t == "TABLE")
            {
                catalogs(&q.catalog)
            } else {
                Vec::new()
            };

            q.catalog = None;
            q.table_types.clear();
            let schema_filter = q.db_schema_filter_pattern.take();
            let table_filter = q.table_name_filter_pattern.take();
            let mut b = q.into_builder();
            let empty = Schema::empty();

            for name in names {
                let schemas = root.try_visible_schema_names(&name).await.map_err(error)?;

                for schema in matching(schemas, schema_filter.as_deref(), &mut memory)? {
                    let tables = root
                        .try_visible_table_names(&name, &schema)
                        .await
                        .map_err(error)?;

                    for table in matching(tables, table_filter.as_deref(), &mut memory)? {
                        let fields = if b.include_schema() {
                            let reference = TableReference {
                                catalog: Some(name.clone()),
                                schema: Some(schema.clone()),
                                table: table.clone(),
                            };

                            // A write privilege can make the name visible without
                            // granting permission to read the table's columns.
                            let provider = match root.resolve_table(&reference).await {
                                Ok(provider) => provider,
                                Err(CatalogError::AccessDenied(_)) => continue,
                                Err(err) => return Err(error(err)),
                            };

                            let columns = provider.schema();
                            let bytes = columns
                                .iter()
                                .map(|c: &arneb_common::types::ColumnInfo| {
                                    c.name.len() + IPC_FIELD_BYTES
                                })
                                .sum::<usize>();
                            reserve(&mut memory, bytes + IPC_SCHEMA_BYTES)?;

                            Some(arneb_execution::column_info_to_arrow_schema(&columns))
                        } else {
                            None
                        };
                        reserve(
                            &mut memory,
                            name.len() + schema.len() + table.len() + TABLE_ROW_BYTES,
                        )?;

                        b.append(
                            &name,
                            &schema,
                            table,
                            "TABLE",
                            fields.as_deref().unwrap_or(&empty),
                        )
                        .map_err(
                            |_: arrow_flight::error::FlightError| {
                                Status::internal("could not encode table schema")
                            },
                        )?;
                    }
                }
            }

            b.build()
        }
        Command::CommandGetSqlInfo(q) => q.into_builder(&SQL_INFO).build(),
        _ => return Err(Status::unimplemented("unsupported metadata ticket")),
    };

    let batch = batch.map_err(|_: arrow_flight::error::FlightError| {
        Status::internal("could not build Flight SQL metadata")
    })?;
    memory.try_resize(batch_memory_size(&batch)).map_err(
        |e: arneb_common::error::ExecutionError| Status::resource_exhausted(e.to_string()),
    )?;

    let schema = batch.schema();
    let batches = stream::once(async move {
        drop(memory);

        Ok(batch)
    });

    Ok(encode(
        schema,
        batches,
        pool,
        limits.frame_bytes,
        limits.row_bytes,
    ))
}
