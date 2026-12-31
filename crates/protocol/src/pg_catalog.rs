//! PostgreSQL system catalog tables for pgwire clients (pg-catalog-tables).
//!
//! A statement that reads one of [`TABLES`] or [`INFO_SCHEMA_TABLES`] runs
//! in the engine over a read-only snapshot cached per connection.
//! The snapshot contains one catalog named after the session's
//! catalog (the PostgreSQL database), holding a `pg_catalog` schema and an
//! `information_schema` schema ([`INFO_SCHEMA_TABLES`]). The `pg_catalog`
//! tables also sit under the session's default schema, so unqualified
//! `FROM pg_class` resolves while `'nation'::regclass` still means the
//! session's table. Rows come from the session's access view, so objects
//! the user may not see are absent. Oids come from
//! [`arneb_common::pg_oid`], which `regclass` uses too.

use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arneb_catalog::{AccessRules, CatalogManager, SessionPrivileges, TablePrivilege};
use arneb_common::error::ArnebError;
use arneb_common::pg_oid::{self, PG_CATALOG, PG_TYPES};
use arneb_common::types::{ColumnInfo, DataType};
use arneb_connectors::memory::{MemoryCatalog, MemoryConnectorFactory, MemorySchema};
use arneb_connectors::ConnectorRegistry;
use arneb_execution::memory_pool::MemoryPool;
use arrow::datatypes::Field;

use crate::encoding::datatype_to_pg_type;
use crate::metadata::MetadataResponse;
use arneb_engine::memory_table::{s, Cell, TableBuilder, NULL};

/// The `pg_catalog` tables provided, with their columns. A trailing `#`
/// marks a `BIGINT` column, `?` a `BOOLEAN` one; the rest are `VARCHAR`. A
/// `[]` before that marker makes it an array (`indkey[]#` is `BIGINT[]`,
/// `reloptions[]` is `VARCHAR[]`).
const TABLES: &[(&str, &[&str])] = &[
    ("pg_namespace", &["oid#", "nspname", "nspowner#", "nspacl"]),
    (
        "pg_class",
        &[
            "oid#",
            "relname",
            "relnamespace#",
            "reltype#",
            "relowner#",
            "relam#",
            "reltablespace#",
            "relkind",
            "relpersistence",
            "relnatts#",
            "relchecks#",
            "relhasindex?",
            "relhasrules?",
            "relhastriggers?",
            "relhassubclass?",
            "relrowsecurity?",
            "relispartition?",
            "reloptions[]",
            "relpartbound",
        ],
    ),
    (
        "pg_attribute",
        &[
            "attrelid#",
            "attname",
            "atttypid#",
            "attnum#",
            "attlen#",
            "atttypmod#",
            "attndims#",
            "attnotnull?",
            "attisdropped?",
            "atthasdef?",
            "attidentity",
            "attgenerated",
            "attislocal?",
            "attinhcount#",
            "attcollation#",
        ],
    ),
    (
        "pg_type",
        &[
            "oid#",
            "typname",
            "typnamespace#",
            "typowner#",
            "typlen#",
            "typtype",
            "typcategory",
            "typdelim",
            "typrelid#",
            "typelem#",
            "typarray#",
            "typbasetype#",
            "typtypmod#",
            "typndims#",
            "typcollation#",
            "typnotnull?",
            "typisdefined?",
            "typdefault",
        ],
    ),
    (
        "pg_database",
        &[
            "oid#",
            "datname",
            "datdba#",
            "encoding#",
            "datcollate",
            "datctype",
            "datistemplate?",
            "datallowconn?",
            "datconnlimit#",
            "dattablespace#",
        ],
    ),
    (
        "pg_roles",
        &[
            "oid#",
            "rolname",
            "rolsuper?",
            "rolinherit?",
            "rolcreaterole?",
            "rolcreatedb?",
            "rolcanlogin?",
        ],
    ),
    ("pg_am", &["oid#", "amname", "amtype"]),
    ("pg_tablespace", &["oid#", "spcname", "spcowner#"]),
    (
        "pg_depend",
        &[
            "classid#",
            "objid#",
            "objsubid#",
            "refclassid#",
            "refobjid#",
            "refobjsubid#",
            "deptype",
        ],
    ),
    (
        "pg_description",
        &["objoid#", "classoid#", "objsubid#", "description"],
    ),
    ("pg_attrdef", &["oid#", "adrelid#", "adnum#", "adbin"]),
    (
        "pg_constraint",
        &[
            "oid#",
            "conname",
            "connamespace#",
            "contype",
            "conrelid#",
            "contypid#",
            "conindid#",
            "confrelid#",
            "convalidated?",
            "conkey[]#",
            "confkey[]#",
        ],
    ),
    (
        "pg_index",
        &[
            "indexrelid#",
            "indrelid#",
            "indisprimary?",
            "indisunique?",
            "indisvalid?",
            "indnkeyatts#",
            "indnullsnotdistinct?",
            "indexprs",
            "indpred",
            "indkey[]#",
            "indclass[]#",
            "indoption[]#",
        ],
    ),
    (
        "pg_sequence",
        &[
            "seqrelid#",
            "seqstart#",
            "seqincrement#",
            "seqmin#",
            "seqmax#",
            "seqcache#",
            "seqcycle?",
        ],
    ),
    (
        "pg_stat_user_tables",
        &["relid#", "schemaname", "relname", "n_live_tup#"],
    ),
    (
        "pg_enum",
        &["oid#", "enumtypid#", "enumsortorder#", "enumlabel"],
    ),
    (
        "pg_tables",
        &[
            "schemaname",
            "tablename",
            "tableowner",
            "tablespace",
            "hasindexes?",
            "hasrules?",
            "hastriggers?",
            "rowsecurity?",
        ],
    ),
    (
        "pg_views",
        &["schemaname", "viewname", "viewowner", "definition"],
    ),
    (
        "pg_matviews",
        &[
            "schemaname",
            "matviewname",
            "matviewowner",
            "tablespace",
            "hasindexes?",
            "ispopulated?",
            "definition",
        ],
    ),
    ("pg_collation", &["oid#", "collname", "collnamespace#"]),
    ("pg_opclass", &["oid#", "opcname", "opcdefault?"]),
    (
        "pg_inherits",
        &["inhrelid#", "inhparent#", "inhseqno#", "inhdetachpending?"],
    ),
];

/// The `information_schema` tables provided, in the notation of [`TABLES`].
/// Their rows cover the user tables of the session's catalog (PostgreSQL's
/// current database), as its access view shows them.
const INFO_SCHEMA_TABLES: &[(&str, &[&str])] = &[
    ("schemata", &["catalog_name", "schema_name", "schema_owner"]),
    (
        "tables",
        &["table_catalog", "table_schema", "table_name", "table_type"],
    ),
    (
        "columns",
        &[
            "table_catalog",
            "table_schema",
            "table_name",
            "column_name",
            "ordinal_position#",
            "column_default",
            "is_nullable",
            "data_type",
            "character_maximum_length#",
            "numeric_precision#",
            "numeric_scale#",
            "datetime_precision#",
            "udt_catalog",
            "udt_schema",
            "udt_name",
            "is_identity",
            "is_generated",
        ],
    ),
    (
        "views",
        &[
            "table_catalog",
            "table_schema",
            "table_name",
            "view_definition",
        ],
    ),
    (
        "table_constraints",
        &[
            "constraint_catalog",
            "constraint_schema",
            "constraint_name",
            "table_catalog",
            "table_schema",
            "table_name",
            "constraint_type",
        ],
    ),
    (
        "key_column_usage",
        &[
            "constraint_catalog",
            "constraint_schema",
            "constraint_name",
            "table_catalog",
            "table_schema",
            "table_name",
            "column_name",
            "ordinal_position#",
        ],
    ),
];

const INFORMATION_SCHEMA: &str = "information_schema";

/// Declaration order defines fallback priority. Keep `None` last so that
/// `min` prefers any supported table, regardless of AST traversal order.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub(crate) enum CatalogFallback {
    PgType,
    PgClass,
    PgAttribute,
    PgNamespace,
    PgDatabase,
    Tables,
    Columns,
    Schemata,
    #[default]
    None,
}

impl CatalogFallback {
    fn for_table(name: &str) -> Self {
        match name {
            "pg_type" => Self::PgType,
            "pg_class" => Self::PgClass,
            "pg_attribute" => Self::PgAttribute,
            "pg_namespace" => Self::PgNamespace,
            "pg_database" => Self::PgDatabase,
            "tables" => Self::Tables,
            "columns" => Self::Columns,
            "schemata" => Self::Schemata,
            _ => Self::None,
        }
    }
}

/// Catalog selection and fixed-result fallback for one statement.
#[derive(Default)]
pub(crate) struct CatalogRead {
    pub(crate) has_tables: bool,
    pub(crate) fallback: CatalogFallback,
    with_columns: bool,
}

/// Select catalog tables from the original SQL before binding parameters.
pub(crate) fn catalog_read(sql: &str) -> CatalogRead {
    let mut read = CatalogRead::default();
    let lower = sql.to_ascii_lowercase();

    if !lower.contains("pg_") && !lower.contains(INFORMATION_SCHEMA) {
        return read;
    }

    let Ok(references) = arneb_sql_parser::statement_references(sql) else {
        return read;
    };

    for table in references.tables {
        let tables = match table.schema.as_deref() {
            Some(schema) if schema.eq_ignore_ascii_case(INFORMATION_SCHEMA) => INFO_SCHEMA_TABLES,
            Some(schema) if schema.eq_ignore_ascii_case(PG_CATALOG) => TABLES,
            None => TABLES,
            _ => continue,
        };

        let Some((name, _)) = tables
            .iter()
            .copied()
            .find(|(name, _): &(&str, &[&str])| table.table.eq_ignore_ascii_case(name))
        else {
            continue;
        };

        read.has_tables = true;
        read.with_columns |= matches!(name, "pg_attribute" | "columns");

        if references.starts_with_select && table.schema.is_some() {
            read.fallback = read.fallback.min(CatalogFallback::for_table(name));
        }
    }

    read
}

/// A `pg_catalog` statement's catalog manager and connectors, built by
/// [`build`].
pub(crate) type BuiltCatalog = Arc<(CatalogManager, ConnectorRegistry)>;

/// How long a connection reuses a built catalog ([`CatalogCache`]).
pub(crate) const CACHE_TTL: Duration = Duration::from_secs(2);

/// The `pg_catalog` tables a connection built last, so the statements a
/// client sends back to back (Describe then Execute of one statement, a
/// reflection pass over many tables) build them once (#189). One per
/// connection, in its session extensions.
///
/// Staleness rule: an entry is reused only while
/// - its key still matches: the session's catalog, schema and user, the
///   access rules in force (the same `Arc`), whether it loaded columns,
///   and the [`CatalogManager::metadata_generation`], which every
///   `CREATE` / `DROP` run through the engine (any connection, any
///   protocol) and every catalog added or removed moves; and
/// - it is younger than [`CACHE_TTL`], which bounds how long a change made
///   outside Arneb (another writer to the metastore or the remote
///   database) can go unseen.
#[derive(Debug, Default)]
pub(crate) struct CatalogCache {
    /// One slot per value of `with_columns`: clients mix statements that
    /// read `pg_attribute` with ones that do not.
    slots: Mutex<[Option<CacheEntry>; 2]>,
}

#[derive(Debug)]
struct CacheEntry {
    key: CacheKey,
    built_at: Instant,
    built: BuiltCatalog,
}

#[derive(Debug)]
struct CacheKey {
    catalog: String,
    schema: String,
    user: Option<Arc<str>>,
    rules: Option<Arc<AccessRules>>,
    generation: u64,
}

impl PartialEq for CacheKey {
    fn eq(&self, other: &Self) -> bool {
        self.catalog == other.catalog
            && self.schema == other.schema
            && self.user == other.user
            && self.generation == other.generation
            && match (&self.rules, &other.rules) {
                (None, None) => true,
                (Some(a), Some(b)) => Arc::ptr_eq(a, b),
                _ => false,
            }
    }
}

impl CatalogCache {
    fn get(&self, key: &CacheKey, with_columns: bool, now: Instant) -> Option<BuiltCatalog> {
        let slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        slots[usize::from(with_columns)]
            .as_ref()
            .filter(|e| &e.key == key && now.duration_since(e.built_at) < CACHE_TTL)
            .map(|e| Arc::clone(&e.built))
    }

    fn put(&self, key: CacheKey, with_columns: bool, built_at: Instant, built: BuiltCatalog) {
        let mut slots = self.slots.lock().unwrap_or_else(|p| p.into_inner());
        slots[usize::from(with_columns)] = Some(CacheEntry {
            key,
            built_at,
            built,
        });
    }
}

/// The catalog manager and connectors a `pg_catalog` statement runs
/// against, for `session` (its access view) under `rules`, the access rules
/// in force. With a `cache`, a matching entry built less than
/// [`CACHE_TTL`] ago is reused (see [`CatalogCache`]).
pub(crate) async fn catalog_for(
    read: &CatalogRead,
    session: &CatalogManager,
    rules: Option<Arc<AccessRules>>,
    cache: Option<&CatalogCache>,
) -> BuiltCatalog {
    let with_columns = read.with_columns;

    let Some(cache) = cache else {
        return Arc::new(build(session, with_columns).await);
    };

    // Read before building, so a change made while building leaves the
    // entry keyed on the older generation.
    let key = CacheKey {
        catalog: session.default_catalog().to_string(),
        schema: session.default_schema().to_string(),
        user: session.session_user().map(Arc::from),
        rules,
        generation: session.metadata_generation(),
    };
    let started = Instant::now();
    if let Some(built) = cache.get(&key, with_columns, started) {
        return built;
    }
    let built = Arc::new(build(session, with_columns).await);
    cache.put(key, with_columns, started, Arc::clone(&built));
    built
}

/// Run `sql` over the `pg_catalog` tables of `session` (its access view).
pub(crate) async fn run(
    sql: &str,
    read: &CatalogRead,
    session: &CatalogManager,
    rules: Option<Arc<AccessRules>>,
    cache: Option<&CatalogCache>,
    memory_pool: &Arc<dyn MemoryPool>,
) -> Result<MetadataResponse, ArnebError> {
    let built = catalog_for(read, session, rules, cache).await;
    let (catalog_manager, registry) = &*built;
    let (plan, batches) = crate::handler::execute_query_with_limit(
        sql,
        catalog_manager,
        registry,
        None,
        memory_pool,
        None,
    )
    .await?;
    let fields = plan
        .schema()
        .into_iter()
        .map(|c| Arc::new(Field::new(c.name, c.data_type.into(), true)))
        .collect();
    Ok(MetadataResponse::Query(fields, batches))
}

fn i(v: i64) -> Cell {
    Cell::Int(Some(v))
}

fn b(v: bool) -> Cell {
    Cell::Bool(Some(v))
}

/// An empty table of `name`, typed by its column spec in [`TABLES`] or
/// [`INFO_SCHEMA_TABLES`] (their names do not overlap).
fn table(name: &str) -> TableBuilder {
    let spec = TABLES
        .iter()
        .chain(INFO_SCHEMA_TABLES)
        .find(|(n, _)| *n == name)
        .map(|(_, c)| *c)
        .expect("known catalog table");
    TableBuilder::new(spec)
}

/// A relation listed in `pg_class` / `pg_attribute`.
struct Relation {
    schema: String,
    name: String,
    columns: Vec<ColumnInfo>,
    /// Set for a view Arneb keeps.
    view: Option<ListedView>,
    /// `pg_class.oid`.
    oid: i64,
    /// `pg_class.relnamespace`: the schema's oid, computed once per schema.
    namespace_oid: i64,
}

/// A view, as the catalog tables show it.
struct ListedView {
    /// Its query; `None` when the user may not read the view.
    definition: Option<String>,
}

impl Relation {
    /// `pg_class.relkind`.
    fn kind(&self) -> &'static str {
        if self.view.is_some() {
            "v"
        } else {
            "r"
        }
    }
}

/// The type oid and typmod `pg_attribute` reports for a column type.
fn column_type(dt: &DataType) -> (i64, i64) {
    let oid = i64::from(datatype_to_pg_type(dt).oid());
    let typmod = match dt {
        DataType::Decimal128 { precision, scale } => pg_oid::numeric_typmod(*precision, *scale),
        _ => -1,
    };
    (oid, typmod)
}

fn type_len(oid: i64) -> i64 {
    pg_oid::pg_type(oid).map_or(-1, |t| t.len)
}

/// How `information_schema.columns` describes a column type: `data_type`,
/// `udt_name` (the `typname` of the type `pg_attribute` reports),
/// `character_maximum_length`, `numeric_precision`, `numeric_scale` and
/// `datetime_precision`, as PostgreSQL fills them.
fn info_schema_type(dt: &DataType) -> (String, String, Cell, Cell, Cell, Cell) {
    let ty = datatype_to_pg_type(dt);
    let udt_name = ty.name().to_string();
    let oid = i64::from(ty.oid());
    let data_type = match dt {
        DataType::List(_) if ty != pgwire::api::Type::JSON => "ARRAY".to_string(),
        DataType::Char(_) => "character".to_string(),
        _ => pg_oid::pg_type(oid).map_or_else(|| udt_name.clone(), |t| t.sql_name.to_string()),
    };
    let none = || Cell::Int(None);
    let (length, precision, scale, datetime) = match dt {
        DataType::Char(n) => (i(i64::from(*n)), none(), none(), none()),
        DataType::Int8 | DataType::Int16 => (none(), i(16), i(0), none()),
        DataType::Int32 => (none(), i(32), i(0), none()),
        DataType::Int64 => (none(), i(64), i(0), none()),
        DataType::Float32 => (none(), i(24), none(), none()),
        DataType::Float64 => (none(), i(53), none(), none()),
        DataType::Decimal128 { precision, scale } => (
            none(),
            i(i64::from(*precision)),
            i(i64::from(*scale)),
            none(),
        ),
        DataType::Date32 => (none(), none(), none(), i(0)),
        DataType::Timestamp { .. } => (none(), none(), none(), i(6)),
        _ => (none(), none(), none(), none()),
    };
    (data_type, udt_name, length, precision, scale, datetime)
}

/// The catalog manager and connectors `sql` runs against. `with_columns`
/// loads every table's columns for `pg_attribute`.
async fn build(
    session: &CatalogManager,
    with_columns: bool,
) -> (CatalogManager, ConnectorRegistry) {
    let database = session.default_catalog().to_string();
    let mut schemas = session.visible_schema_names(&database).await;
    schemas.sort();

    let mut relations = Vec::new();
    if let Some(provider) = session.catalog(&database) {
        for schema in &schemas {
            let Some(schema_provider) = provider.schema(schema).await else {
                continue;
            };
            let namespace_oid = pg_oid::namespace_oid(&database, schema);
            let mut tables = session.visible_table_names(&database, schema).await;
            tables.sort();
            let mut views = schema_provider.views().await;
            for table in tables {
                let columns = if with_columns {
                    match schema_provider.table(&table).await {
                        Some(t) => t.schema(),
                        None => continue,
                    }
                } else {
                    Vec::new()
                };
                let view = views.remove(&table).map(|view| ListedView {
                    definition: session
                        .may_read_view(&database, schema, &table)
                        .then(|| view.sql.clone()),
                });
                relations.push(Relation {
                    view,
                    oid: pg_oid::relation_oid(&database, schema, &table),
                    namespace_oid,
                    schema: schema.clone(),
                    name: table,
                    columns,
                });
            }
        }
    }
    // The catalog's own tables, so clients can list and describe them.
    for (name, spec) in TABLES {
        relations.push(Relation {
            oid: pg_oid::relation_oid(&database, PG_CATALOG, name),
            namespace_oid: pg_oid::PG_CATALOG_NAMESPACE_OID,
            schema: PG_CATALOG.to_string(),
            name: name.to_string(),
            columns: TableBuilder::new(spec).column_infos(),
            view: None,
        });
    }

    let pg_schema = Arc::new(MemorySchema::new());
    let owner = pg_oid::OWNER_ROLE_OID;

    let mut namespace = table("pg_namespace");
    for name in [PG_CATALOG, "information_schema"].into_iter().chain(
        schemas
            .iter()
            .map(String::as_str)
            .filter(|s| *s != PG_CATALOG),
    ) {
        namespace.push(vec![
            i(pg_oid::namespace_oid(&database, name)),
            s(name),
            i(owner),
            NULL,
        ]);
    }

    let mut class = table("pg_class");
    let mut attribute = table("pg_attribute");
    for rel in &relations {
        let oid = rel.oid;
        class.push_with(&[
            ("oid", i(oid)),
            ("relname", s(&rel.name)),
            ("relnamespace", i(rel.namespace_oid)),
            ("relowner", i(owner)),
            ("relam", i(2)),
            ("relkind", s(rel.kind())),
            ("relpersistence", s("p")),
            ("relnatts", i(rel.columns.len() as i64)),
            ("reloptions", NULL),
            ("relpartbound", NULL),
        ]);
        for (n, col) in rel.columns.iter().enumerate() {
            let (type_oid, typmod) = column_type(&col.data_type);
            attribute.push_with(&[
                ("attrelid", i(oid)),
                ("attname", s(&col.name)),
                ("atttypid", i(type_oid)),
                ("attnum", i(n as i64 + 1)),
                ("attlen", i(type_len(type_oid))),
                ("atttypmod", i(typmod)),
                ("attnotnull", b(!col.nullable)),
                ("attislocal", b(true)),
            ]);
        }
    }

    // One row per user relation `pg_class` lists (the catalog's own tables
    // are system tables, not user tables); no statistics, so zero live rows.
    let mut stat_user_tables = table("pg_stat_user_tables");
    for rel in relations
        .iter()
        .filter(|r| r.schema != PG_CATALOG && r.view.is_none())
    {
        stat_user_tables.push(vec![i(rel.oid), s(&rel.schema), s(&rel.name), i(0)]);
    }

    let mut tables = table("pg_tables");
    let mut views = table("pg_views");
    for rel in &relations {
        if let Some(view) = &rel.view {
            views.push(vec![
                s(&rel.schema),
                s(&rel.name),
                s(pg_oid::OWNER_ROLE_NAME),
                view.definition.as_deref().map_or(NULL, s),
            ]);
            continue;
        }
        tables.push(vec![
            s(&rel.schema),
            s(&rel.name),
            s(pg_oid::OWNER_ROLE_NAME),
            NULL,
            b(false),
            b(false),
            b(false),
            b(false),
        ]);
    }

    let info_schema = information_schema(&database, &schemas, &relations);

    let mut types = table("pg_type");
    for ty in PG_TYPES {
        types.push(vec![
            i(ty.oid),
            s(ty.name),
            i(pg_oid::PG_CATALOG_NAMESPACE_OID),
            i(owner),
            i(ty.len),
            s("b"),
            s(ty.category),
            s(","),
            i(0),
            i(0),
            i(ty.array_oid),
            i(0),
            i(-1),
            i(0),
            i(0),
            b(false),
            b(true),
            NULL,
        ]);
    }

    let mut database_table = table("pg_database");
    for name in session.visible_catalog_names() {
        database_table.push(vec![
            i(pg_oid::database_oid(&name)),
            s(name),
            i(owner),
            i(6),
            s("C"),
            s("C"),
            b(false),
            b(true),
            i(-1),
            i(1663),
        ]);
    }

    let mut roles = table("pg_roles");
    roles.push(vec![
        i(owner),
        s(pg_oid::OWNER_ROLE_NAME),
        b(false),
        b(true),
        b(false),
        b(false),
        b(true),
    ]);

    let mut am = table("pg_am");
    am.push(vec![i(2), s("heap"), s("t")]);
    am.push(vec![i(403), s("btree"), s("i")]);

    let mut tablespace = table("pg_tablespace");
    tablespace.push(vec![i(1663), s("pg_default"), i(owner)]);
    tablespace.push(vec![i(1664), s("pg_global"), i(owner)]);

    for (name, table) in [
        ("pg_namespace", namespace),
        ("pg_class", class),
        ("pg_attribute", attribute),
        ("pg_type", types),
        ("pg_database", database_table),
        ("pg_roles", roles),
        ("pg_am", am),
        ("pg_tablespace", tablespace),
        ("pg_depend", table("pg_depend")),
        ("pg_description", table("pg_description")),
        ("pg_attrdef", table("pg_attrdef")),
        ("pg_constraint", table("pg_constraint")),
        ("pg_stat_user_tables", stat_user_tables),
        ("pg_enum", table("pg_enum")),
        ("pg_tables", tables),
        ("pg_views", views),
        ("pg_matviews", table("pg_matviews")),
        ("pg_index", table("pg_index")),
        ("pg_sequence", table("pg_sequence")),
        ("pg_collation", table("pg_collation")),
        ("pg_opclass", table("pg_opclass")),
        ("pg_inherits", table("pg_inherits")),
    ] {
        pg_schema.register_table(name, table.into_memory_table());
    }

    let default_schema = session.default_schema().to_string();
    let catalog = Arc::new(MemoryCatalog::new());
    catalog.register_schema(PG_CATALOG, Arc::clone(&pg_schema));
    catalog.register_schema(INFORMATION_SCHEMA, info_schema);
    if default_schema != PG_CATALOG {
        catalog.register_schema(&default_schema, pg_schema);
    }
    // `regclass` casts name the relations listed above, not the tables of
    // this per-statement catalog.
    let listed = relations
        .iter()
        .map(|r| (r.schema.clone(), r.name.clone()))
        .collect();
    // Writes would disappear when the snapshot expires. Keep unqualified
    // lookups in the default schema with columns qualified by pg_catalog.
    let mut catalog_manager = CatalogManager::new(database.clone(), default_schema.clone())
        .with_read_only(true)
        .with_unqualified_table_schema(PG_CATALOG)
        .with_regclass_relations(listed)
        .with_session_privileges(session_privileges(session, &database, &schemas, &relations));
    if let Some(user) = session.session_user() {
        catalog_manager = catalog_manager.with_session_user(user);
    }
    catalog_manager.register_catalog(&database, catalog.clone());
    let registry = ConnectorRegistry::new();
    registry.register(
        &database,
        Arc::new(MemoryConnectorFactory::new(catalog, &default_schema)),
    );
    (catalog_manager, registry)
}

/// What `has_*_privilege` reports for `session`: the schemas `pg_namespace`
/// lists are usable; the user relations carry the privileges the access
/// rules grant, the catalog's own tables `SELECT`.
fn session_privileges(
    session: &CatalogManager,
    database: &str,
    schemas: &[String],
    relations: &[Relation],
) -> SessionPrivileges {
    let mut usable = vec![PG_CATALOG.to_string(), INFORMATION_SCHEMA.to_string()];
    usable.extend(
        schemas
            .iter()
            .filter(|s| !usable.contains(s))
            .cloned()
            .collect::<Vec<_>>(),
    );
    let tables = relations
        .iter()
        .map(|rel| {
            let held = if rel.schema == PG_CATALOG {
                vec![TablePrivilege::Select]
            } else {
                session.table_privileges_held(database, &rel.schema, &rel.name)
            };
            (rel.schema.clone(), rel.name.clone(), held)
        })
        .collect();
    SessionPrivileges {
        schemas: usable,
        tables,
    }
}

/// The `information_schema` tables over the user relations of `database`
/// (`relations` without the catalog's own tables) and its `schemas`.
fn information_schema(
    database: &str,
    schemas: &[String],
    relations: &[Relation],
) -> Arc<MemorySchema> {
    let mut schemata = table("schemata");
    for name in [PG_CATALOG, INFORMATION_SCHEMA].into_iter().chain(
        schemas
            .iter()
            .map(String::as_str)
            .filter(|s| *s != PG_CATALOG && *s != INFORMATION_SCHEMA),
    ) {
        schemata.push(vec![s(database), s(name), s(pg_oid::OWNER_ROLE_NAME)]);
    }

    let mut tables = table("tables");
    let mut columns = table("columns");
    let mut views = table("views");
    for rel in relations.iter().filter(|r| r.schema != PG_CATALOG) {
        if let Some(view) = &rel.view {
            views.push(vec![
                s(database),
                s(&rel.schema),
                s(&rel.name),
                view.definition.as_deref().map_or(NULL, s),
            ]);
        }
        tables.push(vec![
            s(database),
            s(&rel.schema),
            s(&rel.name),
            s(match rel.view {
                Some(_) => "VIEW",
                None => "BASE TABLE",
            }),
        ]);
        for (n, col) in rel.columns.iter().enumerate() {
            let (data_type, udt_name, length, precision, scale, datetime) =
                info_schema_type(&col.data_type);
            columns.push(vec![
                s(database),
                s(&rel.schema),
                s(&rel.name),
                s(&col.name),
                i(n as i64 + 1),
                NULL,
                s(if col.nullable { "YES" } else { "NO" }),
                s(data_type),
                length,
                precision,
                scale,
                datetime,
                s(database),
                s(PG_CATALOG),
                s(udt_name),
                s("NO"),
                s("NEVER"),
            ]);
        }
    }

    let schema = Arc::new(MemorySchema::new());
    for (name, table) in [
        ("schemata", schemata),
        ("tables", tables),
        ("columns", columns),
        ("views", views),
        ("table_constraints", table("table_constraints")),
        ("key_column_usage", table("key_column_usage")),
    ] {
        schema.register_table(name, table.into_memory_table());
    }
    schema
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_entries_expire_and_follow_their_key() {
        let cache = CatalogCache::default();
        let key = |generation| CacheKey {
            catalog: "file".into(),
            schema: "default".into(),
            user: Some(Arc::from("smoke")),
            rules: None,
            generation,
        };
        let built: BuiltCatalog = Arc::new((
            CatalogManager::new("file", "default"),
            ConnectorRegistry::new(),
        ));
        let at = Instant::now();
        cache.put(key(1), true, at, Arc::clone(&built));
        assert!(cache.get(&key(1), true, at).is_some());
        // The other slot, a newer generation and an old entry all miss.
        assert!(cache.get(&key(1), false, at).is_none());
        assert!(cache.get(&key(2), true, at).is_none());
        assert!(cache.get(&key(1), true, at + CACHE_TTL).is_none());
        let rules = Arc::new(AccessRules::from_json("{}").unwrap());
        let ruled = CacheKey {
            rules: Some(rules),
            ..key(1)
        };
        assert!(cache.get(&ruled, true, at).is_none());
    }

    #[test]
    fn pg_catalog_matches_table_references_only() {
        let read = catalog_read("SELECT relname FROM PG_CLASS");

        assert!(read.has_tables);
        assert_eq!(read.fallback, CatalogFallback::None);

        assert_eq!(
            catalog_read("select * from pg_catalog.pg_type t").fallback,
            CatalogFallback::PgType
        );

        for sql in [
            "SELECT * FROM lineitem",
            "SELECT pg_typeof(x) FROM t",
            "SELECT pg_class FROM t",
            "SELECT 1 AS pg_class",
            "SELECT * FROM sales.pg_class",
            "SELECT 'pg_class' FROM t",
        ] {
            assert!(!catalog_read(sql).has_tables, "{sql}");
        }
    }

    #[test]
    fn only_leading_selects_can_use_a_fixed_result() {
        for sql in [
            "/* SELECT */ INSERT INTO t SELECT relname FROM pg_catalog.pg_class",
            "WITH c AS (SELECT * FROM pg_catalog.pg_class) SELECT * FROM c",
            "EXPLAIN SELECT * FROM pg_catalog.pg_class",
        ] {
            let read = catalog_read(sql);

            assert!(read.has_tables, "{sql}");
            assert_eq!(read.fallback, CatalogFallback::None, "{sql}");
        }
    }

    #[test]
    fn fallback_and_column_loading_use_referenced_tables() {
        let read =
            catalog_read("SELECT 'pg_catalog.pg_type', 'columns' FROM pg_class /* pg_attribute */");

        assert_eq!(read.fallback, CatalogFallback::None);
        assert!(!read.with_columns);

        let read = catalog_read("SELECT * FROM pg_class JOIN pg_attribute ON true");

        assert_eq!(read.fallback, CatalogFallback::None);
        assert!(read.with_columns);

        let read = catalog_read(
            r#"SELECT * FROM pg_attribute JOIN "pg_catalog" /* schema */ . "pg_class" ON true"#,
        );

        assert_eq!(read.fallback, CatalogFallback::PgClass);
        assert!(read.with_columns);
    }

    #[test]
    fn fallback_precedence_is_independent_of_reference_order() {
        let priority = [
            ("pg_catalog.pg_type", CatalogFallback::PgType),
            ("pg_catalog.pg_class", CatalogFallback::PgClass),
            ("pg_catalog.pg_attribute", CatalogFallback::PgAttribute),
            ("pg_catalog.pg_namespace", CatalogFallback::PgNamespace),
            ("pg_catalog.pg_database", CatalogFallback::PgDatabase),
            ("information_schema.tables", CatalogFallback::Tables),
            ("information_schema.columns", CatalogFallback::Columns),
            ("information_schema.schemata", CatalogFallback::Schemata),
        ];

        for (index, (higher, expected)) in priority.iter().copied().enumerate() {
            let sql = format!("SELECT * FROM {higher}");

            assert_eq!(catalog_read(&sql).fallback, expected, "{sql}");

            for &(lower, _) in &priority[index + 1..] {
                for (left, right) in [(higher, lower), (lower, higher)] {
                    let sql = format!("SELECT * FROM {left} JOIN {right} ON true");

                    assert_eq!(catalog_read(&sql).fallback, expected, "{sql}");
                }
            }
        }
    }

    #[test]
    fn catalog_tables_without_fixed_results_do_not_mask_fallbacks() {
        for table in ["pg_catalog.pg_roles", "information_schema.key_column_usage"] {
            let sql = format!("SELECT * FROM {table}");
            let read = catalog_read(&sql);

            assert!(read.has_tables, "{sql}");
            assert_eq!(read.fallback, CatalogFallback::None, "{sql}");

            let sql = format!("SELECT * FROM {table} JOIN pg_catalog.pg_class ON true");

            assert_eq!(
                catalog_read(&sql).fallback,
                CatalogFallback::PgClass,
                "{sql}"
            );
        }
    }

    #[test]
    fn references_information_schema_needs_a_table_name() {
        for sql in [
            "SELECT * FROM information_schema.columns",
            "SELECT * FROM \"information_schema\".\"columns\" AS \"c\"",
            "select * from INFORMATION_SCHEMA . TABLES",
            "SELECT * FROM file.information_schema.key_column_usage",
        ] {
            assert!(catalog_read(sql).has_tables, "{sql}");
        }

        for sql in [
            "SELECT information_schema._pg_expandarray(ARRAY[1])",
            "SELECT 'information_schema' AS s, columns FROM t",
            "SELECT * FROM information_schema.routines",
            "SELECT * FROM lineitem",
        ] {
            assert!(!catalog_read(sql).has_tables, "{sql}");
        }
    }
}
