//! File-based access control (file-based-access-control).
//!
//! [`AccessRules`] is a strict subset of Trino's file-based access control
//! rules file: the `catalogs`, `schemas`, `tables` and `queries` sections,
//! matched by user name only. Within a section the first rule whose
//! patterns all match decides and no matching rule denies; a section left
//! out of the file allows everything it governs. Any rule Arneb cannot
//! enforce (row filters, column masks, groups, roles, other sections) is a
//! parse error rather than being ignored, so a Trino file never grants
//! more here than it does in Trino.

use regex::Regex;
use serde::Deserialize;

/// Why a rules file was refused.
#[derive(Debug, thiserror::Error)]
pub enum RulesError {
    /// Not valid JSON, or a field has the wrong shape.
    #[error("invalid access rules: {0}")]
    Invalid(String),
    /// A rule or section Arneb does not enforce.
    #[error("unsupported access rule: {0}")]
    Unsupported(String),
}

/// Access to a catalog, from the first matching `catalogs` rule.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CatalogAccess {
    /// Read and (once DDL/DML executes) write.
    All,
    /// Read only.
    ReadOnly,
    /// Hidden and unreadable.
    None,
}

/// A parsed, compiled rules file. See the module docs for the semantics.
#[derive(Debug)]
pub struct AccessRules {
    catalogs: Option<Vec<CatalogRule>>,
    schemas: Option<Vec<SchemaRule>>,
    tables: Option<Vec<TableRule>>,
    queries: Option<Vec<QueryRule>>,
    system_information: Option<Vec<SystemRule>>,
}

/// A privilege a `tables` rule can grant on a table.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TablePrivilege {
    /// Read the table.
    Select,
    /// Insert rows.
    Insert,
    /// Delete rows.
    Delete,
    /// Update rows (accepted in rules files; Arneb has no `UPDATE`).
    Update,
    /// Own the table: implies every other privilege.
    Ownership,
}

impl std::fmt::Display for TablePrivilege {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Select => "SELECT",
            Self::Insert => "INSERT",
            Self::Delete => "DELETE",
            Self::Update => "UPDATE",
            Self::Ownership => "OWNERSHIP",
        })
    }
}

impl AccessRules {
    /// Parse a rules file's JSON.
    pub fn from_json(text: &str) -> Result<Self, RulesError> {
        let value: serde_json::Value =
            serde_json::from_str(text).map_err(|e| RulesError::Invalid(e.to_string()))?;
        reject_unsupported(&value)?;
        let file: RulesFile =
            serde_json::from_value(value).map_err(|e| RulesError::Invalid(e.to_string()))?;
        let owner_rule_executes =
            |r: &QueryRule| r.query_owner.is_some() && r.allow.contains(&QueryAccess::Execute);
        if file.queries.iter().flatten().any(owner_rule_executes) {
            return Err(RulesError::Invalid(
                "a queries rule with `queryOwner` cannot allow `execute`".into(),
            ));
        }
        Ok(Self {
            catalogs: file.catalogs,
            schemas: file.schemas,
            tables: file.tables,
            queries: file.queries,
            system_information: file.system_information,
        })
    }

    /// Rules per section, in the order `catalogs`, `schemas`, `tables`,
    /// `queries`, `system_information`; `None` for a section the file
    /// leaves out.
    pub fn section_sizes(&self) -> [Option<usize>; 5] {
        [
            self.catalogs.as_ref().map(Vec::len),
            self.schemas.as_ref().map(Vec::len),
            self.tables.as_ref().map(Vec::len),
            self.queries.as_ref().map(Vec::len),
            self.system_information.as_ref().map(Vec::len),
        ]
    }

    /// `user`'s access to `catalog`.
    pub fn catalog_access(&self, user: &str, catalog: &str) -> CatalogAccess {
        let Some(rules) = &self.catalogs else {
            return CatalogAccess::All;
        };
        rules
            .iter()
            .find(|r| r.user.matches(user) && r.catalog.matches(catalog))
            .map_or(CatalogAccess::None, |r| r.allow)
    }

    /// Whether `user` may read `catalog.schema.table`.
    pub fn can_select(&self, user: &str, catalog: &str, schema: &str, table: &str) -> bool {
        self.has_table_privilege(user, catalog, schema, table, TablePrivilege::Select)
    }

    /// Whether `user` holds `p` on `catalog.schema.table`. `Ownership`
    /// implies every privilege; a `none` catalog denies everything and a
    /// `read-only` catalog denies everything but `Select`. Without a
    /// `tables` section everything is granted.
    pub fn has_table_privilege(
        &self,
        user: &str,
        catalog: &str,
        schema: &str,
        table: &str,
        p: TablePrivilege,
    ) -> bool {
        match self.catalog_access(user, catalog) {
            CatalogAccess::None => return false,
            CatalogAccess::ReadOnly if p != TablePrivilege::Select => return false,
            _ => {}
        }
        self.table_privileges(user, catalog, schema, table)
            .is_some_and(|granted| {
                granted
                    .iter()
                    .filter_map(|g| g.table())
                    .any(|g| g == p || g == TablePrivilege::Ownership)
            })
    }

    /// Whether `user` may read system information (cluster, workers,
    /// admission, audit). A file without the section allows everyone.
    pub fn system_information_read(&self, user: &str) -> bool {
        self.system_access(user, SystemAccess::Read, true)
    }

    /// Whether `user` may change system state. A file without the section
    /// allows no one; write does not imply read.
    pub fn system_information_write(&self, user: &str) -> bool {
        self.system_access(user, SystemAccess::Write, false)
    }

    fn system_access(&self, user: &str, access: SystemAccess, absent: bool) -> bool {
        let Some(rules) = &self.system_information else {
            return absent;
        };
        rules
            .iter()
            .find(|r| r.user.matches(user))
            .is_some_and(|r| r.allow.contains(&access))
    }

    /// Whether `catalog` is listed for `user`.
    pub fn catalog_visible(&self, user: &str, catalog: &str) -> bool {
        self.catalog_access(user, catalog) != CatalogAccess::None
    }

    /// Whether `catalog.schema` is listed for `user`: they own it, or a
    /// table rule grants them something in it (whatever table it names).
    pub fn schema_visible(&self, user: &str, catalog: &str, schema: &str) -> bool {
        self.schema_listing(user, catalog).visible(schema)
    }

    /// Whether `catalog.schema.table` is listed for `user`.
    pub fn table_visible(&self, user: &str, catalog: &str, schema: &str, table: &str) -> bool {
        self.table_listing(user, catalog, schema).visible(table)
    }

    /// Which schemas of `catalog` are listed for `user`, for checking many
    /// names: the catalog and the rules' user and catalog patterns are
    /// matched once here, so each name is matched only against the schema
    /// patterns. Same answers as [`schema_visible`](Self::schema_visible).
    pub fn schema_listing(&self, user: &str, catalog: &str) -> SchemaListing<'_> {
        let applies = |rule_user: &Pattern, rule_catalog: &Pattern| {
            rule_user.matches(user) && rule_catalog.matches(catalog)
        };
        SchemaListing {
            catalog_visible: self.catalog_visible(user, catalog),
            schema_rules: self.schemas.as_ref().map(|rules| {
                rules
                    .iter()
                    .filter(|r| applies(&r.user, &r.catalog))
                    .collect()
            }),
            table_rules: self.tables.as_ref().map(|rules| {
                rules
                    .iter()
                    .filter(|r| applies(&r.user, &r.catalog) && !r.privileges.is_empty())
                    .collect()
            }),
        }
    }

    /// Which tables of `catalog.schema` are listed for `user`, for checking
    /// many names: the catalog and the rules' user, catalog and schema
    /// patterns are matched once here, so each name is matched only against
    /// the table patterns. Same answers as
    /// [`table_visible`](Self::table_visible).
    pub fn table_listing(&self, user: &str, catalog: &str, schema: &str) -> TableListing<'_> {
        TableListing {
            catalog_visible: self.catalog_visible(user, catalog),
            rules: self.tables.as_ref().map(|rules| {
                rules
                    .iter()
                    .filter(|r| {
                        r.user.matches(user)
                            && r.catalog.matches(catalog)
                            && r.schema.matches(schema)
                    })
                    .collect()
            }),
        }
    }

    /// Whether `user` may run queries at all.
    pub fn can_execute(&self, user: &str) -> bool {
        let Some(rules) = &self.queries else {
            return true;
        };
        rules
            .iter()
            .filter(|r| r.query_owner.is_none())
            .find(|r| r.user.matches(user))
            .is_some_and(|r| r.allow.contains(&QueryAccess::Execute))
    }

    /// Whether `viewer` may see a query run by `owner`. Their own queries
    /// are always visible.
    pub fn can_view_query(&self, viewer: &str, owner: &str) -> bool {
        self.owner_or_rule_allows(viewer, owner, QueryAccess::View)
    }

    /// Whether the file has a `queries` section (even an empty one).
    pub fn has_query_rules(&self) -> bool {
        self.queries.is_some()
    }

    /// Whether `viewer` may kill a query run by `owner`. Matching is the
    /// same as [`can_view_query`](Self::can_view_query), checking `kill`;
    /// the owner may always kill their own query.
    pub fn can_kill_query(&self, viewer: &str, owner: &str) -> bool {
        self.owner_or_rule_allows(viewer, owner, QueryAccess::Kill)
    }

    /// `viewer == owner`, or the first `queries` rule matching both allows
    /// `access`.
    fn owner_or_rule_allows(&self, viewer: &str, owner: &str, access: QueryAccess) -> bool {
        if viewer == owner {
            return true;
        }
        let Some(rules) = &self.queries else {
            return true;
        };
        rules
            .iter()
            .find(|r| {
                r.user.matches(viewer) && r.query_owner.as_ref().is_none_or(|o| o.matches(owner))
            })
            .is_some_and(|r| r.allow.contains(&access))
    }

    fn table_privileges(
        &self,
        user: &str,
        catalog: &str,
        schema: &str,
        table: &str,
    ) -> Option<&[Privilege]> {
        let Some(rules) = &self.tables else {
            return Some(&[Privilege::Ownership]);
        };
        rules
            .iter()
            .find(|r| {
                r.user.matches(user)
                    && r.catalog.matches(catalog)
                    && r.schema.matches(schema)
                    && r.table.matches(table)
            })
            .map(|r| r.privileges.as_slice())
    }
}

/// The schemas of one catalog listed for one user; see
/// [`AccessRules::schema_listing`].
#[derive(Debug)]
pub struct SchemaListing<'a> {
    catalog_visible: bool,
    /// `schemas` rules for this user and catalog, in file order; `None`
    /// without the section.
    schema_rules: Option<Vec<&'a SchemaRule>>,
    /// `tables` rules for this user and catalog that grant something.
    table_rules: Option<Vec<&'a TableRule>>,
}

impl SchemaListing<'_> {
    /// Whether `schema` is listed: the user owns it (the first matching
    /// `schemas` rule decides), or a table rule grants something in it.
    pub fn visible(&self, schema: &str) -> bool {
        if !self.catalog_visible {
            return false;
        }
        let owner = self.schema_rules.as_ref().is_none_or(|rules| {
            rules
                .iter()
                .find(|r| r.schema.matches(schema))
                .is_some_and(|r| r.owner)
        });
        owner
            || self
                .table_rules
                .as_ref()
                .is_none_or(|rules| rules.iter().any(|r| r.schema.matches(schema)))
    }
}

/// The tables of one schema listed for one user; see
/// [`AccessRules::table_listing`].
#[derive(Debug)]
pub struct TableListing<'a> {
    catalog_visible: bool,
    /// `tables` rules for this user, catalog and schema, in file order;
    /// `None` without the section.
    rules: Option<Vec<&'a TableRule>>,
}

impl TableListing<'_> {
    /// Whether `table` is listed: the first matching rule grants something.
    pub fn visible(&self, table: &str) -> bool {
        self.catalog_visible
            && self.rules.as_ref().is_none_or(|rules| {
                rules
                    .iter()
                    .find(|r| r.table.matches(table))
                    .is_some_and(|r| !r.privileges.is_empty())
            })
    }
}

/// Trino rule fields and sections Arneb parses but cannot enforce, with
/// what they would have done.
const UNSUPPORTED_FIELDS: &[(&str, &str)] = &[
    ("group", "group matching (Arneb has no group provider)"),
    ("role", "role matching (Arneb has no roles)"),
    ("filter", "row filters"),
    ("filter_environment", "row filters"),
    ("columns", "column masks and column restrictions"),
];
const SECTIONS: &[&str] = &[
    "catalogs",
    "schemas",
    "tables",
    "queries",
    "system_information",
];

fn reject_unsupported(value: &serde_json::Value) -> Result<(), RulesError> {
    let Some(top) = value.as_object() else {
        return Err(RulesError::Invalid(
            "the rules file must be a JSON object".into(),
        ));
    };
    for (section, rules) in top {
        if !SECTIONS.contains(&section.as_str()) {
            return Err(RulesError::Unsupported(format!(
                "section `{section}` (Arneb enforces only {})",
                SECTIONS.join(", ")
            )));
        }
        for (i, rule) in rules.as_array().into_iter().flatten().enumerate() {
            for (field, what) in UNSUPPORTED_FIELDS {
                if rule.get(field).is_some() {
                    return Err(RulesError::Unsupported(format!(
                        "field `{field}` in {section} rule {} ({what} are not enforced)",
                        i + 1
                    )));
                }
            }
        }
    }
    Ok(())
}

/// A pattern matched against a whole name, as Java's `String.matches`. A
/// field left out of a rule (or `null`) matches every name without a regex.
#[derive(Debug, Default, Deserialize)]
#[serde(try_from = "Option<String>")]
enum Pattern {
    #[default]
    Any,
    Regex(Regex),
}

impl TryFrom<Option<String>> for Pattern {
    type Error = RulesError;

    fn try_from(pattern: Option<String>) -> Result<Self, RulesError> {
        let Some(pattern) = pattern else {
            return Ok(Self::Any);
        };
        Regex::new(&format!("^(?:{pattern})$"))
            .map(Self::Regex)
            .map_err(|e| RulesError::Invalid(format!("pattern `{pattern}`: {e}")))
    }
}

impl Pattern {
    fn matches(&self, name: &str) -> bool {
        match self {
            Self::Any => true,
            Self::Regex(regex) => regex.is_match(name),
        }
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RulesFile {
    catalogs: Option<Vec<CatalogRule>>,
    schemas: Option<Vec<SchemaRule>>,
    tables: Option<Vec<TableRule>>,
    queries: Option<Vec<QueryRule>>,
    system_information: Option<Vec<SystemRule>>,
}

/// `allow` in a catalog rule: `all` / `read-only` / `none`, or Trino's
/// legacy boolean.
#[derive(Deserialize)]
#[serde(untagged)]
enum AllowSpec {
    Bool(bool),
    Level(AllowLevel),
}

#[derive(Deserialize)]
#[serde(rename_all = "kebab-case")]
enum AllowLevel {
    All,
    ReadOnly,
    None,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CatalogRule {
    #[serde(default)]
    user: Pattern,
    #[serde(default)]
    catalog: Pattern,
    #[serde(deserialize_with = "catalog_access")]
    allow: CatalogAccess,
}

fn catalog_access<'de, D: serde::Deserializer<'de>>(d: D) -> Result<CatalogAccess, D::Error> {
    Ok(match AllowSpec::deserialize(d)? {
        AllowSpec::Bool(true) | AllowSpec::Level(AllowLevel::All) => CatalogAccess::All,
        AllowSpec::Level(AllowLevel::ReadOnly) => CatalogAccess::ReadOnly,
        AllowSpec::Bool(false) | AllowSpec::Level(AllowLevel::None) => CatalogAccess::None,
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SchemaRule {
    #[serde(default)]
    user: Pattern,
    #[serde(default)]
    catalog: Pattern,
    #[serde(default)]
    schema: Pattern,
    owner: bool,
}

/// A privilege as written in a rules file. `GRANT_SELECT` parses but maps
/// to no [`TablePrivilege`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Privilege {
    Select,
    Insert,
    Delete,
    Update,
    Ownership,
    GrantSelect,
}

impl Privilege {
    fn table(self) -> Option<TablePrivilege> {
        Some(match self {
            Self::Select => TablePrivilege::Select,
            Self::Insert => TablePrivilege::Insert,
            Self::Delete => TablePrivilege::Delete,
            Self::Update => TablePrivilege::Update,
            Self::Ownership => TablePrivilege::Ownership,
            Self::GrantSelect => return None,
        })
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TableRule {
    #[serde(default)]
    user: Pattern,
    #[serde(default)]
    catalog: Pattern,
    #[serde(default)]
    schema: Pattern,
    #[serde(default)]
    table: Pattern,
    privileges: Vec<Privilege>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum QueryAccess {
    Execute,
    View,
    Kill,
}

/// A `queries` rule. With `queryOwner` it decides view and kill only
/// (`AccessRules::from_json` refuses it with `execute`).
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct QueryRule {
    #[serde(default)]
    user: Pattern,
    #[serde(rename = "queryOwner", default)]
    query_owner: Option<Pattern>,
    allow: Vec<QueryAccess>,
}

/// What a `system_information` rule allows.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "lowercase")]
enum SystemAccess {
    Read,
    Write,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct SystemRule {
    #[serde(default)]
    user: Pattern,
    allow: Vec<SystemAccess>,
}

/// The live access rules, shared by every protocol and the Web API
/// (runtime-config D3). Clones share one slot: a [`RulesHandle::replace`]
/// is seen by the next [`RulesHandle::current`] on every clone. A
/// statement takes one snapshot and keeps it until it is done, so a change
/// never applies halfway through a statement. `None` allows everything.
#[derive(Debug, Clone, Default)]
pub struct RulesHandle {
    slot: std::sync::Arc<std::sync::RwLock<Option<std::sync::Arc<AccessRules>>>>,
}

impl RulesHandle {
    /// A handle holding `rules`.
    pub fn new(rules: Option<std::sync::Arc<AccessRules>>) -> Self {
        Self {
            slot: std::sync::Arc::new(std::sync::RwLock::new(rules)),
        }
    }

    /// The rules now in force. The read lock is held only to clone the
    /// `Arc`.
    pub fn current(&self) -> Option<std::sync::Arc<AccessRules>> {
        self.slot.read().unwrap_or_else(|p| p.into_inner()).clone()
    }

    /// Replaces the rules for every clone of this handle.
    pub fn replace(&self, rules: Option<std::sync::Arc<AccessRules>>) {
        *self.slot.write().unwrap_or_else(|p| p.into_inner()) = rules;
    }
}

impl From<Option<std::sync::Arc<AccessRules>>> for RulesHandle {
    fn from(rules: Option<std::sync::Arc<AccessRules>>) -> Self {
        Self::new(rules)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rules_handle_replace_is_seen_by_clones() {
        let h = RulesHandle::default();
        assert!(h.current().is_none());
        let clone = h.clone();
        h.replace(Some(std::sync::Arc::new(rules(
            r#"{"queries":[{"user":"ops","allow":["execute"]}]}"#,
        ))));
        let seen = clone.current().expect("the clone sees the replacement");
        assert!(seen.can_execute("ops"));
        assert!(!seen.can_execute("bob"));
        clone.replace(None);
        assert!(h.current().is_none());
        // A snapshot taken before a replace keeps the rules it was taken with.
        assert!(seen.can_execute("ops"));
    }

    fn rules(json: &str) -> AccessRules {
        AccessRules::from_json(json).unwrap()
    }

    #[test]
    fn an_empty_file_allows_everything() {
        let r = rules("{}");
        assert!(r.can_select("anyone", "hive", "tpch", "lineitem"));
        assert!(r.schema_visible("anyone", "hive", "tpch"));
        assert!(r.can_execute("anyone"));
        assert!(r.can_view_query("a", "b"));
        assert_eq!(r.section_sizes(), [None; 5]);
    }

    #[test]
    fn first_matching_table_rule_wins_and_no_match_denies() {
        let r = rules(
            r#"{"tables": [
                {"user": "alice", "table": "secret", "privileges": []},
                {"user": "alice|bob", "privileges": ["SELECT"]}
            ]}"#,
        );
        assert!(!r.can_select("alice", "hive", "s", "secret"));
        assert!(!r.table_visible("alice", "hive", "s", "secret"));
        assert!(r.can_select("alice", "hive", "s", "orders"));
        assert!(r.can_select("bob", "hive", "s", "secret"));
        assert!(
            !r.can_select("carol", "hive", "s", "orders"),
            "no rule matches carol"
        );
    }

    #[test]
    fn a_left_out_or_null_pattern_matches_any_name() {
        let r = rules(
            r#"{"tables": [{"user": null, "schema": "s", "privileges": ["SELECT"]}],
                "queries": [{"queryOwner": null, "allow": ["execute"]}]}"#,
        );
        assert!(r.can_select("anyone", "any", "s", "any\nname"));
        assert!(!r.can_select("anyone", "any", "other", "t"));
        assert!(
            r.can_execute("anyone"),
            "a null queryOwner is no queryOwner"
        );
        let TableRule { user, catalog, .. } = &r.tables.as_ref().unwrap()[0];
        assert!(matches!((user, catalog), (Pattern::Any, Pattern::Any)));
    }

    /// `schema_visible` as it was before the listings: every rule matched
    /// in full for the one name.
    fn schema_visible_by_scan(r: &AccessRules, user: &str, catalog: &str, schema: &str) -> bool {
        if !r.catalog_visible(user, catalog) {
            return false;
        }
        let owner = r.schemas.as_ref().is_none_or(|rules| {
            rules
                .iter()
                .find(|x| {
                    x.user.matches(user) && x.catalog.matches(catalog) && x.schema.matches(schema)
                })
                .is_some_and(|x| x.owner)
        });
        owner
            || r.tables.as_ref().is_none_or(|rules| {
                rules.iter().any(|x| {
                    x.user.matches(user)
                        && x.catalog.matches(catalog)
                        && x.schema.matches(schema)
                        && !x.privileges.is_empty()
                })
            })
    }

    /// The listings give the same answer as one check per name, for every
    /// user, catalog, schema and table in this mix of rules.
    #[test]
    fn listings_agree_with_single_checks() {
        let r = rules(
            r#"{
                "catalogs": [{"catalog": "pg", "allow": "none"},
                             {"user": "bob", "catalog": "ro", "allow": "read-only"},
                             {"allow": "all"}],
                "schemas": [{"user": "alice", "schema": "mine", "owner": true},
                            {"user": "alice", "schema": "m.*", "owner": false},
                            {"catalog": "hive", "schema": "pub", "owner": true}],
                "tables": [{"user": "alice", "schema": "sales", "table": "secret", "privileges": []},
                           {"user": "alice|bob", "schema": "sales", "privileges": ["SELECT"]},
                           {"user": "bob", "catalog": "ro", "table": "t.*", "privileges": ["INSERT"]},
                           {"schema": "mine", "table": "x", "privileges": ["GRANT_SELECT"]}]
            }"#,
        );
        let users = ["alice", "bob", "carol"];
        let catalogs = ["hive", "pg", "ro"];
        let schemas = ["sales", "mine", "mx", "pub", "hr"];
        let tables = ["secret", "orders", "t1", "x"];
        for user in users {
            for catalog in catalogs {
                let schema_listing = r.schema_listing(user, catalog);
                for schema in schemas {
                    assert_eq!(
                        schema_listing.visible(schema),
                        schema_visible_by_scan(&r, user, catalog, schema),
                        "{user} {catalog}.{schema}"
                    );
                    let table_listing = r.table_listing(user, catalog, schema);
                    for table in tables {
                        assert_eq!(
                            table_listing.visible(table),
                            r.catalog_visible(user, catalog)
                                && r.table_privileges(user, catalog, schema, table)
                                    .is_some_and(|p| !p.is_empty()),
                            "{user} {catalog}.{schema}.{table}"
                        );
                    }
                }
            }
        }
        // Spot checks, so the comparison above is not vacuous.
        assert!(r.schema_visible("alice", "hive", "mine"));
        assert!(!r.schema_visible("alice", "hive", "mx"));
        assert!(r.schema_visible("carol", "hive", "pub"));
        assert!(!r.schema_visible("carol", "pg", "pub"));
        assert!(r.table_visible("alice", "hive", "sales", "orders"));
        assert!(!r.table_visible("alice", "hive", "sales", "secret"));
        assert!(r.table_visible("bob", "ro", "hr", "t1"));
        assert!(r.table_visible("carol", "hive", "mine", "x"));
    }

    #[test]
    fn patterns_match_whole_names() {
        let r = rules(r#"{"tables": [{"table": "line", "privileges": ["SELECT"]}]}"#);
        assert!(r.can_select("u", "c", "s", "line"));
        assert!(!r.can_select("u", "c", "s", "lineitem"));
    }

    #[test]
    fn catalog_access_levels_and_the_legacy_boolean() {
        let r = rules(
            r#"{"catalogs": [
                {"catalog": "pg", "allow": "none"},
                {"user": "admin", "catalog": "hive", "allow": "all"},
                {"catalog": "hive", "allow": "read-only"},
                {"catalog": "legacy", "allow": false},
                {"allow": true}
            ]}"#,
        );
        assert_eq!(r.catalog_access("admin", "hive"), CatalogAccess::All);
        assert_eq!(r.catalog_access("alice", "hive"), CatalogAccess::ReadOnly);
        assert!(
            r.can_select("alice", "hive", "s", "t"),
            "read-only can read"
        );
        assert!(!r.can_select("alice", "pg", "public", "accounts"));
        assert!(!r.catalog_visible("alice", "pg"));
        assert!(!r.catalog_visible("alice", "legacy"));
        assert!(r.catalog_visible("alice", "other"));
    }

    #[test]
    fn a_schema_is_visible_to_its_owner_or_with_any_table_privilege_in_it() {
        let r = rules(
            r#"{
                "schemas": [{"user": "alice", "schema": "mine", "owner": true},
                            {"owner": false}],
                "tables": [{"user": "alice", "schema": "sales", "table": "orders",
                            "privileges": ["SELECT"]}]
            }"#,
        );
        assert!(r.schema_visible("alice", "hive", "mine"));
        assert!(r.schema_visible("alice", "hive", "sales"));
        assert!(!r.schema_visible("alice", "hive", "hr"));
        assert!(!r.table_visible("alice", "hive", "sales", "customers"));
    }

    #[test]
    fn queries_rules_govern_execute_and_view() {
        let r = rules(
            r#"{"queries": [
                {"user": "admin", "allow": ["execute", "view", "kill"]},
                {"user": "alice", "queryOwner": "bob", "allow": ["view"]},
                {"user": "alice|bob", "allow": ["execute"]}
            ]}"#,
        );
        assert!(r.can_execute("admin"));
        assert!(
            r.can_execute("alice"),
            "queryOwner rules do not decide execute"
        );
        assert!(!r.can_execute("carol"));
        assert!(r.can_view_query("admin", "bob"));
        assert!(r.can_view_query("alice", "bob"));
        assert!(!r.can_view_query("bob", "alice"));
        assert!(
            r.can_view_query("bob", "bob"),
            "own queries are always visible"
        );
    }

    #[test]
    fn owner_can_always_kill_and_rules_grant_kill() {
        let r = rules(
            r#"{"queries": [
                {"user": "admin", "allow": ["execute", "view", "kill"]},
                {"user": "alice", "queryOwner": "bob", "allow": ["view"]},
                {"user": "ops", "queryOwner": "bob|carol", "allow": ["kill"]},
                {"user": "alice|bob|carol|ops", "allow": ["execute"]}
            ]}"#,
        );
        assert!(r.can_kill_query("bob", "bob"), "owners kill their own");
        assert!(r.can_kill_query("carol", "carol"));
        assert!(r.can_kill_query("admin", "bob"));
        assert!(r.can_kill_query("ops", "carol"));
        assert!(!r.can_kill_query("ops", "alice"), "queryOwner must match");
        assert!(
            !r.can_kill_query("alice", "bob"),
            "the first match (view only) decides"
        );
        assert!(!r.can_kill_query("bob", "alice"));
        assert!(
            rules("{}").can_kill_query("anyone", "bob"),
            "no queries section allows everything"
        );
        assert!(!rules("{}").has_query_rules());
        assert!(rules(r#"{"queries": []}"#).has_query_rules());
        assert!(r.has_query_rules());
    }

    #[test]
    fn rules_arneb_cannot_enforce_are_refused() {
        for (json, named) in [
            (
                r#"{"tables": [{"filter": "x > 1", "privileges": []}]}"#,
                "`filter`",
            ),
            (
                r#"{"tables": [{"columns": [], "privileges": []}]}"#,
                "`columns`",
            ),
            (
                r#"{"catalogs": [{"group": "eng", "allow": "all"}]}"#,
                "`group`",
            ),
            (r#"{"impersonation": []}"#, "`impersonation`"),
        ] {
            let err = AccessRules::from_json(json).unwrap_err().to_string();
            assert!(err.contains(named), "{err}");
        }
        let err = AccessRules::from_json(r#"{"tables": [{"tabel": "x", "privileges": []}]}"#)
            .unwrap_err()
            .to_string();
        assert!(err.contains("tabel"), "{err}");
        assert!(
            AccessRules::from_json(r#"{"tables": [{"table": "(", "privileges": []}]}"#).is_err()
        );
        assert!(AccessRules::from_json(
            r#"{"queries": [{"queryOwner": "x", "allow": ["execute"]}]}"#
        )
        .is_err());
    }

    #[test]
    fn system_information_read_and_write() {
        let r = rules(
            r#"{"system_information":[{"user":"ops","allow":["read","write"]},
                {"user":"viewer","allow":["read"]}]}"#,
        );
        assert!(r.system_information_read("ops") && r.system_information_write("ops"));
        assert!(r.system_information_read("viewer") && !r.system_information_write("viewer"));
        assert!(!r.system_information_read("carol") && !r.system_information_write("carol"));
        let open = rules("{}");
        assert!(open.system_information_read("anyone"));
        assert!(!open.system_information_write("anyone"));
        assert_eq!(r.section_sizes()[4], Some(2));
    }

    #[test]
    fn system_information_refuses_group_and_unknown_allow() {
        let err =
            AccessRules::from_json(r#"{"system_information":[{"group":"ops","allow":["read"]}]}"#)
                .unwrap_err();
        assert!(matches!(err, RulesError::Unsupported(_)), "{err}");
        let err =
            AccessRules::from_json(r#"{"system_information":[{"allow":["kill"]}]}"#).unwrap_err();
        assert!(matches!(err, RulesError::Invalid(_)), "{err}");
    }

    #[test]
    fn table_privileges_and_ownership() {
        let r = rules(
            r#"{"catalogs":[{"catalog":"ro","allow":"read-only"},{"allow":"all"}],
                "tables":[{"user":"w","privileges":["SELECT","INSERT"]},
                          {"user":"o","privileges":["OWNERSHIP"]}]}"#,
        );
        use TablePrivilege::*;
        assert!(r.has_table_privilege("w", "c", "s", "t", Insert));
        assert!(!r.has_table_privilege("w", "c", "s", "t", Delete));
        assert!(!r.has_table_privilege("w", "c", "s", "t", Ownership));
        for p in [Select, Insert, Delete, Update, Ownership] {
            assert!(r.has_table_privilege("o", "c", "s", "t", p), "{p}");
        }
        assert!(!r.has_table_privilege("o", "ro", "s", "t", Insert));
        assert!(r.has_table_privilege("o", "ro", "s", "t", Select));
        let open = rules("{}");
        assert!(open.has_table_privilege("x", "c", "s", "t", Ownership));
        assert_eq!(TablePrivilege::Ownership.to_string(), "OWNERSHIP");
        let g = rules(r#"{"tables":[{"privileges":["GRANT_SELECT"]}]}"#);
        assert!(!g.can_select("u", "c", "s", "t"));
    }
}
