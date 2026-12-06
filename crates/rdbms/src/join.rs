//! Remote SQL for a pushed join (see `arneb_planner::remote_join`).
//!
//! The join runs as a derived table that exposes the columns it needs under
//! base-layout positional aliases (`c<i>` for the `i`-th column of the
//! relations concatenated), so two relations' equal column names never
//! collide and the existing filter translation and `SELECT` building work on
//! it unchanged. The scan's columns are [`PushedJoin::output`], so scan
//! column `k` is `c<output[k]>`:
//!
//! ```sql
//! SELECT "c1", "c5" FROM (
//!   SELECT t0."n_nationkey" AS "c0", …, t1."r_name" AS "c5"
//!   FROM "s"."nation" AS t0 INNER JOIN "s"."region" AS t1
//!     ON t0."n_regionkey" = t1."r_regionkey"
//! ) AS "j" WHERE ("c5" = 'ASIA')
//! ```
//!
//! PostgreSQL and MySQL both merge such a derived table into the outer
//! query, so the outer `WHERE` reaches the base tables.

use std::collections::HashMap;

use arneb_planner::remote_join::{JoinTree, PushedJoin};

use crate::select::{aggregate_from, select_from};
use crate::{Dialect, RemoteColumn, RemoteTable, SplitPlan, SplitRange, Translation};

/// A pushed join, resolved to its remote tables.
#[derive(Debug, Clone)]
pub struct RemoteJoin {
    relations: Vec<RemoteTable>,
    tree: JoinTree,
    /// The scan's columns, by alias.
    columns: Vec<RemoteColumn>,
    /// Base-layout columns the derived table selects, ascending.
    exposed: Vec<usize>,
    split: SplitPlan,
    label: String,
}

impl RemoteJoin {
    /// Resolve `join`: read each relation's [`RemoteTable`] and split plan
    /// from the properties its own scan carried.
    ///
    /// The result is split like one relation that no `LEFT JOIN` fills with
    /// NULL (the one with the most partitions): every output row holds
    /// exactly one row of that relation, so its key ranges partition the
    /// result.
    pub fn from_pushed(join: &PushedJoin) -> Result<Self, String> {
        let mut relations = Vec::with_capacity(join.relations.len());
        let mut splits = Vec::with_capacity(join.relations.len());
        for relation in &join.relations {
            let properties: HashMap<String, String> = relation
                .properties
                .iter()
                .map(|(k, v)| (k.clone(), v.clone()))
                .collect();
            let table = RemoteTable::from_properties(&properties)
                .map_err(|e| format!("{}: {e}", relation.table))?;
            if table.columns.len() != relation.columns.len() {
                return Err(format!(
                    "{}: pushed join expects {} columns, remote table has {}",
                    relation.table,
                    relation.columns.len(),
                    table.columns.len()
                ));
            }
            splits.push(SplitPlan::from_properties(&properties)?);
            relations.push(table);
        }
        let base: Vec<&RemoteColumn> = relations.iter().flat_map(|t| t.columns.iter()).collect();
        let columns = join
            .output
            .iter()
            .map(|&b| {
                let column = base
                    .get(b)
                    .ok_or_else(|| format!("{}: output column {b} out of range", join.label()))?;
                Ok(RemoteColumn {
                    name: column_alias(b),
                    remote_type: column.remote_type.clone(),
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        let offsets = join.offsets();
        let mut split_column = None;
        let split = join
            .null_supplying()
            .iter()
            .enumerate()
            .filter(|(_, nullable)| !**nullable)
            .map(|(i, _)| i)
            .max_by_key(|&i| (splits[i].partition_count(), std::cmp::Reverse(i)))
            .and_then(|i| {
                let range = splits[i].range(0)?;
                let position = relations[i]
                    .columns
                    .iter()
                    .position(|c| c.name == range.column)?;
                let bounds = (1..splits[i].partition_count())
                    .map(|p| splits[i].range(p).and_then(|r| r.low))
                    .collect::<Option<Vec<_>>>()?;
                split_column = Some(offsets[i] + position);
                Some(SplitPlan::new(column_alias(offsets[i] + position), bounds))
            })
            .unwrap_or_default();
        let mut exposed: Vec<usize> = join.output.iter().copied().chain(split_column).collect();
        exposed.sort_unstable();
        exposed.dedup();
        Ok(Self {
            relations,
            tree: join.tree.clone(),
            columns,
            exposed,
            split,
            label: join.label(),
        })
    }

    /// The join as one table whose columns are the scan's aliases, with
    /// each source column's remote type: translate filters and aggregates
    /// against it as against a base table.
    pub fn table(&self) -> RemoteTable {
        RemoteTable {
            schema: String::new(),
            name: self.label.clone(),
            columns: self.columns.clone(),
        }
    }

    /// How the join's result is partitioned.
    pub fn split(&self) -> &SplitPlan {
        &self.split
    }

    /// Short label (`nation⋈region`) for logs and errors.
    pub fn label(&self) -> &str {
        &self.label
    }

    /// The derived table: `(SELECT t0."a" AS "c0", … FROM … JOIN … ON …) AS "j"`,
    /// selecting the scan's columns and the split column.
    pub fn from_clause(&self, dialect: &dyn Dialect) -> String {
        let select_list: Vec<String> = self
            .exposed
            .iter()
            .map(|&b| {
                format!(
                    "{} AS {}",
                    self.column_ref(b, dialect),
                    dialect.quote_identifier(&column_alias(b))
                )
            })
            .collect();
        format!(
            "(SELECT {} FROM {}) AS {}",
            select_list.join(", "),
            self.render_tree(&self.tree, dialect, false),
            dialect.quote_identifier("j")
        )
    }

    fn render_tree(&self, tree: &JoinTree, dialect: &dyn Dialect, nested: bool) -> String {
        match tree {
            JoinTree::Relation(i) => {
                let table = &self.relations[*i];
                format!(
                    "{}.{} AS {}",
                    dialect.quote_identifier(&table.schema),
                    dialect.quote_identifier(&table.name),
                    relation_alias(*i, dialect)
                )
            }
            JoinTree::Join {
                kind,
                left,
                right,
                on,
            } => {
                let condition = on
                    .iter()
                    .map(|(l, r)| {
                        format!(
                            "{} = {}",
                            self.column_ref(*l, dialect),
                            self.column_ref(*r, dialect)
                        )
                    })
                    .collect::<Vec<_>>()
                    .join(" AND ");
                let sql = format!(
                    "{} {} {} ON {condition}",
                    self.render_tree(left, dialect, false),
                    kind.sql(),
                    self.render_tree(right, dialect, true)
                );
                if nested {
                    format!("({sql})")
                } else {
                    sql
                }
            }
        }
    }

    fn column_ref(&self, column: usize, dialect: &dyn Dialect) -> String {
        let mut start = 0;
        for (i, table) in self.relations.iter().enumerate() {
            if let Some(c) = column
                .checked_sub(start)
                .and_then(|at| table.columns.get(at))
            {
                return format!(
                    "{}.{}",
                    relation_alias(i, dialect),
                    dialect.quote_identifier(&c.name)
                );
            }
            start += table.columns.len();
        }
        // `PushedJoin` validated the widths; an index past the end is a bug.
        format!("<column {column} out of range>")
    }
}

fn relation_alias(i: usize, dialect: &dyn Dialect) -> String {
    dialect.quote_identifier(&format!("t{i}"))
}

fn column_alias(i: usize) -> String {
    format!("c{i}")
}

/// [`build_select`](crate::build_select) over a pushed join: `projection`,
/// filters and `split` refer to the join's columns ([`RemoteJoin::table`]).
pub fn build_join_select(
    join: &RemoteJoin,
    projection: Option<&[usize]>,
    translation: &Translation,
    split: Option<&SplitRange>,
    limit: Option<usize>,
    dialect: &dyn Dialect,
) -> Result<String, String> {
    select_from(
        &join.from_clause(dialect),
        &join.columns,
        projection,
        translation,
        split,
        limit,
        dialect,
    )
}

/// [`build_aggregate_select`](crate::build_aggregate_select) over a pushed
/// join.
pub fn build_join_aggregate_select(
    join: &RemoteJoin,
    select_list: &[String],
    group_by: &[String],
    translation: &Translation,
    split: Option<&SplitRange>,
    dialect: &dyn Dialect,
) -> String {
    aggregate_from(
        &join.from_clause(dialect),
        select_list,
        group_by,
        translation,
        split,
        dialect,
    )
}

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, HashMap};

    use arneb_common::types::{ScalarValue, TableReference};
    use arneb_planner::remote_join::{PushedJoinKind, PushedRelation};

    use super::*;
    use crate::test_util::{col, lit, nation, TestDialect};
    use crate::{translate_filters, TranslateOptions};

    fn relation(table: &RemoteTable, split: Option<SplitPlan>) -> PushedJoin {
        let mut properties = HashMap::new();
        table.write_properties(&mut properties);
        if let Some(split) = split {
            split.write_properties(&mut properties);
        }
        PushedJoin {
            relations: vec![PushedRelation {
                table: TableReference {
                    catalog: Some("pg".into()),
                    schema: Some(table.schema.clone()),
                    table: table.name.clone(),
                },
                columns: table.columns.iter().map(|c| c.name.clone()).collect(),
                properties: properties.into_iter().collect::<BTreeMap<_, _>>(),
            }],
            tree: JoinTree::Relation(0),
            output: (0..table.columns.len()).collect(),
        }
    }

    fn region() -> RemoteTable {
        RemoteTable {
            schema: "public".into(),
            name: "region".into(),
            columns: vec![
                RemoteColumn {
                    name: "r_regionkey".into(),
                    remote_type: "int4".into(),
                },
                RemoteColumn {
                    name: "r_name".into(),
                    remote_type: "varchar".into(),
                },
            ],
        }
    }

    /// nation (7 columns) ⋈ region (2 columns) on n_regionkey = r_regionkey.
    fn nation_region(kind: PushedJoinKind, nation_split: Option<SplitPlan>) -> RemoteJoin {
        let (_, nation) = nation();
        let pushed = PushedJoin::merge(
            relation(&nation, nation_split),
            relation(&region(), Some(SplitPlan::new("r_regionkey", vec![2]))),
            kind,
            vec![(2, 7)],
            (0..9).collect(),
        );
        RemoteJoin::from_pushed(&pushed).unwrap()
    }

    const FROM: &str = "(SELECT \"t0\".\"n_nationkey\" AS \"c0\", \"t0\".\"n_name\" AS \"c1\", \
         \"t0\".\"n_regionkey\" AS \"c2\", \"t0\".\"n_comment\" AS \"c3\", \"t0\".\"n_balance\" AS \"c4\", \
         \"t0\".\"n_flag\" AS \"c5\", \"t0\".\"n_ratio\" AS \"c6\", \"t1\".\"r_regionkey\" AS \"c7\", \
         \"t1\".\"r_name\" AS \"c8\" FROM \"public\".\"nation\" AS \"t0\" INNER JOIN \
         \"public\".\"region\" AS \"t1\" ON \"t0\".\"n_regionkey\" = \"t1\".\"r_regionkey\") AS \"j\"";

    #[test]
    fn select_projects_aliases_and_translates_filters() {
        let join = nation_region(PushedJoinKind::Inner, None);
        let table = join.table();
        assert_eq!(table.columns.len(), 9);
        assert_eq!(table.columns[8].remote_type, "varchar");
        // Filter on r_name (column 8) of the joined layout.
        let (mut schema, _) = nation();
        schema.push(arneb_common::types::ColumnInfo {
            name: "r_regionkey".into(),
            data_type: arneb_common::types::DataType::Int32,
            nullable: false,
        });
        schema.push(arneb_common::types::ColumnInfo {
            name: "r_name".into(),
            data_type: arneb_common::types::DataType::Utf8,
            nullable: false,
        });
        let predicate = arneb_planner::PlanExpr::BinaryOp {
            left: Box::new(col(8)),
            op: arneb_sql_parser::ast::BinaryOp::Eq,
            right: Box::new(lit(ScalarValue::Utf8("ASIA".into()))),
            span: None,
        };
        let translation = translate_filters(
            &[predicate],
            &schema,
            &table,
            &TestDialect,
            TranslateOptions::default(),
        );
        assert!(translation.complete);
        let sql = build_join_select(
            &join,
            Some(&[1, 8]),
            &translation,
            None,
            Some(3),
            &TestDialect,
        )
        .unwrap();
        assert_eq!(
            sql,
            format!("SELECT \"c1\", \"c8\" FROM {FROM} WHERE (\"c8\" = 'ASIA') LIMIT 3")
        );
    }

    #[test]
    fn aggregate_select_uses_the_derived_table() {
        let join = nation_region(PushedJoinKind::Inner, None);
        let sql = build_join_aggregate_select(
            &join,
            &["\"c8\"".into(), "count(*)".into()],
            &["\"c8\"".into()],
            &Translation {
                complete: true,
                ..Default::default()
            },
            None,
            &TestDialect,
        );
        assert_eq!(
            sql,
            format!("SELECT \"c8\", count(*) FROM {FROM} GROUP BY \"c8\"")
        );
    }

    #[test]
    fn split_follows_the_preserved_relation_with_most_partitions() {
        // Inner: region (2 partitions) beats an unsplit nation.
        let join = nation_region(PushedJoinKind::Inner, None);
        assert_eq!(join.split().partition_count(), 2);
        assert_eq!(join.split().range(1).unwrap().column, "c7");
        // Left: region is filled with NULL, so it is never split on.
        let join = nation_region(PushedJoinKind::Left, None);
        assert_eq!(join.split().partition_count(), 1);
        let join = nation_region(
            PushedJoinKind::Left,
            Some(SplitPlan::new("n_nationkey", vec![5, 10, 20])),
        );
        assert_eq!(join.split().partition_count(), 4);
        let range = join.split().range(2).unwrap();
        assert_eq!(
            (range.column.as_str(), range.low, range.high),
            ("c0", Some(10), Some(20))
        );
        let sql = build_join_select(
            &join,
            Some(&[0]),
            &Translation {
                complete: true,
                ..Default::default()
            },
            Some(&range),
            None,
            &TestDialect,
        )
        .unwrap();
        assert!(sql.contains(" LEFT JOIN "), "{sql}");
        assert!(
            sql.ends_with(") AS \"j\" WHERE \"c0\" >= 10 AND \"c0\" < 20"),
            "{sql}"
        );
    }

    #[test]
    fn nested_right_join_is_parenthesized_and_columns_shift() {
        let (_, nation) = nation();
        let inner = PushedJoin::merge(
            relation(&region(), None),
            relation(&nation, None),
            PushedJoinKind::Inner,
            vec![(0, 4)],
            (0..9).collect(),
        );
        // region2 LEFT JOIN (region ⋈ nation) ON region2.r_regionkey = region.r_regionkey
        let pushed = PushedJoin::merge(
            relation(&region(), None),
            inner,
            PushedJoinKind::Left,
            vec![(0, 2)],
            (0..11).collect(),
        );
        let join = RemoteJoin::from_pushed(&pushed).unwrap();
        let from = join.from_clause(&TestDialect);
        assert!(
            from.ends_with(
                "FROM \"public\".\"region\" AS \"t0\" LEFT JOIN (\"public\".\"region\" AS \"t1\" \
                 INNER JOIN \"public\".\"nation\" AS \"t2\" ON \"t1\".\"r_regionkey\" = \
                 \"t2\".\"n_regionkey\") ON \"t0\".\"r_regionkey\" = \"t1\".\"r_regionkey\") AS \"j\""
            ),
            "{from}"
        );
        assert!(from.contains("\"t2\".\"n_ratio\" AS \"c10\""), "{from}");
    }

    #[test]
    fn scan_columns_follow_the_output_order_and_expose_the_split_column() {
        let (_, nation) = nation();
        // Output (r_name, n_name, r_name), as a join's projection may ask;
        // the result is split on n_nationkey, which is not in the output.
        let pushed = PushedJoin::merge(
            relation(&nation, Some(SplitPlan::new("n_nationkey", vec![10]))),
            relation(&region(), None),
            PushedJoinKind::Inner,
            vec![(2, 7)],
            vec![8, 1, 8],
        );
        let join = RemoteJoin::from_pushed(&pushed).unwrap();
        let names: Vec<&str> = join.columns.iter().map(|c| c.name.as_str()).collect();
        assert_eq!(names, vec!["c8", "c1", "c8"]);
        assert_eq!(join.table().columns[1].remote_type, "varchar");
        let range = join.split().range(1).unwrap();
        assert_eq!(range.column, "c0");
        let sql = build_join_select(
            &join,
            None,
            &Translation {
                complete: true,
                ..Default::default()
            },
            Some(&range),
            None,
            &TestDialect,
        )
        .unwrap();
        assert_eq!(
            sql,
            "SELECT \"c8\", \"c1\", \"c8\" FROM (SELECT \"t0\".\"n_nationkey\" AS \"c0\", \
             \"t0\".\"n_name\" AS \"c1\", \"t1\".\"r_name\" AS \"c8\" FROM \"public\".\"nation\" \
             AS \"t0\" INNER JOIN \"public\".\"region\" AS \"t1\" ON \"t0\".\"n_regionkey\" = \
             \"t1\".\"r_regionkey\") AS \"j\" WHERE \"c0\" >= 10"
        );
        let mut bad = pushed.clone();
        bad.output.push(9);
        assert!(RemoteJoin::from_pushed(&bad).is_err());
    }

    #[test]
    fn width_mismatch_is_an_error() {
        let mut pushed = relation(&region(), None);
        pushed.relations[0].columns.push("extra".into());
        assert!(RemoteJoin::from_pushed(&pushed).is_err());
        pushed.relations[0].properties.clear();
        assert!(RemoteJoin::from_pushed(&pushed).is_err());
    }
}
