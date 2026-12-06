//! Join pushdown into a remote database.
//!
//! A connector that can run joins between its own tables marks each scan
//! with [`JOIN_GROUP_PROPERTY`] (scans with equal values can be joined by one
//! remote statement) and [`JOIN_KEY_COLUMNS_PROPERTY`] (the columns whose
//! remote equality matches Arneb's). The
//! [`RemoteJoinPushdown`](crate::analyzer::RemoteJoinPushdown) pass replaces
//! a join of two such scans with one scan whose [`PUSHED_JOIN_PROPERTY`]
//! holds a [`PushedJoin`]; the connector turns that into remote SQL. This
//! module is database-neutral: it never renders SQL for a database.

use std::collections::{BTreeMap, HashMap};
use std::fmt::Write as _;

use arneb_common::types::{ColumnInfo, TableReference};
use serde::{Deserialize, Serialize};

/// Scan property: scans with equal values may be joined in one remote
/// statement (a connector sets it to its catalog name).
pub const JOIN_GROUP_PROPERTY: &str = "remote_join.group";

/// Scan property: comma-separated column indices that may be join keys.
pub const JOIN_KEY_COLUMNS_PROPERTY: &str = "remote_join.key_columns";

/// Scan property of a pushed join: the JSON-encoded [`PushedJoin`].
pub const PUSHED_JOIN_PROPERTY: &str = "remote_join.spec";

/// A join tree over remote tables, run as one remote statement.
///
/// The scan's columns are the relations' columns concatenated in relation
/// order; [`JoinTree::Join::on`] pairs index that concatenated layout.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushedJoin {
    /// The joined tables, in column order.
    pub relations: Vec<PushedRelation>,
    /// How the relations are joined. Its leaves are the relations in order.
    pub tree: JoinTree,
}

/// One table of a pushed join, as its own scan described it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PushedRelation {
    /// The table's reference.
    pub table: TableReference,
    /// Number of columns the table contributes.
    pub width: usize,
    /// The table scan's properties (the connector reads its own from them).
    pub properties: BTreeMap<String, String>,
}

/// A node of a pushed join tree.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum JoinTree {
    /// Relation `i` of [`PushedJoin::relations`].
    Relation(usize),
    /// `left <kind> JOIN right ON left_col = right_col AND ...`.
    Join {
        /// Join type.
        kind: PushedJoinKind,
        /// Left input.
        left: Box<JoinTree>,
        /// Right input.
        right: Box<JoinTree>,
        /// Equi-join pairs (left column, right column), in the scan layout.
        on: Vec<(usize, usize)>,
    },
}

/// The join types that are pushed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum PushedJoinKind {
    /// `INNER JOIN`.
    Inner,
    /// `LEFT JOIN`.
    Left,
}

impl PushedJoinKind {
    /// The SQL keyword.
    pub fn sql(self) -> &'static str {
        match self {
            Self::Inner => "INNER JOIN",
            Self::Left => "LEFT JOIN",
        }
    }
}

impl PushedJoin {
    /// A one-table "join" (the starting point when merging scans).
    pub fn single(
        table: TableReference,
        width: usize,
        properties: &HashMap<String, String>,
    ) -> Self {
        Self {
            relations: vec![PushedRelation {
                table,
                width,
                properties: properties
                    .iter()
                    .filter(|(k, _)| !k.starts_with("remote_join."))
                    .map(|(k, v)| (k.clone(), v.clone()))
                    .collect(),
            }],
            tree: JoinTree::Relation(0),
        }
    }

    /// The pushed join stored in a scan's properties, if any.
    pub fn from_properties(properties: &HashMap<String, String>) -> Option<Result<Self, String>> {
        let json = properties.get(PUSHED_JOIN_PROPERTY)?;
        Some(
            serde_json::from_str(json)
                .map_err(|e| format!("invalid '{PUSHED_JOIN_PROPERTY}': {e}")),
        )
    }

    /// The JSON stored under [`PUSHED_JOIN_PROPERTY`].
    pub fn to_json(&self) -> String {
        serde_json::to_string(self).expect("PushedJoin serializes")
    }

    /// Total number of columns.
    pub fn width(&self) -> usize {
        self.relations.iter().map(|r| r.width).sum()
    }

    /// The first scan column of each relation.
    pub fn offsets(&self) -> Vec<usize> {
        let mut at = 0;
        self.relations
            .iter()
            .map(|r| {
                let start = at;
                at += r.width;
                start
            })
            .collect()
    }

    /// The relation holding scan column `column`, and the column's index
    /// within it.
    pub fn locate(&self, column: usize) -> Option<(usize, usize)> {
        let mut start = 0;
        for (i, r) in self.relations.iter().enumerate() {
            if column < start + r.width {
                return Some((i, column - start));
            }
            start += r.width;
        }
        None
    }

    /// For each relation, whether it is on the side a `LEFT JOIN` fills
    /// with NULL. Every output row holds exactly one row of each other
    /// relation, so splitting one of those partitions the result.
    pub fn null_supplying(&self) -> Vec<bool> {
        fn walk(tree: &JoinTree, nullable: bool, out: &mut [bool]) {
            match tree {
                JoinTree::Relation(i) => out[*i] = nullable,
                JoinTree::Join {
                    kind, left, right, ..
                } => {
                    walk(left, nullable, out);
                    walk(right, nullable || *kind == PushedJoinKind::Left, out);
                }
            }
        }
        let mut out = vec![false; self.relations.len()];
        walk(&self.tree, false, &mut out);
        out
    }

    /// `left ⋈ right`: `right`'s relations (and columns) follow `left`'s.
    /// `on` is in the merged layout.
    pub fn merge(
        left: PushedJoin,
        right: PushedJoin,
        kind: PushedJoinKind,
        on: Vec<(usize, usize)>,
    ) -> PushedJoin {
        let relation_shift = left.relations.len();
        let column_shift = left.width();
        let PushedJoin {
            mut relations,
            tree: left_tree,
        } = left;
        relations.extend(right.relations);
        PushedJoin {
            relations,
            tree: JoinTree::Join {
                kind,
                left: Box::new(left_tree),
                right: Box::new(
                    right
                        .tree
                        .shift_relations(relation_shift)
                        .shift_columns(column_shift),
                ),
                on,
            },
        }
    }

    /// Short label, e.g. `nation⋈region`, for scan names and logs.
    pub fn label(&self) -> String {
        self.relations
            .iter()
            .map(|r| r.table.table.as_str())
            .collect::<Vec<_>>()
            .join("⋈")
    }

    /// The pushed `FROM` clause in neutral SQL, for `EXPLAIN`: tables
    /// aliased `t0`, `t1`, … and the `ON` columns by name. `schema` is the
    /// scan's (for column names).
    pub fn describe(&self, schema: &[ColumnInfo]) -> String {
        let mut out = String::new();
        self.describe_tree(&self.tree, schema, &mut out, false);
        out
    }

    fn describe_tree(
        &self,
        tree: &JoinTree,
        schema: &[ColumnInfo],
        out: &mut String,
        nested: bool,
    ) {
        match tree {
            JoinTree::Relation(i) => {
                let table = &self.relations[*i].table;
                match &table.schema {
                    Some(s) => {
                        let _ = write!(out, "{s}.{} t{i}", table.table);
                    }
                    None => {
                        let _ = write!(out, "{} t{i}", table.table);
                    }
                }
            }
            JoinTree::Join {
                kind,
                left,
                right,
                on,
            } => {
                if nested {
                    out.push('(');
                }
                self.describe_tree(left, schema, out, false);
                let _ = write!(out, " {} ", kind.sql());
                self.describe_tree(right, schema, out, true);
                out.push_str(" ON ");
                let column = |c: usize| match self.locate(c) {
                    Some((rel, _)) => format!(
                        "t{rel}.{}",
                        schema.get(c).map(|c| c.name.as_str()).unwrap_or("?")
                    ),
                    None => format!("#{c}"),
                };
                let conditions: Vec<String> = on
                    .iter()
                    .map(|(l, r)| format!("{} = {}", column(*l), column(*r)))
                    .collect();
                out.push_str(&conditions.join(" AND "));
                if nested {
                    out.push(')');
                }
            }
        }
    }
}

impl JoinTree {
    fn shift_relations(self, by: usize) -> JoinTree {
        match self {
            JoinTree::Relation(i) => JoinTree::Relation(i + by),
            JoinTree::Join {
                kind,
                left,
                right,
                on,
            } => JoinTree::Join {
                kind,
                left: Box::new(left.shift_relations(by)),
                right: Box::new(right.shift_relations(by)),
                on,
            },
        }
    }

    fn shift_columns(self, by: usize) -> JoinTree {
        match self {
            JoinTree::Relation(i) => JoinTree::Relation(i),
            JoinTree::Join {
                kind,
                left,
                right,
                on,
            } => JoinTree::Join {
                kind,
                left: Box::new(left.shift_columns(by)),
                right: Box::new(right.shift_columns(by)),
                on: on.into_iter().map(|(l, r)| (l + by, r + by)).collect(),
            },
        }
    }
}

/// Parse a [`JOIN_KEY_COLUMNS_PROPERTY`] value.
pub fn parse_key_columns(value: &str) -> Vec<usize> {
    value
        .split(',')
        .filter_map(|s| s.trim().parse().ok())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use arneb_common::types::DataType;

    fn rel(name: &str, width: usize) -> PushedJoin {
        PushedJoin::single(
            TableReference {
                catalog: Some("pg".into()),
                schema: Some("s".into()),
                table: name.into(),
            },
            width,
            &HashMap::from([
                ("rdbms.table".to_string(), "{}".to_string()),
                (JOIN_GROUP_PROPERTY.to_string(), "pg".to_string()),
            ]),
        )
    }

    fn cols(names: &[&str]) -> Vec<ColumnInfo> {
        names
            .iter()
            .map(|n| ColumnInfo {
                name: n.to_string(),
                data_type: DataType::Int32,
                nullable: true,
            })
            .collect()
    }

    #[test]
    fn single_drops_join_markers() {
        let j = rel("nation", 2);
        let props = &j.relations[0].properties;
        assert!(props.contains_key("rdbms.table"));
        assert!(!props.contains_key(JOIN_GROUP_PROPERTY));
    }

    #[test]
    fn merge_shifts_relations_and_describes() {
        let ab = PushedJoin::merge(
            rel("a", 2),
            rel("b", 2),
            PushedJoinKind::Inner,
            vec![(0, 2)],
        );
        let c = rel("c", 1);
        let abc = PushedJoin::merge(c, ab, PushedJoinKind::Left, vec![(0, 1)]);
        assert_eq!(abc.width(), 5);
        assert_eq!(abc.offsets(), vec![0, 1, 3]);
        assert_eq!(abc.locate(3), Some((2, 0)));
        assert_eq!(abc.locate(5), None);
        assert_eq!(abc.null_supplying(), vec![false, true, true]);
        assert_eq!(abc.label(), "c⋈a⋈b");
        let JoinTree::Join { right, .. } = &abc.tree else {
            panic!("expected a join")
        };
        assert_eq!(
            **right,
            JoinTree::Join {
                kind: PushedJoinKind::Inner,
                left: Box::new(JoinTree::Relation(1)),
                right: Box::new(JoinTree::Relation(2)),
                on: vec![(1, 3)],
            }
        );
        assert_eq!(
            abc.describe(&cols(&["c0", "a0", "a1", "b0", "b1"])),
            "s.c t0 LEFT JOIN (s.a t1 INNER JOIN s.b t2 ON t1.a0 = t2.b0) ON t0.c0 = t1.a0"
        );
    }

    #[test]
    fn properties_round_trip() {
        let j = PushedJoin::merge(
            rel("a", 1),
            rel("b", 1),
            PushedJoinKind::Inner,
            vec![(0, 1)],
        );
        let props = HashMap::from([(PUSHED_JOIN_PROPERTY.to_string(), j.to_json())]);
        assert_eq!(PushedJoin::from_properties(&props).unwrap().unwrap(), j);
        assert!(PushedJoin::from_properties(&HashMap::new()).is_none());
        let bad = HashMap::from([(PUSHED_JOIN_PROPERTY.to_string(), "{".to_string())]);
        assert!(PushedJoin::from_properties(&bad).unwrap().is_err());
    }

    #[test]
    fn key_columns_parse() {
        assert_eq!(parse_key_columns("0,2, 5"), vec![0, 2, 5]);
        assert!(parse_key_columns("").is_empty());
    }
}
