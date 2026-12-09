use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PROJECTION_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
mod profile_privacy_tests {
    use super::*;

    #[test]
    fn current_projection_restores_connection_state_on_success_and_error() {
        let directory = tempfile::tempdir().unwrap();
        let conn =
            crate::eavto::initialize_db(&directory.path().join("projection.sqlite")).unwrap();
        let snapshot = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
        let parents = vec!["test:parent".to_owned()];
        let fields = [RelatedCollectionField {
            key: "field".into(),
            predicate: "test:field".into(),
            kind: RelatedCollectionFieldKind::Literal,
        }];
        let query = || {
            get_related_collection_pages(
                &conn,
                &parents,
                "test:relation",
                "incoming",
                "test:Class",
                "test:order",
                "desc",
                &[],
                &fields,
                1,
                snapshot,
            )
        };
        conn.execute_batch("PRAGMA query_only = ON").unwrap();
        assert!(query().is_ok());
        assert!(conn.is_autocommit());
        assert!(conn
            .query_row("PRAGMA query_only", [], |row| row.get::<_, bool>(0))
            .unwrap());
        conn.execute_batch("PRAGMA query_only = OFF; DROP INDEX idx_cur_pos")
            .unwrap();
        assert!(query().is_err());
        assert!(conn.is_autocommit());
        assert!(!conn
            .query_row("PRAGMA query_only", [], |row| row.get::<_, bool>(0))
            .unwrap());
        conn.execute_batch("BEGIN").unwrap();
        assert!(query().is_err());
        assert!(!conn.is_autocommit());
        conn.execute_batch("ROLLBACK").unwrap();
    }
}

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[cfg(test)]
#[test]
fn historical_indexed_restores_query_only_and_propagates_missing_index() {
    use crate::eavto::{store, Object, Triple};
    let dir = tempfile::tempdir().unwrap();
    let mut conn = crate::eavto::initialize_db(&dir.path().join("error.sqlite")).unwrap();
    let old = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
    store::assert_triples(
        &mut conn,
        &[Triple::new("t:new", "t:p", Object::Iri("t:x".into()))],
        "test",
    )
    .unwrap();
    let parents = vec!["t:parent".into()];
    let fields = [RelatedCollectionField {
        key: "x".into(),
        predicate: "t:field".into(),
        kind: RelatedCollectionFieldKind::Literal,
    }];
    conn.execute_batch("PRAGMA query_only=ON").unwrap();
    assert!(get_related_collection_pages(
        &conn,
        &parents,
        "t:relation",
        "incoming",
        "t:Class",
        "t:order",
        "desc",
        &[],
        &fields,
        1,
        old
    )
    .is_ok());
    assert!(conn.is_autocommit());
    assert!(conn
        .query_row("PRAGMA query_only", [], |r| r.get::<_, bool>(0))
        .unwrap());
    conn.execute_batch("PRAGMA query_only=OFF; DROP INDEX idx_pos")
        .unwrap();
    assert!(get_related_collection_pages(
        &conn,
        &parents,
        "t:relation",
        "incoming",
        "t:Class",
        "t:order",
        "desc",
        &[],
        &fields,
        1,
        old
    )
    .is_ok());
    assert!(conn.is_autocommit());
    conn.execute_batch("DROP INDEX idx_spr; BEGIN").unwrap();
    assert!(get_related_collection_pages(
        &conn,
        &parents,
        "t:relation",
        "incoming",
        "t:Class",
        "t:order",
        "desc",
        &[],
        &fields,
        1,
        old
    )
    .is_err());
    assert!(!conn.is_autocommit());
    conn.execute_batch("ROLLBACK").unwrap();
}

pub const MAX_RELATED_PROJECTION_PARENTS: usize = 100;
pub const MAX_RELATED_PROJECTION_FIELDS: usize = 25;
pub const MAX_RELATED_PROJECTION_PER_PARENT: usize = 10;
pub const MAX_RELATED_COLLECTION_PER_PARENT: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionField {
    pub key: String,
    pub predicate: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionRow {
    pub parent_iri: String,
    pub related_entity_iri: String,
    /// Scalar lexical values at the requested snapshot. Missing values are omitted.
    pub fields: BTreeMap<String, RelatedProjectionValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedProjectionValue {
    pub value: String,
    pub datatype: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RelatedCollectionFieldKind {
    Literal,
    Iri,
    Any,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionField {
    pub key: String,
    pub predicate: String,
    pub kind: RelatedCollectionFieldKind,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RelatedCollectionValue {
    Iri(String),
    Blank(String),
    Literal {
        value: String,
        datatype: Option<String>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionCursor {
    pub parent_iri: String,
    pub sort_value: String,
    pub related_entity_iri: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionItem {
    pub related_entity_iri: String,
    pub sort_value: String,
    pub fields: BTreeMap<String, RelatedCollectionValue>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RelatedCollectionPage {
    pub parent_iri: String,
    pub items: Vec<RelatedCollectionItem>,
    /// Exact number of matching related entities before applying this page's cursor.
    pub total_count: usize,
    pub has_more: bool,
    pub next_cursor: Option<RelatedCollectionCursor>,
}

#[derive(Default)]
struct ParentTimings {
    count_and_top_us: u128,
    projection_us: u128,
    derived_parents: usize,
}

fn related_candidates_page_sql(base: &str, direction: &str) -> String {
    let (comparison, order) = if direction == "desc" {
        ("<", "DESC")
    } else {
        (">", "ASC")
    };
    // Each candidate's sort value may require a correlated lookup. Materialize it once
    // before counting and applying the cursor, including the rows without a sort value.
    format!(
        "WITH candidates AS MATERIALIZED ({base}),
         total AS (SELECT COUNT(sort) AS n FROM candidates),
         page AS (
             SELECT related,sort FROM candidates
             WHERE sort IS NOT NULL AND (?5 IS NULL OR sort {comparison} ?5 OR (sort = ?5 AND related > ?6))
             ORDER BY sort {order},related ASC LIMIT ?7
         )
         SELECT total.n,page.related,page.sort FROM total LEFT JOIN page ON TRUE
         ORDER BY page.sort {order},page.related ASC"
    )
}

fn get_related_collection_page_current_indexed(
    conn: &Connection,
    parent: &str,
    relation: &str,
    direction: &str,
    class: &str,
    order: &str,
    sort_dir: &str,
    cursor: Option<&RelatedCollectionCursor>,
    fields: &[RelatedCollectionField],
    limit: usize,
    timings: &mut ParentTimings,
) -> rusqlite::Result<RelatedCollectionPage> {
    use rusqlite::OptionalExtension;
    let count_started = std::time::Instant::now();
    let indexed = if direction == "incoming" && sort_dir == "desc" {
        crate::eavto::current_relationships::ordered(
            conn,
            parent,
            relation,
            class,
            order,
            cursor.map(|cursor| {
                (
                    cursor.sort_value.as_str(),
                    cursor.related_entity_iri.as_str(),
                )
            }),
            limit + 1,
        )
        .ok()
        .flatten()
    } else {
        None
    };
    let (total_count, rows) = match indexed {
        Some(page) => {
            timings.derived_parents += 1;
            page
        }
        None => {
            let (related, parent_filter, index) = if direction == "incoming" {
                ("rel.subject", "rel.object", "idx_cur_pos")
            } else {
                ("rel.object", "rel.subject", "idx_cur_spo")
            };
            let lexical = "COALESCE(ord.object_value, CAST(ord.object_integer AS TEXT), CAST(ord.object_number AS TEXT), CAST(ord.object_boolean AS TEXT), ord.object)";
            // The parent association narrows the candidates before the class lookup.
            let base = format!("SELECT {related} AS related, (SELECT MIN({lexical}) FROM triples ord INDEXED BY idx_cur_spo WHERE ord.subject={related} AND ord.predicate=?3 AND ord.is_current=1 AND ord.retracted=0) AS sort FROM triples rel INDEXED BY {index} CROSS JOIN triples typ INDEXED BY idx_cur_spo ON typ.subject={related} AND typ.predicate='rdf:type' AND typ.object=?2 AND typ.object_type='iri' AND typ.is_current=1 AND typ.retracted=0 WHERE rel.predicate=?1 AND {parent_filter}=?4 AND rel.object_type='iri' AND rel.is_current=1 AND rel.retracted=0");
            let started = std::time::Instant::now();
            let sql = related_candidates_page_sql(&base, sort_dir);
            let mut stmt = conn.prepare_cached(&sql)?;
            let prepare_us = started.elapsed().as_micros();
            use rusqlite::StatementStatus::{FullscanStep, VmStep};
            stmt.reset_status(FullscanStep);
            stmt.reset_status(VmStep);
            let raw = stmt
                .query_map(
                    rusqlite::params![
                        relation,
                        class,
                        order,
                        parent,
                        cursor.map(|c| c.sort_value.as_str()),
                        cursor.map(|c| c.related_entity_iri.as_str()),
                        (limit + 1) as i64
                    ],
                    |r| {
                        Ok((
                            r.get::<_, i64>(0)?,
                            r.get::<_, Option<String>>(1)?,
                            r.get::<_, Option<String>>(2)?,
                        ))
                    },
                )?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            let total_count = raw.first().map(|r| r.0).unwrap_or(0);
            let count_and_top_us = started.elapsed().as_micros();
            if count_and_top_us >= 100_000 {
                crate::diagnostics::log_backend("debug", &format!(
                    "[EAVTO] current_related_candidate_scan prepare_us={prepare_us} execution_us={} entries={total_count} fullscan_steps={} vm_steps={}",
                    count_and_top_us.saturating_sub(prepare_us), stmt.get_status(FullscanStep), stmt.get_status(VmStep),
                ));
            }
            let rows = raw
                .into_iter()
                .filter_map(|(_, related, sort)| related.zip(sort))
                .collect::<Vec<_>>();
            (total_count, rows)
        }
    };
    timings.count_and_top_us += count_started.elapsed().as_micros();
    let started = std::time::Instant::now();
    let mut items = Vec::new();
    for (related_entity_iri, sort_value) in rows {
        let mut projected = BTreeMap::new();
        for field in fields {
            let filter = match field.kind {
                RelatedCollectionFieldKind::Literal => "p.object_type='literal'",
                RelatedCollectionFieldKind::Iri => "p.object_type='iri'",
                RelatedCollectionFieldKind::Any => "p.object_type IN ('literal','iri','blank')",
            };
            let lex = "COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT), CAST(p.object_boolean AS TEXT), p.object)";
            let sql = format!("SELECT CASE WHEN p.object_type='literal' THEN {lex} ELSE p.object END,p.object_type,p.object_datatype FROM triples p INDEXED BY idx_cur_spo WHERE p.subject=?1 AND p.predicate=?2 AND p.is_current=1 AND p.retracted=0 AND {filter} ORDER BY {lex},p.object_type,p.object_datatype LIMIT 1");
            let result: Option<(String, String, Option<String>)> = conn
                .prepare_cached(&sql)?
                .query_row(
                    rusqlite::params![related_entity_iri, field.predicate],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                )
                .optional()?;
            if let Some((value, kind, datatype)) = result {
                let value = match kind.as_str() {
                    "iri" => RelatedCollectionValue::Iri(value),
                    "blank" => RelatedCollectionValue::Blank(value),
                    _ => RelatedCollectionValue::Literal { value, datatype },
                };
                projected.insert(field.key.clone(), value);
            }
        }
        items.push(RelatedCollectionItem {
            related_entity_iri,
            sort_value,
            fields: projected,
        });
    }
    let has_more = items.len() > limit;
    if has_more {
        items.pop();
    }
    let next_cursor = if has_more {
        items.last().map(|v| RelatedCollectionCursor {
            parent_iri: parent.into(),
            sort_value: v.sort_value.clone(),
            related_entity_iri: v.related_entity_iri.clone(),
        })
    } else {
        None
    };
    timings.projection_us += started.elapsed().as_micros();
    Ok(RelatedCollectionPage {
        parent_iri: parent.into(),
        items,
        total_count: total_count as usize,
        has_more,
        next_cursor,
    })
}

fn get_related_collection_page_historical_indexed(
    conn: &Connection,
    parent: &str,
    relation: &str,
    direction: &str,
    class: &str,
    order: &str,
    sort_dir: &str,
    cursor: Option<&RelatedCollectionCursor>,
    fields: &[RelatedCollectionField],
    limit: usize,
    snapshot: i64,
    has_pos_index: bool,
    timings: &mut ParentTimings,
) -> rusqlite::Result<RelatedCollectionPage> {
    use rusqlite::OptionalExtension;
    let (related, parent_filter, index) = if direction == "incoming" {
        (
            "rel.subject",
            "rel.object",
            if has_pos_index {
                "INDEXED BY idx_pos"
            } else {
                ""
            },
        )
    } else {
        ("rel.object", "rel.subject", "INDEXED BY idx_spr")
    };
    let lex="COALESCE(ord.object_value, CAST(ord.object_integer AS TEXT), CAST(ord.object_number AS TEXT), CAST(ord.object_boolean AS TEXT), ord.object)";
    let base=format!("SELECT {related} AS related,(SELECT MIN({lex}) FROM triples ord INDEXED BY idx_spr WHERE ord.subject={related} AND ord.predicate=?3 AND ord.retracted=0 AND ord.tx<=?8 AND ord.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=ord.subject AND x.predicate=ord.predicate AND x.tx<=?8)) AS sort FROM triples rel {index} CROSS JOIN triples typ INDEXED BY idx_spr ON typ.subject={related} AND typ.predicate='rdf:type' AND typ.object=?2 AND typ.object_type='iri' AND typ.retracted=0 AND typ.tx<=?8 AND typ.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=typ.subject AND x.predicate=typ.predicate AND x.tx<=?8) WHERE rel.predicate=?1 AND {parent_filter}=?4 AND rel.object_type='iri' AND rel.retracted=0 AND rel.tx<=?8 AND rel.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=rel.subject AND x.predicate=rel.predicate AND x.tx<=?8)");
    let sql = related_candidates_page_sql(&base, sort_dir);
    let started = std::time::Instant::now();
    let mut stmt = conn.prepare_cached(&sql)?;
    let raw = stmt
        .query_map(
            rusqlite::params![
                relation,
                class,
                order,
                parent,
                cursor.map(|v| v.sort_value.as_str()),
                cursor.map(|v| v.related_entity_iri.as_str()),
                (limit + 1) as i64,
                snapshot
            ],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?,
                ))
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let total_count = raw.first().map(|v| v.0).unwrap_or(0);
    timings.count_and_top_us += started.elapsed().as_micros();
    let started = std::time::Instant::now();
    let mut items = Vec::new();
    for (_, related, sort) in raw {
        if let Some((related_entity_iri, sort_value)) = related.zip(sort) {
            let mut projected = BTreeMap::new();
            for field in fields {
                let filter = match field.kind {
                    RelatedCollectionFieldKind::Literal => "p.object_type='literal'",
                    RelatedCollectionFieldKind::Iri => "p.object_type='iri'",
                    RelatedCollectionFieldKind::Any => "p.object_type IN ('literal','iri','blank')",
                };
                let lex="COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT),CAST(p.object_boolean AS TEXT),p.object)";
                let sql=format!("SELECT CASE WHEN p.object_type='literal' THEN {lex} ELSE p.object END,p.object_type,p.object_datatype FROM triples p INDEXED BY idx_spr WHERE p.subject=?1 AND p.predicate=?2 AND {filter} AND p.retracted=0 AND p.tx<=?3 AND p.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=p.subject AND x.predicate=p.predicate AND x.tx<=?3) ORDER BY {lex},p.object_type,p.object_datatype LIMIT 1");
                let value: Option<(String, String, Option<String>)> = conn
                    .prepare_cached(&sql)?
                    .query_row(
                        rusqlite::params![related_entity_iri, field.predicate, snapshot],
                        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
                    )
                    .optional()?;
                if let Some((value, kind, datatype)) = value {
                    projected.insert(
                        field.key.clone(),
                        match kind.as_str() {
                            "iri" => RelatedCollectionValue::Iri(value),
                            "blank" => RelatedCollectionValue::Blank(value),
                            _ => RelatedCollectionValue::Literal { value, datatype },
                        },
                    );
                }
            }
            items.push(RelatedCollectionItem {
                related_entity_iri,
                sort_value,
                fields: projected,
            });
        }
    }
    let has_more = items.len() > limit;
    if has_more {
        items.pop();
    }
    let next_cursor = if has_more {
        items.last().map(|v| RelatedCollectionCursor {
            parent_iri: parent.into(),
            sort_value: v.sort_value.clone(),
            related_entity_iri: v.related_entity_iri.clone(),
        })
    } else {
        None
    };
    timings.projection_us += started.elapsed().as_micros();
    Ok(RelatedCollectionPage {
        parent_iri: parent.into(),
        items,
        total_count: total_count as usize,
        has_more,
        next_cursor,
    })
}

/// Loads a bounded page of related entities for each bounded parent, including exact
/// per-parent totals and selected fields from one immutable snapshot. Pagination cursors
/// are independent per parent. All relationships, types, order values, and projected
/// fields use their latest fact at or before `snapshot_tx`, so writes/retractions after
/// that snapshot do not change the returned pages.
pub fn get_related_collection_pages(
    conn: &Connection,
    parent_iris: &[String],
    relation_predicate: &str,
    direction: &str,
    related_class_iri: &str,
    order_by_predicate: &str,
    order_direction: &str,
    after_cursors: &[RelatedCollectionCursor],
    fields: &[RelatedCollectionField],
    limit_per_parent: usize,
    snapshot_tx: i64,
) -> Result<Vec<RelatedCollectionPage>> {
    if parent_iris.is_empty() || parent_iris.len() > MAX_RELATED_PROJECTION_PARENTS {
        return Err(invalid_input(format!(
            "parent page must contain 1..={MAX_RELATED_PROJECTION_PARENTS} entities"
        )));
    }
    if parent_iris.iter().any(|parent| parent.trim().is_empty())
        || parent_iris
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != parent_iris.len()
    {
        return Err(invalid_input("parent IRIs must be non-empty and unique"));
    }
    if !matches!(direction, "incoming" | "outgoing") {
        return Err(invalid_input("direction must be 'incoming' or 'outgoing'"));
    }
    if !matches!(order_direction, "asc" | "desc") {
        return Err(invalid_input("order_direction must be 'asc' or 'desc'"));
    }
    if relation_predicate.is_empty()
        || related_class_iri.is_empty()
        || order_by_predicate.is_empty()
        || snapshot_tx < 0
    {
        return Err(invalid_input(
            "relation, class, ordering, and snapshot are required",
        ));
    }
    if fields.is_empty() || fields.len() > MAX_RELATED_PROJECTION_FIELDS {
        return Err(invalid_input(format!(
            "projection must contain 1..={MAX_RELATED_PROJECTION_FIELDS} fields"
        )));
    }
    if limit_per_parent == 0 || limit_per_parent > MAX_RELATED_COLLECTION_PER_PARENT {
        return Err(invalid_input(format!(
            "limit_per_parent must be 1..={MAX_RELATED_COLLECTION_PER_PARENT}"
        )));
    }
    let parent_set = parent_iris
        .iter()
        .map(String::as_str)
        .collect::<std::collections::HashSet<_>>();
    let mut cursor_parents = std::collections::HashSet::new();
    if after_cursors.iter().any(|cursor| {
        !parent_set.contains(cursor.parent_iri.as_str())
            || cursor.sort_value.is_empty()
            || cursor.related_entity_iri.is_empty()
            || !cursor_parents.insert(cursor.parent_iri.as_str())
    }) {
        return Err(invalid_input(
            "cursors must be unique, non-empty, and belong to the requested parents",
        ));
    }
    let mut field_keys = std::collections::HashSet::new();
    if fields.iter().any(|field| {
        field.key.trim().is_empty()
            || field.predicate.trim().is_empty()
            || !field_keys.insert(field.key.as_str())
    }) {
        return Err(invalid_input(
            "projection fields must have unique non-empty keys and predicates",
        ));
    }

    let projection_id = NEXT_PROJECTION_ID.fetch_add(1, Ordering::Relaxed);
    let run_current = |conn: &Connection, current: i64| -> Result<Vec<RelatedCollectionPage>> {
        let historical = current != snapshot_tx;
        let has_pos_index = if historical && direction == "incoming" {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_pos')",
                [],
                |r| r.get::<_, bool>(0),
            )?
        } else {
            false
        };
        let mut pages = BTreeMap::new();
        let mut timings = ParentTimings::default();
        let mut parent_latencies = Vec::with_capacity(parent_iris.len());
        for parent in parent_iris {
            let started = std::time::Instant::now();
            let cursor = after_cursors.iter().find(|c| c.parent_iri == *parent);
            let page = if historical {
                get_related_collection_page_historical_indexed(
                    conn,
                    parent,
                    relation_predicate,
                    direction,
                    related_class_iri,
                    order_by_predicate,
                    order_direction,
                    cursor,
                    fields,
                    limit_per_parent,
                    snapshot_tx,
                    has_pos_index,
                    &mut timings,
                )?
            } else {
                get_related_collection_page_current_indexed(
                    conn,
                    parent,
                    relation_predicate,
                    direction,
                    related_class_iri,
                    order_by_predicate,
                    order_direction,
                    cursor,
                    fields,
                    limit_per_parent,
                    &mut timings,
                )?
            };
            pages.insert(parent.clone(), page);
            parent_latencies.push(started.elapsed().as_micros());
        }
        if timings.count_and_top_us + timings.projection_us >= 100_000
            || timings.derived_parents >= 6
        {
            parent_latencies.sort_unstable();
            let p50 = parent_latencies[(parent_latencies.len() * 50).div_ceil(100) - 1];
            let p95 = parent_latencies[(parent_latencies.len() * 95).div_ceil(100) - 1];
            let max = parent_latencies[parent_latencies.len() - 1];
            crate::diagnostics::log_backend("info", &format!("[EAVTO] related_collection_per_parent request_id={projection_id} snapshot_path={} count_and_top_us={} projection_us={} parents={} derived_parents={} parent_p50_us={p50} parent_p95_us={p95} parent_max_us={max}", if historical {"historical"} else {"current"}, timings.count_and_top_us, timings.projection_us, parent_iris.len(), timings.derived_parents));
        }
        Ok(pages.into_values().collect())
    };
    let candidate = if conn.is_autocommit() {
        let mut operation_error: Option<Box<dyn std::error::Error>> = None;
        let result = crate::eavto::snapshot::with_read_snapshot(conn, |conn, current| {
            match run_current(conn, current) {
                Ok(value) => Ok(value),
                Err(error) => {
                    operation_error = Some(error);
                    Err("operation_failed".into())
                }
            }
        });
        match result {
            Ok(value) => value,
            Err(error) if error == "operation_failed" => {
                return Err(operation_error.expect("operation failure recorded"))
            }
            Err(error) => return Err(invalid_input(error)),
        }
    } else {
        run_current(conn, super::current_snapshot_tx(conn)?)?
    };
    Ok(candidate)
}

/// Returns a bounded set of related entities for a bounded parent page. One SQL query
/// ranks candidates independently per parent, applies `limit_per_parent`, and projects
/// scalar fields at the same immutable snapshot.
pub fn get_related_projection_page(
    conn: &Connection,
    parent_iris: &[String],
    relation_predicate: &str,
    direction: &str,
    related_class_iri: &str,
    order_by_predicate: &str,
    order_direction: &str,
    fields: &[RelatedProjectionField],
    limit_per_parent: usize,
    snapshot_tx: i64,
) -> Result<Vec<RelatedProjectionRow>> {
    if parent_iris.is_empty() || parent_iris.len() > MAX_RELATED_PROJECTION_PARENTS {
        return Err(invalid_input(format!(
            "parent page must contain 1..={MAX_RELATED_PROJECTION_PARENTS} entities"
        )));
    }
    if !matches!(direction, "incoming" | "outgoing") {
        return Err(invalid_input("direction must be 'incoming' or 'outgoing'"));
    }
    if !matches!(order_direction, "asc" | "desc") {
        return Err(invalid_input("order_direction must be 'asc' or 'desc'"));
    }
    if relation_predicate.is_empty()
        || related_class_iri.is_empty()
        || order_by_predicate.is_empty()
        || snapshot_tx < 0
    {
        return Err(invalid_input(
            "relation, class, ordering, and snapshot are required",
        ));
    }
    if fields.is_empty() || fields.len() > MAX_RELATED_PROJECTION_FIELDS {
        return Err(invalid_input(format!(
            "projection must contain 1..={MAX_RELATED_PROJECTION_FIELDS} fields"
        )));
    }
    if limit_per_parent == 0 || limit_per_parent > MAX_RELATED_PROJECTION_PER_PARENT {
        return Err(invalid_input(format!(
            "limit_per_parent must be 1..={MAX_RELATED_PROJECTION_PER_PARENT}"
        )));
    }
    let mut seen = std::collections::HashSet::new();
    if fields.iter().any(|field| {
        field.key.trim().is_empty()
            || field.predicate.trim().is_empty()
            || !seen.insert(field.key.as_str())
    }) {
        return Err(invalid_input(
            "projection fields must have unique non-empty keys and predicates",
        ));
    }

    let parent_values = (0..parent_iris.len())
        .map(|index| format!("(?{})", index + 1))
        .collect::<Vec<_>>()
        .join(", ");
    let relation_param = parent_iris.len() + 1;
    let class_param = relation_param + 1;
    let order_param = class_param + 1;
    let snapshot_param = order_param + 1;
    let per_parent_param = snapshot_param + 1;
    let mut field_param = per_parent_param + 1;

    let (related_expression, parent_expression) = if direction == "incoming" {
        ("t.subject", "t.object")
    } else {
        ("t.object", "t.subject")
    };
    let relation_parent_join = if direction == "incoming" {
        "t.object = parents.parent_iri"
    } else {
        "t.subject = parents.parent_iri"
    };
    let order_sql = if order_direction == "asc" {
        "ASC"
    } else {
        "DESC"
    };
    let projections = fields
        .iter()
        .map(|field| {
            let parameter = field_param;
            field_param += 1;
            format!(
                "(SELECT COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                   FROM triples p
                  WHERE p.subject = ranked.related_iri
                    AND p.predicate = ?{parameter}
                    AND p.object_type = 'literal'
                    AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                 WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                   AND p2.tx <= ?{snapshot_param})
                    AND p.retracted = 0
                  ORDER BY COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                  LIMIT 1) AS field_{},
                 (SELECT p.object_datatype
                    FROM triples p
                   WHERE p.subject = ranked.related_iri
                     AND p.predicate = ?{parameter}
                     AND p.object_type = 'literal'
                     AND p.tx = (SELECT MAX(p2.tx) FROM triples p2
                                  WHERE p2.subject = p.subject AND p2.predicate = p.predicate
                                    AND p2.tx <= ?{snapshot_param})
                     AND p.retracted = 0
                   ORDER BY COALESCE(p.object_value, CAST(p.object_integer AS TEXT), CAST(p.object_number AS TEXT))
                   LIMIT 1) AS field_{}_datatype",
                fields.iter().position(|candidate| candidate.key == field.key).unwrap()
                , fields.iter().position(|candidate| candidate.key == field.key).unwrap()
            )
        })
        .collect::<Vec<_>>()
        .join(",\n                ");

    let sql = format!(
        "WITH parents(parent_iri) AS (VALUES {parent_values}),
         latest_relation AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM parents JOIN triples t ON {relation_parent_join}
             WHERE t.predicate = ?{relation_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), relation_values AS (
            SELECT {related_expression} AS related_iri, {parent_expression} AS parent_iri
              FROM latest_relation lr JOIN triples t
                ON t.subject = lr.subject AND t.predicate = ?{relation_param} AND t.tx = lr.group_tx
             WHERE t.retracted = 0 AND t.object_type = 'iri'
         ), related_entities AS (
            SELECT DISTINCT related_iri FROM relation_values
         ), latest_type AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = 'rdf:type' AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), typed AS (
            SELECT t.subject AS related_iri FROM latest_type ty JOIN triples t
              ON t.subject = ty.subject AND t.predicate = 'rdf:type' AND t.tx = ty.group_tx
             WHERE t.object = ?{class_param} AND t.object_type = 'iri' AND t.retracted = 0
         ), latest_order AS (
            SELECT t.subject, MAX(t.tx) AS group_tx
              FROM related_entities e JOIN triples t ON t.subject = e.related_iri
             WHERE t.predicate = ?{order_param} AND t.tx <= ?{snapshot_param}
             GROUP BY t.subject
         ), order_values AS (
            SELECT t.subject AS related_iri,
                   MIN(COALESCE(t.object_value, CAST(t.object_integer AS TEXT), CAST(t.object_number AS TEXT), t.object)) AS order_value
              FROM latest_order lo JOIN triples t
                ON t.subject = lo.subject AND t.predicate = ?{order_param} AND t.tx = lo.group_tx
             WHERE t.retracted = 0
             GROUP BY t.subject
         ), candidates AS (
            SELECT parents.parent_iri, relation_values.related_iri, order_values.order_value
              FROM parents JOIN relation_values ON relation_values.parent_iri = parents.parent_iri
              JOIN typed ON typed.related_iri = relation_values.related_iri
              JOIN order_values ON order_values.related_iri = relation_values.related_iri
         ), ranked AS (
            SELECT parent_iri, related_iri, order_value,
                   ROW_NUMBER() OVER (PARTITION BY parent_iri ORDER BY order_value {order_sql}, related_iri ASC) AS rank
              FROM candidates
         ), limited AS (
            SELECT parent_iri, related_iri FROM ranked WHERE rank <= ?{per_parent_param}
         )
         SELECT ranked.parent_iri, ranked.related_iri, {projections}
           FROM limited AS ranked
          ORDER BY ranked.parent_iri ASC, ranked.related_iri ASC"
    );

    let mut params = parent_iris
        .iter()
        .cloned()
        .map(SqlValue::Text)
        .collect::<Vec<_>>();
    params.extend([
        SqlValue::Text(relation_predicate.to_string()),
        SqlValue::Text(related_class_iri.to_string()),
        SqlValue::Text(order_by_predicate.to_string()),
        SqlValue::Integer(snapshot_tx),
        SqlValue::Integer(limit_per_parent as i64),
    ]);
    params.extend(
        fields
            .iter()
            .map(|field| SqlValue::Text(field.predicate.clone())),
    );

    let mut stmt = conn.prepare(&sql)?;
    let rows = stmt
        .query_map(params_from_iter(params), |row| {
            let mut projected_fields = BTreeMap::new();
            for (index, field) in fields.iter().enumerate() {
                let value: Option<String> = row.get(index * 2 + 2)?;
                let datatype: Option<String> = row.get(index * 2 + 3)?;
                if let Some(value) = value {
                    projected_fields.insert(
                        field.key.clone(),
                        RelatedProjectionValue { value, datatype },
                    );
                }
            }
            Ok(RelatedProjectionRow {
                parent_iri: row.get(0)?,
                related_entity_iri: row.get(1)?,
                fields: projected_fields,
            })
        })?
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(rows)
}

fn invalid_input(message: impl Into<String>) -> Box<dyn std::error::Error> {
    Box::new(std::io::Error::new(
        std::io::ErrorKind::InvalidInput,
        message.into(),
    ))
}
