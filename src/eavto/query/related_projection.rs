use rusqlite::{params_from_iter, types::Value as SqlValue, Connection};
use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};

static NEXT_PROJECTION_ID: AtomicU64 = AtomicU64::new(1);

#[cfg(test)]
thread_local! { pub(super) static FORCE_GENERIC_PROJECTION: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

#[cfg(test)]
thread_local! { static TEST_ROUTE_LOG: std::cell::RefCell<Vec<String>> = const { std::cell::RefCell::new(Vec::new()) }; }
#[cfg(test)]
thread_local! { static TEST_ROUTE_EMIT: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

fn route_diagnostics_requested(value: Option<&std::ffi::OsStr>) -> bool {
    value == Some(std::ffi::OsStr::new("1"))
}

#[cfg(not(test))]
// Read once per process. Enable with FOUNDATION_QUERY_ROUTE_DIAGNOSTICS=1
// before startup; changing or removing it takes effect on the next process start.
fn route_diagnostics_enabled() -> bool {
    static ENABLED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
    *ENABLED.get_or_init(|| route_diagnostics_requested(std::env::var_os("FOUNDATION_QUERY_ROUTE_DIAGNOSTICS").as_deref()))
}

#[cfg(test)]
fn route_diagnostics_enabled() -> bool { TEST_ROUTE_EMIT.with(|flag| flag.get()) }

#[cfg(test)]
mod profile_privacy_tests {
    use super::*;

    #[test]
    fn historical_snapshot_reports_fallback_without_identifiers() {
        use crate::eavto::{store, Object, Triple};
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../../assets/schema.sql")).unwrap();
        let iri = |s: &str, p: &str, o: &str| Triple::new(s, p, Object::Iri(o.into()));
        let label = |s: &str, p: &str, value: &str| Triple::new(s, p, Object::Literal { value: value.into(), datatype: Some("xsd:string".into()), language: None });
        store::assert_triples(&mut conn, &[
            iri("test:secret_child", "rdf:type", "test:SecretClass"),
            iri("test:secret_child", "test:secret_relation", "test:secret_parent"),
            label("test:secret_child", "test:secret_order", "2026"),
            label("test:secret_child", "test:secret_field", "old"),
        ], "fixture").unwrap();
        let historical = super::super::current_snapshot_tx(&conn).unwrap();
        store::assert_triples(&mut conn, &[label("test:secret_child", "test:secret_field", "new")], "fixture").unwrap();
        conn.execute_batch("BEGIN").unwrap();
        TEST_ROUTE_LOG.with(|logs| logs.borrow_mut().clear());
        TEST_ROUTE_EMIT.with(|flag| flag.set(true));
        let fields = [RelatedProjectionField { key: "field".into(), predicate: "test:secret_field".into() }];
        let rows = get_current_incoming_top_one(&conn, "incoming", "desc", &["test:secret_parent".into()], "test:secret_relation", "test:SecretClass", "test:secret_order", &fields, historical).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].related_entity_iri, "test:secret_child");
        assert_eq!(rows[0].fields["field"].value, "old");
        TEST_ROUTE_LOG.with(|logs| {
            let logs = logs.borrow();
            assert_eq!(logs.len(), 1);
            assert!(logs[0].contains("route=fallback reason=snapshot_mismatch"));
            assert!(!logs[0].contains("test:"));
            assert!(!logs[0].contains("old"));
            assert!(!logs[0].contains("new"));
        });
        conn.execute_batch("ROLLBACK").unwrap();
        TEST_ROUTE_EMIT.with(|flag| flag.set(false));
    }

    #[test]
    fn route_instrumentation_ab_same_snapshot() {
        assert!(!route_diagnostics_enabled());
        assert!(!route_diagnostics_requested(None));
        assert!(!route_diagnostics_requested(Some(std::ffi::OsStr::new("0"))));
        assert!(!route_diagnostics_requested(Some(std::ffi::OsStr::new("true"))));
        assert!(route_diagnostics_requested(Some(std::ffi::OsStr::new("1"))));
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../../assets/schema.sql")).unwrap();
        let parents: Vec<String> = (0..20).map(|i| format!("test:parent{i}")).collect();
        let fields = [RelatedProjectionField { key: "value".into(), predicate: "test:value".into() }];
        conn.execute_batch("BEGIN").unwrap();
        let mut reference = None;
        for round in 0..3 {
            for enabled in [false, true] {
                TEST_ROUTE_EMIT.with(|flag| flag.set(enabled));
                TEST_ROUTE_LOG.with(|log| log.borrow_mut().clear());
                let start = std::time::Instant::now();
                for _ in 0..50 {
                    let result = get_current_incoming_top_one(&conn, "incoming", "desc", &parents, "test:relation", "test:Class", "test:order", &fields, 0).unwrap();
                    if let Some(previous) = &reference { assert_eq!(previous, &result); } else { reference = Some(result); }
                }
                eprintln!("route_ab round={round} emit={enabled} calls=50 elapsed_us={}", start.elapsed().as_micros());
                TEST_ROUTE_LOG.with(|log| assert_eq!(log.borrow().len(), if enabled { 50 } else { 0 }));
            }
        }
        TEST_ROUTE_EMIT.with(|flag| flag.set(false));
        conn.execute_batch("ROLLBACK").unwrap();
    }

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

#[cfg(test)]
#[test]
fn historical_fast_path_preserves_pages_counts_and_retractions() {
    use crate::eavto::{store, Object, Triple};
    let dir = tempfile::tempdir().unwrap();
    let mut conn = crate::eavto::initialize_db(&dir.path().join("related.sqlite")).unwrap();
    let iri = |s: &str, p: &str, o: &str| Triple::new(s, p, Object::Iri(o.into()));
    let lit = |s: &str, p: &str, o: &str| {
        Triple::new(
            s,
            p,
            Object::Literal {
                value: o.into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        )
    };
    let a = vec![
        iri("t:a", "t:parent", "t:p"),
        iri("t:a", "rdf:type", "t:Message"),
        lit("t:a", "t:date", "2026-01-01"),
        lit("t:a", "t:body", "old"),
    ];
    let b = vec![
        iri("t:b", "t:parent", "t:p"),
        iri("t:b", "rdf:type", "t:Message"),
        lit("t:b", "t:date", "2026-01-01"),
        lit("t:b", "t:body", "second"),
    ];
    let c = vec![
        iri("t:c", "t:parent", "t:q"),
        iri("t:c", "rdf:type", "t:Message"),
        lit("t:c", "t:date", "2026-02-01"),
        lit("t:c", "t:body", "third"),
    ];
    store::assert_triples(
        &mut conn,
        &[a.clone(), b.clone(), c.clone()].concat(),
        "test",
    )
    .unwrap();
    let snapshot = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
    store::assert_triples(&mut conn, &[lit("t:unrelated", "t:other", "new")], "test").unwrap();
    let parents = vec!["t:p".to_owned(), "t:q".to_owned()];
    let fields = vec![RelatedCollectionField {
        key: "body".into(),
        predicate: "t:body".into(),
        kind: RelatedCollectionFieldKind::Literal,
    }];
    let fast = get_related_collection_pages(
        &conn,
        &parents,
        "t:parent",
        "incoming",
        "t:Message",
        "t:date",
        "desc",
        &[],
        &fields,
        1,
        snapshot,
    )
    .unwrap();
    for (index, parent) in parents.iter().enumerate() {
        let reference = get_related_collection_page_historical_indexed(
            &conn,
            parent,
            "t:parent",
            "incoming",
            "t:Message",
            "t:date",
            "desc",
            None,
            &fields,
            1,
            snapshot,
            true,
            &mut ParentTimings::default(),
        )
        .unwrap();
        assert_eq!(fast[index], reference);
    }
    assert_eq!(fast[0].total_count, 2);
    assert!(fast[0].has_more);
    assert_eq!(fast[0].items[0].related_entity_iri, "t:a");
    let cursor = fast[0].next_cursor.clone().unwrap();
    let second = get_related_collection_pages(
        &conn,
        &parents,
        "t:parent",
        "incoming",
        "t:Message",
        "t:date",
        "desc",
        &[cursor],
        &fields,
        1,
        snapshot,
    )
    .unwrap();
    assert_eq!(second[0].items[0].related_entity_iri, "t:b");
    // A field update, relation retraction, order update and type retraction
    // after the snapshot must not change the old view.
    store::assert_triples(
        &mut conn,
        &[
            lit("t:a", "t:body", "new"),
            lit("t:b", "t:date", "2027-01-01"),
        ],
        "test",
    )
    .unwrap();
    store::retract_triples(
        &mut conn,
        &[
            iri("t:c", "t:parent", "t:q"),
            iri("t:b", "rdf:type", "t:Message"),
        ],
        "test",
    )
    .unwrap();
    let old = get_related_collection_pages(
        &conn,
        &parents,
        "t:parent",
        "incoming",
        "t:Message",
        "t:date",
        "desc",
        &[],
        &fields,
        1,
        snapshot,
    )
    .unwrap();
    assert_eq!(old, fast);
    let current = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
    let unchanged = unchanged_incoming_parents(
        &conn, &parents, "t:parent", "t:date", &fields, snapshot, current,
    )
    .unwrap();
    assert!(unchanged.is_empty());
}

#[cfg(test)]
#[test]
fn historical_fast_path_invalidates_each_relevant_child_change() {
    use crate::eavto::{store, Object, Triple};

    let iri = |s: &str, p: &str, o: &str| Triple::new(s, p, Object::Iri(o.into()));
    let lit = |s: &str, p: &str, o: &str| {
        Triple::new(s, p, Object::Literal {
            value: o.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        })
    };
    // Each case is isolated so relation/type changes in another case cannot
    // accidentally invalidate the parent and conceal a missed field change.
    for change in ["type", "sort", "field"] {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = crate::eavto::initialize_db(&dir.path().join("related.sqlite")).unwrap();
        store::assert_triples(
            &mut conn,
            &[
                iri("t:child", "t:parent", "t:owner"),
                iri("t:child", "rdf:type", "t:Message"),
                lit("t:child", "t:date", "2026-01-01"),
                lit("t:child", "t:body", "before"),
                iri("t:other", "t:parent", "t:other-owner"),
                iri("t:other", "rdf:type", "t:Message"),
                lit("t:other", "t:date", "2026-01-01"),
            ],
            "test",
        ).unwrap();
        let snapshot = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
        match change {
            "type" => { store::retract_triples(&mut conn, &[iri("t:child", "rdf:type", "t:Message")], "test").unwrap(); }
            "sort" => { store::assert_triples(&mut conn, &[lit("t:child", "t:date", "2027-01-01")], "test").unwrap(); }
            "field" => { store::assert_triples(&mut conn, &[lit("t:child", "t:body", "after")], "test").unwrap(); }
            _ => unreachable!(),
        }
        let current = crate::eavto::query::current_snapshot_tx(&conn).unwrap();
        let parents = vec!["t:owner".to_owned(), "t:other-owner".to_owned()];
        let fields = vec![RelatedCollectionField {
            key: "body".into(),
            predicate: "t:body".into(),
            kind: RelatedCollectionFieldKind::Literal,
        }];
        let stable = unchanged_incoming_parents(
            &conn, &parents, "t:parent", "t:date", &fields, snapshot, current,
        ).unwrap();
        assert!(!stable.contains("t:owner"), "{change} must invalidate the affected parent");
        assert!(stable.contains("t:other-owner"), "{change} must not invalidate an unrelated parent");
        let pages = get_related_collection_pages(
            &conn, &parents, "t:parent", "incoming", "t:Message", "t:date",
            "desc", &[], &fields, 10, snapshot,
        ).unwrap();
        let owner = pages.iter().find(|page| page.parent_iri == "t:owner").unwrap();
        assert_eq!(owner.total_count, 1, "{change}");
        assert_eq!(owner.items[0].sort_value, "2026-01-01", "{change}");
        assert_eq!(owner.items[0].fields.get("body"), Some(&RelatedCollectionValue::Literal {
            value: "before".into(), datatype: Some("xsd:string".into()),
        }), "{change}");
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

/// Identify parents whose incoming relationship, type, sort key, or projected
/// fields changed after a historical snapshot. This is deliberately bounded:
/// on a large delta the historical query remains the source of truth.
fn unchanged_incoming_parents(
    conn: &Connection,
    parents: &[String],
    relation: &str,
    order: &str,
    fields: &[RelatedCollectionField],
    snapshot: i64,
    current: i64,
) -> rusqlite::Result<std::collections::HashSet<String>> {
    const MAX_DELTA_ROWS: usize = 5_000;
    let has_tx_index = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_tx')",
        [],
        |row| row.get::<_, bool>(0),
    )?;
    if !has_tx_index {
        return Ok(Default::default());
    }
    let all = parents
        .iter()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    let mut relevant = std::collections::HashSet::from([relation, "rdf:type", order]);
    relevant.extend(fields.iter().map(|field| field.predicate.as_str()));
    let mut stmt = conn.prepare_cached(
        "SELECT subject, predicate FROM triples INDEXED BY idx_tx WHERE tx > ?1 AND tx <= ?2 LIMIT ?3"
    )?;
    let mut rows = stmt.query(rusqlite::params![
        snapshot,
        current,
        (MAX_DELTA_ROWS + 1) as i64
    ])?;
    let mut changed = std::collections::HashSet::new();
    let mut count = 0;
    while let Some(row) = rows.next()? {
        count += 1;
        if count > MAX_DELTA_ROWS {
            return Ok(Default::default());
        }
        let subject: String = row.get(0)?;
        let predicate: String = row.get(1)?;
        if relevant.contains(predicate.as_str()) {
            changed.insert(subject);
        }
    }
    drop(rows);
    let mut unchanged = all;
    let mut relation_stmt = conn.prepare_cached(
        "SELECT object FROM triples INDEXED BY idx_spr
         WHERE subject=?1 AND predicate=?2 AND object_type='iri' AND retracted=0
           AND tx=(SELECT MAX(tx) FROM triples INDEXED BY idx_spr WHERE subject=?1 AND predicate=?2 AND tx<=?3)"
    )?;
    for subject in changed {
        // Checking both views catches removals, moves and replacements. A
        // retraction of one value may write only the remaining values.
        for tx in [snapshot, current] {
            let matches = relation_stmt
                .query_map(rusqlite::params![subject, relation, tx], |row| {
                    row.get::<_, String>(0)
                })?;
            for parent in matches {
                unchanged.remove(&parent?);
            }
        }
        if unchanged.is_empty() {
            break;
        }
    }
    Ok(unchanged)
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
    has_ops_index: bool,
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
            let base = if direction == "incoming" && has_ops_index {
                // Both indexes are covering for these intersections: idx_ops
                // yields IRI subject/object, while the partial current indexes
                // establish that the exact rowid is still asserted. An IRI
                // always has object_value NULL by the EAVTO row constraint.
                format!("SELECT rel.subject AS related,(SELECT MIN({lexical}) FROM triples ord INDEXED BY idx_cur_spo WHERE ord.subject=rel.subject AND ord.predicate=?3 AND ord.is_current=1 AND ord.retracted=0) AS sort FROM triples rel INDEXED BY idx_ops CROSS JOIN triples typ INDEXED BY idx_ops ON typ.object=?2 AND typ.predicate='rdf:type' AND typ.subject=rel.subject AND typ.object_type='iri' AND typ.rowid IN (SELECT t.rowid FROM triples t INDEXED BY idx_cur_spo WHERE t.subject=rel.subject AND t.predicate='rdf:type' AND t.is_current=1 AND t.retracted=0) WHERE rel.predicate=?1 AND rel.object=?4 AND rel.object_type='iri' AND rel.rowid IN (SELECT r.rowid FROM triples r INDEXED BY idx_cur_pos WHERE r.predicate=?1 AND r.object=?4 AND r.object_value IS NULL AND r.is_current=1 AND r.retracted=0)")
            } else {
                format!("SELECT {related} AS related, (SELECT MIN({lexical}) FROM triples ord INDEXED BY idx_cur_spo WHERE ord.subject={related} AND ord.predicate=?3 AND ord.is_current=1 AND ord.retracted=0) AS sort FROM triples rel INDEXED BY {index} CROSS JOIN triples typ INDEXED BY idx_cur_spo ON typ.subject={related} AND typ.predicate='rdf:type' AND typ.object=?2 AND typ.object_type='iri' AND typ.is_current=1 AND typ.retracted=0 WHERE rel.predicate=?1 AND {parent_filter}=?4 AND rel.object_type='iri' AND rel.is_current=1 AND rel.retracted=0")
            };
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
        // A pinned Hub snapshot is often only a few writes behind the current
        // view. Reuse current indexes per parent only after proving that none
        // of its relevant subjects changed between the two views.
        let delta_started = std::time::Instant::now();
        let unchanged = if historical && snapshot_tx < current && direction == "incoming" {
            unchanged_incoming_parents(
                conn,
                parent_iris,
                relation_predicate,
                order_by_predicate,
                fields,
                snapshot_tx,
                current,
            )?
        } else {
            Default::default()
        };
        let delta_guard_us = delta_started.elapsed().as_micros();
        let has_pos_index = if historical && direction == "incoming" {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_pos')",
                [],
                |r| r.get::<_, bool>(0),
            )?
        } else {
            false
        };
        let has_ops_index = if direction == "incoming" {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='idx_ops')",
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
            let page = if historical && !unchanged.contains(parent) {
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
                    has_ops_index,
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
            crate::diagnostics::log_backend("info", &format!("[EAVTO] related_collection_per_parent request_id={projection_id} snapshot_path={} count_and_top_us={} projection_us={} parents={} derived_parents={} stable_parents={} delta_guard_us={delta_guard_us} parent_p50_us={p50} parent_p95_us={p95} parent_max_us={max}", if historical {"historical"} else {"current"}, timings.count_and_top_us, timings.projection_us, parent_iris.len(), timings.derived_parents, unchanged.len()));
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

/// Select one incoming relation per parent, ordered descending with subject as ascending tie-breaker.
/// Unlike the legacy projection API, relation replacement is resolved globally.
pub fn get_current_incoming_top_one(
    conn: &Connection,
    direction: &str,
    order_direction: &str,
    parents: &[String],
    relation: &str,
    class: &str,
    ordering: &str,
    fields: &[RelatedProjectionField],
    snapshot: i64,
) -> Result<Vec<RelatedProjectionRow>> {
    if direction != "incoming" || order_direction != "desc" {
        return Err(invalid_input("only incoming relations ordered desc are supported"));
    }
    if parents.is_empty()
        || parents.len() > MAX_RELATED_PROJECTION_PARENTS
        || relation.is_empty()
        || class.is_empty()
        || ordering.is_empty()
        || snapshot < 0
        || fields.is_empty()
        || fields.len() > MAX_RELATED_PROJECTION_FIELDS
    {
        return Err(invalid_input("invalid incoming top-one query"));
    }
    let mut keys = std::collections::HashSet::new();
    if fields
        .iter()
        .any(|f| f.key.trim().is_empty() || f.predicate.trim().is_empty() || !keys.insert(&f.key))
    {
        return Err(invalid_input("invalid projection fields"));
    }
    let run = |conn: &Connection, current: i64| -> Result<Vec<RelatedProjectionRow>> {
        use rusqlite::OptionalExtension;
        let mut results = Vec::new();
        let mut unique = std::collections::BTreeSet::new();
        let diagnostics_enabled = route_diagnostics_enabled();
        let started = diagnostics_enabled.then(std::time::Instant::now);
        let mut selection_us = 0u128;
        let mut hydration_us = 0u128;
        let (generation, reason) = if current == snapshot { crate::eavto::current_relationships::ordered_first_generation(conn,relation,class,ordering)? } else { (None, "snapshot_mismatch") };
        for parent in parents {
            if !unique.insert(parent) {
                continue;
            }
            let selection_started = diagnostics_enabled.then(std::time::Instant::now);
            let index = if let Some(generation) = generation {
                Some(crate::eavto::current_relationships::ordered_first(conn,generation,parent,relation,class,ordering)?)
            } else { None };
            let subject: Option<String> = match index {
                Some(value) => value,
                None => conn.query_row("SELECT r.subject FROM triples r WHERE r.predicate=?1 AND r.object=?2 AND r.object_type='iri' AND r.retracted=0 AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=r.predicate AND x.tx<=?5) AND EXISTS(SELECT 1 FROM triples t WHERE t.subject=r.subject AND t.predicate='rdf:type' AND t.object=?3 AND t.object_type='iri' AND t.retracted=0 AND t.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?5)) AND EXISTS(SELECT 1 FROM triples o WHERE o.subject=r.subject AND o.predicate=?4 AND o.retracted=0 AND o.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=o.subject AND x.predicate=o.predicate AND x.tx<=?5)) ORDER BY (SELECT MIN(COALESCE(o.object_value,CAST(o.object_integer AS TEXT),CAST(o.object_number AS TEXT),o.object)) FROM triples o WHERE o.subject=r.subject AND o.predicate=?4 AND o.retracted=0 AND o.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=o.subject AND x.predicate=o.predicate AND x.tx<=?5)) DESC,r.subject ASC LIMIT 1", rusqlite::params![relation,parent,class,ordering,snapshot], |r|r.get(0)).optional()?,
            };
            if let Some(start) = selection_started { selection_us += start.elapsed().as_micros(); }
            let hydration_started = diagnostics_enabled.then(std::time::Instant::now);
            if let Some(subject) = subject {
                let mut values = BTreeMap::new();
                for field in fields {
                    let value: Option<(Option<String>,Option<String>)> = conn.query_row("SELECT (SELECT COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) FROM triples p WHERE p.subject=?1 AND p.predicate=?2 AND p.object_type='literal' AND p.retracted=0 AND p.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=p.subject AND x.predicate=p.predicate AND x.tx<=?3) ORDER BY COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) LIMIT 1),(SELECT p.object_datatype FROM triples p WHERE p.subject=?1 AND p.predicate=?2 AND p.object_type='literal' AND p.retracted=0 AND p.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=p.subject AND x.predicate=p.predicate AND x.tx<=?3) ORDER BY COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) LIMIT 1)",rusqlite::params![subject,field.predicate,snapshot],|r|Ok((r.get(0)?,r.get(1)?))).optional()?;
                    if let Some((Some(value), datatype)) = value {
                        values.insert(
                            field.key.clone(),
                            RelatedProjectionValue { value, datatype },
                        );
                    }
                }
                results.push(RelatedProjectionRow {
                    parent_iri: parent.clone(),
                    related_entity_iri: subject,
                    fields: values,
                });
            }
            if let Some(start) = hydration_started { hydration_us += start.elapsed().as_micros(); }
        }
        results.sort_by(|a, b| a.parent_iri.cmp(&b.parent_iri));
        if let Some(started) = started {
        let message = format!("[EAVTO] incoming_top_one route={} reason={} parents={} elapsed_us={} selection_us={} hydration_us={}", if generation.is_some() { "index" } else { "fallback" }, reason, unique.len(), started.elapsed().as_micros(), selection_us, hydration_us);
        #[cfg(not(test))]
        crate::diagnostics::log_backend("info", &message);
        #[cfg(test)]
        TEST_ROUTE_LOG.with(|log| log.borrow_mut().push(message));
        }
        Ok(results)
    };
    if conn.is_autocommit() {
        let mut error = None;
        let result = crate::eavto::snapshot::with_read_snapshot(conn, |conn, current| {
            match run(conn, current) {
                Ok(v) => Ok(v),
                Err(e) => {
                    error = Some(e);
                    Err("top_one_failed".into())
                }
            }
        });
        match result {
            Ok(v) => Ok(v),
            Err(e) if e == "top_one_failed" => Err(error.unwrap()),
            Err(e) => Err(invalid_input(e)),
        }
    } else {
        run(conn, super::current_snapshot_tx(conn)?)
    }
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

    #[cfg(test)]
    let force_generic = FORCE_GENERIC_PROJECTION.with(|v| v.get());
    #[cfg(not(test))]
    let force_generic = false;
    if !force_generic
        && direction == "outgoing"
        && limit_per_parent == 1
        && !conn.is_autocommit()
        && parent_iris
            .iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            == parent_iris.len()
    {
        return get_outgoing_top_one(
            conn,
            parent_iris,
            relation_predicate,
            related_class_iri,
            order_by_predicate,
            order_direction,
            fields,
            snapshot_tx,
        );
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

fn get_outgoing_top_one(
    conn: &Connection,
    parents: &[String],
    relation: &str,
    class: &str,
    order: &str,
    direction: &str,
    fields: &[RelatedProjectionField],
    snapshot: i64,
) -> Result<Vec<RelatedProjectionRow>> {
    use rusqlite::OptionalExtension;
    let direction = if direction == "asc" { "ASC" } else { "DESC" };
    let sql = format!("SELECT r.object, (SELECT MIN(COALESCE(o.object_value,CAST(o.object_integer AS TEXT),CAST(o.object_number AS TEXT),o.object)) FROM triples o WHERE o.subject=r.object AND o.predicate=?3 AND o.tx=(SELECT MAX(o2.tx) FROM triples o2 WHERE o2.subject=o.subject AND o2.predicate=o.predicate AND o2.tx<=?4) AND o.retracted=0) AS sort FROM triples r WHERE r.subject=?1 AND r.predicate=?2 AND r.tx=(SELECT MAX(r2.tx) FROM triples r2 WHERE r2.subject=r.subject AND r2.predicate=r.predicate AND r2.tx<=?4) AND r.retracted=0 AND r.object_type='iri' AND EXISTS(SELECT 1 FROM triples typ WHERE typ.subject=r.object AND typ.predicate='rdf:type' AND typ.object=?5 AND typ.object_type='iri' AND typ.retracted=0 AND typ.tx=(SELECT MAX(t2.tx) FROM triples t2 WHERE t2.subject=typ.subject AND t2.predicate=typ.predicate AND t2.tx<=?4)) AND EXISTS(SELECT 1 FROM triples o WHERE o.subject=r.object AND o.predicate=?3 AND o.retracted=0 AND o.tx=(SELECT MAX(o2.tx) FROM triples o2 WHERE o2.subject=o.subject AND o2.predicate=o.predicate AND o2.tx<=?4)) ORDER BY sort {direction},r.object ASC LIMIT 1");
    let mut top = conn.prepare_cached(&sql)?;
    let mut projection = conn.prepare_cached("SELECT (SELECT COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) FROM triples p WHERE p.subject=?1 AND p.predicate=?2 AND p.object_type='literal' AND p.tx=(SELECT MAX(p2.tx) FROM triples p2 WHERE p2.subject=p.subject AND p2.predicate=p.predicate AND p2.tx<=?3) AND p.retracted=0 ORDER BY COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) LIMIT 1), (SELECT p.object_datatype FROM triples p WHERE p.subject=?1 AND p.predicate=?2 AND p.object_type='literal' AND p.tx=(SELECT MAX(p2.tx) FROM triples p2 WHERE p2.subject=p.subject AND p2.predicate=p.predicate AND p2.tx<=?3) AND p.retracted=0 ORDER BY COALESCE(p.object_value,CAST(p.object_integer AS TEXT),CAST(p.object_number AS TEXT)) LIMIT 1)")?;
    let mut result = Vec::new();
    for parent in parents {
        let subject: Option<String> = top
            .query_row(
                rusqlite::params![parent, relation, order, snapshot, class],
                |row| row.get(0),
            )
            .optional()?;
        if let Some(subject) = subject {
            let mut values = BTreeMap::new();
            for field in fields {
                let (value, datatype): (Option<String>, Option<String>) = projection
                    .query_row(rusqlite::params![subject, field.predicate, snapshot], |r| {
                        Ok((r.get(0)?, r.get(1)?))
                    })?;
                if let Some(value) = value {
                    values.insert(
                        field.key.clone(),
                        RelatedProjectionValue { value, datatype },
                    );
                }
            }
            result.push(RelatedProjectionRow {
                parent_iri: parent.clone(),
                related_entity_iri: subject,
                fields: values,
            });
        }
    }
    result.sort_by(|a, b| {
        a.parent_iri
            .cmp(&b.parent_iri)
            .then(a.related_entity_iri.cmp(&b.related_entity_iri))
    });
    Ok(result)
}
