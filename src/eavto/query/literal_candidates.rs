use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const MAX_LITERAL_CANDIDATE_KEYS: usize = 500;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteralCandidates {
    pub value: String,
    pub subjects: Vec<String>,
    pub has_more: bool,
    pub has_incompatible_datatype: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiteralSubjectPage {
    pub subjects: Vec<String>,
    pub has_more: bool,
    pub has_incompatible_datatype: bool,
}

/// Enumerates the complete matching subject set in deterministic subject order.
/// The caller must hold the same read transaction while traversing all pages.
pub fn literal_subjects_page_as_of(
    conn: &Connection,
    predicate: &str,
    datatype: &str,
    value: &str,
    snapshot_tx: i64,
    cursor: Option<&str>,
    limit: usize,
) -> Result<LiteralSubjectPage> {
    if conn.is_autocommit()
        || predicate.trim().is_empty()
        || datatype.trim().is_empty()
        || snapshot_tx < 0
        || limit == 0
        || limit > MAX_LITERAL_CANDIDATE_KEYS
    {
        return Err(
            "invalid paginated literal lookup arguments or missing read transaction".into(),
        );
    }
    let now = super::current_snapshot_tx(conn)?;
    if snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    let current = snapshot_tx == now;
    let active = if current {
        "t.is_current = 1 AND t.retracted = 0"
    } else {
        "t.retracted = 0 AND t.tx <= ?4 AND t.tx = (SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject = t.subject AND x.predicate = t.predicate AND x.tx <= ?4)"
    };
    let index = if current { "idx_cur_pos" } else { "idx_pos" };
    let matches = format!("SELECT DISTINCT t.subject FROM triples t INDEXED BY {index} WHERE t.predicate=?1 AND t.object_type='literal' AND COALESCE(t.object_value,t.object)=?2 AND t.object_datatype=?3 AND {active} AND (?5 IS NULL OR t.subject>?5) AND ?4>=0 ORDER BY t.subject LIMIT ?6");
    let mut stmt = conn.prepare(&matches)?;
    let mut subjects: Vec<String> = stmt
        .query_map(
            rusqlite::params![
                predicate,
                value,
                datatype,
                snapshot_tx,
                cursor,
                (limit + 1) as i64
            ],
            |row| row.get(0),
        )?
        .collect::<rusqlite::Result<_>>()?;
    let has_more = subjects.len() > limit;
    if has_more {
        subjects.truncate(limit);
    }
    let conflict = format!("SELECT EXISTS(SELECT 1 FROM triples t INDEXED BY {index} WHERE t.predicate=?1 AND t.object_type='literal' AND COALESCE(t.object_value,t.object,CAST(t.object_integer AS TEXT),CAST(t.object_number AS TEXT),CASE t.object_boolean WHEN 1 THEN 'true' WHEN 0 THEN 'false' END)=?2 AND t.object_datatype IS NOT ?3 AND {active} AND ?4>=0 LIMIT 1)");
    let has_incompatible_datatype = conn.query_row(
        &conflict,
        rusqlite::params![predicate, value, datatype, snapshot_tx],
        |row| row.get(0),
    )?;
    Ok(LiteralSubjectPage {
        subjects,
        has_more,
        has_incompatible_datatype,
    })
}

fn incompatible_sql(current: bool) -> &'static str {
    if current {
        "SELECT EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_pos WHERE t.predicate=?1 AND t.object IS NULL AND t.object_type='literal' AND t.object_value=?2 AND t.object_datatype IS NOT ?3 AND t.is_current=1 AND t.retracted=0 LIMIT 1)"
    } else {
        "SELECT EXISTS(SELECT 1 FROM triples t INDEXED BY idx_pos WHERE t.predicate=?1 AND t.object IS NULL AND t.object_type='literal' AND t.object_value=?2 AND t.object_datatype IS NOT ?3 AND t.retracted=0 AND t.tx<=?4 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?4) LIMIT 1)"
    }
}

fn sql(current: bool) -> &'static str {
    if current {
        "SELECT DISTINCT t.subject FROM triples t INDEXED BY idx_cur_pos WHERE t.predicate=?1 AND t.object IS NULL AND t.object_type='literal' AND t.object_value=?2 AND t.object_datatype=?3 AND t.is_current=1 AND t.retracted=0 LIMIT 3"
    } else {
        "SELECT DISTINCT t.subject FROM triples t INDEXED BY idx_pos WHERE t.predicate=?1 AND t.object IS NULL AND t.object_type='literal' AND t.object_value=?2 AND t.object_datatype=?3 AND t.retracted=0 AND t.tx<=?4 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?4) LIMIT 3"
    }
}

/// Bounded exact literal lookup at a fixed snapshot; the caller must hold the
/// transaction while consuming results and validating candidate properties.
/// Input order and duplicates are preserved; candidate order is unspecified.
pub fn literal_candidates_as_of(
    conn: &Connection,
    predicate: &str,
    datatype: &str,
    values: &[String],
    snapshot_tx: i64,
) -> Result<Vec<LiteralCandidates>> {
    if conn.is_autocommit() {
        return Err("literal lookup requires an open transaction".into());
    }
    if predicate.trim().is_empty()
        || datatype.trim().is_empty()
        || values.len() > MAX_LITERAL_CANDIDATE_KEYS
        || snapshot_tx < 0
    {
        return Err("invalid literal candidate lookup arguments".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    if snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    let current = snapshot_tx == now;
    let mut stmt = conn.prepare(sql(current))?;
    let mut incompatible = conn.prepare(incompatible_sql(current))?;
    let mut results = Vec::with_capacity(values.len());
    for value in values {
        let mut subjects: Vec<String> = if current {
            stmt.query_map(rusqlite::params![predicate, value, datatype], |row| {
                row.get(0)
            })?
            .collect::<rusqlite::Result<_>>()?
        } else {
            stmt.query_map(
                rusqlite::params![predicate, value, datatype, snapshot_tx],
                |row| row.get(0),
            )?
            .collect::<rusqlite::Result<_>>()?
        };
        let has_more = subjects.len() > 2;
        if has_more {
            subjects.pop();
        }
        let has_incompatible_datatype: bool = if current {
            incompatible.query_row(rusqlite::params![predicate, value, datatype], |row| {
                row.get(0)
            })?
        } else {
            incompatible.query_row(
                rusqlite::params![predicate, value, datatype, snapshot_tx],
                |row| row.get(0),
            )?
        };
        results.push(LiteralCandidates {
            value: value.clone(),
            subjects,
            has_more,
            has_incompatible_datatype,
        });
    }
    Ok(results)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    fn literal(v: &str) -> Object {
        Object::Literal {
            value: v.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        }
    }
    fn add(c: &mut Connection, s: &str, v: &str) {
        store::assert_triples(c, &[Triple::new(s, "t:key", literal(v))], "test").unwrap();
    }
    fn setup() -> Connection {
        let c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        c
    }
    #[test]
    fn handles_duplicates_ambiguity_retraction_and_snapshots() {
        let mut c = setup();
        add(&mut c, "t:a", "key");
        add(&mut c, "t:b", "key");
        add(&mut c, "t:c", "key");
        let old = super::super::current_snapshot_tx(&c).unwrap();
        store::retract_triples(
            &mut c,
            &[Triple::new("t:c", "t:key", literal("key"))],
            "test",
        )
        .unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        let keys = vec!["key".into(), "missing".into(), "key".into()];
        assert!(literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, now).is_err());
        c.execute_batch("BEGIN").unwrap();
        let current = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, now).unwrap();
        assert_eq!(current[0].subjects.len(), 2);
        assert!(!current[0].has_more);
        assert_eq!(current[0], current[2]);
        assert!(current[1].subjects.is_empty());
        let previous = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, old).unwrap();
        assert_eq!(previous[0].subjects.len(), 2);
        assert!(previous[0].has_more);
        assert!(
            literal_candidates_as_of(&c, "t:key", "xsd:integer", &keys, now).unwrap()[0]
                .subjects
                .is_empty()
        );
        assert!(
            literal_candidates_as_of(&c, "t:key", "xsd:string", &vec!["x".into(); 501], now)
                .is_err()
        );
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn flags_incompatible_datatype_across_retraction_and_snapshot() {
        let mut c = setup();
        add(&mut c, "t:a", "key");
        let old = super::super::current_snapshot_tx(&c).unwrap();
        let legacy = Triple::new(
            "t:b",
            "t:key",
            Object::Literal {
                value: "key".into(),
                datatype: Some("t:LegacyString".into()),
                language: None,
            },
        );
        store::assert_triples(&mut c, &[legacy.clone()], "test").unwrap();
        let conflicted = super::super::current_snapshot_tx(&c).unwrap();
        store::retract_triples(&mut c, &[legacy], "test").unwrap();
        let current = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let keys = vec!["key".into()];
        assert!(
            !literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, old).unwrap()[0]
                .has_incompatible_datatype
        );
        assert!(
            literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, conflicted).unwrap()[0]
                .has_incompatible_datatype
        );
        assert!(
            !literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, current).unwrap()[0]
                .has_incompatible_datatype
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn sql_uses_matching_indexes() {
        let c = setup();
        for current in [true, false] {
            let plan_sql = format!("EXPLAIN QUERY PLAN {}", sql(current));
            let mut stmt = c.prepare(&plan_sql).unwrap();
            let values = if current {
                vec![
                    rusqlite::types::Value::Text("t:key".into()),
                    rusqlite::types::Value::Text("key".into()),
                    rusqlite::types::Value::Text("xsd:string".into()),
                ]
            } else {
                vec![
                    rusqlite::types::Value::Text("t:key".into()),
                    rusqlite::types::Value::Text("key".into()),
                    rusqlite::types::Value::Text("xsd:string".into()),
                    rusqlite::types::Value::Integer(1),
                ]
            };
            let plan: Vec<String> = stmt
                .query_map(rusqlite::params_from_iter(values), |r| r.get(3))
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert!(
                plan.iter().any(
                    |s| s.contains(if current { "idx_cur_pos" } else { "idx_pos" })
                        && s.contains("object_value=?")
                ),
                "{plan:?}"
            );
        }
    }
    #[test]
    fn missing_required_index_returns_explicit_error() {
        let mut c = setup();
        add(&mut c, "t:a", "key");
        let old = super::super::current_snapshot_tx(&c).unwrap();
        add(&mut c, "t:b", "another");
        let now = super::super::current_snapshot_tx(&c).unwrap();
        let keys = vec!["key".to_string()];
        c.execute_batch("DROP INDEX idx_cur_pos; BEGIN").unwrap();
        let error = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, now)
            .unwrap_err()
            .to_string();
        assert!(error.contains("idx_cur_pos"), "{error}");
        c.execute_batch("ROLLBACK").unwrap();
        c.execute_batch("DROP INDEX idx_pos; BEGIN").unwrap();
        let error = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, old)
            .unwrap_err()
            .to_string();
        assert!(error.contains("idx_pos"), "{error}");
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn fixed_wal_snapshot_survives_concurrent_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lookup.sqlite");
        let mut writer = crate::eavto::initialize_db(&path).unwrap();
        add(&mut writer, "t:a", "key");
        let reader = Connection::open(path).unwrap();
        let keys = vec!["key".into()];
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            let before = literal_candidates_as_of(conn, "t:key", "xsd:string", &keys, tx)
                .map_err(|e| e.to_string())?;
            add(&mut writer, "t:b", "key");
            let after = literal_candidates_as_of(conn, "t:key", "xsd:string", &keys, tx)
                .map_err(|e| e.to_string())?;
            assert_eq!(before, after);
            assert_eq!(after[0].subjects.len(), 1);
            Ok(())
        })
        .unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            assert_eq!(
                literal_candidates_as_of(conn, "t:key", "xsd:string", &keys, tx).unwrap()[0]
                    .subjects
                    .len(),
                2
            );
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn synthetic_batch_benchmark() {
        let mut c = setup();
        let mut triples = Vec::new();
        for i in 0..20_000 {
            triples.push(Triple::new(
                format!("t:unrelated-{i}"),
                "t:key",
                literal(&format!("unused-{i}")),
            ));
        }
        for i in 0..100 {
            triples.push(Triple::new(
                format!("t:match-{i}"),
                "t:key",
                literal(&format!("key-{i}")),
            ));
        }
        for i in 0..500 {
            triples.push(Triple::new(
                format!("t:ambiguous-{i}"),
                "t:key",
                literal("key-0"),
            ));
        }
        store::assert_triples(&mut c, &triples, "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let keys: Vec<String> = (0..100).map(|i| format!("key-{i}")).collect();
        let start = std::time::Instant::now();
        let result = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, tx).unwrap();
        eprintln!("100 keys / 20,600 facts: {:?}", start.elapsed());
        assert_eq!(result.len(), 100);
        assert!(result[0].has_more);
        assert_eq!(result[0].subjects.len(), 2);
        assert!(result[1..]
            .iter()
            .all(|r| r.subjects.len() == 1 && !r.has_more));
        c.execute_batch("ROLLBACK").unwrap();
        add(&mut c, "t:new-after-snapshot", "key-1");
        c.execute_batch("BEGIN").unwrap();
        let historical_start = std::time::Instant::now();
        let historical = literal_candidates_as_of(&c, "t:key", "xsd:string", &keys, tx).unwrap();
        eprintln!(
            "historical 100 keys / 20,601 facts: {:?}",
            historical_start.elapsed()
        );
        assert_eq!(historical[1].subjects.len(), 1);
        c.execute_batch("ROLLBACK").unwrap();
    }
}
