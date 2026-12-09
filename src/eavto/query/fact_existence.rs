use rusqlite::{params_from_iter, types::Value, Connection};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

fn sql_for(count: usize) -> String {
    let predicates = (0..count)
        .map(|i| format!("?{}", i + 4))
        .collect::<Vec<_>>()
        .join(",");
    format!("WITH current_snapshot AS MATERIALIZED (SELECT COALESCE(MAX(tx),0) AS tx FROM triples)
    SELECT CASE WHEN (SELECT tx FROM current_snapshot)=?3 THEN
      EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_pos WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND t.is_current=1 AND t.retracted=0 LIMIT 1)
      OR EXISTS(SELECT 1 FROM triples t INDEXED BY idx_cur_pos WHERE t.predicate IN ({predicates}) AND t.is_current=1 AND t.retracted=0 LIMIT 1)
    ELSE
      EXISTS(SELECT 1 FROM triples t INDEXED BY idx_pos WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3) LIMIT 1)
      OR EXISTS(SELECT 1 FROM triples t INDEXED BY idx_pos WHERE t.predicate IN ({predicates}) AND t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3) LIMIT 1)
    END")
}

/// Tests for any active instance of a class or any active fact with one of
/// the supplied predicates at a fixed snapshot. No subject list is returned.
/// The caller supplies the full set of domain predicates; there is no implicit
/// session, relation, or terminal-state filter.
pub fn any_class_or_predicate_fact_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    snapshot_tx: i64,
) -> Result<bool> {
    if type_predicate.trim().is_empty()
        || class_iri.trim().is_empty()
        || predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || snapshot_tx < 0
        || snapshot_tx > super::current_snapshot_tx(conn)?
    {
        return Err("invalid fact existence arguments".into());
    }
    let mut values = vec![
        Value::Text(type_predicate.into()),
        Value::Text(class_iri.into()),
        Value::Integer(snapshot_tx),
    ];
    values.extend(predicates.iter().cloned().map(Value::Text));
    Ok(
        conn.query_row(&sql_for(predicates.len()), params_from_iter(values), |r| {
            r.get(0)
        })?,
    )
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BoundedFactSubjects {
    pub subjects: Vec<String>,
    pub has_more: bool,
    /// Exact only when the result was not truncated.
    pub total: Option<usize>,
}

fn bounded_sql(count: usize, current: bool) -> String {
    let predicate_params = (0..count)
        .map(|i| format!("?{}", i + 4))
        .collect::<Vec<_>>()
        .join(",");
    let limit_param = count + 4;
    let (index, active) = if current {
        (
            "idx_cur_pos",
            "t.is_current=1 AND t.retracted=0 AND ?3 IS NOT NULL",
        )
    } else {
        ("idx_pos", "t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3)")
    };
    format!("SELECT DISTINCT subject FROM (
        SELECT t.subject FROM triples t INDEXED BY {index} WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND {active}
        UNION ALL SELECT t.subject FROM triples t INDEXED BY {index} WHERE t.predicate IN ({predicate_params}) AND {active}
      ) LIMIT ?{limit_param}")
}

/// Bounded union of active class instances and subjects having any selected
/// predicate. Requires an open transaction to validate the same snapshot.
pub fn bounded_class_or_predicate_subjects_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    snapshot_tx: i64,
    limit: usize,
) -> Result<BoundedFactSubjects> {
    if conn.is_autocommit() {
        return Err("bounded fact lookup requires a transaction".into());
    }
    if type_predicate.trim().is_empty()
        || class_iri.trim().is_empty()
        || predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || snapshot_tx < 0
        || limit == 0
        || limit > 33
    {
        return Err("invalid bounded fact lookup arguments".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    if snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    let sql = bounded_sql(predicates.len(), snapshot_tx == now);
    let mut values = vec![
        Value::Text(type_predicate.into()),
        Value::Text(class_iri.into()),
        Value::Integer(snapshot_tx),
    ];
    values.extend(predicates.iter().cloned().map(Value::Text));
    values.push(Value::Integer((limit + 1) as i64));
    let mut stmt = conn.prepare(&sql)?;
    let mut subjects = stmt
        .query_map(params_from_iter(values), |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<String>>>()?;
    let has_more = subjects.len() > limit;
    if has_more {
        subjects.pop();
    }
    let total = if has_more { None } else { Some(subjects.len()) };
    Ok(BoundedFactSubjects {
        subjects,
        has_more,
        total,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    fn fact(s: &str, p: &str, v: &str) -> Triple {
        Triple::new(s, p, Object::Iri(v.into()))
    }
    fn exists(c: &Connection, tx: i64) -> bool {
        any_class_or_predicate_fact_as_of(
            c,
            "rdf:type",
            "t:Class",
            &["t:state".into(), "t:relation".into()],
            tx,
        )
        .unwrap()
    }

    #[test]
    fn bounded_union_includes_orphans_deduplicates_and_signals_overflow() {
        let mut c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        let mut facts = Vec::new();
        for i in 0..33 {
            let subject = format!("t:{i:03}");
            facts.push(fact(&subject, "t:state", "t:pending"));
            if i < 32 {
                facts.push(fact(&subject, "rdf:type", "t:Class"));
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let snapshot = super::super::current_snapshot_tx(&c).unwrap();
        let predicates = vec!["t:state".into()];
        assert!(bounded_class_or_predicate_subjects_as_of(
            &c,
            "rdf:type",
            "t:Class",
            &predicates,
            snapshot,
            32
        )
        .is_err());
        c.execute_batch("BEGIN").unwrap();
        let result = bounded_class_or_predicate_subjects_as_of(
            &c,
            "rdf:type",
            "t:Class",
            &predicates,
            snapshot,
            32,
        )
        .unwrap();
        assert_eq!(result.subjects.len(), 32);
        assert!(result.has_more);
        assert_eq!(result.total, None);
        let all = bounded_class_or_predicate_subjects_as_of(
            &c,
            "rdf:type",
            "t:Class",
            &predicates,
            snapshot,
            33,
        )
        .unwrap();
        assert_eq!(all.total, Some(33));
        assert!(!all.has_more);
        assert!(all.subjects.contains(&"t:032".to_string()));
        c.execute_batch("ROLLBACK").unwrap();
        store::retract_triples(&mut c, &[fact("t:032", "t:state", "t:pending")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        assert_eq!(
            bounded_class_or_predicate_subjects_as_of(
                &c,
                "rdf:type",
                "t:Class",
                &predicates,
                now,
                32
            )
            .unwrap()
            .total,
            Some(32)
        );
        assert_eq!(
            bounded_class_or_predicate_subjects_as_of(
                &c,
                "rdf:type",
                "t:Class",
                &predicates,
                snapshot,
                33
            )
            .unwrap()
            .total,
            Some(33)
        );
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn bounded_query_plans_use_indexes() {
        let c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        for current in [true, false] {
            let sql = format!("EXPLAIN QUERY PLAN {}", bounded_sql(1, current));
            let mut stmt = c.prepare(&sql).unwrap();
            let plan: Vec<String> = stmt
                .query_map(
                    rusqlite::params!["rdf:type", "t:Class", 1, "t:state", 33],
                    |r| r.get(3),
                )
                .unwrap()
                .map(|r| r.unwrap())
                .collect();
            assert!(
                plan.iter().any(
                    |s| s.contains(if current { "idx_cur_pos" } else { "idx_pos" })
                        && s.contains("predicate=?")
                ),
                "{plan:?}"
            );
        }
    }

    #[test]
    fn bounded_snapshot_is_stable_during_wal_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bounded.sqlite");
        let mut writer = crate::eavto::initialize_db(&path).unwrap();
        store::assert_triples(&mut writer, &[fact("t:a", "t:state", "t:pending")], "test").unwrap();
        let reader = Connection::open(path).unwrap();
        let predicates = vec!["t:state".into()];
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            let before = bounded_class_or_predicate_subjects_as_of(
                conn,
                "rdf:type",
                "t:Class",
                &predicates,
                tx,
                32,
            )
            .map_err(|e| e.to_string())?;
            store::assert_triples(&mut writer, &[fact("t:b", "t:state", "t:pending")], "test")
                .unwrap();
            let after = bounded_class_or_predicate_subjects_as_of(
                conn,
                "rdf:type",
                "t:Class",
                &predicates,
                tx,
                32,
            )
            .map_err(|e| e.to_string())?;
            assert_eq!(before, after);
            assert_eq!(after.total, Some(1));
            Ok(())
        })
        .unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            assert_eq!(
                bounded_class_or_predicate_subjects_as_of(
                    conn,
                    "rdf:type",
                    "t:Class",
                    &predicates,
                    tx,
                    32
                )
                .unwrap()
                .total,
                Some(2)
            );
            Ok(())
        })
        .unwrap();
    }
    #[test]
    fn detects_orphan_multivalues_and_retractions_at_snapshot() {
        let mut c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        let a = fact("t:orphan", "t:state", "t:a");
        let b = fact("t:orphan", "t:state", "t:b");
        store::assert_triples(&mut c, &[a.clone(), b.clone()], "test").unwrap();
        let snapshot = super::super::current_snapshot_tx(&c).unwrap();
        store::retract_triples(&mut c, &[a], "test").unwrap();
        assert!(exists(&c, super::super::current_snapshot_tx(&c).unwrap()));
        store::retract_triples(&mut c, &[b], "test").unwrap();
        assert!(!exists(&c, super::super::current_snapshot_tx(&c).unwrap()));
        assert!(exists(&c, snapshot));
    }
    #[test]
    fn fixed_snapshot_survives_concurrent_write() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("facts.sqlite");
        let mut writer = crate::eavto::initialize_db(&path).unwrap();
        let reader = Connection::open(path).unwrap();
        crate::eavto::snapshot::with_read_snapshot(&reader, |conn, tx| {
            assert!(!exists(conn, tx));
            store::assert_triples(&mut writer, &[fact("t:new", "t:state", "t:active")], "test")
                .unwrap();
            assert!(!exists(conn, tx));
            Ok(())
        })
        .unwrap();
        assert!(exists(
            &reader,
            super::super::current_snapshot_tx(&reader).unwrap()
        ));
    }
    #[test]
    fn plans_use_predicate_and_subject_indexes() {
        let c = setup_test_db();
        c.execute_batch("CREATE INDEX idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0; CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)").unwrap();
        let sql = format!("EXPLAIN QUERY PLAN {}", sql_for(1));
        let mut statement = c.prepare(&sql).unwrap();
        let plan: Vec<String> = statement
            .query_map(
                rusqlite::params!["rdf:type", "t:Class", 0, "t:state"],
                |row| row.get(3),
            )
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_cur_pos") && s.contains("predicate=?")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_pos") && s.contains("predicate=?")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_spr") && s.contains("subject=?")),
            "{plan:?}"
        );
    }
}
