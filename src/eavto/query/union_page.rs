use rusqlite::{params_from_iter, types::Value, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FactSubjectPage {
    pub subjects: Vec<String>,
    pub has_more: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HistoricalLexicalMatches {
    pub matches: Vec<(String, String)>,
    pub has_more: bool,
}

/// A page in subject order, scoped to the caller's read transaction and snapshot.
pub fn class_or_predicate_subjects_page_as_of(
    conn: &Connection,
    type_predicate: &str,
    class_iri: &str,
    predicates: &[String],
    after_subject: Option<&str>,
    limit: usize,
    snapshot_tx: i64,
) -> Result<FactSubjectPage> {
    if conn.is_autocommit()
        || type_predicate.trim().is_empty()
        || class_iri.trim().is_empty()
        || predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || after_subject.is_some_and(|s| s.trim().is_empty())
        || limit == 0
        || limit > 1024
        || snapshot_tx < 0
    {
        return Err("invalid fact page arguments".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    if snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    let current = snapshot_tx == now;
    let index = if current { "idx_cur_pos" } else { "idx_pos" };
    let active = if current {
        "t.is_current=1 AND t.retracted=0 AND ?3>=0"
    } else {
        "t.retracted=0 AND t.tx<=?3 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?3)"
    };
    let ps = (0..predicates.len())
        .map(|n| format!("?{}", n + 6))
        .collect::<Vec<_>>()
        .join(",");
    let sql=format!("SELECT DISTINCT subject FROM (
      SELECT t.subject FROM triples t INDEXED BY {index} WHERE t.predicate=?1 AND t.object=?2 AND t.object_type='iri' AND {active} AND (?4 IS NULL OR t.subject>?4)
      UNION ALL SELECT t.subject FROM triples t INDEXED BY {index} WHERE t.predicate IN ({ps}) AND {active} AND (?4 IS NULL OR t.subject>?4)
      ) ORDER BY subject LIMIT ?5");
    let mut args = vec![
        Value::Text(type_predicate.into()),
        Value::Text(class_iri.into()),
        Value::Integer(snapshot_tx),
        after_subject
            .map(|s| Value::Text(s.into()))
            .unwrap_or(Value::Null),
        Value::Integer((limit + 1) as i64),
    ];
    args.extend(predicates.iter().cloned().map(Value::Text));
    #[cfg(test)]
    {
        let mut e = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let rows = e
            .query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(rows.iter().any(|v| v.contains(index)));
        if limit == 1024 {
            eprintln!(
                "PAGE_PLAN indexed=true temporary_sort={}",
                rows.iter().any(|v| v.contains("TEMP B-TREE"))
            );
        }
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut subjects = stmt
        .query_map(params_from_iter(args), |r| r.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = subjects.len() > limit;
    if has_more {
        subjects.pop();
    }
    Ok(FactSubjectPage { subjects, has_more })
}

/// Any historical occurrence of a lexical value across the supplied predicates.
/// Matching is conservative about the object type and includes retractions.
pub fn any_historical_lexical_value_as_of(
    conn: &Connection,
    predicates: &[String],
    value: &str,
    snapshot_tx: i64,
) -> Result<bool> {
    if conn.is_autocommit()
        || predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || value.is_empty()
        || snapshot_tx < 0
        || snapshot_tx > super::current_snapshot_tx(conn)?
    {
        return Err("invalid historical lexical lookup".into());
    }
    let ps = (0..predicates.len())
        .map(|n| format!("?{}", n + 3))
        .collect::<Vec<_>>()
        .join(",");
    let sql=format!("SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_pos WHERE predicate IN ({ps}) AND tx<=?2 AND (object=?1 OR object_value=?1 OR CAST(object_integer AS TEXT)=?1 OR CAST(object_number AS TEXT)=?1 OR CAST(object_boolean AS TEXT)=?1 OR (object_boolean=1 AND ?1='true') OR (object_boolean=0 AND ?1='false')) LIMIT 1)");
    let mut args = vec![Value::Text(value.into()), Value::Integer(snapshot_tx)];
    args.extend(predicates.iter().cloned().map(Value::Text));
    Ok(conn.query_row(&sql, params_from_iter(args), |r| r.get(0))?)
}

pub fn historical_lexical_matches_as_of(
    conn: &Connection,
    predicates: &[String],
    value: &str,
    snapshot_tx: i64,
) -> Result<HistoricalLexicalMatches> {
    if conn.is_autocommit()
        || predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || value.is_empty()
        || snapshot_tx < 0
        || snapshot_tx > super::current_snapshot_tx(conn)?
    {
        return Err("invalid historical lexical lookup".into());
    }
    let ps = (0..predicates.len())
        .map(|n| format!("?{}", n + 3))
        .collect::<Vec<_>>()
        .join(",");
    let sql=format!("SELECT DISTINCT predicate,subject FROM triples INDEXED BY idx_pos WHERE predicate IN ({ps}) AND tx<=?2 AND (object=?1 OR object_value=?1 OR CAST(object_integer AS TEXT)=?1 OR CAST(object_number AS TEXT)=?1 OR CAST(object_boolean AS TEXT)=?1 OR (object_boolean=1 AND ?1='true') OR (object_boolean=0 AND ?1='false')) ORDER BY predicate,subject LIMIT 3");
    let mut args = vec![Value::Text(value.into()), Value::Integer(snapshot_tx)];
    args.extend(predicates.iter().cloned().map(Value::Text));
    #[cfg(test)]
    {
        let mut e = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let rows = e
            .query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(rows.iter().any(|v| v.contains("idx_pos")));
        eprintln!(
            "HISTORY_PLAN indexed=true temporary_sort={}",
            rows.iter().any(|v| v.contains("TEMP B-TREE"))
        );
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut matches = stmt
        .query_map(params_from_iter(args), |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = matches.len() > 2;
    if has_more {
        matches.pop();
    }
    Ok(HistoricalLexicalMatches { matches, has_more })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};
    use std::time::Instant;
    fn iri(s: &str, p: &str, o: &str) -> Triple {
        Triple::new(s, p, Object::Iri(o.into()))
    }
    fn lit(s: &str, p: &str, v: &str) -> Triple {
        Triple::new(
            s,
            p,
            Object::Literal {
                value: v.into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        )
    }
    #[test]
    fn synthetic_p0_concurrency() {
        use std::sync::{Arc, Barrier};
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("concurrent.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        let facts = (0..1024)
            .map(|n| lit(&format!("urn:item:{n:04}"), "urn:status", "open"))
            .collect::<Vec<_>>();
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let writer = Connection::open(&path).unwrap();
        writer
            .busy_timeout(std::time::Duration::from_secs(5))
            .unwrap();
        let executor = Arc::new(crate::eavto::executor::DbExecutor::new(
            writer,
            path.clone(),
        ));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .unwrap();
        let ps = vec!["urn:status".to_string()];
        for round in 0..3 {
            let now = Instant::now();
            runtime
                .block_on(executor.write_with_priority(0, move |w| {
                    store::assert_triples(
                        w,
                        &[lit(&format!("urn:baseline:{round}"), "urn:other", "v")],
                        "test",
                    )
                    .map_err(|e| e.to_string())?;
                    Ok(String::new())
                }))
                .unwrap();
            let baseline = now.elapsed().as_micros();
            c.execute_batch("BEGIN").unwrap();
            let tx = super::super::current_snapshot_tx(&c).unwrap();
            let gate = Arc::new(Barrier::new(2));
            let gate2 = gate.clone();
            let e = executor.clone();
            let handle = runtime.handle().clone();
            let t = std::thread::spawn(move || {
                gate2.wait();
                handle.block_on(async move {
                    let started = Instant::now();
                    e.write_with_priority(0, move |w| {
                        store::assert_triples(
                            w,
                            &[lit(&format!("urn:parallel:{round}"), "urn:other", "v")],
                            "test",
                        )
                        .map_err(|e| e.to_string())?;
                        Ok(String::new())
                    })
                    .await
                    .unwrap();
                    started.elapsed().as_micros()
                })
            });
            gate.wait();
            let started = Instant::now();
            let page = class_or_predicate_subjects_page_as_of(
                &c,
                "rdf:type",
                "urn:Request",
                &ps,
                None,
                1024,
                tx,
            )
            .unwrap();
            let read = started.elapsed().as_micros();
            let p0 = t.join().unwrap();
            assert_eq!(page.subjects.len(), 1024);
            c.execute_batch("ROLLBACK").unwrap();
            eprintln!(
                "PAGE_P0 round={round} baseline_us={baseline} concurrent_us={p0} page_us={read}"
            );
        }
    }
    #[test]
    fn pages_retractions_history_and_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        let mut facts = Vec::new();
        for n in 0..1024 {
            let s = format!("urn:item:{n:04}");
            facts.push(lit(&s, "urn:status", "open"));
            if n % 2 == 0 {
                facts.push(iri(&s, "rdf:type", "urn:Request"));
            }
        }
        facts.extend([
            iri("urn:orphan", "urn:status", "urn:value"),
            lit("urn:old", "urn:idA", "collision"),
            iri("urn:wrong", "urn:idB", "collision"),
            lit("urn:extra", "urn:idB", "overflow"),
            lit("urn:extra2", "urn:idA", "overflow"),
            iri("urn:extra3", "urn:idB", "overflow"),
            Triple::new("urn:number", "urn:idA", Object::Integer(42)),
            Triple::new("urn:boolean", "urn:idB", Object::Boolean(true)),
        ]);
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        let ps = vec!["urn:status".into()];
        let ids = vec!["urn:idA".into(), "urn:idB".into()];
        assert!(class_or_predicate_subjects_page_as_of(
            &c,
            "rdf:type",
            "urn:Request",
            &ps,
            None,
            31,
            old
        )
        .is_err());
        c.execute_batch("BEGIN").unwrap();
        let start = Instant::now();
        let mut after = None;
        let mut all = Vec::new();
        loop {
            let page = class_or_predicate_subjects_page_as_of(
                &c,
                "rdf:type",
                "urn:Request",
                &ps,
                after.as_deref(),
                31,
                old,
            )
            .unwrap();
            all.extend(page.subjects.iter().cloned());
            if !page.has_more {
                break;
            }
            after = page.subjects.last().cloned();
        }
        eprintln!(
            "PAGE_SYNTH subjects={} elapsed_ms={}",
            all.len(),
            start.elapsed().as_millis()
        );
        assert_eq!(all.len(), 1025);
        assert!(all.windows(2).all(|w| w[0] < w[1]));
        assert!(all.contains(&"urn:orphan".to_string()));
        assert!(any_historical_lexical_value_as_of(&c, &ids, "collision", old).unwrap());
        let matches = historical_lexical_matches_as_of(&c, &ids, "collision", old).unwrap();
        assert_eq!(matches.matches.len(), 2);
        assert!(!matches.has_more);
        let matches = historical_lexical_matches_as_of(&c, &ids, "overflow", old).unwrap();
        assert_eq!(matches.matches.len(), 2);
        assert!(matches.has_more);
        assert!(any_historical_lexical_value_as_of(&c, &ids, "42", old).unwrap());
        assert!(any_historical_lexical_value_as_of(&c, &ids, "true", old).unwrap());
        assert!(historical_lexical_matches_as_of(&c, &ids, "42", old)
            .unwrap()
            .matches
            .iter()
            .any(|v| v.1 == "urn:number"));
        assert!(historical_lexical_matches_as_of(&c, &ids, "true", old)
            .unwrap()
            .matches
            .iter()
            .any(|v| v.1 == "urn:boolean"));
        let writer = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(3)).unwrap();
            store::retract_triples(
                &mut w,
                &[
                    lit("urn:item:0001", "urn:status", "open"),
                    lit("urn:old", "urn:idA", "collision"),
                ],
                "test",
            )
            .unwrap();
            store::assert_triples(&mut w, &[lit("urn:new", "urn:idA", "future")], "test").unwrap();
        });
        writer.join().unwrap();
        assert!(!any_historical_lexical_value_as_of(&c, &ids, "future", old).unwrap());
        assert!(any_historical_lexical_value_as_of(&c, &ids, "collision", old).unwrap());
        c.execute_batch("ROLLBACK; BEGIN").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        assert!(any_historical_lexical_value_as_of(&c, &ids, "collision", now).unwrap());
        assert!(any_historical_lexical_value_as_of(&c, &ids, "future", now).unwrap());
        let all_now = class_or_predicate_subjects_page_as_of(
            &c,
            "rdf:type",
            "urn:Request",
            &ps,
            None,
            1024,
            now,
        )
        .unwrap();
        assert_eq!(all_now.subjects.len(), 1024);
        assert!(!all_now.has_more);
        let historical = class_or_predicate_subjects_page_as_of(
            &c,
            "rdf:type",
            "urn:Request",
            &ps,
            None,
            1024,
            old,
        )
        .unwrap();
        assert_eq!(historical.subjects.len(), 1024);
        assert!(historical.has_more);
        c.execute_batch("ROLLBACK; DROP INDEX idx_pos; BEGIN")
            .unwrap();
        assert!(historical_lexical_matches_as_of(&c, &ids, "collision", old).is_err());
        c.execute_batch("ROLLBACK; DROP INDEX idx_cur_pos; BEGIN")
            .unwrap();
        assert!(class_or_predicate_subjects_page_as_of(
            &c,
            "rdf:type",
            "urn:Request",
            &ps,
            None,
            10,
            now
        )
        .is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
}
