use rusqlite::{params_from_iter, types::Value, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const MAX_TYPE_BATCH_SUBJECTS: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TypeBatchResult {
    pub matches: bool,
    pub has_malformed_type: bool,
}

/// Caller holds a read transaction throughout the lookup and consumption.
pub fn match_types_batch_as_of(
    conn: &Connection,
    type_predicate: &str,
    accepted_types: &[String],
    subjects: &[String],
    snapshot_tx: i64,
) -> Result<Vec<TypeBatchResult>> {
    if conn.is_autocommit()
        || type_predicate.trim().is_empty()
        || accepted_types.is_empty()
        || accepted_types.len() > 256
        || accepted_types.iter().any(|v| v.trim().is_empty())
        || subjects.len() > MAX_TYPE_BATCH_SUBJECTS
        || subjects.iter().any(|v| v.trim().is_empty())
        || snapshot_tx < 0
    {
        return Err("invalid batch type arguments".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    if snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    if subjects.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec![
        Value::Text(type_predicate.into()),
        Value::Integer(snapshot_tx),
    ];
    let mut types = Vec::new();
    for value in accepted_types {
        let n = args.len() + 1;
        args.push(Value::Text(value.clone()));
        types.push(format!("?{n}"));
    }
    let mut tuples = Vec::new();
    for (pos, subject) in subjects.iter().enumerate() {
        let n = args.len() + 1;
        args.push(Value::Text(subject.clone()));
        tuples.push(format!("({pos},?{n})"));
    }
    let index = if snapshot_tx == now {
        "idx_cur_spo"
    } else {
        "idx_spr"
    };
    let active = if snapshot_tx == now {
        "t.is_current=1 AND t.retracted=0 AND ?2>=0"
    } else {
        "t.retracted=0 AND t.tx<=?2 AND t.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=t.subject AND x.predicate=t.predicate AND x.tx<=?2)"
    };
    let sql=format!("WITH input(pos,subject) AS (VALUES {}) SELECT i.pos,EXISTS(SELECT 1 FROM triples t INDEXED BY {index} WHERE t.subject=i.subject AND t.predicate=?1 AND t.object_type='iri' AND t.object IN ({}) AND {active}),EXISTS(SELECT 1 FROM triples t INDEXED BY {index} WHERE t.subject=i.subject AND t.predicate=?1 AND (t.object_type!='iri' OR t.object IS NULL OR TRIM(t.object)='') AND {active}) FROM input i ORDER BY i.pos",tuples.join(","),types.join(","));
    #[cfg(test)]
    if subjects.len() == 50 {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|p| p.contains(index)));
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params_from_iter(args))?;
    let mut out = Vec::with_capacity(subjects.len());
    while let Some(row) = rows.next()? {
        out.push(TypeBatchResult {
            matches: row.get(1)?,
            has_malformed_type: row.get(2)?,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};
    fn iri(s: &str, p: &str, o: &str) -> Triple {
        Triple::new(s, p, Object::Iri(o.into()))
    }
    #[test]
    fn subclasses_third_type_malformed_retractions_and_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("type.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        let subjects = vec![
            "t:many".into(),
            "t:bad".into(),
            "t:missing".into(),
            "t:many".into(),
            "t:unknown".into(),
        ];
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert!(crate::owl::match_instances_batch_as_of(&c, "t:Root", &subjects, tx).is_err());
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("t:Root", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdfs:subClassOf", "t:Root"),
                iri("t:Root", "rdfs:subClassOf", "t:Sub"),
                iri("t:many", "rdf:type", "t:Other1"),
                iri("t:many", "rdf:type", "t:Other2"),
                iri("t:many", "rdf:type", "t:Sub"),
                iri("t:unknown", "rdf:type", "t:Other1"),
                iri("t:bad", "rdf:type", "t:Sub"),
                Triple::new(
                    "t:bad",
                    "rdf:type",
                    Object::Literal {
                        value: "bad".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
            ],
            "test",
        )
        .unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let before = crate::owl::match_instances_batch_as_of(&c, "t:Root", &subjects, old).unwrap();
        assert!(before[0].matches && !before[0].has_malformed_type);
        assert!(before[1].matches && before[1].has_malformed_type);
        assert!(!before[2].matches);
        assert_eq!(before[0], before[3]);
        assert!(!before[4].matches && !before[4].has_malformed_type);
        let writer = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            store::retract_triples(&mut w, &[iri("t:Sub", "rdfs:subClassOf", "t:Root")], "test")
                .unwrap();
        });
        writer.join().unwrap();
        assert_eq!(
            crate::owl::match_instances_batch_as_of(&c, "t:Root", &subjects, old).unwrap(),
            before
        );
        c.execute_batch("ROLLBACK").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let after = crate::owl::match_instances_batch_as_of(&c, "t:Root", &subjects, now).unwrap();
        assert!(!after[0].matches);
        assert_eq!(
            crate::owl::match_instances_batch_as_of(&c, "t:Root", &subjects, old).unwrap(),
            before
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn fifty_subjects_limits_and_indexes() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("scale.sqlite")).unwrap();
        let facts = (0..50)
            .map(|n| iri(&format!("t:s{n}"), "rdf:type", "t:Class"))
            .collect::<Vec<_>>();
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let subjects = (0..50).map(|n| format!("t:s{n}")).collect::<Vec<_>>();
        assert!(
            match_types_batch_as_of(&c, "rdf:type", &["t:Class".into()], &subjects, tx).is_err()
        );
        c.execute_batch("BEGIN").unwrap();
        let start = std::time::Instant::now();
        let r =
            match_types_batch_as_of(&c, "rdf:type", &["t:Class".into()], &subjects, tx).unwrap();
        eprintln!("TYPE_BATCH_50 elapsed_us={}", start.elapsed().as_micros());
        assert_eq!(r.len(), 50);
        assert!(r.iter().all(|r| r.matches && !r.has_malformed_type));
        assert!(match_types_batch_as_of(
            &c,
            "rdf:type",
            &["t:Class".into()],
            &vec!["t:s".into(); 51],
            tx
        )
        .is_err());
        assert!(match_types_batch_as_of(
            &c,
            "rdf:type",
            &vec!["t:Class".into(); 257],
            &subjects,
            tx
        )
        .is_err());
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(&mut c, &[iri("t:new", "rdf:type", "t:Class")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(
            match_types_batch_as_of(&c, "rdf:type", &["t:Class".into()], &subjects, tx).unwrap(),
            r
        );
        c.execute_batch("ROLLBACK; DROP INDEX idx_cur_spo; BEGIN")
            .unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        assert!(
            match_types_batch_as_of(&c, "rdf:type", &["t:Class".into()], &subjects, now).is_err()
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
}
