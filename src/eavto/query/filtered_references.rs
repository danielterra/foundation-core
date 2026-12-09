use rusqlite::{params_from_iter, types::Value, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const MAX_FILTERED_REFERENCE_TARGETS: usize = 50;

pub struct FilteredReferenceQuery<'a> {
    pub targets: &'a [String],
    pub target_predicate: &'a str,
    pub candidate_predicate: &'a str,
    pub filter_predicate: &'a str,
    pub filter_value: &'a str,
    pub excluded_value: &'a str,
    pub type_predicate: &'a str,
    pub accepted_item_types: &'a [String],
    pub snapshot_tx: i64,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FilteredReferenceResult {
    pub candidates: Vec<String>,
    pub has_more: bool,
    pub has_inconclusive_items: bool,
}

/// One transaction must span this lookup and subsequent candidate validation.
pub fn filtered_reference_candidates_as_of(
    conn: &Connection,
    q: &FilteredReferenceQuery<'_>,
) -> Result<Vec<FilteredReferenceResult>> {
    if conn.is_autocommit()
        || q.targets.len() > MAX_FILTERED_REFERENCE_TARGETS
        || q.targets.iter().any(|v| v.trim().is_empty())
        || q.filter_value.trim().is_empty()
        || q.excluded_value.trim().is_empty()
        || q.filter_value == q.excluded_value
        || q.snapshot_tx < 0
        || q.accepted_item_types.is_empty()
        || q.accepted_item_types.len() > 256
        || q.accepted_item_types.iter().any(|v| v.trim().is_empty())
    {
        return Err("invalid filtered reference arguments".into());
    }
    let predicates = [
        q.target_predicate,
        q.candidate_predicate,
        q.filter_predicate,
        q.type_predicate,
    ];
    if predicates.iter().any(|p| p.trim().is_empty())
        || predicates
            .into_iter()
            .collect::<std::collections::HashSet<_>>()
            .len()
            != 4
    {
        return Err("filtered predicates must be distinct and nonempty".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    if q.snapshot_tx > now {
        return Err("snapshot is in the future".into());
    }
    if q.targets.is_empty() {
        return Ok(Vec::new());
    }
    let mut args = vec![
        Value::Text(q.target_predicate.into()),
        Value::Text(q.candidate_predicate.into()),
        Value::Text(q.filter_predicate.into()),
        Value::Text(q.type_predicate.into()),
        Value::Text(q.filter_value.into()),
        Value::Text(q.excluded_value.into()),
        Value::Integer(q.snapshot_tx),
    ];
    let mut types = Vec::new();
    for t in q.accepted_item_types {
        let n = args.len() + 1;
        args.push(Value::Text(t.clone()));
        types.push(format!("?{n}"));
    }
    let mut targets = Vec::new();
    for (pos, target) in q.targets.iter().enumerate() {
        let n = args.len() + 1;
        args.push(Value::Text(target.clone()));
        targets.push(format!("({pos},?{n})"));
    }
    let current = q.snapshot_tx == now;
    let relation_index = if current { "idx_cur_pos" } else { "idx_pos" };
    let subject_index = if current { "idx_cur_spo" } else { "idx_spr" };
    let active_a = if current {
        "a.is_current=1 AND a.retracted=0 AND ?7>=0"
    } else {
        "a.retracted=0 AND a.tx<=?7 AND a.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=a.subject AND x.predicate=a.predicate AND x.tx<=?7)"
    };
    let active_f = if current {
        "f.is_current=1 AND f.retracted=0"
    } else {
        "f.retracted=0 AND f.tx<=?7 AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?7)"
    };
    let sql=format!("WITH input(pos,target) AS (VALUES {}), anchors AS (
      SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {relation_index} WHERE a.predicate=?1 AND a.object=i.target AND {active_a}
      UNION SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {relation_index} WHERE a.predicate=?1 AND a.object IS NULL AND a.object_value=i.target AND {active_a}
      UNION SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {relation_index} WHERE a.predicate=?1 AND a.object IS NULL AND a.object_value IS NULL AND COALESCE(CAST(a.object_integer AS TEXT),CAST(a.object_number AS TEXT),CAST(a.object_boolean AS TEXT))=i.target AND {active_a}
    ), state AS (SELECT a.pos,a.subject,
      COUNT(DISTINCT CASE WHEN f.predicate=?1 AND f.object_type='iri' AND TRIM(f.object)!='' THEN f.object END) target_n,
      MAX(CASE WHEN f.predicate=?1 AND (f.object_type!='iri' OR f.object IS NULL OR TRIM(f.object)='') THEN 1 ELSE 0 END) target_bad,
      COUNT(DISTINCT CASE WHEN f.predicate=?3 AND f.object_type='literal' AND f.object_datatype='xsd:string' AND f.object_language IS NULL AND f.object_value IN (?5,?6) THEN f.object_value END) filter_n,
      MAX(CASE WHEN f.predicate=?3 AND (f.object_type!='literal' OR f.object_datatype IS NULL OR f.object_datatype!='xsd:string' OR f.object_language IS NOT NULL OR f.object_value IS NULL OR f.object_value NOT IN (?5,?6)) THEN 1 ELSE 0 END) filter_bad,
      MAX(CASE WHEN f.predicate=?3 THEN f.object_value END) filter_value,
      COUNT(DISTINCT CASE WHEN f.predicate=?2 AND f.object_type='iri' AND TRIM(f.object)!='' THEN f.object END) candidate_n,
      MAX(CASE WHEN f.predicate=?2 AND (f.object_type!='iri' OR f.object IS NULL OR TRIM(f.object)='') THEN 1 ELSE 0 END) candidate_bad,
      MAX(CASE WHEN f.predicate=?2 AND f.object_type='iri' THEN f.object END) candidate,
      MAX(CASE WHEN f.predicate=?4 AND f.object_type='iri' AND f.object IN ({}) THEN 1 ELSE 0 END) valid_type,
      MAX(CASE WHEN f.predicate=?4 AND (f.object_type!='iri' OR f.object IS NULL OR TRIM(f.object)='') THEN 1 ELSE 0 END) type_bad
      FROM anchors a CROSS JOIN triples f INDEXED BY {subject_index} WHERE f.subject=a.subject AND f.predicate IN (?1,?2,?3,?4) AND {active_f} GROUP BY a.pos,a.subject
    ), checked AS (SELECT *,CASE WHEN target_n!=1 OR target_bad!=0 OR valid_type!=1 OR type_bad!=0 OR filter_n!=1 OR filter_bad!=0 OR (filter_value=?5 AND (candidate_n!=1 OR candidate_bad!=0)) THEN 1 ELSE 0 END invalid FROM state), flags AS (SELECT pos,MAX(invalid) invalid FROM checked GROUP BY pos), distinct_candidates AS (SELECT DISTINCT pos,candidate FROM checked WHERE invalid=0 AND filter_value=?5), ranked AS (SELECT pos,candidate,ROW_NUMBER() OVER(PARTITION BY pos ORDER BY candidate) rn FROM distinct_candidates) SELECT i.pos,COALESCE(flags.invalid,0),ranked.candidate,ranked.rn FROM input i LEFT JOIN flags ON flags.pos=i.pos LEFT JOIN ranked ON ranked.pos=i.pos AND ranked.rn<=3 ORDER BY i.pos,ranked.rn",targets.join(","),types.join(","));
    #[cfg(test)]
    if q.targets.len() == 50 {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(params_from_iter(args.iter()), |r| r.get::<_, String>(3))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|p| p.contains(relation_index)));
        assert!(plan.iter().any(|p| p.contains(subject_index)));
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(params_from_iter(args))?;
    let mut out = vec![
        FilteredReferenceResult {
            candidates: Vec::new(),
            has_more: false,
            has_inconclusive_items: false
        };
        q.targets.len()
    ];
    while let Some(row) = rows.next()? {
        let pos = row.get::<_, i64>(0)? as usize;
        out[pos].has_inconclusive_items = row.get(1)?;
        let candidate: Option<String> = row.get(2)?;
        let rank: Option<i64> = row.get(3)?;
        if rank == Some(3) {
            out[pos].has_more = true;
        } else if let Some(candidate) = candidate {
            out[pos].candidates.push(candidate);
        }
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
    fn state(value: &str) -> Object {
        Object::Literal {
            value: value.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        }
    }
    fn q<'a>(targets: &'a [String], types: &'a [String], tx: i64) -> FilteredReferenceQuery<'a> {
        FilteredReferenceQuery {
            targets,
            target_predicate: "t:parent",
            candidate_predicate: "t:author",
            filter_predicate: "t:flag",
            filter_value: "received",
            excluded_value: "sent",
            type_predicate: "rdf:type",
            accepted_item_types: types,
            snapshot_tx: tx,
        }
    }
    #[test]
    fn unknown_conflict_and_multiple_states_are_inconclusive() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("states.sqlite")).unwrap();
        let mut facts = Vec::new();
        for (n, values) in [
            ("unknown", vec!["unknown"]),
            ("conflict", vec!["conflict"]),
            ("multiple", vec!["received", "sent"]),
            ("sent", vec!["sent"]),
        ] {
            let item = format!("t:{n}");
            let parent = format!("t:p-{n}");
            facts.extend([
                iri(&item, "rdf:type", "t:Item"),
                iri(&item, "t:parent", &parent),
            ]);
            for value in values {
                facts.push(Triple::new(&item, "t:flag", state(value)));
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = [
            "t:p-unknown".into(),
            "t:p-conflict".into(),
            "t:p-multiple".into(),
            "t:p-sent".into(),
        ];
        let types = ["t:Item".into()];
        c.execute_batch("BEGIN").unwrap();
        let result = filtered_reference_candidates_as_of(&c, &q(&targets, &types, tx)).unwrap();
        assert!(result[..3]
            .iter()
            .all(|r| r.has_inconclusive_items && r.candidates.is_empty()));
        assert!(!result[3].has_inconclusive_items && result[3].candidates.is_empty());
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn received_sent_unknown_multiplicity_snapshot_and_wal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("filtered.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        let mut facts = Vec::new();
        for (id, parent, flag, author) in [
            ("t:a", "t:one", Some("received"), Some("t:x")),
            ("t:b", "t:one", Some("received"), Some("t:x")),
            ("t:sent", "t:one", Some("sent"), None),
            ("t:other", "t:two", Some("received"), Some("t:y")),
        ] {
            facts.push(iri(id, "rdf:type", "t:Item"));
            facts.push(iri(id, "t:parent", parent));
            if let Some(flag) = flag {
                facts.push(Triple::new(id, "t:flag", state(flag)));
            }
            if let Some(author) = author {
                facts.push(iri(id, "t:author", author));
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        let targets = vec![
            "t:one".into(),
            "t:two".into(),
            "t:one".into(),
            "t:empty".into(),
        ];
        let types = vec!["t:Item".into()];
        assert!(filtered_reference_candidates_as_of(&c, &q(&targets, &types, old)).is_err());
        c.execute_batch("BEGIN").unwrap();
        let first = filtered_reference_candidates_as_of(&c, &q(&targets, &types, old)).unwrap();
        assert_eq!(first[0].candidates, vec!["t:x"]);
        assert!(!first[0].has_inconclusive_items);
        assert_eq!(first[0], first[2]);
        assert_eq!(first[1].candidates, vec!["t:y"]);
        assert!(first[3].candidates.is_empty());
        let writer = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            store::assert_triples(
                &mut w,
                &[
                    iri("t:unknown", "rdf:type", "t:Item"),
                    iri("t:unknown", "t:parent", "t:one"),
                    iri("t:missing", "rdf:type", "t:Item"),
                    iri("t:missing", "t:parent", "t:two"),
                    Triple::new("t:missing", "t:flag", state("received")),
                ],
                "test",
            )
            .unwrap();
        });
        writer.join().unwrap();
        assert_eq!(
            filtered_reference_candidates_as_of(&c, &q(&targets, &types, old)).unwrap(),
            first
        );
        c.execute_batch("ROLLBACK").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let new = filtered_reference_candidates_as_of(&c, &q(&targets, &types, now)).unwrap();
        assert!(new[0].has_inconclusive_items);
        assert!(new[1].has_inconclusive_items);
        assert_eq!(
            filtered_reference_candidates_as_of(&c, &q(&targets, &types, old)).unwrap(),
            first
        );
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn more_than_two_and_invalid_values_are_inconclusive() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("more.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..3 {
            let s = format!("t:m{n}");
            facts.extend([
                iri(&s, "rdf:type", "t:Item"),
                iri(&s, "t:parent", "t:p"),
                Triple::new(&s, "t:flag", state("received")),
                iri(&s, "t:author", &format!("t:a{n}")),
            ]);
        }
        facts.extend([
            iri("t:bad", "rdf:type", "t:Item"),
            iri("t:bad", "t:parent", "t:p"),
            Triple::new("t:bad", "t:flag", Object::Integer(0)),
            iri("t:bad", "t:author", "t:x"),
            iri("t:multi", "rdf:type", "t:Item"),
            iri("t:multi", "t:parent", "t:p"),
            iri("t:multi", "t:parent", "t:other"),
            Triple::new("t:multi", "t:flag", state("received")),
            iri("t:multi", "t:author", "t:x"),
        ]);
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let result =
            filtered_reference_candidates_as_of(&c, &q(&["t:p".into()], &["t:Item".into()], tx))
                .unwrap();
        assert_eq!(result[0].candidates.len(), 2);
        assert!(result[0].has_more && result[0].has_inconclusive_items);
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn owl_schema_and_subclasses_are_snapshot_scoped() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("schema.sqlite")).unwrap();
        let targets = vec!["t:p".to_string()];
        let old = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let query = crate::owl::FilteredReferenceBatch {
            targets: &targets,
            item_class: "t:Item",
            target_predicate: "t:parent",
            candidate_predicate: "t:author",
            filter_predicate: "t:flag",
            filter_value: "received",
            excluded_value: "sent",
            snapshot_tx: old,
        };
        assert!(crate::owl::filtered_reference_candidates_as_of(&c, &query).is_err());
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("t:Item", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdfs:subClassOf", "t:Item"),
                iri("t:parent", "rdf:type", "owl:ObjectProperty"),
                iri("t:author", "rdf:type", "owl:ObjectProperty"),
                iri("t:flag", "rdf:type", "owl:DatatypeProperty"),
                iri("t:flag", "rdfs:range", "xsd:string"),
                iri("t:m", "rdf:type", "t:Sub"),
                iri("t:m", "t:parent", "t:p"),
                iri("t:m", "t:author", "t:x"),
                Triple::new("t:m", "t:flag", state("received")),
            ],
            "test",
        )
        .unwrap();
        let current = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let query = crate::owl::FilteredReferenceBatch {
            snapshot_tx: current,
            ..query
        };
        let result = crate::owl::filtered_reference_candidates_as_of(&c, &query).unwrap();
        assert_eq!(result[0].candidates, vec!["t:x"]);
        assert!(!result[0].has_inconclusive_items);
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn fifty_targets_limit_and_indexed_plan() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("scale.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..50 {
            for j in 0..20 {
                let s = format!("t:m{n}-{j}");
                facts.extend([
                    iri(&s, "rdf:type", "t:Item"),
                    iri(&s, "t:parent", &format!("t:p{n}")),
                    Triple::new(&s, "t:flag", state("received")),
                    iri(&s, "t:author", &format!("t:a{n}")),
                ]);
            }
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let targets = (0..50).map(|n| format!("t:p{n}")).collect::<Vec<_>>();
        let types = vec!["t:Item".into()];
        c.execute_batch("BEGIN").unwrap();
        let start = std::time::Instant::now();
        let result = filtered_reference_candidates_as_of(&c, &q(&targets, &types, tx)).unwrap();
        eprintln!("FILTERED_50 elapsed_ms={}", start.elapsed().as_millis());
        assert_eq!(result.len(), 50);
        assert!(result
            .iter()
            .all(|r| r.candidates.len() == 1 && !r.has_inconclusive_items));
        assert!(
            filtered_reference_candidates_as_of(&c, &q(&vec!["t:p".into(); 51], &types, tx))
                .is_err()
        );
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(&mut c, &[iri("t:new", "t:unrelated", "t:x")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(
            filtered_reference_candidates_as_of(&c, &q(&targets, &types, tx)).unwrap(),
            result
        );
        c.execute_batch("ROLLBACK; DROP INDEX idx_cur_pos; BEGIN")
            .unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        assert!(filtered_reference_candidates_as_of(&c, &q(&targets, &types, now)).is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
}
