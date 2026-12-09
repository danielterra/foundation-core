use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
pub const MAX_REFERENCE_PAIRS: usize = 50;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReferencePairCandidates {
    pub subjects: Vec<String>,
    pub has_more: bool,
    pub has_malformed_possible_match: bool,
}

#[cfg(test)]
fn active(alias: &str, current: bool) -> String {
    if current {
        format!("{alias}.is_current=1 AND {alias}.retracted=0")
    } else {
        format!("{alias}.retracted=0 AND {alias}.tx<=?6 AND {alias}.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject={alias}.subject AND x.predicate={alias}.predicate AND x.tx<=?6)")
    }
}

#[cfg(test)]
fn lookup_sql(current: bool) -> String {
    let index = if current { "idx_cur_pos" } else { "idx_pos" };
    let subject_index = if current { "idx_cur_spo" } else { "idx_spr" };
    let a = active("a", current);
    let b = active("b", current);
    format!("SELECT DISTINCT a.subject FROM triples a INDEXED BY {index} WHERE a.predicate=?1 AND a.object=?2 AND a.object_type='iri' AND {a} AND ?5 IS NOT NULL AND ?6>=0 AND EXISTS (SELECT 1 FROM triples b INDEXED BY {subject_index} WHERE b.subject=a.subject AND b.predicate=?3 AND b.object=?4 AND b.object_type='iri' AND {b}) LIMIT 3")
}

#[cfg(test)]
fn malformed_sql(current: bool, accepted_classes: usize) -> String {
    let index = if current { "idx_cur_pos" } else { "idx_pos" };
    let subject_index = if current { "idx_cur_spo" } else { "idx_spr" };
    let a = active("a", current);
    let b = active("b", current);
    let c = active("c", current);
    let d = active("d", current);
    let t = active("t", current);
    let first_count=format!("(SELECT COUNT(*) FROM triples b INDEXED BY {subject_index} WHERE b.subject=s.subject AND b.predicate=?1 AND {b})");
    let second_count=format!("(SELECT COUNT(*) FROM triples c INDEXED BY {subject_index} WHERE c.subject=s.subject AND c.predicate=?3 AND {c})");
    let first_iri=format!("EXISTS(SELECT 1 FROM triples d INDEXED BY {subject_index} WHERE d.subject=s.subject AND d.predicate=?1 AND d.object_type='iri' AND d.object=?2 AND {d})");
    let second_iri=format!("EXISTS(SELECT 1 FROM triples d INDEXED BY {subject_index} WHERE d.subject=s.subject AND d.predicate=?3 AND d.object_type='iri' AND d.object=?4 AND {d})");
    let first_lex=format!("EXISTS(SELECT 1 FROM triples d INDEXED BY {subject_index} WHERE d.subject=s.subject AND d.predicate=?1 AND (d.object=?2 OR (d.object IS NULL AND COALESCE(d.object_value,CAST(d.object_integer AS TEXT),CAST(d.object_number AS TEXT),CAST(d.object_boolean AS TEXT))=?2)) AND {d})");
    let second_lex=format!("EXISTS(SELECT 1 FROM triples d INDEXED BY {subject_index} WHERE d.subject=s.subject AND d.predicate=?3 AND (d.object=?4 OR (d.object IS NULL AND COALESCE(d.object_value,CAST(d.object_integer AS TEXT),CAST(d.object_number AS TEXT),CAST(d.object_boolean AS TEXT))=?4)) AND {d})");
    let accepted = (0..accepted_classes)
        .map(|i| format!("?{}", i + 7))
        .collect::<Vec<_>>()
        .join(",");
    let class=format!("EXISTS(SELECT 1 FROM triples t INDEXED BY {subject_index} WHERE t.subject=s.subject AND t.predicate='rdf:type' AND t.object_type='iri' AND t.object IN ({accepted}) AND {t})");
    let anchors = |predicate: &str, value: &str| {
        format!("SELECT a.subject FROM triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object={value} AND {a} UNION SELECT a.subject FROM triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object IS NULL AND a.object_value={value} AND {a} UNION SELECT a.subject FROM triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object IS NULL AND a.object_value IS NULL AND COALESCE(CAST(a.object_integer AS TEXT),CAST(a.object_number AS TEXT),CAST(a.object_boolean AS TEXT))={value} AND {a}")
    };
    let first = anchors("?1", "?2");
    let second = anchors("?3", "?4");
    format!("WITH s AS ({first} UNION {second}) SELECT EXISTS(SELECT 1 FROM s WHERE ?6>=0 AND (({first_lex} AND ({second_count}<>1 OR {second_lex})) OR ({second_lex} AND ({first_count}<>1 OR {first_lex}))) AND ({first_count}<>1 OR {second_count}<>1 OR NOT {first_iri} OR NOT {second_iri} OR NOT {class}) LIMIT 1)")
}

/// An open read transaction fixes the snapshot for lookup and caller validation.
/// Matching is exact IRI equality, not OWL equivalence or subclass inference.
pub fn reference_pair_candidates_as_of(
    conn: &Connection,
    first_predicate: &str,
    second_predicate: &str,
    class: &str,
    accepted_classes: &[String],
    pairs: &[(String, String)],
    snapshot_tx: i64,
) -> Result<Vec<ReferencePairCandidates>> {
    if conn.is_autocommit() {
        return Err("reference pair lookup requires an open transaction".into());
    }
    if first_predicate.trim().is_empty()
        || second_predicate.trim().is_empty()
        || first_predicate == second_predicate
        || class.trim().is_empty()
        || accepted_classes.is_empty()
        || accepted_classes.len() > 256
        || pairs.len() > MAX_REFERENCE_PAIRS
        || snapshot_tx < 0
        || pairs
            .iter()
            .any(|(a, b)| a.trim().is_empty() || b.trim().is_empty())
    {
        return Err("invalid reference pair lookup arguments".into());
    }
    let current_tx = super::current_snapshot_tx(conn)?;
    if snapshot_tx > current_tx {
        return Err("snapshot is in the future".into());
    }
    let current = snapshot_tx == current_tx;
    if pairs.is_empty() {
        return Ok(Vec::new());
    }
    let index = if current { "idx_cur_pos" } else { "idx_pos" };
    let subindex = if current { "idx_cur_spo" } else { "idx_spr" };
    let active_a = if current {
        "a.is_current=1 AND a.retracted=0".to_string()
    } else {
        "a.retracted=0 AND a.tx<=?3 AND a.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=a.subject AND x.predicate=a.predicate AND x.tx<=?3)".into()
    };
    let active_f = if current {
        "f.is_current=1 AND f.retracted=0".to_string()
    } else {
        "f.retracted=0 AND f.tx<=?3 AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?3)".into()
    };
    let mut params = vec![
        rusqlite::types::Value::Text(first_predicate.into()),
        rusqlite::types::Value::Text(second_predicate.into()),
        rusqlite::types::Value::Integer(snapshot_tx),
    ];
    let mut class_refs = Vec::new();
    for value in accepted_classes {
        let n = params.len() + 1;
        params.push(rusqlite::types::Value::Text(value.clone()));
        class_refs.push(format!("?{n}"));
    }
    let mut tuples = Vec::new();
    for (pos, (first, second)) in pairs.iter().enumerate() {
        let a = params.len() + 1;
        params.push(rusqlite::types::Value::Text(first.clone()));
        let b = params.len() + 1;
        params.push(rusqlite::types::Value::Text(second.clone()));
        tuples.push(format!("({pos},?{a},?{b})"));
    }
    let anchors = |predicate: &str, value: &str| {
        format!("SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object={value} AND {active_a} UNION SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object IS NULL AND a.object_value={value} AND {active_a} UNION SELECT i.pos,a.subject FROM input i CROSS JOIN triples a INDEXED BY {index} WHERE a.predicate={predicate} AND a.object IS NULL AND a.object_value IS NULL AND COALESCE(CAST(a.object_integer AS TEXT),CAST(a.object_number AS TEXT),CAST(a.object_boolean AS TEXT))={value} AND {active_a}")
    };
    let anchor_a = anchors("?1", "i.first");
    let anchor_b = anchors("?2", "i.second");
    let lex="COALESCE(f.object,f.object_value,CAST(f.object_integer AS TEXT),CAST(f.object_number AS TEXT),CAST(f.object_boolean AS TEXT))";
    let sql=format!("WITH input(pos,first,second) AS (VALUES {}), anchors(pos,subject) AS ({anchor_a} UNION {anchor_b}), state AS (SELECT a.pos,a.subject, SUM(CASE WHEN f.predicate=?1 THEN 1 ELSE 0 END) n1,SUM(CASE WHEN f.predicate=?2 THEN 1 ELSE 0 END) n2,MAX(CASE WHEN f.predicate=?1 AND {lex}=i.first THEN 1 ELSE 0 END) l1,MAX(CASE WHEN f.predicate=?2 AND {lex}=i.second THEN 1 ELSE 0 END) l2,MAX(CASE WHEN f.predicate=?1 AND f.object_type='iri' AND f.object=i.first THEN 1 ELSE 0 END) i1,MAX(CASE WHEN f.predicate=?2 AND f.object_type='iri' AND f.object=i.second THEN 1 ELSE 0 END) i2,MAX(CASE WHEN f.predicate='rdf:type' AND f.object_type='iri' AND f.object IN ({}) THEN 1 ELSE 0 END) cls FROM anchors a JOIN input i ON i.pos=a.pos LEFT JOIN triples f INDEXED BY {subindex} ON f.subject=a.subject AND f.predicate IN (?1,?2,'rdf:type') AND {active_f} GROUP BY a.pos,a.subject), bad AS (SELECT pos,MAX(CASE WHEN ((l1=1 AND (n2!=1 OR l2=1)) OR (l2=1 AND (n1!=1 OR l1=1))) AND (n1!=1 OR n2!=1 OR i1!=1 OR i2!=1 OR cls!=1) THEN 1 ELSE 0 END) malformed FROM state GROUP BY pos), ranked AS (SELECT pos,subject,ROW_NUMBER() OVER(PARTITION BY pos ORDER BY subject) AS rn FROM state WHERE i1=1 AND i2=1) SELECT i.pos,COALESCE(b.malformed,0),r.subject,r.rn FROM input i LEFT JOIN bad b ON b.pos=i.pos LEFT JOIN ranked r ON r.pos=i.pos AND r.rn<=3 ORDER BY i.pos,r.rn",tuples.join(","),class_refs.join(","));
    #[cfg(test)]
    if pairs.len() == 50 {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(rusqlite::params_from_iter(params.iter()), |r| {
                r.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(plan.iter().any(|p| p.contains(index)));
        assert!(plan.iter().any(|p| p.contains(subindex)));
    }
    let mut out = vec![
        ReferencePairCandidates {
            subjects: Vec::new(),
            has_more: false,
            has_malformed_possible_match: false
        };
        pairs.len()
    ];
    let mut stmt = conn.prepare(&sql)?;
    let mut rows = stmt.query(rusqlite::params_from_iter(params))?;
    while let Some(row) = rows.next()? {
        let pos = row.get::<_, i64>(0)? as usize;
        out[pos].has_malformed_possible_match = row.get(1)?;
        let subject: Option<String> = row.get(2)?;
        let rn: Option<i64> = row.get(3)?;
        if rn == Some(3) {
            out[pos].has_more = true;
        } else if let Some(subject) = subject {
            out[pos].subjects.push(subject);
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
    fn lookup(c: &Connection, pairs: &[(String, String)], tx: i64) -> Vec<ReferencePairCandidates> {
        reference_pair_candidates_as_of(
            c,
            "t:group",
            "t:person",
            "t:Membership",
            &["t:Membership".into()],
            pairs,
            tx,
        )
        .unwrap()
    }
    fn legacy(c: &Connection, pairs: &[(String, String)], tx: i64) -> Vec<ReferencePairCandidates> {
        let current = super::super::current_snapshot_tx(c).unwrap() == tx;
        let mut found = c.prepare(&lookup_sql(current)).unwrap();
        let mut bad = c.prepare(&malformed_sql(current, 1)).unwrap();
        pairs
            .iter()
            .map(|(group, person)| {
                let mut subjects = found
                    .query_map(
                        rusqlite::params!["t:group", group, "t:person", person, "t:Membership", tx],
                        |r| r.get(0),
                    )
                    .unwrap()
                    .collect::<rusqlite::Result<Vec<String>>>()
                    .unwrap();
                let more = subjects.len() > 2;
                subjects.truncate(2);
                subjects.sort();
                let invalid = bad
                    .query_row(
                        rusqlite::params![
                            "t:group",
                            group,
                            "t:person",
                            person,
                            "t:Membership",
                            tx,
                            "t:Membership"
                        ],
                        |r| r.get(0),
                    )
                    .unwrap();
                ReferencePairCandidates {
                    subjects,
                    has_more: more,
                    has_malformed_possible_match: invalid,
                }
            })
            .collect()
    }
    #[test]
    fn pairs_duplicates_malformed_and_historical_snapshots() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("pairs.sqlite")).unwrap();
        let facts = [
            iri("t:a", "rdf:type", "t:Membership"),
            iri("t:a", "t:group", "t:g1"),
            iri("t:a", "t:person", "t:p1"),
            iri("t:b", "rdf:type", "t:Membership"),
            iri("t:b", "t:group", "t:g2"),
            iri("t:b", "t:person", "t:p1"),
            iri("t:other", "rdf:type", "t:Membership"),
            iri("t:other", "t:group", "t:g1"),
            iri("t:other", "t:person", "t:p2"),
        ];
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        let pairs = vec![
            ("t:g1".into(), "t:p1".into()),
            ("t:g2".into(), "t:p1".into()),
            ("t:g1".into(), "t:p1".into()),
        ];
        assert!(reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Membership",
            &["t:Membership".into()],
            &pairs,
            old
        )
        .is_err());
        c.execute_batch("BEGIN").unwrap();
        let result = lookup(&c, &pairs, old);
        c.execute_batch("ROLLBACK").unwrap();
        assert_eq!(result[0].subjects, vec!["t:a"]);
        assert_eq!(result[1].subjects, vec!["t:b"]);
        assert_eq!(result[0], result[2]);
        assert!(!result[0].has_malformed_possible_match);
        store::assert_triples(
            &mut c,
            &[
                iri("t:missing", "t:group", "t:g1"),
                iri("t:untyped", "t:group", "t:g1"),
                iri("t:untyped", "t:person", "t:p1"),
                iri("t:multi", "rdf:type", "t:Membership"),
                iri("t:multi", "t:group", "t:g1"),
                iri("t:multi", "t:person", "t:p1"),
                iri("t:multi", "t:person", "t:p3"),
                iri("t:third", "t:group", "t:g1"),
                iri("t:third", "t:person", "t:p1"),
            ],
            "test",
        )
        .unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let current = lookup(&c, &pairs, now);
        assert_eq!(current[0].subjects.len(), 2);
        assert!(current[0].has_more);
        assert!(current[0].has_malformed_possible_match);
        let previous = lookup(&c, &pairs, old);
        assert_eq!(previous[0].subjects, vec!["t:a"]);
        assert!(!previous[0].has_malformed_possible_match);
        c.execute_batch("ROLLBACK").unwrap();
        store::retract_triples(&mut c, &[iri("t:a", "t:person", "t:p1")], "test").unwrap();
        let new_tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let after = lookup(&c, &pairs, new_tx);
        assert!(!after[0].subjects.contains(&"t:a".to_string()));
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn malformed_literal_and_concurrent_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("wal.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("t:literal", "rdf:type", "t:Membership"),
                iri("t:literal", "t:group", "t:g"),
                Triple::new(
                    "t:literal",
                    "t:person",
                    Object::Literal {
                        value: "t:p".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                ),
                iri("t:num", "rdf:type", "t:Membership"),
                iri("t:num", "t:group", "t:g3"),
                Triple::new("t:num", "t:person", Object::Integer(42)),
                iri("t:bool", "rdf:type", "t:Membership"),
                iri("t:bool", "t:group", "t:g4"),
                Triple::new("t:bool", "t:person", Object::Boolean(true)),
            ],
            "test",
        )
        .unwrap();
        let pairs = vec![("t:g".to_owned(), "t:p".to_owned())];
        c.execute_batch("BEGIN").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let before = lookup(&c, &pairs, tx);
        assert!(before[0].subjects.is_empty());
        assert!(before[0].has_malformed_possible_match);
        let typed = lookup(
            &c,
            &[("t:g3".into(), "42".into()), ("t:g4".into(), "true".into())],
            tx,
        );
        assert!(typed
            .iter()
            .all(|r| r.subjects.is_empty() && r.has_malformed_possible_match));
        let writer = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(5)).unwrap();
            store::assert_triples(
                &mut w,
                &[
                    iri("t:new", "rdf:type", "t:Membership"),
                    iri("t:new", "t:group", "t:g"),
                    iri("t:new", "t:person", "t:p"),
                ],
                "test",
            )
            .unwrap();
        });
        writer.join().unwrap();
        assert_eq!(lookup(&c, &pairs, tx), before);
        c.execute_batch("ROLLBACK").unwrap();
        let new_tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(lookup(&c, &pairs, new_tx)[0].subjects, vec!["t:new"]);
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn fifty_pairs_are_bounded_and_indexed() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("scale.sqlite")).unwrap();
        let mut facts = Vec::new();
        for n in 0..1000 {
            let s = format!("t:m{n}");
            facts.extend([
                iri(&s, "rdf:type", "t:Membership"),
                iri(&s, "t:group", "t:g"),
                iri(&s, "t:person", &format!("t:p{n}")),
            ]);
        }
        store::assert_triples(&mut c, &facts, "test").unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        let pairs = (0..50)
            .map(|n| ("t:g".to_owned(), format!("t:p{n}")))
            .collect::<Vec<_>>();
        c.execute_batch("BEGIN").unwrap();
        let start = std::time::Instant::now();
        let results = lookup(&c, &pairs, tx);
        eprintln!("REFPAIR_50 elapsed_ms={}", start.elapsed().as_millis());
        assert_eq!(results.len(), 50);
        assert!(results
            .iter()
            .all(|r| r.subjects.len() == 1 && !r.has_more && !r.has_malformed_possible_match));
        assert_eq!(results, legacy(&c, &pairs, tx));
        let mut stmt = c
            .prepare(&format!("EXPLAIN QUERY PLAN {}", lookup_sql(true)))
            .unwrap();
        let plan = stmt
            .query_map(
                rusqlite::params!["t:group", "t:g", "t:person", "t:p0", "t:Membership", tx],
                |r| r.get::<_, String>(3),
            )
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(plan.iter().any(|v| v.contains("idx_cur_pos")));
        assert!(plan.iter().any(|v| v.contains("idx_cur_spo")));
        drop(stmt);
        c.execute_batch("ROLLBACK").unwrap();
        c.execute_batch("BEGIN").unwrap();
        for current in [true, false] {
            let mut stmt = c
                .prepare(&format!("EXPLAIN QUERY PLAN {}", malformed_sql(current, 1)))
                .unwrap();
            let plan = stmt
                .query_map(
                    rusqlite::params![
                        "t:group",
                        "t:g",
                        "t:person",
                        "t:p0",
                        "t:Membership",
                        tx,
                        "t:Membership"
                    ],
                    |r| r.get::<_, String>(3),
                )
                .unwrap()
                .collect::<rusqlite::Result<Vec<_>>>()
                .unwrap();
            assert!(plan.iter().any(|v| v.contains(if current {
                "idx_cur_pos"
            } else {
                "idx_pos"
            })));
            assert!(plan.iter().any(|v| v.contains(if current {
                "idx_cur_spo"
            } else {
                "idx_spr"
            })));
        }
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(&mut c, &[iri("t:unrelated", "t:other", "t:value")], "test").unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert_eq!(lookup(&c, &pairs, tx), results);
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn owl_accepts_subclasses_multiple_types_and_handles_cycles_and_retractions() {
        let dir = tempfile::tempdir().unwrap();
        let mut c = crate::eavto::initialize_db(&dir.path().join("hierarchy.sqlite")).unwrap();
        let pairs = vec![("t:g".to_string(), "t:p".to_string())];
        let before = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        assert!(crate::owl::reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Membership",
            &pairs,
            before
        )
        .is_err());
        c.execute_batch("ROLLBACK").unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("t:Membership", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdf:type", "owl:Class"),
                iri("t:Sub", "rdfs:subClassOf", "t:Membership"),
                iri("t:Membership", "rdfs:subClassOf", "t:Sub"),
                iri("t:instance", "rdf:type", "t:Sub"),
                iri("t:instance", "rdf:type", "t:AnotherType"),
                iri("t:instance", "t:group", "t:g"),
                iri("t:instance", "t:person", "t:p"),
            ],
            "test",
        )
        .unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let result = crate::owl::reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Membership",
            &pairs,
            old,
        )
        .unwrap();
        assert_eq!(result[0].subjects, vec!["t:instance"]);
        assert!(!result[0].has_malformed_possible_match);
        c.execute_batch("ROLLBACK").unwrap();
        store::retract_triples(
            &mut c,
            &[iri("t:Sub", "rdfs:subClassOf", "t:Membership")],
            "test",
        )
        .unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("BEGIN").unwrap();
        let result = crate::owl::reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Membership",
            &pairs,
            now,
        )
        .unwrap();
        assert!(result[0].has_malformed_possible_match);
        let previous = crate::owl::reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Membership",
            &pairs,
            old,
        )
        .unwrap();
        assert!(!previous[0].has_malformed_possible_match);
        c.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn missing_required_index_fails_closed() {
        let dir = tempfile::tempdir().unwrap();
        let c = crate::eavto::initialize_db(&dir.path().join("noindex.sqlite")).unwrap();
        let tx = super::super::current_snapshot_tx(&c).unwrap();
        c.execute_batch("DROP INDEX idx_cur_pos; BEGIN").unwrap();
        assert!(reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Class",
            &["t:Class".into()],
            &[("t:g".into(), "t:p".into())],
            tx
        )
        .is_err());
        assert!(reference_pair_candidates_as_of(
            &c,
            "t:group",
            "t:person",
            "t:Class",
            &["t:Class".into()],
            &vec![("t:g".into(), "t:p".into()); 51],
            tx
        )
        .is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }
}
