use rusqlite::{params, Connection};
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleReferenceCandidate {
    pub subject: String,
    pub has_multiple_values: bool,
    pub has_non_iri_value: bool,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleReferenceCandidates {
    pub candidates: Vec<SingleReferenceCandidate>,
    pub has_more: bool,
    pub has_malformed_possible_match: bool,
}

const CURRENT_IRI_REFERENCE_SUBJECTS: &str = "
    SELECT DISTINCT subject
    FROM triples INDEXED BY idx_ops
    WHERE object=?1 AND predicate=?2 AND object_type='iri'
      AND subject>?3 AND is_current=1 AND retracted=0
    ORDER BY subject LIMIT ?4";

/// Lists current IRI reference holders in subject order, using the caller's
/// read snapshot. Additional shape validation belongs to the returned page.
pub fn current_iri_reference_subjects_page(
    conn: &Connection,
    predicate: &str,
    target: &str,
    after_subject: Option<&str>,
    limit: usize,
) -> Result<(Vec<String>, bool)> {
    if conn.is_autocommit()
        || predicate.trim().is_empty()
        || target.trim().is_empty()
        || after_subject.is_some_and(|cursor| cursor.trim().is_empty())
        || !(1..=1024).contains(&limit)
    {
        return Err("invalid current IRI reference page".into());
    }
    let mut statement = conn.prepare_cached(CURRENT_IRI_REFERENCE_SUBJECTS)?;
    let mut subjects = statement
        .query_map(
            params![
                target,
                predicate,
                after_subject.unwrap_or(""),
                (limit + 1) as i64
            ],
            |row| row.get(0),
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = subjects.len() > limit;
    subjects.truncate(limit);
    Ok((subjects, has_more))
}

/// Candidate flags cover the returned page only; callers must handle has_more.
/// The malformed lexical match flag covers all identifiable matches.
pub fn single_reference_candidates_as_of(
    conn: &Connection,
    predicate: &str,
    target: &str,
    limit: usize,
    snapshot: i64,
) -> Result<SingleReferenceCandidates> {
    if conn.is_autocommit()
        || predicate.trim().is_empty()
        || target.trim().is_empty()
        || limit == 0
        || limit > 1024
        || snapshot < 0
        || snapshot > super::current_snapshot_tx(conn)?
    {
        return Err("invalid single reference lookup".into());
    }
    let current = snapshot == super::current_snapshot_tx(conn)?;
    let idx = if current { "idx_cur_pos" } else { "idx_pos" };
    let sidx = if current { "idx_cur_spo" } else { "idx_spr" };
    let a = if current {
        "a.is_current=1 AND a.retracted=0 AND ?3>=0"
    } else {
        "a.retracted=0 AND a.tx<=?3 AND a.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=a.subject AND x.predicate=a.predicate AND x.tx<=?3)"
    };
    let f = if current {
        "f.is_current=1 AND f.retracted=0"
    } else {
        "f.retracted=0 AND f.tx<=?3 AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?3)"
    };
    let sql=format!("WITH candidates AS MATERIALIZED (SELECT DISTINCT a.subject FROM triples a INDEXED BY {idx} WHERE a.predicate=?1 AND a.object=?2 AND a.object_type='iri' AND {a} ORDER BY a.subject LIMIT ?4), values_by_subject AS (SELECT DISTINCT c.subject,f.object_type,f.object,f.object_value,f.object_datatype,f.object_language,f.object_integer,f.object_number,f.object_boolean FROM candidates c JOIN triples f INDEXED BY {sidx} ON f.subject=c.subject AND f.predicate=?1 AND {f}) SELECT subject,COUNT(*)>1,MAX(CASE WHEN object_type!='iri' OR object IS NULL OR TRIM(object)='' THEN 1 ELSE 0 END) FROM values_by_subject GROUP BY subject ORDER BY subject");
    let malformed=format!("SELECT EXISTS(SELECT 1 FROM triples a INDEXED BY {idx} WHERE a.predicate=?1 AND {a} AND (a.object_type!='iri' OR a.object IS NULL OR TRIM(a.object)='') AND (a.object=?2 OR a.object_value=?2 OR CAST(a.object_integer AS TEXT)=?2 OR CAST(a.object_number AS TEXT)=?2 OR CAST(a.object_boolean AS TEXT)=?2 OR (a.object_boolean=1 AND ?2='true') OR (a.object_boolean=0 AND ?2='false')) LIMIT 1)");
    #[cfg(test)]
    {
        let mut e = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let p = e
            .query_map(
                params![predicate, target, snapshot, (limit + 1) as i64],
                |r| r.get::<_, String>(3),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(p.iter().any(|x| x.contains(idx)));
        let mut e = conn.prepare(&format!("EXPLAIN QUERY PLAN {malformed}"))?;
        let p = e
            .query_map(params![predicate, target, snapshot], |r| {
                r.get::<_, String>(3)
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(p.iter().any(|x| x.contains(idx)));
    }
    let mut stmt = conn.prepare(&sql)?;
    let mut candidates = stmt
        .query_map(
            params![predicate, target, snapshot, (limit + 1) as i64],
            |r| {
                Ok(SingleReferenceCandidate {
                    subject: r.get(0)?,
                    has_multiple_values: r.get(1)?,
                    has_non_iri_value: r.get(2)?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = candidates.len() > limit;
    if has_more {
        candidates.pop();
    }
    let has_malformed_possible_match =
        conn.query_row(&malformed, params![predicate, target, snapshot], |r| {
            r.get(0)
        })?;
    Ok(SingleReferenceCandidates {
        candidates,
        has_more,
        has_malformed_possible_match,
    })
}

/// Keyset page of subjects referring to `target` at a pinned read snapshot.
/// Page flags describe each returned subject; the malformed-match flag covers
/// the entire result, including lexical lookalikes and invalid subject names.
pub fn single_reference_candidates_page_as_of(
    conn: &Connection,
    predicate: &str,
    target: &str,
    after_subject: Option<&str>,
    limit: usize,
    snapshot: i64,
) -> Result<SingleReferenceCandidates> {
    if conn.is_autocommit()
        || predicate.trim().is_empty()
        || target.trim().is_empty()
        || after_subject.is_some_and(|cursor| cursor.trim().is_empty())
        || limit == 0
        || limit > 1024
        || snapshot < 0
        || snapshot > super::current_snapshot_tx(conn)?
    {
        return Err("invalid single reference page".into());
    }
    let current = snapshot == super::current_snapshot_tx(conn)?;
    let idx = if current { "idx_cur_pos" } else { "idx_pos" };
    let sidx = if current { "idx_cur_spo" } else { "idx_spr" };
    let active_a = if current {
        "a.is_current=1 AND a.retracted=0 AND ?3>=0"
    } else {
        "a.retracted=0 AND a.tx<=?3 AND a.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=a.subject AND x.predicate=a.predicate AND x.tx<=?3)"
    };
    let active_f = if current {
        "f.is_current=1 AND f.retracted=0"
    } else {
        "f.retracted=0 AND f.tx<=?3 AND f.tx=(SELECT MAX(x.tx) FROM triples x INDEXED BY idx_spr WHERE x.subject=f.subject AND x.predicate=f.predicate AND x.tx<=?3)"
    };
    let sql = format!("WITH candidates AS MATERIALIZED (SELECT DISTINCT a.subject FROM triples a INDEXED BY {idx} WHERE a.predicate=?1 AND a.object=?2 AND a.object_type='iri' AND {active_a} AND (?5 IS NULL OR a.subject>?5) ORDER BY a.subject LIMIT ?4), values_by_subject AS (SELECT DISTINCT c.subject,f.object_type,f.object,f.object_value,f.object_datatype,f.object_language,f.object_integer,f.object_number,f.object_boolean FROM candidates c JOIN triples f INDEXED BY {sidx} ON f.subject=c.subject AND f.predicate=?1 AND {active_f}) SELECT subject,COUNT(*)>1,MAX(CASE WHEN object_type!='iri' OR object IS NULL OR TRIM(object)='' THEN 1 ELSE 0 END) FROM values_by_subject GROUP BY subject ORDER BY subject");
    let malformed = format!("SELECT EXISTS(SELECT 1 FROM triples a INDEXED BY {idx} WHERE a.predicate=?1 AND {active_a} AND (((a.object_type!='iri' OR a.object IS NULL OR TRIM(a.object)='') AND (a.object=?2 OR a.object_value=?2 OR CAST(a.object_integer AS TEXT)=?2 OR CAST(a.object_number AS TEXT)=?2 OR CAST(a.object_boolean AS TEXT)=?2 OR (a.object_boolean=1 AND ?2='true') OR (a.object_boolean=0 AND ?2='false'))) OR (a.object_type='iri' AND a.object=?2 AND (a.subject IS NULL OR TRIM(a.subject)=''))) LIMIT 1)");
    let mut statement = conn.prepare(&sql)?;
    let mut candidates = statement
        .query_map(
            params![
                predicate,
                target,
                snapshot,
                (limit + 1) as i64,
                after_subject
            ],
            |row| {
                Ok(SingleReferenceCandidate {
                    subject: row.get(0)?,
                    has_multiple_values: row.get(1)?,
                    has_non_iri_value: row.get(2)?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = candidates.len() > limit;
    if has_more {
        candidates.pop();
    }
    let has_malformed_possible_match =
        conn.query_row(&malformed, params![predicate, target, snapshot], |row| {
            row.get(0)
        })?;
    Ok(SingleReferenceCandidates {
        candidates,
        has_more,
        has_malformed_possible_match,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};
    fn iri(s: &str, o: &str) -> Triple {
        Triple::new(s, "urn:link", Object::Iri(o.into()))
    }
    fn lit(s: &str, o: &str) -> Triple {
        Triple::new(
            s,
            "urn:link",
            Object::Literal {
                value: o.into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        )
    }
    #[test]
    fn current_iri_reference_subjects_use_indexed_keyset() {
        let directory = tempfile::tempdir().unwrap();
        let mut conn =
            crate::eavto::initialize_db(&directory.path().join("references.sqlite")).unwrap();
        store::assert_triples(
            &mut conn,
            &[
                iri("urn:a", "urn:target"),
                iri("urn:b", "urn:target"),
                iri("urn:c", "urn:target"),
                lit("urn:d", "urn:target"),
                iri("urn:e", "urn:other"),
                iri("urn:f", "urn:target"),
            ],
            "test",
        )
        .unwrap();
        store::retract_triples(&mut conn, &[iri("urn:b", "urn:target")], "test").unwrap();
        assert!(
            current_iri_reference_subjects_page(&conn, "urn:link", "urn:target", None, 2).is_err()
        );
        conn.execute_batch("BEGIN").unwrap();
        let (first, more) =
            current_iri_reference_subjects_page(&conn, "urn:link", "urn:target", None, 2).unwrap();
        assert_eq!(first, ["urn:a", "urn:c"]);
        assert!(more);
        let next = current_iri_reference_subjects_page(
            &conn,
            "urn:link",
            "urn:target",
            first.last().map(String::as_str),
            2,
        )
        .unwrap();
        assert_eq!(next, (vec!["urn:f".to_string()], false));
        let plan = conn
            .prepare(&format!(
                "EXPLAIN QUERY PLAN {CURRENT_IRI_REFERENCE_SUBJECTS}"
            ))
            .unwrap()
            .query_map(params!["urn:target", "urn:link", "urn:c", 3], |row| {
                row.get::<_, String>(3)
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        assert!(plan
            .iter()
            .any(|line| line.contains("SEARCH") && line.contains("idx_ops")));
        assert!(!plan.iter().any(|line| line.contains("TEMP B-TREE")));
        conn.execute_batch("ROLLBACK").unwrap();
    }
    #[test]
    fn mixed_multiplicity_retractions_and_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("single.sqlite");
        let mut c = crate::eavto::initialize_db(&path).unwrap();
        store::assert_triples(
            &mut c,
            &[
                iri("urn:a", "urn:target"),
                iri("urn:a", "urn:other"),
                iri("urn:b", "urn:target"),
                lit("urn:b", "bad"),
                lit("urn:c", "urn:target"),
                iri("urn:d", "urn:target"),
            ],
            "test",
        )
        .unwrap();
        let old = super::super::current_snapshot_tx(&c).unwrap();
        assert!(single_reference_candidates_as_of(&c, "urn:link", "urn:target", 2, old).is_err());
        c.execute_batch("BEGIN").unwrap();
        let result =
            single_reference_candidates_as_of(&c, "urn:link", "urn:target", 2, old).unwrap();
        assert!(result.has_more && result.has_malformed_possible_match);
        assert_eq!(result.candidates.len(), 2);
        assert_eq!(result.candidates[0].subject, "urn:a");
        assert!(
            result.candidates[0].has_multiple_values && !result.candidates[0].has_non_iri_value
        );
        assert!(result.candidates[1].has_multiple_values && result.candidates[1].has_non_iri_value);
        let w = std::thread::spawn(move || {
            let mut w = Connection::open(path).unwrap();
            w.busy_timeout(std::time::Duration::from_secs(3)).unwrap();
            store::retract_triples(
                &mut w,
                &[iri("urn:d", "urn:target"), lit("urn:c", "urn:target")],
                "test",
            )
            .unwrap();
        });
        w.join().unwrap();
        assert_eq!(
            single_reference_candidates_as_of(&c, "urn:link", "urn:target", 2, old).unwrap(),
            result
        );
        c.execute_batch("ROLLBACK; BEGIN").unwrap();
        let now = super::super::current_snapshot_tx(&c).unwrap();
        let result =
            single_reference_candidates_as_of(&c, "urn:link", "urn:target", 10, now).unwrap();
        assert_eq!(result.candidates.len(), 2);
        assert!(!result.has_more && !result.has_malformed_possible_match);
        assert!(
            single_reference_candidates_as_of(&c, "urn:link", "urn:target", 10, old)
                .unwrap()
                .has_malformed_possible_match
        );
        c.execute_batch("ROLLBACK; DROP INDEX idx_cur_pos; BEGIN")
            .unwrap();
        assert!(single_reference_candidates_as_of(&c, "urn:link", "urn:target", 10, now).is_err());
        c.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn keyset_crosses_1024_and_preserves_snapshot_and_global_anomalies() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paged.sqlite");
        let mut conn = crate::eavto::initialize_db(&path).unwrap();
        let mut triples: Vec<Triple> = (0..1031)
            .map(|n| iri(&format!("urn:item:{n:04}"), "urn:target"))
            .collect();
        triples.push(lit("urn:zz-invalid", "urn:target"));
        triples.push(iri("urn:item:1028", "urn:other"));
        store::assert_triples(&mut conn, &triples, "test").unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        assert!(single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            None,
            1024,
            snapshot
        )
        .is_err());
        conn.execute_batch("BEGIN").unwrap();
        let first = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            None,
            1024,
            snapshot,
        )
        .unwrap();
        assert_eq!(first.candidates.len(), 1024);
        assert!(first.has_more && first.has_malformed_possible_match);
        let cursor = first.candidates.last().unwrap().subject.clone();
        let writer_path = path.clone();
        std::thread::spawn(move || {
            let mut writer = Connection::open(writer_path).unwrap();
            writer
                .busy_timeout(std::time::Duration::from_secs(3))
                .unwrap();
            store::retract_triples(
                &mut writer,
                &[
                    iri("urn:item:1029", "urn:target"),
                    lit("urn:zz-invalid", "urn:target"),
                ],
                "test",
            )
            .unwrap();
        })
        .join()
        .unwrap();
        let second = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            Some(&cursor),
            1024,
            snapshot,
        )
        .unwrap();
        assert_eq!(second.candidates.len(), 7);
        assert!(!second.has_more && second.has_malformed_possible_match);
        assert!(second
            .candidates
            .iter()
            .any(|item| item.subject == "urn:item:1028" && item.has_multiple_values));
        assert!(second
            .candidates
            .iter()
            .any(|item| item.subject == "urn:item:1029"));
        conn.execute_batch("ROLLBACK; BEGIN").unwrap();
        let now = super::super::current_snapshot_tx(&conn).unwrap();
        let historical = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            Some(&cursor),
            1024,
            snapshot,
        )
        .unwrap();
        assert_eq!(historical, second);
        let current = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            Some(&cursor),
            1024,
            now,
        )
        .unwrap();
        assert_eq!(current.candidates.len(), 6);
        assert!(!current.has_malformed_possible_match);
        assert!(single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            Some(" "),
            10,
            now
        )
        .is_err());
        conn.execute_batch("ROLLBACK; DROP INDEX idx_cur_pos; BEGIN")
            .unwrap();
        assert!(single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            None,
            10,
            now
        )
        .is_err());
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn keyset_reports_invalid_subject_and_mixed_values_outside_page() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = crate::eavto::initialize_db(&dir.path().join("invalid.sqlite")).unwrap();
        store::assert_triples(
            &mut conn,
            &[
                iri("urn:a", "urn:target"),
                iri("urn:z", "urn:target"),
                lit("urn:z", "different"),
                iri(" ", "urn:target"),
            ],
            "test",
        )
        .unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        let first = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            None,
            1,
            snapshot,
        )
        .unwrap();
        assert!(first.has_malformed_possible_match);
        let last = single_reference_candidates_page_as_of(
            &conn,
            "urn:link",
            "urn:target",
            Some("urn:a"),
            10,
            snapshot,
        )
        .unwrap();
        assert!(last.has_malformed_possible_match);
        assert_eq!(last.candidates.len(), 1);
        assert!(last.candidates[0].has_multiple_values && last.candidates[0].has_non_iri_value);
        conn.execute_batch("ROLLBACK").unwrap();
    }
}
