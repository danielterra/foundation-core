use super::current_snapshot_tx;
use rusqlite::Connection;
type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Return up to two subjects that ever asserted a literal, including later
/// replacements and retractions. Permanent physical deletion cannot be recovered.
/// Caller must hold a serialized write transaction when using this for uniqueness.
pub fn historical_literal_subjects(
    conn: &Connection,
    predicate: &str,
    value: &str,
    datatype: &str,
) -> Result<Vec<String>> {
    if predicate.is_empty() || datatype.is_empty() {
        return Err("predicate and datatype are required".into());
    }
    let mut stmt = conn.prepare("SELECT DISTINCT subject FROM triples INDEXED BY idx_pos WHERE predicate=?1 AND object IS NULL AND object_value=?2 AND object_type='literal' AND object_datatype=?3 ORDER BY subject LIMIT 2")?;
    let values = stmt
        .query_map(rusqlite::params![predicate, value, datatype], |row| {
            row.get(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    Ok(values)
}

#[cfg(test)]
mod historical_literal_tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    fn literal(value: &str) -> Object {
        Object::Literal {
            value: value.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        }
    }
    #[test]
    fn history_includes_replaced_and_retracted_values() {
        let mut conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id)",
        )
        .unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new("test:first", "test:key", literal("key"))],
            "test",
        )
        .unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new("test:first", "test:key", literal("new"))],
            "test",
        )
        .unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new("test:second", "test:key", literal("key"))],
            "test",
        )
        .unwrap();
        store::retract_triples(
            &mut conn,
            &[Triple::new("test:second", "test:key", literal("key"))],
            "test",
        )
        .unwrap();
        assert_eq!(
            historical_literal_subjects(&conn, "test:key", "key", "xsd:string").unwrap(),
            vec!["test:first", "test:second"]
        );
        assert!(
            historical_literal_subjects(&conn, "test:key", "key", "xsd:integer")
                .unwrap()
                .is_empty()
        );
        let mut stmt=conn.prepare("EXPLAIN QUERY PLAN SELECT DISTINCT subject FROM triples INDEXED BY idx_pos WHERE predicate=?1 AND object IS NULL AND object_value=?2 AND object_type='literal' AND object_datatype=?3 ORDER BY subject LIMIT 2").unwrap();
        let plan: Vec<String> = stmt
            .query_map(rusqlite::params!["test:key", "key", "xsd:string"], |r| {
                r.get(3)
            })
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_pos") && s.contains("object_value")),
            "{plan:?}"
        );
    }
    #[test]
    fn historical_uniqueness_check_serializes_with_write_transaction() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("history.sqlite");
        let initial = crate::eavto::initialize_db(&path).unwrap();
        drop(initial);
        let barrier = std::sync::Arc::new(std::sync::Barrier::new(2));
        let mut threads = Vec::new();
        for subject in ["test:a", "test:b"] {
            let barrier = barrier.clone();
            let path = path.clone();
            threads.push(std::thread::spawn(move || {
                let mut conn = Connection::open(path).unwrap();
                conn.busy_timeout(std::time::Duration::from_secs(5))
                    .unwrap();
                barrier.wait();
                store::with_transaction(&mut conn, |conn| {
                    if !historical_literal_subjects(conn, "test:key", "key", "xsd:string")
                        .map_err(|e| e.to_string())?
                        .is_empty()
                    {
                        return Ok(false);
                    }
                    store::append_triples(
                        conn,
                        &[Triple::new(subject, "test:key", literal("key"))],
                        "test",
                    )
                    .map_err(|e| e.to_string())?;
                    Ok(true)
                })
                .unwrap()
            }));
        }
        assert_eq!(
            threads
                .into_iter()
                .map(|t| t.join().unwrap())
                .filter(|v| *v)
                .count(),
            1
        );
    }
}

/// A related subject and its unambiguous timestamp at a fixed transaction snapshot.
#[derive(Debug, Clone, PartialEq)]
pub struct RecentRelatedSubject {
    pub subject: String,
    pub timestamp: String,
    /// SQLite Julian day, normalized across timezone offsets, for tie comparison.
    pub instant: f64,
}

const RECENT_RELATED_SQL: &str = "WITH members AS (
        SELECT DISTINCT r.subject FROM triples r INDEXED BY idx_pos
        WHERE r.predicate=?1 AND r.object=?2 AND r.object_type='iri'
          AND r.tx <= ?4 AND r.retracted=0
          AND r.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=r.subject AND x.predicate=?1 AND x.tx<=?4)
    ), dates AS (
        SELECT m.subject, COUNT(t.tx) AS amount,
          SUM(CASE WHEN t.object_type='literal' AND t.object_datatype='xsd:dateTime'
            AND substr(t.object_value,1,19) GLOB '[0-9][0-9][0-9][0-9]-[0-9][0-9]-[0-9][0-9]T[0-9][0-9]:[0-9][0-9]:[0-9][0-9]'
            AND strftime('%Y-%m-%dT%H:%M:%S',julianday(substr(t.object_value,1,19)))=substr(t.object_value,1,19)
            AND julianday(t.object_value) IS NOT NULL
            AND (substr(t.object_value,-1)='Z' OR (substr(t.object_value,-6,1) IN ('+','-') AND substr(t.object_value,-5) GLOB '[0-9][0-9]:[0-9][0-9]' AND CAST(substr(t.object_value,-5,2) AS INTEGER)<=23 AND CAST(substr(t.object_value,-2) AS INTEGER)<=59))
            AND (length(t.object_value)=19+(CASE WHEN substr(t.object_value,-1)='Z' THEN 1 ELSE 6 END)
              OR (substr(t.object_value,20,1)='.' AND length(t.object_value)-20-(CASE WHEN substr(t.object_value,-1)='Z' THEN 1 ELSE 6 END) BETWEEN 1 AND 3
                AND substr(t.object_value,21,length(t.object_value)-20-(CASE WHEN substr(t.object_value,-1)='Z' THEN 1 ELSE 6 END)) NOT GLOB '*[^0-9]*'))
            THEN 1 ELSE 0 END) AS valid,
          MAX(t.object_value) AS timestamp, MAX(julianday(t.object_value)) AS instant
        FROM members m LEFT JOIN triples t ON t.subject=m.subject AND t.predicate=?3 AND t.retracted=0
          AND t.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=m.subject AND x.predicate=?3 AND x.tx<=?4)
        GROUP BY m.subject
    )
    SELECT subject,timestamp,instant,amount,valid FROM dates
    ORDER BY CASE WHEN amount=1 AND valid=1 THEN 1 ELSE 0 END, instant DESC, subject ASC LIMIT 2";

/// Returns up to two subjects pointing to `object`, newest timestamp first,
/// then subject IRI ascending. Both relationship and timestamp are evaluated
/// at `snapshot_tx`; missing, invalid, multivalued or sub-millisecond timestamps fail closed.
/// The two results can detect a tie but do not prove remote history completeness.
pub fn recent_related_subjects_as_of(
    conn: &Connection,
    relation_predicate: &str,
    object: &str,
    timestamp_predicate: &str,
    snapshot_tx: i64,
) -> Result<Vec<RecentRelatedSubject>> {
    let current = current_snapshot_tx(conn)?;
    if snapshot_tx < 0 || snapshot_tx > current {
        return Err("snapshot_tx must refer to an available transaction".into());
    }
    let mut stmt = conn.prepare(RECENT_RELATED_SQL)?;
    let mut rows = stmt.query(rusqlite::params![
        relation_predicate,
        object,
        timestamp_predicate,
        snapshot_tx
    ])?;
    let mut result = Vec::new();
    while let Some(row) = rows.next()? {
        let subject: String = row.get(0)?;
        let count: i64 = row.get(3)?;
        let valid: i64 = row.get(4)?;
        if count != 1 || valid != 1 {
            return Err("A related subject has missing, invalid or multiple timestamps".into());
        }
        result.push(RecentRelatedSubject {
            subject,
            timestamp: row.get(1)?,
            instant: row.get(2)?,
        });
    }
    Ok(result)
}

#[cfg(test)]
mod recent_related_tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    fn iri(subject: &str, predicate: &str, object: &str) -> Triple {
        Triple::new(subject, predicate, Object::Iri(object.into()))
    }
    fn date(subject: &str, timestamp: &str) -> Triple {
        Triple::new(subject, "test:time", Object::DateTime(timestamp.into()))
    }
    fn select(conn: &Connection, tx: i64) -> Result<Vec<RecentRelatedSubject>> {
        recent_related_subjects_as_of(conn, "test:relation", "test:parent", "test:time", tx)
    }
    fn setup_indexed_db() -> Connection {
        let conn = setup_test_db();
        conn.execute_batch(
            "CREATE INDEX idx_pos ON triples(predicate,object,object_value,subject,tx,origin_id);",
        )
        .unwrap();
        conn
    }

    #[test]
    fn snapshot_retractions_current_values_and_ties() {
        let mut conn = setup_indexed_db();
        store::assert_triples(
            &mut conn,
            &[
                iri("test:a", "test:relation", "test:parent"),
                iri("test:b", "test:relation", "test:parent"),
                iri("test:c", "test:relation", "test:parent"),
                date("test:a", "2026-01-01T02:00:00+02:00"),
                date("test:b", "2026-01-01T00:00:00Z"),
                date("test:c", "2025-12-30T00:00:00Z"),
            ],
            "test",
        )
        .unwrap();
        let snapshot = current_snapshot_tx(&conn).unwrap();
        let original = select(&conn, snapshot).unwrap();
        assert_eq!(
            original
                .iter()
                .map(|x| x.subject.as_str())
                .collect::<Vec<_>>(),
            ["test:a", "test:b"]
        );
        assert_eq!(original[0].instant, original[1].instant);
        store::assert_triples(&mut conn, &[date("test:c", "2026-01-03T00:00:00Z")], "test")
            .unwrap();
        store::retract_triples(
            &mut conn,
            &[iri("test:b", "test:relation", "test:parent")],
            "test",
        )
        .unwrap();
        assert_eq!(select(&conn, snapshot).unwrap(), original);
        let now = select(&conn, current_snapshot_tx(&conn).unwrap()).unwrap();
        assert_eq!(
            now.iter().map(|x| x.subject.as_str()).collect::<Vec<_>>(),
            ["test:c", "test:a"]
        );
        store::retract_triples(
            &mut conn,
            &[date("test:c", "2026-01-03T00:00:00+00:00")],
            "test",
        )
        .unwrap();
        assert!(
            select(&conn, current_snapshot_tx(&conn).unwrap()).is_err(),
            "{:?}",
            select(&conn, current_snapshot_tx(&conn).unwrap())
        );
    }

    #[test]
    fn missing_invalid_and_multivalued_dates_fail_closed() {
        for dates in [
            vec![],
            vec![Triple::new(
                "test:a",
                "test:time",
                Object::Literal {
                    value: "invalid".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )],
            vec![
                date("test:a", "2026-01-01T00:00:00Z"),
                date("test:a", "2026-01-02T00:00:00Z"),
            ],
        ] {
            let mut conn = setup_indexed_db();
            let mut triples = vec![iri("test:a", "test:relation", "test:parent")];
            triples.extend(dates);
            store::assert_triples(&mut conn, &triples, "test").unwrap();
            assert!(
                select(&conn, current_snapshot_tx(&conn).unwrap()).is_err(),
                "{:?}",
                select(&conn, current_snapshot_tx(&conn).unwrap())
            );
        }
    }

    #[test]
    fn indexed_plan_and_representative_volume() {
        let mut conn = setup_indexed_db();
        conn.execute_batch(
            "CREATE INDEX idx_spo ON triples(subject,predicate,object,object_value,tx,origin_id);",
        )
        .unwrap();
        let mut triples = Vec::new();
        for index in 0..10_000 {
            let subject = format!("test:item-{index:05}");
            triples.push(iri(
                &subject,
                "test:relation",
                if index < 5_000 {
                    "test:parent"
                } else {
                    "test:other"
                },
            ));
            triples.push(date(&subject, "2026-01-01T00:00:00Z"));
        }
        store::assert_triples(&mut conn, &triples, "test").unwrap();
        let snapshot = current_snapshot_tx(&conn).unwrap();
        let query = format!("EXPLAIN QUERY PLAN {RECENT_RELATED_SQL}");
        let mut statement = conn.prepare(&query).unwrap();
        let plan: Vec<String> = statement
            .query_map(
                rusqlite::params!["test:relation", "test:parent", "test:time", snapshot],
                |row| row.get(3),
            )
            .unwrap()
            .map(|row| row.unwrap())
            .collect();
        assert!(plan.iter().any(|line| line.contains("idx_pos")), "{plan:?}");
        assert!(
            plan.iter()
                .any(|line| line.contains("idx_spo") || line.contains("idx_spr")),
            "{plan:?}"
        );
        let started = std::time::Instant::now();
        let result = select(&conn, snapshot).unwrap();
        eprintln!(
            "5,000 related subjects: {:?}; query plan: {plan:?}",
            started.elapsed()
        );
        assert_eq!(result.len(), 2);
    }

    #[test]
    fn strict_timezone_precision_and_index_requirement() {
        for invalid in [
            "2026-01-01T00:00:00",
            "2026-02-30T00:00:00Z",
            "2026-01-01 00:00:00Z",
            "2026-01-01T00:00:00.0001Z",
            "2026-01-01T00:00:00+99:00",
        ] {
            let mut conn = setup_indexed_db();
            store::assert_triples(
                &mut conn,
                &[
                    iri("test:private", "test:relation", "test:parent"),
                    date("test:private", "2026-01-01T00:00:00Z"),
                ],
                "test",
            )
            .unwrap();
            conn.execute("UPDATE triples SET object_value=?1 WHERE subject='test:private' AND predicate='test:time'", [invalid]).unwrap();
            let error = select(&conn, current_snapshot_tx(&conn).unwrap())
                .unwrap_err()
                .to_string();
            assert!(!error.contains("test:private"), "{error}");
        }
        let mut conn = setup_indexed_db();
        store::assert_triples(
            &mut conn,
            &[
                iri("test:a", "test:relation", "test:parent"),
                iri("test:b", "test:relation", "test:parent"),
                date("test:a", "2026-01-01T03:00:00.123+03:00"),
                date("test:b", "2025-12-31T19:00:00.123-05:00"),
            ],
            "test",
        )
        .unwrap();
        let snapshot = current_snapshot_tx(&conn).unwrap();
        let result = select(&conn, snapshot).unwrap();
        assert_eq!(result[0].instant, result[1].instant);
        assert!(select(&conn, -1).is_err());
        assert!(select(&conn, snapshot + 1).is_err());
        conn.execute_batch("DROP INDEX idx_pos").unwrap();
        assert!(select(&conn, snapshot).is_err());
    }
}
