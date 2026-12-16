use rusqlite::{params, Connection};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// Latest transaction for the field, including a retraction when absent.
#[derive(Clone, PartialEq, Eq)]
pub struct BoundedLiteralState {
    pub value: Option<String>,
    pub revision_tx: Option<i64>,
}

impl std::fmt::Debug for BoundedLiteralState {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("BoundedLiteralState")
            .field("has_value", &self.value.is_some())
            .field("revision_tx", &self.revision_tx)
            .finish()
    }
}

const BOUNDED_LITERAL_METADATA_SQL: &str =
    "SELECT rowid, object_type, typeof(object_value), octet_length(object_value)
         FROM triples
         WHERE subject = ?1 AND predicate = ?2 AND retracted = 0
           AND tx = (SELECT MAX(tx) FROM triples WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3)
         LIMIT 2";

const BOUNDED_REFERENCE_METADATA_SQL: &str =
    "SELECT rowid, object_type, typeof(object), octet_length(object)
         FROM triples
         WHERE subject = ?1 AND predicate = ?2 AND retracted = 0
           AND tx = (SELECT MAX(tx) FROM triples WHERE subject = ?1 AND predicate = ?2 AND tx <= ?3)
         LIMIT 2";

// @traceability-gap Generic Core bounded-literal capability needs its own
// linked Core story and acceptance criterion.
/// Read at most one literal at a fixed snapshot, checking its UTF-8 byte
/// length inside SQLite before allocating the value in the caller. The caller
/// must hold a read or write transaction throughout this operation. Multiple
/// active values, non-text objects, and oversized values fail closed.
pub fn bounded_single_literal_as_of(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    snapshot_tx: i64,
    max_bytes: usize,
) -> Result<Option<String>> {
    bounded_single_literal_as_of_inner(conn, subject, predicate, snapshot_tx, max_bytes)
        .map(|state| state.value)
        .map_err(|_| "bounded literal read failed".into())
}

/// A versioned bounded read suitable for CAS, including absent-row revisions.
pub fn bounded_literal_state_as_of(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    snapshot_tx: i64,
    max_bytes: usize,
) -> Result<BoundedLiteralState> {
    bounded_single_literal_as_of_inner(conn, subject, predicate, snapshot_tx, max_bytes)
        .map_err(|_| "bounded literal read failed".into())
}

/// Versioned read restricted to untagged `xsd:string` values.
pub fn bounded_string_literal_state_as_of(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    snapshot_tx: i64,
    max_bytes: usize,
) -> Result<BoundedLiteralState> {
    let check = || -> Result<BoundedLiteralState> {
        let state =
            bounded_single_literal_as_of_inner(conn, subject, predicate, snapshot_tx, max_bytes)?;
        if state.value.is_some() {
            let valid: bool = conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate=?2
                 AND tx=?3 AND retracted=0 AND object_type='literal'
                 AND object_datatype='xsd:string' AND object_language IS NULL)",
                params![subject, predicate, state.revision_tx],
                |row| row.get(0),
            )?;
            if !valid {
                return Err("invalid bounded string datatype".into());
            }
        }
        Ok(state)
    };
    check().map_err(|_| "bounded string read failed".into())
}

/// Versioned read of at most one IRI, without loading oversized references.
pub fn bounded_reference_state_as_of(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    snapshot_tx: i64,
    max_bytes: usize,
) -> Result<BoundedLiteralState> {
    let read = || -> Result<BoundedLiteralState> {
        if conn.is_autocommit() || subject.is_empty() || predicate.is_empty() || snapshot_tx < 0 {
            return Err("invalid bounded reference arguments".into());
        }
        let encoding: String = conn.query_row("PRAGMA encoding", [], |row| row.get(0))?;
        if !encoding.eq_ignore_ascii_case("UTF-8")
            || snapshot_tx > super::current_snapshot_tx(conn)?
        {
            return Err("invalid bounded reference snapshot".into());
        }
        let revision_tx: Option<i64> = conn.query_row(
            "SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate=?2 AND tx<=?3",
            params![subject, predicate, snapshot_tx],
            |row| row.get(0),
        )?;
        let mut stmt = conn.prepare(BOUNDED_REFERENCE_METADATA_SQL)?;
        let mut rows = stmt.query(params![subject, predicate, snapshot_tx])?;
        let Some(row) = rows.next()? else {
            return Ok(BoundedLiteralState {
                value: None,
                revision_tx,
            });
        };
        let rowid: i64 = row.get(0)?;
        let object_type: String = row.get(1)?;
        let storage_type: String = row.get(2)?;
        let length: Option<i64> = row.get(3)?;
        if rows.next()?.is_some() || object_type != "iri" || storage_type != "text" {
            return Err("invalid bounded reference".into());
        }
        let length = length.ok_or("invalid bounded reference")?;
        if length < 0 || u64::try_from(length)? > u64::try_from(max_bytes)? {
            return Err("bounded reference exceeds limit".into());
        }
        let value: String = conn.query_row(
            "SELECT object FROM triples WHERE rowid=?1",
            [rowid],
            |row| row.get(0),
        )?;
        Ok(BoundedLiteralState {
            value: Some(value),
            revision_tx,
        })
    };
    read().map_err(|_| "bounded reference read failed".into())
}

fn bounded_single_literal_as_of_inner(
    conn: &Connection,
    subject: &str,
    predicate: &str,
    snapshot_tx: i64,
    max_bytes: usize,
) -> Result<BoundedLiteralState> {
    if conn.is_autocommit() || subject.is_empty() || predicate.is_empty() || snapshot_tx < 0 {
        return Err("invalid bounded literal arguments or missing transaction".into());
    }
    let encoding: String = conn.query_row("PRAGMA encoding", [], |row| row.get(0))?;
    if !encoding.eq_ignore_ascii_case("UTF-8") {
        return Err("bounded literal requires a UTF-8 database".into());
    }
    if snapshot_tx > super::current_snapshot_tx(conn)? {
        return Err("bounded literal snapshot is in the future".into());
    }
    let revision_tx: Option<i64> = conn.query_row(
        "SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate=?2 AND tx<=?3",
        params![subject, predicate, snapshot_tx],
        |row| row.get(0),
    )?;
    let mut stmt = conn.prepare(BOUNDED_LITERAL_METADATA_SQL)?;
    let mut rows = stmt.query(params![subject, predicate, snapshot_tx])?;
    let Some(row) = rows.next()? else {
        return Ok(BoundedLiteralState {
            value: None,
            revision_tx,
        });
    };
    let rowid: i64 = row.get(0)?;
    let object_type: String = row.get(1)?;
    let value_type: String = row.get(2)?;
    let length: Option<i64> = row.get(3)?;
    if rows.next()?.is_some() {
        return Err("bounded literal has multiple active values".into());
    }
    if object_type != "literal" || value_type != "text" {
        return Err("bounded literal is not text".into());
    }
    let length = length.ok_or("bounded literal has no byte length")?;
    if length < 0 || u64::try_from(length)? > u64::try_from(max_bytes)? {
        return Err("bounded literal exceeds byte limit".into());
    }
    let value: String = conn.query_row(
        "SELECT object_value FROM triples WHERE rowid = ?1",
        [rowid],
        |row| row.get(0),
    )?;
    Ok(BoundedLiteralState {
        value: Some(value),
        revision_tx,
    })
}

/// Compare a single bounded text literal and replace or retract it atomically.
/// The transaction is opened with an immediate writer lock. The supplied
/// datatype must be `xsd:string` and match the existing value; language-tagged
/// values are rejected. Other datatypes may normalize their lexical value.
/// A mismatch of either the expected value or field revision returns
/// `Ok(false)` without writing. Retraction revisions prevent absent-row ABA.
pub fn compare_and_swap_bounded_literal(
    conn: &mut Connection,
    subject: &str,
    predicate: &str,
    datatype: &str,
    expected: Option<&str>,
    expected_revision: Option<i64>,
    replacement: Option<&str>,
    max_bytes: usize,
    origin: &str,
) -> std::result::Result<bool, String> {
    use crate::eavto::{store, Object, Triple};

    if datatype != "xsd:string"
        || origin.is_empty()
        || expected.is_some_and(|value| value.len() > max_bytes)
        || replacement.is_some_and(|value| value.len() > max_bytes)
    {
        return Err("invalid bounded literal compare-and-swap arguments".into());
    }
    store::with_transaction(conn, |conn| {
        let snapshot = super::current_snapshot_tx(conn).map_err(|e| e.to_string())?;
        let state = bounded_literal_state_as_of(conn, subject, predicate, snapshot, max_bytes)
            .map_err(|e| e.to_string())?;
        let current = state.value;
        if let Some(ref value) = current {
            let matches_metadata: bool = conn
                .query_row(
                    "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate=?2
                 AND tx=(SELECT MAX(tx) FROM triples WHERE subject=?1 AND predicate=?2 AND tx<=?3)
                 AND retracted=0 AND object_type='literal' AND object_value=?4
                 AND object_datatype=?5 AND object_language IS NULL)",
                    params![subject, predicate, snapshot, value, datatype],
                    |row| row.get(0),
                )
                .map_err(|e| e.to_string())?;
            if !matches_metadata {
                return Err("bounded literal datatype or language mismatch".into());
            }
        }
        if current.as_deref() != expected || state.revision_tx != expected_revision {
            return Ok(false);
        }
        if expected == replacement {
            return Ok(true);
        }
        let fact = |value: &str| {
            Triple::new(
                subject,
                predicate,
                Object::Literal {
                    value: value.into(),
                    datatype: Some(datatype.into()),
                    language: None,
                },
            )
        };
        if let Some(value) = current.as_deref() {
            store::retract_triples(conn, &[fact(value)], origin).map_err(|e| e.to_string())?;
        }
        if let Some(value) = replacement {
            store::assert_triples(conn, &[fact(value)], origin).map_err(|e| e.to_string())?;
        }
        Ok(true)
    })
    .map_err(|_| "bounded literal transaction failed".into())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};

    fn fact(value: &str) -> Triple {
        Triple::new(
            "test:subject",
            "test:property",
            Object::Literal {
                value: value.into(),
                datatype: None,
                language: None,
            },
        )
    }

    fn state(conn: &Connection) -> BoundedLiteralState {
        conn.execute_batch("BEGIN").unwrap();
        let snapshot = super::super::current_snapshot_tx(conn).unwrap();
        let result = bounded_literal_state_as_of(conn, "test:s", "test:p", snapshot, 10).unwrap();
        conn.execute_batch("ROLLBACK").unwrap();
        result
    }

    #[test]
    fn checks_bytes_before_returning_and_respects_snapshot() {
        let mut conn = setup_test_db();
        let old = store::assert_triples(&mut conn, &[fact("é")], "test").unwrap();
        let new = store::assert_triples(&mut conn, &[fact("abcd")], "test").unwrap();
        assert!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", old, 2).is_err()
        );
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", old, 2)
                .unwrap()
                .as_deref(),
            Some("é")
        );
        assert!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", old, 1).is_err()
        );
        assert!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", new, 3).is_err()
        );
        assert_eq!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", new, 4)
                .unwrap()
                .as_deref(),
            Some("abcd")
        );
        assert!(
            bounded_single_literal_as_of(&conn, "test:absent", "test:property", new, 4)
                .unwrap()
                .is_none()
        );
        assert!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", new + 1, 4)
                .is_err()
        );
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn rejects_multiple_active_values() {
        let mut conn = setup_test_db();
        let tx = store::assert_triples(&mut conn, &[fact("a"), fact("b")], "test").unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(
            bounded_single_literal_as_of(&conn, "test:subject", "test:property", tx, 20).is_err()
        );
        conn.execute_batch("ROLLBACK").unwrap();
    }

    fn assert_metadata_only_plan(conn: &Connection, sql: &str, value_column: i64) {
        let mut stmt = conn.prepare(&format!("EXPLAIN {sql}")).unwrap();
        let ops = stmt
            .query_map(params!["test:s", "test:p", 0], |row| {
                Ok((
                    row.get::<_, String>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, i64>(3)?,
                    row.get::<_, i64>(6)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap();
        let triples_root: i64 = conn
            .query_row(
                "SELECT rootpage FROM sqlite_master WHERE name='triples'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        let table_cursors: Vec<i64> = ops
            .iter()
            .filter_map(|(opcode, cursor, root, _)| {
                (opcode == "OpenRead" && *root == triples_root).then_some(*cursor)
            })
            .collect();
        assert!(!table_cursors.is_empty());
        // OPFLAG_BYTELENARG (0xc0) directs OP_Column to use the record
        // header for octet_length(), without loading the value contents.
        let reads: Vec<_> = ops
            .iter()
            .filter(|(opcode, cursor, column, _)| {
                opcode == "Column" && table_cursors.contains(cursor) && *column == value_column
            })
            .collect();
        assert!(reads.iter().any(|(_, _, _, flags)| flags & 0xc0 == 0xc0));
        assert!(reads.iter().all(|(_, _, _, flags)| flags & 0x80 == 0x80));
    }

    #[test]
    fn sqlite_reads_value_length_from_record_metadata() {
        let conn = setup_test_db();
        assert_metadata_only_plan(&conn, BOUNDED_LITERAL_METADATA_SQL, 3);
        assert_metadata_only_plan(&conn, BOUNDED_REFERENCE_METADATA_SQL, 2);
    }

    #[test]
    fn production_schema_also_uses_metadata_only_plan() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../../assets/schema.sql"))
            .unwrap();
        // This index is installed by the normal Core startup migration.
        conn.execute_batch(
            "CREATE INDEX IF NOT EXISTS idx_spr ON triples(subject, predicate, retracted, tx)",
        )
        .unwrap();
        assert_metadata_only_plan(&conn, BOUNDED_LITERAL_METADATA_SQL, 3);
        assert_metadata_only_plan(&conn, BOUNDED_REFERENCE_METADATA_SQL, 2);
    }

    #[test]
    fn bounded_reference_enforces_size_type_and_snapshot() {
        let mut conn = setup_test_db();
        let reference = Triple::new("test:s", "test:ref", Object::Iri("test:target".into()));
        let tx = store::assert_triples(&mut conn, &[reference], "test").unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert!(bounded_reference_state_as_of(&conn, "test:s", "test:ref", tx, 10).is_err());
        assert_eq!(
            bounded_reference_state_as_of(&conn, "test:s", "test:ref", tx, 11)
                .unwrap()
                .value
                .as_deref(),
            Some("test:target")
        );
        assert!(
            bounded_reference_state_as_of(&conn, "test:missing", "test:ref", tx, 11)
                .unwrap()
                .value
                .is_none()
        );
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn rejects_utf16_database_before_reading() {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch("PRAGMA encoding='UTF-16le'; BEGIN")
            .unwrap();
        assert!(bounded_single_literal_as_of(&conn, "test:s", "test:p", 0, 1).is_err());
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn debug_output_never_exposes_literal_content() {
        let state = BoundedLiteralState {
            value: Some("synthetic-private-value".into()),
            revision_tx: Some(7),
        };
        let rendered = format!("{state:?}");
        assert!(!rendered.contains("synthetic-private-value"));
        assert!(rendered.contains("has_value: true"));
    }

    #[test]
    fn compare_and_swap_is_transactional_and_checks_expected_value() {
        let mut conn = setup_test_db();
        let swap = |conn: &mut Connection, old, revision, new| {
            compare_and_swap_bounded_literal(
                conn,
                "test:s",
                "test:p",
                "xsd:string",
                old,
                revision,
                new,
                10,
                "test",
            )
        };
        assert!(swap(&mut conn, None, None, Some("one")).unwrap());
        let first = state(&conn).revision_tx;
        assert!(!swap(&mut conn, None, None, Some("other")).unwrap());
        assert!(!swap(&mut conn, Some("other"), first, None).unwrap());
        assert!(swap(&mut conn, Some("one"), first, Some("two")).unwrap());
        let second = state(&conn).revision_tx;
        assert!(swap(&mut conn, Some("two"), second, Some("one")).unwrap());
        let third = state(&conn).revision_tx;
        assert!(!swap(&mut conn, Some("one"), first, Some("old")).unwrap());
        assert!(swap(&mut conn, Some("one"), third, None).unwrap());
        let absent_revision = state(&conn).revision_tx;
        assert!(absent_revision.is_some());
        assert!(!swap(&mut conn, None, None, Some("old")).unwrap());
        assert!(swap(&mut conn, None, absent_revision, None).unwrap());
        assert!(swap(&mut conn, None, absent_revision, Some("elevenbytes")).is_err());
        assert!(compare_and_swap_bounded_literal(
            &mut conn,
            "test:s",
            "test:p",
            "xsd:dateTime",
            None,
            None,
            Some("2000-01-01T00:00:00Z"),
            40,
            "test"
        )
        .is_err());
    }

    #[test]
    fn concurrent_writers_cannot_both_replace_same_revision() {
        use std::sync::{Arc, Barrier};
        use std::time::Duration;

        let mut fixture = setup_test_db();
        assert!(compare_and_swap_bounded_literal(
            &mut fixture,
            "test:s",
            "test:p",
            "xsd:string",
            None,
            None,
            Some("old"),
            10,
            "test"
        )
        .unwrap());
        let old_revision = state(&fixture).revision_tx;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fixture.sqlite");
        fixture
            .execute("VACUUM INTO ?1", [path.to_str().unwrap()])
            .unwrap();
        let barrier = Arc::new(Barrier::new(2));
        let threads: Vec<_> = ["first", "second"]
            .into_iter()
            .map(|replacement| {
                let path = path.clone();
                let barrier = barrier.clone();
                std::thread::spawn(move || {
                    let mut conn = Connection::open(path).unwrap();
                    conn.busy_timeout(Duration::from_secs(5)).unwrap();
                    barrier.wait();
                    compare_and_swap_bounded_literal(
                        &mut conn,
                        "test:s",
                        "test:p",
                        "xsd:string",
                        Some("old"),
                        old_revision,
                        Some(replacement),
                        10,
                        "test",
                    )
                    .unwrap()
                })
            })
            .collect();
        let applied = threads
            .into_iter()
            .map(|thread| thread.join().unwrap())
            .filter(|applied| *applied)
            .count();
        assert_eq!(applied, 1);
    }
}
