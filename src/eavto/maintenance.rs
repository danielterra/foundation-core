//! Bounded maintenance operations for the EAVTO triple store.

use crate::eavto::connection::DbError;
use rusqlite::{params, Connection};

pub const MAX_SUPERSEDED_PURGE_BATCH: usize = 500;

const SUPERSEDED_CREATED_AT_INDEX: &str = "idx_triples_superseded_created_at";

/// Adds the partial index used to seek old, superseded facts without scanning
/// the full triple store. Call this as a low-priority background write.
pub fn ensure_superseded_created_at_index(conn: &Connection) -> Result<bool, DbError> {
    let exists = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name=?1)",
        [SUPERSEDED_CREATED_AT_INDEX],
        |row| row.get::<_, bool>(0),
    )?;
    conn.execute_batch(&format!(
        "CREATE INDEX IF NOT EXISTS {SUPERSEDED_CREATED_AT_INDEX}
         ON triples(created_at) WHERE is_current = 0;"
    ))?;
    Ok(!exists)
}

/// Deletes at most 500 superseded facts older than `cutoff_ms` in one atomic
/// batch. The caller schedules each batch independently so foreground writes
/// can run between them.
pub fn purge_superseded_before(
    conn: &mut Connection,
    cutoff_ms: i64,
    limit: usize,
) -> Result<usize, String> {
    if limit == 0 || limit > MAX_SUPERSEDED_PURGE_BATCH {
        return Err(format!(
            "purge batch size must be between 1 and {MAX_SUPERSEDED_PURGE_BATCH}"
        ));
    }

    crate::eavto::with_transaction(conn, |conn| {
        conn.execute(
            "DELETE FROM triples
             WHERE rowid IN (
                 SELECT rowid FROM triples
                 WHERE is_current = 0 AND created_at < ?1
                 ORDER BY created_at ASC
                 LIMIT ?2
             )",
            params![cutoff_ms, limit as i64],
        )
        .map_err(|error| error.to_string())
    })
}

/// Checks whether any superseded facts remain before the cutoff.
pub fn has_superseded_before(conn: &Connection, cutoff_ms: i64) -> Result<bool, DbError> {
    conn.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM triples
            WHERE is_current = 0 AND created_at < ?1
            LIMIT 1
         )",
        [cutoff_ms],
        |row| row.get(0),
    )
    .map_err(DbError::ConnectionError)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;

    fn insert_fact(
        conn: &Connection,
        subject: &str,
        value: &str,
        tx: i64,
        created_at: i64,
        is_current: i64,
    ) {
        conn.execute(
            "INSERT OR IGNORE INTO origins(id, name) VALUES (1, 'test')",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO transactions(tx, origin, created_at) VALUES (?1, 'test', 1)",
            [tx],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO triples
             (subject, predicate, object_value, object_type, tx, origin_id, created_at, retracted, is_current)
             VALUES (?1, 'test:value', ?2, 'literal', ?3, 1, ?4, 0, ?5)",
            params![subject, value, tx, created_at, is_current],
        )
        .unwrap();
    }

    #[test]
    fn partial_created_at_index_supports_candidate_seek() {
        let conn = setup_test_db();
        ensure_superseded_created_at_index(&conn).unwrap();

        let plan = conn
            .prepare(
                "EXPLAIN QUERY PLAN SELECT rowid FROM triples
                 WHERE is_current = 0 AND created_at < ?1
                 ORDER BY created_at ASC LIMIT ?2",
            )
            .unwrap()
            .query_map(params![100_i64, 500_i64], |row| row.get::<_, String>(3))
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap()
            .join(" ");

        assert!(plan.contains(SUPERSEDED_CREATED_AT_INDEX), "{plan}");
    }

    #[test]
    fn purge_is_bounded_preserves_current_and_can_resume() {
        let mut conn = setup_test_db();
        ensure_superseded_created_at_index(&conn).unwrap();
        for index in 0..MAX_SUPERSEDED_PURGE_BATCH + 3 {
            insert_fact(
                &conn,
                &format!("test:old-{index}"),
                "old",
                index as i64,
                1,
                0,
            );
        }
        insert_fact(&conn, "test:current", "current", 10_000, 1, 1);
        insert_fact(&conn, "test:new", "new", 10_001, 10_000, 0);

        assert!(has_superseded_before(&conn, 100).unwrap());
        assert_eq!(purge_superseded_before(&mut conn, 100, 500).unwrap(), 500);
        assert_eq!(purge_superseded_before(&mut conn, 100, 500).unwrap(), 3);
        assert!(!has_superseded_before(&conn, 100).unwrap());
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE subject='test:current'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1
        );
        assert_eq!(purge_superseded_before(&mut conn, 100, 500).unwrap(), 0);
    }

    #[test]
    fn purge_rejects_unbounded_or_empty_batch() {
        let mut conn = setup_test_db();
        assert!(purge_superseded_before(&mut conn, 100, 0).is_err());
        assert!(purge_superseded_before(&mut conn, 100, 501).is_err());
    }
}
