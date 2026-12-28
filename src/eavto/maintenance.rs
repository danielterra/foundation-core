//! Bounded maintenance operations for the EAVTO triple store.

use crate::eavto::connection::DbError;
use rusqlite::{params, Connection};

pub const MAX_SUPERSEDED_PURGE_BATCH: usize = 500;

const SUPERSEDED_CREATED_AT_INDEX: &str = "idx_triples_superseded_created_at";

// @ac foundation:AcceptanceCriterion_1798427914560
// A candidate at or below the watermark stops being an anchor only if a newer
// fact exists at or below that watermark. Seek that transaction range separately
// for each stored retraction value, matching the idx_spr column order. Looking up
// MAX(tx) without the retracted key can rescan the entire relationship for every
// candidate when SQLite has no selectivity statistics. Each recursive step
// jumps to the next stored retraction value instead of scanning duplicates.
const PURGE_ELIGIBLE: &str = "
    WHERE candidate.is_current = 0 AND candidate.created_at < ?1
      AND NOT EXISTS (
        SELECT 1 FROM temp.replay_history_floors floor
        WHERE floor.predicate = candidate.predicate
          AND (
            candidate.tx > floor.watermark
            OR NOT EXISTS (
              WITH RECURSIVE flags(value) AS (
                SELECT (
                  SELECT versions.retracted FROM triples versions INDEXED BY idx_spr
                  WHERE versions.subject = candidate.subject AND versions.predicate = candidate.predicate
                  ORDER BY versions.retracted LIMIT 1
                )
                UNION ALL
                SELECT (
                  SELECT versions.retracted FROM triples versions INDEXED BY idx_spr
                  WHERE versions.subject = candidate.subject AND versions.predicate = candidate.predicate
                    AND versions.retracted > flags.value
                  ORDER BY versions.retracted LIMIT 1
                )
                FROM flags WHERE flags.value IS NOT NULL
              )
              SELECT 1 FROM flags flag
              WHERE flag.value IS NOT NULL AND EXISTS (
                SELECT 1 FROM triples newer INDEXED BY idx_spr
                WHERE newer.subject = candidate.subject
                  AND newer.predicate = candidate.predicate
                  AND newer.retracted = flag.value
                  AND newer.tx > candidate.tx AND newer.tx <= floor.watermark
              )
            )
          )
      )";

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
    replay_floors: &[(String, i64)],
) -> Result<usize, String> {
    if limit == 0 || limit > MAX_SUPERSEDED_PURGE_BATCH {
        return Err(format!(
            "purge batch size must be between 1 and {MAX_SUPERSEDED_PURGE_BATCH}"
        ));
    }

    crate::eavto::with_transaction(conn, |conn| {
        replace_replay_floors(conn, replay_floors)?;
        conn.execute(
            &format!(
                "DELETE FROM triples
             WHERE rowid IN (
                 SELECT candidate.rowid FROM triples candidate
                 {PURGE_ELIGIBLE}
                 ORDER BY candidate.created_at ASC
                 LIMIT ?2
             )"
            ),
            params![cutoff_ms, limit as i64],
        )
        .map_err(|error| error.to_string())
    })
}

/// Checks whether any superseded facts remain before the cutoff.
pub fn has_superseded_before(
    conn: &Connection,
    cutoff_ms: i64,
    replay_floors: &[(String, i64)],
) -> Result<bool, DbError> {
    replace_replay_floors(conn, replay_floors).map_err(DbError::SchemaError)?;
    conn.query_row(
        &format!(
            "SELECT EXISTS(
            SELECT 1 FROM triples candidate
            {PURGE_ELIGIBLE}
            LIMIT 1
         )"
        ),
        [cutoff_ms],
        |row| row.get(0),
    )
    .map_err(DbError::ConnectionError)
}

fn replace_replay_floors(conn: &Connection, replay_floors: &[(String, i64)]) -> Result<(), String> {
    conn.execute_batch(
        "CREATE TEMP TABLE IF NOT EXISTS replay_history_floors (
            predicate TEXT PRIMARY KEY,
            watermark INTEGER NOT NULL
         );
         DELETE FROM temp.replay_history_floors;",
    )
    .map_err(|error| error.to_string())?;
    let mut insert = conn
        .prepare("INSERT INTO temp.replay_history_floors(predicate, watermark) VALUES (?1, ?2)")
        .map_err(|error| error.to_string())?;
    for (predicate, watermark) in replay_floors {
        if predicate.trim().is_empty() || *watermark < 0 {
            return Err("invalid calculated-property replay floor".into());
        }
        insert
            .execute(params![predicate, watermark])
            .map_err(|error| error.to_string())?;
    }
    Ok(())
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

    fn insert_relation(
        conn: &Connection,
        subject: &str,
        predicate: &str,
        object: &str,
        tx: i64,
        created_at: i64,
        retracted: i64,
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
             (subject, predicate, object, object_type, tx, origin_id, created_at, retracted, is_current)
             VALUES (?1, ?2, ?3, 'iri', ?4, 1, ?5, ?6, ?7)",
            params![subject, predicate, object, tx, created_at, retracted, is_current],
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

        assert!(has_superseded_before(&conn, 100, &[]).unwrap());
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &[]).unwrap(),
            500
        );
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &[]).unwrap(),
            3
        );
        assert!(!has_superseded_before(&conn, 100, &[]).unwrap());
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE subject='test:current'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1
        );
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &[]).unwrap(),
            0
        );
    }

    #[test]
    fn purge_seeks_between_candidate_and_anchor_with_dense_protected_history() {
        use rusqlite::StatementStatus::VmStep;

        let mut conn = setup_test_db();
        ensure_superseded_created_at_index(&conn).unwrap();
        for index in 0..5_500 {
            insert_relation(
                &conn,
                "test:dense",
                "test:protected",
                &format!("test:anchor-{index}"),
                6_000,
                1,
                0,
                0,
            );
        }
        for (subject, tx, created_at, is_current) in [
            ("test:unrelated", 6_000, 1, 0),
            ("test:at-cutoff", 7_001, 100, 0),
            ("test:current", 7_002, 1, 1),
        ] {
            insert_fact(&conn, subject, "value", tx, created_at, is_current);
        }
        insert_relation(
            &conn,
            "test:dense",
            "test:protected",
            "test:old",
            5_999,
            1,
            0,
            0,
        );
        insert_relation(
            &conn,
            "test:dense",
            "test:protected",
            "test:later",
            6_001,
            1,
            1,
            0,
        );
        insert_relation(
            &conn,
            "test:historical",
            "test:protected",
            "test:earlier",
            8,
            1,
            0,
            0,
        );
        insert_relation(
            &conn,
            "test:historical",
            "test:protected",
            "test:anchor",
            9,
            1,
            7,
            0,
        );
        let floors = [("test:protected".into(), 6_000)];
        replace_replay_floors(&conn, &floors).unwrap();

        let mut selection = conn
            .prepare(&format!(
                "SELECT candidate.subject, candidate.tx FROM triples candidate {PURGE_ELIGIBLE}
                 ORDER BY candidate.created_at LIMIT 500"
            ))
            .unwrap();
        let mut rows = selection
            .query_map([100], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, i64>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        rows.sort();
        assert_eq!(
            rows,
            [
                ("test:dense".into(), 5_999),
                ("test:historical".into(), 8),
                ("test:unrelated".into(), 6_000),
            ]
        );
        let steps = selection.get_status(VmStep);
        eprintln!("dense purge candidate selection: {steps} SQLite VM steps");
        assert!(
            steps < 2_000_000,
            "unbounded repeated history scans: {steps} VM steps"
        );
        drop(selection);

        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &floors).unwrap(),
            3
        );
        assert!(!has_superseded_before(&conn, 100, &floors).unwrap());
        let count = conn
            .query_row(
                "SELECT COUNT(*) FROM triples WHERE subject GLOB 'test:*'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap();
        assert_eq!(count, 5_504);
    }

    #[test]
    fn purge_rejects_unbounded_or_empty_batch() {
        let mut conn = setup_test_db();
        assert!(purge_superseded_before(&mut conn, 100, 0, &[]).is_err());
        assert!(purge_superseded_before(&mut conn, 100, 501, &[]).is_err());
    }

    #[test]
    fn purge_retains_superseded_history_after_checkpoint_floor() {
        let mut conn = setup_test_db();
        ensure_superseded_created_at_index(&conn).unwrap();
        insert_fact(&conn, "t:old", "old", 4, 1, 0);
        insert_fact(&conn, "t:old", "replacement", 5, 1, 0);
        insert_fact(&conn, "t:current", "current", 6, 1, 1);

        let floors = vec![("test:value".into(), 4)];
        assert!(!has_superseded_before(&conn, 100, &floors).unwrap());
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &floors).unwrap(),
            0,
            "keep the as-of checkpoint anchor and every pending post-watermark event"
        );
        let retained: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM triples WHERE tx=5 AND is_current=0",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(retained, 1, "post-watermark history must remain replayable");
        let advanced = vec![("test:value".into(), 5)];
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &advanced).unwrap(),
            1,
            "after checkpoint advances, the old anchor can be purged"
        );
        assert!(!has_superseded_before(&conn, 100, &advanced).unwrap());
    }

    #[test]
    fn purge_keeps_only_active_predicate_anchor_and_pending_deltas_replayable() {
        let mut conn = setup_test_db();
        ensure_superseded_created_at_index(&conn).unwrap();

        // At watermark 1, these relations are present. The following TXs
        // retract one relation and replace the other.
        insert_relation(&conn, "t:removed", "test:related", "t:target", 1, 1, 0, 0);
        insert_relation(&conn, "t:replaced", "test:related", "t:old", 1, 1, 0, 0);
        insert_relation(&conn, "t:unrelated", "test:unrelated", "t:old", 1, 1, 0, 0);
        insert_relation(&conn, "t:removed", "test:related", "t:target", 2, 2, 1, 0);
        insert_relation(&conn, "t:replaced", "test:related", "t:old", 2, 2, 1, 0);
        insert_relation(&conn, "t:replaced", "test:related", "t:new", 2, 2, 0, 1);

        let floors = vec![("test:related".into(), 1)];
        assert_eq!(
            purge_superseded_before(&mut conn, 100, 500, &floors).unwrap(),
            1,
            "unrelated old facts remain purgeable despite the quiet COUNT checkpoint"
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE subject='t:removed' AND tx=1",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1,
            "retain the complete as-of-W relationship group as an anchor"
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE subject='t:unrelated'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0
        );

        let page = crate::eavto::query::replay_predicate_value_deltas(
            &conn,
            &["test:related".into()],
            1,
            None,
            500,
            50_000,
        )
        .unwrap();
        assert_eq!(page.transactions.len(), 1);
        let changes = &page.transactions[0].changes;
        let removed = changes
            .iter()
            .find(|change| change.subject == "t:removed")
            .unwrap();
        assert_eq!(
            removed.removed,
            vec![crate::eavto::Object::Iri("t:target".into())]
        );
        let replaced = changes
            .iter()
            .find(|change| change.subject == "t:replaced")
            .unwrap();
        assert_eq!(
            replaced.removed,
            vec![crate::eavto::Object::Iri("t:old".into())]
        );
        assert_eq!(
            replaced.added,
            vec![crate::eavto::Object::Iri("t:new".into())]
        );

        // Replaying from the same committed watermark is deterministic. Once
        // the watermark advances to the snapshot, replay cannot apply TX 2 again.
        let repeated = crate::eavto::query::replay_predicate_value_deltas(
            &conn,
            &["test:related".into()],
            1,
            Some(page.snapshot_tx),
            500,
            50_000,
        )
        .unwrap();
        assert_eq!(repeated.transactions, page.transactions);
        let caught_up = crate::eavto::query::replay_predicate_value_deltas(
            &conn,
            &["test:related".into()],
            page.processed_through_tx,
            None,
            500,
            50_000,
        )
        .unwrap();
        assert!(caught_up.transactions.is_empty());
    }
}
