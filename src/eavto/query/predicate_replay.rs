use rusqlite::{params_from_iter, types::Value, Connection};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateReplayCursor {
    pub tx: i64,
    pub subject: String,
    pub predicate: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateReplayChange {
    pub cursor: PredicateReplayCursor,
    pub has_additions: bool,
    pub has_removals: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PredicateReplayCoverage {
    Unverified,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PredicateReplayPage {
    pub changes: Vec<PredicateReplayChange>,
    pub snapshot_tx: i64,
    pub next_cursor: Option<PredicateReplayCursor>,
    pub has_more: bool,
    /// The store has no authoritative retention watermark; a gap cannot be ruled out.
    pub coverage: PredicateReplayCoverage,
}

fn replay_sql(predicate_count: usize) -> String {
    let placeholders = (0..predicate_count)
        .map(|_| "?")
        .collect::<Vec<_>>()
        .join(",");
    format!("WITH changed AS (
      SELECT t.tx,t.subject,t.predicate FROM triples t INDEXED BY idx_tx
       WHERE t.tx>? AND t.tx<=? AND t.predicate IN ({placeholders})
        AND (t.tx>? OR (t.tx=? AND (t.subject>? OR (t.subject=? AND t.predicate>?))))
       GROUP BY t.tx,t.subject,t.predicate ORDER BY t.tx,t.subject,t.predicate LIMIT ?
    ) SELECT g.tx,g.subject,g.predicate,
     EXISTS(SELECT object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean FROM triples n WHERE n.subject=g.subject AND n.predicate=g.predicate AND n.tx=g.tx AND n.retracted=0
       EXCEPT SELECT object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean FROM triples p WHERE p.subject=g.subject AND p.predicate=g.predicate AND p.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=g.subject AND x.predicate=g.predicate AND x.tx<g.tx) AND p.retracted=0),
     EXISTS(SELECT object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean FROM triples p WHERE p.subject=g.subject AND p.predicate=g.predicate AND p.tx=(SELECT MAX(x.tx) FROM triples x WHERE x.subject=g.subject AND x.predicate=g.predicate AND x.tx<g.tx) AND p.retracted=0
       EXCEPT SELECT object_type,object,object_value,object_datatype,object_language,object_integer,object_number,object_boolean FROM triples n WHERE n.subject=g.subject AND n.predicate=g.predicate AND n.tx=g.tx AND n.retracted=0)
     FROM changed g ORDER BY g.tx,g.subject,g.predicate")
}

/// Replays distinct changed predicate groups, comparing complete old/new sets.
/// `since_tx` is exclusive; cursor is `(tx, subject, predicate)` ascending.
/// A fixed snapshot is mandatory on continuation. Output is limited to 500 groups.
pub fn replay_predicate_changes(
    conn: &Connection,
    predicates: &[String],
    since_tx: i64,
    snapshot_tx: Option<i64>,
    cursor: Option<&PredicateReplayCursor>,
    limit: usize,
) -> Result<PredicateReplayPage> {
    if predicates.is_empty()
        || predicates.len() > 50
        || predicates.iter().any(|p| p.trim().is_empty())
        || since_tx < 0
        || limit == 0
        || limit > 500
        || (cursor.is_some() && snapshot_tx.is_none())
    {
        return Err("invalid predicate replay arguments".into());
    }
    let now = super::current_snapshot_tx(conn)?;
    let snapshot = snapshot_tx.unwrap_or(now);
    if snapshot < since_tx || snapshot > now {
        return Err("invalid replay snapshot".into());
    }
    if let Some(c) = cursor {
        if c.tx <= since_tx
            || c.tx > snapshot
            || c.subject.is_empty()
            || !predicates.contains(&c.predicate)
        {
            return Err("invalid replay cursor".into());
        }
    }
    let sql = replay_sql(predicates.len());
    let mut params = vec![Value::Integer(since_tx), Value::Integer(snapshot)];
    params.extend(predicates.iter().cloned().map(Value::Text));
    let (tx, subject, predicate) = cursor
        .map(|c| (c.tx, c.subject.as_str(), c.predicate.as_str()))
        .unwrap_or((since_tx, "", ""));
    params.extend([
        Value::Integer(tx),
        Value::Integer(tx),
        Value::Text(subject.into()),
        Value::Text(subject.into()),
        Value::Text(predicate.into()),
        Value::Integer((limit + 1) as i64),
    ]);
    let mut stmt = conn.prepare(&sql)?;
    let mut changes = stmt
        .query_map(params_from_iter(params), |r| {
            Ok(PredicateReplayChange {
                cursor: PredicateReplayCursor {
                    tx: r.get(0)?,
                    subject: r.get(1)?,
                    predicate: r.get(2)?,
                },
                has_additions: r.get(3)?,
                has_removals: r.get(4)?,
            })
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = changes.len() > limit;
    if has_more {
        changes.pop();
    }
    let next_cursor = if has_more {
        changes.last().map(|c| c.cursor.clone())
    } else {
        None
    };
    Ok(PredicateReplayPage {
        changes,
        snapshot_tx: snapshot,
        next_cursor,
        has_more,
        coverage: PredicateReplayCoverage::Unverified,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, test_helpers::setup_test_db, Object, Triple};
    fn fixture() -> Connection {
        let conn = setup_test_db();
        conn.execute_batch("CREATE INDEX idx_tx ON triples(tx)")
            .unwrap();
        conn
    }
    fn fact(s: &str, p: &str, v: &str) -> Triple {
        Triple::new(s, p, Object::Iri(v.into()))
    }
    #[test]
    fn replay_same_tx_more_than_500_and_frozen_snapshot() {
        let mut conn = fixture();
        let facts: Vec<_> = (0..601)
            .map(|i| fact(&format!("t:{i:04}"), "t:p", "t:v"))
            .collect();
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        let first = replay_predicate_changes(&conn, &["t:p".into()], 0, None, None, 500).unwrap();
        assert_eq!(first.changes.len(), 500);
        assert!(first.has_more);
        assert_eq!(first.coverage, PredicateReplayCoverage::Unverified);
        assert!(first
            .changes
            .iter()
            .all(|c| c.has_additions && !c.has_removals));
        store::assert_triples(&mut conn, &[fact("t:later", "t:p", "t:v")], "test").unwrap();
        let next = replay_predicate_changes(
            &conn,
            &["t:p".into()],
            0,
            Some(first.snapshot_tx),
            first.next_cursor.as_ref(),
            500,
        )
        .unwrap();
        assert_eq!(next.changes.len(), 101);
        assert!(!next.has_more);
        assert_eq!(next.changes.first().unwrap().cursor.subject, "t:0500");
        assert_eq!(next.changes.last().unwrap().cursor.subject, "t:0600");
        assert!(replay_predicate_changes(
            &conn,
            &["t:p".into()],
            0,
            None,
            first.next_cursor.as_ref(),
            500
        )
        .is_err());
    }
    #[test]
    fn replay_detects_partial_retraction_and_replacement() {
        let mut conn = fixture();
        let a = fact("t:a", "t:p", "t:x");
        let b = fact("t:a", "t:p", "t:y");
        store::assert_triples(&mut conn, &[a.clone(), b.clone()], "test").unwrap();
        store::retract_triples(&mut conn, &[a], "test").unwrap();
        store::assert_triples(&mut conn, &[fact("t:a", "t:p", "t:z")], "test").unwrap();
        let page = replay_predicate_changes(&conn, &["t:p".into()], 0, None, None, 10).unwrap();
        assert_eq!(page.changes.len(), 3);
        assert_eq!(
            page.changes
                .iter()
                .map(|c| (c.has_additions, c.has_removals))
                .collect::<Vec<_>>(),
            vec![(true, false), (false, true), (true, true)]
        );
    }
    #[test]
    fn replay_uses_tx_and_subject_indexes() {
        let conn = fixture();
        let sql = format!("EXPLAIN QUERY PLAN {}", replay_sql(1));
        let mut statement = conn.prepare(&sql).unwrap();
        let plan: Vec<String> = statement
            .query_map(
                rusqlite::params![0, 10, "t:p", 0, 0, "", "", "", 501],
                |r| r.get(3),
            )
            .unwrap()
            .map(|r| r.unwrap())
            .collect();
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_tx") && s.contains("tx>")),
            "{plan:?}"
        );
        assert!(
            plan.iter()
                .any(|s| s.contains("idx_spr") && s.contains("subject=?")),
            "{plan:?}"
        );
    }

    #[test]
    fn replay_detects_typed_partial_retractions_and_replacements() {
        let cases = [
            ("t:integer", Object::Integer(1), Object::Integer(2)),
            ("t:number", Object::Number(1.25), Object::Number(2.5)),
            ("t:boolean", Object::Boolean(true), Object::Boolean(false)),
            (
                "t:datetime",
                Object::DateTime("2026-01-01T00:00:00+00:00".into()),
                Object::DateTime("2026-01-02T00:00:00+00:00".into()),
            ),
        ];
        for (predicate, first, second) in cases {
            let mut conn = fixture();
            let a = Triple::new("t:a", predicate, first.clone());
            let b = Triple::new("t:a", predicate, second);
            store::assert_triples(&mut conn, &[a.clone(), b], "test").unwrap();
            store::retract_triples(&mut conn, &[a.clone()], "test").unwrap();
            store::assert_triples(&mut conn, &[a], "test").unwrap();
            let page =
                replay_predicate_changes(&conn, &[predicate.into()], 0, None, None, 10).unwrap();
            assert_eq!(
                page.changes
                    .iter()
                    .map(|c| (c.has_additions, c.has_removals))
                    .collect::<Vec<_>>(),
                vec![(true, false), (false, true), (true, true)],
                "{predicate}"
            );
        }
    }

    #[test]
    fn replay_detects_changed_typed_column_even_if_lexical_form_matches() {
        let mut conn = fixture();
        store::assert_triples(
            &mut conn,
            &[Triple::new("t:a", "t:p", Object::Integer(1))],
            "test",
        )
        .unwrap();
        let later = store::assert_triples(
            &mut conn,
            &[Triple::new("t:a", "t:p", Object::Integer(2))],
            "test",
        )
        .unwrap();
        conn.execute(
            "UPDATE triples SET object_value='1' WHERE subject='t:a' AND predicate='t:p' AND tx=?1",
            [later],
        )
        .unwrap();
        let page = replay_predicate_changes(&conn, &["t:p".into()], 0, None, None, 10).unwrap();
        assert_eq!(page.changes.len(), 2);
        assert!(page.changes[1].has_additions && page.changes[1].has_removals);
    }
}
