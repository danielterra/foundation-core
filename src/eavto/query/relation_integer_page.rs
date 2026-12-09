use rusqlite::Connection;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegerRelationPageItem {
    pub subject: String,
    pub value: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IntegerRelationPage {
    pub items: Vec<IntegerRelationPageItem>,
    pub has_more: bool,
}

/// Returns current relation members ordered by a current integer property.
/// Ordering is `(integer value DESC, subject ASC)` and continuation is a keyset
/// cursor with the same shape. `snapshot_tx` must be the current snapshot.
#[allow(clippy::too_many_arguments)]
pub fn page_relation_by_integer_as_of(
    conn: &Connection,
    membership_predicate: &str,
    membership_object: &str,
    filter_predicate: &str,
    filter_object: &str,
    integer_predicate: &str,
    snapshot_tx: i64,
    after: Option<(i64, &str)>,
    limit: usize,
) -> Result<IntegerRelationPage> {
    if conn.is_autocommit()
        || membership_predicate.trim().is_empty()
        || membership_object.trim().is_empty()
        || filter_predicate.trim().is_empty()
        || filter_object.trim().is_empty()
        || integer_predicate.trim().is_empty()
        || after.is_some_and(|(_, subject)| subject.trim().is_empty())
        || !(1..=1024).contains(&limit)
        || snapshot_tx < 0
        || snapshot_tx != super::current_snapshot_tx(conn)?
    {
        return Err("invalid current integer relation page".into());
    }

    let sql = "
        SELECT ordered.subject, ordered.object_integer
        FROM triples ordered INDEXED BY idx_predicate_integer_current
        WHERE ordered.predicate=?1
          AND ordered.object_type='literal'
          AND ordered.object_datatype IN ('xsd:integer','xsd:int','xsd:long')
          AND ordered.object_integer IS NOT NULL
          AND ordered.is_current=1 AND ordered.retracted=0
          AND (?6 IS NULL OR ordered.object_integer < ?6
               OR (ordered.object_integer = ?6 AND ordered.subject > ?7))
          AND EXISTS (
              SELECT 1 FROM triples member INDEXED BY idx_cur_spo
              WHERE member.subject=ordered.subject
                AND member.predicate=?2 AND member.object=?3
                AND member.object_type='iri'
                AND member.is_current=1 AND member.retracted=0
          )
          AND EXISTS (
              SELECT 1 FROM triples filter INDEXED BY idx_cur_spo
              WHERE filter.subject=ordered.subject
                AND filter.predicate=?4 AND filter.object=?5
                AND filter.object_type='iri'
                AND filter.is_current=1 AND filter.retracted=0
          )
        ORDER BY ordered.object_integer DESC, ordered.subject ASC
        LIMIT ?8";

    #[cfg(test)]
    {
        let mut explain = conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))?;
        let plan = explain
            .query_map(
                rusqlite::params![
                    integer_predicate,
                    membership_predicate,
                    membership_object,
                    filter_predicate,
                    filter_object,
                    after.map(|cursor| cursor.0),
                    after.map(|cursor| cursor.1),
                    (limit + 1) as i64,
                ],
                |row| row.get::<_, String>(3),
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        assert!(
            plan.iter()
                .any(|line| line.contains("idx_predicate_integer_current")),
            "{plan:?}"
        );
        assert!(
            plan.iter().any(|line| line.contains("idx_cur_spo")),
            "{plan:?}"
        );
    }

    let mut statement = conn.prepare_cached(sql)?;
    let mut items = statement
        .query_map(
            rusqlite::params![
                integer_predicate,
                membership_predicate,
                membership_object,
                filter_predicate,
                filter_object,
                after.map(|cursor| cursor.0),
                after.map(|cursor| cursor.1),
                (limit + 1) as i64,
            ],
            |row| {
                Ok(IntegerRelationPageItem {
                    subject: row.get(0)?,
                    value: row.get(1)?,
                })
            },
        )?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let has_more = items.len() > limit;
    items.truncate(limit);
    Ok(IntegerRelationPage { items, has_more })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{store, Object, Triple};

    fn iri(subject: &str, predicate: &str, object: &str) -> Triple {
        Triple::new(subject, predicate, Object::Iri(object.into()))
    }

    fn integer(subject: &str, predicate: &str, value: i64) -> Triple {
        Triple::new(
            subject,
            predicate,
            Object::Literal {
                value: value.to_string(),
                datatype: Some("xsd:integer".into()),
                language: None,
            },
        )
    }

    #[test]
    fn current_integer_relation_page_orders_and_resumes_with_index() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn =
            crate::eavto::initialize_db(&dir.path().join("integer-page.sqlite")).unwrap();
        store::assert_triples(
            &mut conn,
            &[
                iri("t:a", "t:scope", "t:scope-1"),
                iri("t:b", "t:scope", "t:scope-1"),
                iri("t:c", "t:scope", "t:scope-1"),
                iri("t:e", "t:scope", "t:scope-1"),
                iri("t:d", "t:scope", "t:other"),
                iri("t:a", "t:status", "t:pending"),
                iri("t:b", "t:status", "t:pending"),
                iri("t:c", "t:status", "t:done"),
                iri("t:e", "t:status", "t:pending"),
                iri("t:d", "t:status", "t:pending"),
                integer("t:a", "t:timestamp", 10),
                integer("t:b", "t:timestamp", 10),
                integer("t:c", "t:timestamp", 30),
                integer("t:e", "t:timestamp", 40),
                integer("t:d", "t:timestamp", 20),
            ],
            "test",
        )
        .unwrap();
        let snapshot = super::super::current_snapshot_tx(&conn).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        let first = page_relation_by_integer_as_of(
            &conn,
            "t:scope",
            "t:scope-1",
            "t:status",
            "t:pending",
            "t:timestamp",
            snapshot,
            None,
            1,
        )
        .unwrap();
        assert_eq!(
            first.items,
            [IntegerRelationPageItem {
                subject: "t:e".into(),
                value: 40
            }]
        );
        assert!(first.has_more);
        let second = page_relation_by_integer_as_of(
            &conn,
            "t:scope",
            "t:scope-1",
            "t:status",
            "t:pending",
            "t:timestamp",
            snapshot,
            Some((40, "t:e")),
            1,
        )
        .unwrap();
        assert_eq!(
            second.items,
            [IntegerRelationPageItem {
                subject: "t:a".into(),
                value: 10
            }]
        );
        assert!(second.has_more);
        let third = page_relation_by_integer_as_of(
            &conn,
            "t:scope",
            "t:scope-1",
            "t:status",
            "t:pending",
            "t:timestamp",
            snapshot,
            Some((10, "t:a")),
            1,
        )
        .unwrap();
        assert_eq!(
            third.items,
            [IntegerRelationPageItem {
                subject: "t:b".into(),
                value: 10
            }]
        );
        assert!(!third.has_more);
        conn.execute_batch("ROLLBACK").unwrap();
    }
}
