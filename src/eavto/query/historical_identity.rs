use rusqlite::{params, Connection};

/// Checks all historical facts, including retractions, for an IRI used as
/// subject or IRI object. The caller must hold a serialized write transaction
/// until any subsequent creation commits. Missing indexes fail closed.
pub fn subject_has_any_historical_use(
    conn: &Connection,
    iri: &str,
) -> Result<bool, Box<dyn std::error::Error>> {
    if conn.is_autocommit() || iri.trim().is_empty() {
        return Err("historical identity check requires a transaction and nonempty IRI".into());
    }
    let query = "SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_spo WHERE subject=?1 LIMIT 1) OR EXISTS(SELECT 1 FROM triples INDEXED BY idx_osp WHERE object=?1 AND object_type='iri' LIMIT 1)";
    Ok(conn.query_row(query, params![iri], |row| row.get(0))?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::test_helpers::setup_test_db;
    use crate::eavto::{store, Object, Triple};

    #[test]
    fn historical_subject_and_backlink_require_transaction_and_indexes() {
        let mut conn = setup_test_db();
        conn.execute_batch("CREATE INDEX idx_spo ON triples(subject, predicate, object, object_value, tx, origin_id); CREATE INDEX idx_osp ON triples(object, subject, predicate, tx, origin_id) WHERE object_type='iri';").unwrap();
        let triple = Triple::new("urn:owner", "urn:ref", Object::Iri("urn:target".into()));
        store::assert_triples(&mut conn, &[triple.clone()], "test").unwrap();
        store::retract_triples(&mut conn, &[triple], "test").unwrap();
        store::assert_triples(
            &mut conn,
            &[Triple::new(
                "urn:other",
                "urn:unrelated",
                Object::Literal {
                    value: "urn:fresh".into(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();
        assert!(subject_has_any_historical_use(&conn, "urn:target").is_err());
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        assert!(subject_has_any_historical_use(&conn, "urn:owner").unwrap());
        assert!(subject_has_any_historical_use(&conn, "urn:target").unwrap());
        assert!(!subject_has_any_historical_use(&conn, "urn:fresh").unwrap());
        assert!(subject_has_any_historical_use(&conn, " ").is_err());
        conn.execute_batch("DROP INDEX idx_osp").unwrap();
        assert!(subject_has_any_historical_use(&conn, "urn:fresh").is_err());
        conn.execute_batch("ROLLBACK").unwrap();
    }
}
