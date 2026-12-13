#![cfg(feature = "local-identity")]

use foundation_core::eavto::identity::initialize_identity_at;
use foundation_core::eavto::store::{append_triples, assert_triples, retract_triples};
use foundation_core::eavto::{initialize_db, Object, Triple};

fn identity_column_count(conn: &rusqlite::Connection) -> i64 {
    conn.query_row(
        "SELECT COUNT(*) FROM pragma_table_info('triples')
         WHERE name IN ('author_fingerprint', 'signature', 'canonicalization_version')",
        [],
        |row| row.get(0),
    )
    .unwrap()
}

fn fact(value: &str) -> Triple {
    Triple::new(
        "foundation:LegacyFixtureSubject",
        "foundation:legacyFixtureValue",
        Object::Literal {
            value: value.into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    )
}

#[test]
fn activating_identity_does_not_migrate_an_existing_legacy_database_on_open() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("legacy.sqlite");
    let original_fact = fact("original");
    {
        let mut legacy = initialize_db(&db_path).unwrap();
        assert_eq!(identity_column_count(&legacy), 0);
        assert_triples(&mut legacy, &[original_fact.clone()], "fixture:legacy").unwrap();
    }

    let identity_dir = temp.path().join("identity");
    initialize_identity_at(&identity_dir).unwrap();
    let mut reopened = initialize_db(&db_path).unwrap();
    assert_eq!(identity_column_count(&reopened), 0);

    let before: (i64, i64) = reopened
        .query_row(
            "SELECT (SELECT COUNT(*) FROM triples), (SELECT COUNT(*) FROM transactions)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert!(assert_triples(&mut reopened, &[fact("assert")], "fixture:assert").is_err());
    assert!(append_triples(&mut reopened, &[fact("append")], "fixture:append").is_err());
    assert!(retract_triples(&mut reopened, &[original_fact], "fixture:retract").is_err());
    let after: (i64, i64) = reopened
        .query_row(
            "SELECT (SELECT COUNT(*) FROM triples), (SELECT COUNT(*) FROM transactions)",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .unwrap();
    assert_eq!(after, before);
}
