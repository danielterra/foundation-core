#![cfg(feature = "local-identity")]

use foundation_core::eavto::store::{append_triples, assert_triples};
use foundation_core::eavto::{initialize_db, Object, Triple};

fn add_identity_columns(conn: &rusqlite::Connection) {
    conn.execute_batch(
        "ALTER TABLE triples ADD COLUMN author_fingerprint TEXT;
         ALTER TABLE triples ADD COLUMN signature BLOB;
         ALTER TABLE triples ADD COLUMN canonicalization_version INTEGER;",
    )
    .unwrap();
}

#[test]
fn insert_refuses_unsigned_facts_when_identity_schema_exists_but_is_not_active() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("inactive-identity.sqlite");
    let mut conn = initialize_db(&path).unwrap();
    add_identity_columns(&conn);
    let fact = Triple::new(
        "foundation:Person_fixture",
        "foundation:name",
        Object::Literal {
            value: "Ada".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    let triples_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM triples", [], |r| r.get(0))
        .unwrap();
    let transactions_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM transactions", [], |r| r.get(0))
        .unwrap();

    assert!(assert_triples(&mut conn, &[fact], "fixture:inactive-identity").is_err());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM triples", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        triples_before
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM transactions", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        transactions_before
    );
}

#[test]
fn append_refuses_to_copy_forward_signatures_without_the_identity() {
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("inactive-identity-append.sqlite");
    let mut conn = initialize_db(&path).unwrap();
    let existing = Triple::new(
        "foundation:Person_fixture",
        "foundation:name",
        Object::Literal {
            value: "Ada".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    assert_triples(&mut conn, &[existing], "fixture:before-identity").unwrap();
    add_identity_columns(&conn);
    let triples_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM triples", [], |r| r.get(0))
        .unwrap();
    let transactions_before: i64 = conn
        .query_row("SELECT COUNT(*) FROM transactions", [], |r| r.get(0))
        .unwrap();
    let incoming = Triple::new(
        "foundation:Person_fixture",
        "foundation:name",
        Object::Literal {
            value: "Grace".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );

    assert!(append_triples(&mut conn, &[incoming], "fixture:inactive-identity").is_err());
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM triples", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        triples_before
    );
    assert_eq!(
        conn.query_row("SELECT COUNT(*) FROM transactions", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        transactions_before
    );
    assert_eq!(
        conn.query_row(
            "SELECT object_value FROM triples WHERE subject='foundation:Person_fixture' AND predicate='foundation:name' AND is_current=1",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "Ada"
    );
}
