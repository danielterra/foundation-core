#![cfg(feature = "local-identity")]

use foundation_core::eavto::initialize_db;

#[test]
fn opening_a_partially_migrated_identity_schema_fails_closed() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("partial.sqlite");
    let conn = initialize_db(&db_path).unwrap();
    conn.execute_batch("ALTER TABLE triples ADD COLUMN signature BLOB;")
        .unwrap();
    drop(conn);

    let error = match initialize_db(&db_path) {
        Ok(_) => panic!("partial identity schema unexpectedly opened"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("Identity schema is partial or incompatible"));
}

#[test]
fn opening_identity_schema_with_unsupported_canonicalization_version_fails_closed() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("unsupported-version.sqlite");
    let conn = initialize_db(&db_path).unwrap();
    conn.execute_batch(
        "ALTER TABLE triples ADD COLUMN author_fingerprint TEXT;
         ALTER TABLE triples ADD COLUMN signature BLOB;
         ALTER TABLE triples ADD COLUMN canonicalization_version INTEGER;
         UPDATE triples SET canonicalization_version = 999;",
    )
    .unwrap();
    drop(conn);

    let error = match initialize_db(&db_path) {
        Ok(_) => panic!("unsupported identity version unexpectedly opened"),
        Err(error) => error,
    };
    assert!(error
        .to_string()
        .contains("Identity schema is partial or incompatible"));
}
