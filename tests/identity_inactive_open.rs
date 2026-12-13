#![cfg(feature = "local-identity")]

use foundation_core::eavto::initialize_db;

#[test]
fn compiled_identity_feature_does_not_add_identity_schema_when_inactive() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("inactive.sqlite");
    let conn = initialize_db(&db_path).unwrap();
    let identity_columns: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('triples')
             WHERE name IN ('author_fingerprint', 'signature', 'canonicalization_version')",
            [],
            |row| row.get(0),
        )
        .unwrap();
    assert_eq!(identity_columns, 0);
}
