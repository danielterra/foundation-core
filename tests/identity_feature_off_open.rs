use foundation_core::eavto::initialize_db;

#[test]
fn opening_database_without_identity_feature_has_no_identity_schema() {
    let temp = tempfile::tempdir().unwrap();
    let db_path = temp.path().join("feature-off.sqlite");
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
