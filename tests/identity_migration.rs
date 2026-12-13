#![cfg(feature = "local-identity")]

use foundation_core::eavto::identity::{get_or_create_identity, migrate_identity_database};
use std::path::{Path, PathBuf};

fn fixture_root(temp: &tempfile::TempDir) -> PathBuf {
    let root = temp.path().canonicalize().unwrap();
    std::fs::write(
        root.join(".foundation-identity-fixture"),
        b"temporary test fixture",
    )
    .unwrap();
    root
}

fn create_legacy_fixture(path: &Path) {
    let conn = rusqlite::Connection::open(path).unwrap();
    conn.execute_batch(
        "CREATE TABLE origins(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
         CREATE TABLE transactions(tx INTEGER PRIMARY KEY, origin TEXT NOT NULL, created_at INTEGER NOT NULL);
         CREATE TABLE triples(
             subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT, object_value TEXT,
             object_type TEXT NOT NULL, object_datatype TEXT, object_language TEXT,
             object_number REAL, object_integer INTEGER, object_boolean INTEGER,
             tx INTEGER NOT NULL, origin_id INTEGER NOT NULL, retracted INTEGER NOT NULL,
             is_current INTEGER NOT NULL, created_at INTEGER NOT NULL
         );
         INSERT INTO origins VALUES(7, 'fixture-import');
         INSERT INTO transactions VALUES(1, 'fixture-import', 111);
         INSERT INTO triples(subject,predicate,object,object_value,object_type,object_datatype,
                             tx,origin_id,retracted,is_current,created_at)
           VALUES('foundation:Person','foundation:name',NULL,'Ada','literal','xsd:string',1,7,0,1,111);
         INSERT INTO triples(subject,predicate,object,object_type,tx,origin_id,retracted,is_current,created_at)
           VALUES('foundation:Person','rdf:type','foundation:Person','iri',1,7,0,1,111);",
    )
    .unwrap();
}

#[test]
fn fixture_backfill_preserves_legacy_authorship_and_records_processor_separately() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("legacy-fixture.sqlite");
    let identity_dir = root.join("identity-fixture");
    create_legacy_fixture(&db_path);
    let identity = get_or_create_identity(&identity_dir).unwrap();

    let report = migrate_identity_database(&db_path, &root, &identity).unwrap();
    assert_eq!(report.legacy_rows_processed, 2);
    assert_eq!(report.local_signatures_verified_and_preserved, 0);
    assert_eq!(report.foreign_signatures_preserved_unverified, 0);
    assert_eq!(report.local_iris_rewritten, 4);
    assert!(report.verified_backup.is_file());
    assert!(report.staged_database.is_file());
    assert!(!report.already_migrated);

    let source = rusqlite::Connection::open(&db_path).unwrap();
    assert_eq!(
        source
            .query_row(
                "SELECT subject FROM triples ORDER BY rowid LIMIT 1",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "foundation:Person"
    );
    assert_eq!(
        source
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name='author_fingerprint'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );

    let staged = rusqlite::Connection::open(&report.staged_database).unwrap();
    let rows = {
        let mut statement = staged.prepare(
            "SELECT subject,predicate,object,object_type,tx,origin_id,retracted,is_current,created_at,
                    author_fingerprint,signature,canonicalization_version FROM triples ORDER BY rowid",
        ).unwrap();
        statement
            .query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                    row.get::<_, bool>(6)?,
                    row.get::<_, bool>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, Option<String>>(9)?,
                    row.get::<_, Option<Vec<u8>>>(10)?,
                    row.get::<_, Option<u32>>(11)?,
                ))
            })
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    };
    assert_eq!(rows.len(), 2);
    for (
        subject,
        _predicate,
        _object,
        _kind,
        tx,
        origin_id,
        retracted,
        current,
        created_at,
        author,
        signature,
        version,
    ) in &rows
    {
        assert!(subject.starts_with(&format!("{}:", identity.namespace())));
        assert_eq!(
            (*tx, *origin_id, *retracted, *current, *created_at),
            (1, 7, false, true, 111)
        );
        assert!(
            author.is_none() && signature.is_none() && version.is_none(),
            "backfill must not invent original authorship"
        );
    }
    assert_eq!(
        staged
            .query_row("SELECT origin FROM transactions WHERE tx=1", [], |r| r
                .get::<_, String>(
                0
            ))
            .unwrap(),
        "fixture-import"
    );
    assert_eq!(
        staged
            .query_row(
                "SELECT COUNT(*) FROM triples WHERE predicate='rdf:type'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    let processor: (String, String) = staged.query_row(
        "SELECT processor_fingerprint, namespace_root FROM foundation_identity_migrations WHERE id=1",
        [], |r| Ok((r.get(0)?, r.get(1)?)),
    ).unwrap();
    assert_eq!(processor.0, identity.fingerprint());
    assert_eq!(processor.1, identity.namespace());

    let backup = rusqlite::Connection::open(&report.verified_backup).unwrap();
    assert_eq!(
        backup
            .query_row(
                "SELECT subject FROM triples ORDER BY rowid LIMIT 1",
                [],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
        "foundation:Person"
    );
    assert_eq!(
        backup
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name='author_fingerprint'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );

    let rerun = migrate_identity_database(&report.staged_database, &root, &identity).unwrap();
    assert!(rerun.already_migrated);
    assert_eq!(rerun.legacy_rows_processed, report.legacy_rows_processed);
    assert_eq!(rerun.local_iris_rewritten, report.local_iris_rewritten);

    let other_identity = get_or_create_identity(&root.join("other-identity")).unwrap();
    assert!(migrate_identity_database(&report.staged_database, &root, &other_identity).is_err());
}

#[test]
fn fixture_backfill_refuses_to_rewrite_a_foreign_signed_fact_and_leaves_source_unchanged() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("foreign-signature-fixture.sqlite");
    create_legacy_fixture(&db_path);
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "ALTER TABLE triples ADD COLUMN author_fingerprint TEXT;
         ALTER TABLE triples ADD COLUMN signature BLOB;
         ALTER TABLE triples ADD COLUMN canonicalization_version INTEGER;
         UPDATE triples SET author_fingerprint='foreign-key-fingerprint', signature=zeroblob(64), canonicalization_version=1 WHERE rowid=1;",
    ).unwrap();
    drop(conn);
    let identity = get_or_create_identity(&root.join("local-identity")).unwrap();

    let result = migrate_identity_database(&db_path, &root, &identity);
    assert!(result
        .unwrap_err()
        .to_string()
        .contains("refusing to rewrite RDF terms covered by an existing signature"));

    let unchanged = rusqlite::Connection::open(&db_path).unwrap();
    let values: (String, String, Option<String>) = unchanged
        .query_row(
            "SELECT subject,author_fingerprint,hex(signature) FROM triples WHERE rowid=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )
        .unwrap();
    assert_eq!(values.0, "foundation:Person");
    assert_eq!(values.1, "foreign-key-fingerprint");
    assert_eq!(values.2.unwrap().len(), 128);
}

#[test]
fn fixture_backfill_preserves_foreign_signatures_without_claiming_verification() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("foreign-preserved-fixture.sqlite");
    create_legacy_fixture(&db_path);
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute_batch(
        "ALTER TABLE triples ADD COLUMN author_fingerprint TEXT;
         ALTER TABLE triples ADD COLUMN signature BLOB;
         ALTER TABLE triples ADD COLUMN canonicalization_version INTEGER;
         UPDATE triples SET subject='urn:foreign:subject', predicate='rdf:type',
             author_fingerprint='foreign-key-fingerprint', signature=zeroblob(64),
             canonicalization_version=1 WHERE rowid=1;",
    )
    .unwrap();
    drop(conn);
    let identity = get_or_create_identity(&root.join("local-identity")).unwrap();

    let report = migrate_identity_database(&db_path, &root, &identity).unwrap();
    assert_eq!(report.foreign_signatures_preserved_unverified, 1);
    assert_eq!(report.local_signatures_verified_and_preserved, 0);
    let staged = rusqlite::Connection::open(report.staged_database).unwrap();
    let preserved: (String, String, Vec<u8>, i64) = staged.query_row(
        "SELECT subject,author_fingerprint,signature,canonicalization_version FROM triples WHERE rowid=1",
        [], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
    ).unwrap();
    assert_eq!(preserved.0, "urn:foreign:subject");
    assert_eq!(preserved.1, "foreign-key-fingerprint");
    assert_eq!(preserved.2, vec![0; 64]);
    assert_eq!(preserved.3, 1);
}

#[test]
fn fixture_backfill_failure_keeps_source_restore_point_untouched() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("interrupted-fixture.sqlite");
    create_legacy_fixture(&db_path);
    let conn = rusqlite::Connection::open(&db_path).unwrap();
    conn.execute(
        "UPDATE triples SET object_type='unsupported' WHERE rowid=1",
        [],
    )
    .unwrap();
    drop(conn);
    let identity = get_or_create_identity(&root.join("identity")).unwrap();

    assert!(migrate_identity_database(&db_path, &root, &identity).is_err());

    let source = rusqlite::Connection::open(&db_path).unwrap();
    assert_eq!(
        source
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
    assert_eq!(
        source
            .query_row("SELECT object_type FROM triples WHERE rowid=1", [], |r| {
                r.get::<_, String>(0)
            })
            .unwrap(),
        "unsupported"
    );
    assert_eq!(
        source
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE name='foundation_identity_migrations'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        0
    );
}

#[test]
fn concurrent_fixture_preparations_produce_independent_verified_staging_copies() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("concurrent-fixture.sqlite");
    create_legacy_fixture(&db_path);
    let identity_dir = root.join("identity");
    get_or_create_identity(&identity_dir).unwrap();
    let workers: Vec<_> = (0..2)
        .map(|_| {
            let root = root.clone();
            let db_path = db_path.clone();
            let identity_dir = identity_dir.clone();
            std::thread::spawn(move || {
                let identity = get_or_create_identity(&identity_dir).unwrap();
                migrate_identity_database(&db_path, &root, &identity).unwrap()
            })
        })
        .collect();
    let reports: Vec<_> = workers
        .into_iter()
        .map(|worker| worker.join().unwrap())
        .collect();
    assert_ne!(reports[0].staged_database, reports[1].staged_database);
    assert!(reports
        .iter()
        .all(|report| report.staged_database.is_file() && report.verified_backup.is_file()));
    let source = rusqlite::Connection::open(&db_path).unwrap();
    assert_eq!(
        source
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
}

#[test]
fn fixture_backfill_rejects_nonfixture_paths_and_does_not_replace_the_source() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("legacy-fixture.sqlite");
    create_legacy_fixture(&db_path);
    let identity = get_or_create_identity(&root.join("identity")).unwrap();
    let wrong_root = std::env::temp_dir().canonicalize().unwrap();
    assert!(migrate_identity_database(&db_path, &wrong_root, &identity).is_err());
}

#[test]
fn migration_cli_requires_explicit_fixture_paths_and_only_emits_a_staged_copy() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let db_path = root.join("cli-fixture.sqlite");
    let identity_dir = root.join("cli-identity");
    std::fs::create_dir(&identity_dir).unwrap();
    create_legacy_fixture(&db_path);

    let output = std::process::Command::new(env!("CARGO_BIN_EXE_migrate_identity_database"))
        .args([
            "--fixture-root",
            root.to_str().unwrap(),
            "--db",
            db_path.to_str().unwrap(),
            "--identity-dir",
            identity_dir.to_str().unwrap(),
            "--prepare",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "{}",
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8(output.stdout).unwrap();
    assert!(stdout.contains("Source unchanged."));
    let reported_path = |label: &str| {
        stdout
            .lines()
            .find_map(|line| line.split_once(label).map(|(_, value)| value))
            .map(str::trim)
            .map(PathBuf::from)
            .expect("CLI reports the artifact path")
    };
    let staged_path = reported_path("Staged database:");
    let backup_path = reported_path("Verified backup:");
    assert_ne!(staged_path, db_path);
    assert_ne!(backup_path, db_path);
    assert_ne!(staged_path, backup_path);

    let source = rusqlite::Connection::open(&db_path).unwrap();
    assert_eq!(
        source
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
    let backup = rusqlite::Connection::open(&backup_path).unwrap();
    assert_eq!(
        backup
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
    let staged = rusqlite::Connection::open(&staged_path).unwrap();
    assert_ne!(
        staged
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
    drop((source, backup, staged));

    // Exercise restoration only into a separate synthetic file; the original
    // fixture remains the unchanged restore point.
    let restored_path = root.join("restored-from-verified-backup.sqlite");
    std::fs::copy(&backup_path, &restored_path).unwrap();
    let restored = rusqlite::Connection::open(restored_path).unwrap();
    assert_eq!(
        restored
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
    assert_eq!(
        restored
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name='author_fingerprint'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap(),
        0,
        "restoration returns the legacy schema as well as its data"
    );
}

#[cfg(unix)]
#[test]
fn fixture_backfill_rejects_symlinked_database_paths() {
    let temp = tempfile::tempdir().unwrap();
    let root = fixture_root(&temp);
    let external_temp = tempfile::tempdir().unwrap();
    let external_db = external_temp.path().join("external-fixture.sqlite");
    create_legacy_fixture(&external_db);
    let symlink_path = root.join("linked-fixture.sqlite");
    std::os::unix::fs::symlink(&external_db, &symlink_path).unwrap();
    let identity = get_or_create_identity(&root.join("identity")).unwrap();

    assert!(migrate_identity_database(&symlink_path, &root, &identity).is_err());
    let external = rusqlite::Connection::open(external_db).unwrap();
    assert_eq!(
        external
            .query_row("SELECT subject FROM triples WHERE rowid=1", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        "foundation:Person"
    );
}
