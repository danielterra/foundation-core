use foundation_core::eavto::identity::{
    get_or_create_identity, initialize_identity_at,
    migrate_identity_database_offline_with_progress, SignedFact,
};
use foundation_core::eavto::store::{assert_triples, retract_triples};
use foundation_core::eavto::{Object, Triple};
use rusqlite::{Connection, OpenFlags};
use sha2::{Digest, Sha256};
use std::fs;
use std::process::Command;

fn verify_signed_row(
    connection: &Connection,
    rowid: i64,
    identity: &foundation_core::eavto::identity::CryptographicIdentity,
) {
    let row = connection
        .query_row(
            "SELECT subject, predicate, object, object_value, object_datatype,
                    object_language, object_type, tx, origin_id, retracted, created_at,
                    author_fingerprint, signature, canonicalization_version
             FROM triples WHERE rowid=?1",
            [rowid],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Option<String>>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, Option<String>>(4)?,
                    row.get::<_, Option<String>>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, i64>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, bool>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, String>(11)?,
                    row.get::<_, Vec<u8>>(12)?,
                    row.get::<_, u32>(13)?,
                ))
            },
        )
        .expect("signed fixture row");
    let object = match row.6.as_str() {
        "iri" => Object::Iri(row.2.expect("IRI object")),
        "blank" => Object::Blank(row.2.expect("blank object")),
        "literal" => Object::Literal {
            value: row.3.expect("literal value"),
            datatype: row.4,
            language: row.5,
        },
        other => panic!("unexpected fixture object type: {other}"),
    };
    let mut triple = Triple::new(row.0, row.1, object);
    triple.tx = row.7;
    triple.origin_id = row.8;
    triple.created_at = row.10;
    identity
        .verify_fact(
            &triple,
            &SignedFact {
                author_fingerprint: row.11,
                signature: row.12,
                canonicalization_version: row.13,
                retracted: row.9,
            },
        )
        .expect("fixture fact signature must verify");
}

#[test]
fn fixture_migration_logs_progress_commits_restores_and_reopens_with_signed_writes() {
    let fixture = tempfile::tempdir().expect("temporary fixture");
    let fixture_root = fixture.path().canonicalize().expect("canonical fixture");
    fs::write(
        fixture_root.join(".foundation-identity-fixture"),
        b"synthetic migration fixture",
    )
    .expect("fixture marker");
    let data_dir = fixture_root.join("data");
    fs::create_dir_all(&data_dir).expect("fixture data directory");
    let backup_dir = fixture_root.join("private-backup");
    fs::create_dir(&backup_dir).expect("create isolated backup directory");
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&backup_dir, fs::Permissions::from_mode(0o700))
            .expect("restrict backup directory permissions");
    }
    let database = data_dir.join("fixture.sqlite");
    let log_file = backup_dir.join("migration.log");
    let connection = Connection::open(&database).expect("create legacy fixture");
    connection
        .execute_batch(
            "PRAGMA journal_mode=WAL;
            PRAGMA wal_autocheckpoint=0;
            CREATE TABLE current_links_dirty (
                generation INTEGER NOT NULL,
                epoch INTEGER NOT NULL,
                subject TEXT NOT NULL,
                PRIMARY KEY (generation, epoch, subject)
            ) WITHOUT ROWID;
            INSERT INTO current_links_dirty VALUES (2, 1, 'synthetic:second');
            INSERT INTO current_links_dirty VALUES (1, 2, 'synthetic:third');
            INSERT INTO current_links_dirty VALUES (1, 1, 'synthetic:first');
            CREATE TABLE origins (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                name TEXT UNIQUE NOT NULL,
                description TEXT
            );
            CREATE TABLE transactions (
                tx INTEGER PRIMARY KEY AUTOINCREMENT,
                origin TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE triples (
                subject TEXT NOT NULL,
                predicate TEXT NOT NULL,
                object TEXT,
                object_value TEXT,
                object_type TEXT NOT NULL CHECK(object_type IN ('iri', 'literal', 'blank')),
                object_datatype TEXT,
                object_language TEXT,
                object_number REAL,
                object_integer INTEGER,
                object_boolean INTEGER,
                tx INTEGER NOT NULL,
                origin_id INTEGER NOT NULL,
                created_at INTEGER NOT NULL,
                retracted INTEGER NOT NULL DEFAULT 0,
                is_current INTEGER NOT NULL DEFAULT 1
            );
            INSERT INTO origins(name, description) VALUES ('legacy-fixture', 'synthetic');
            INSERT INTO transactions(origin, created_at) VALUES ('legacy-fixture', 1);
            INSERT INTO triples (
                subject, predicate, object_value, object_type, tx, origin_id, created_at
            ) VALUES (
                'foundation:IdentityFixturePerson', 'foundation:fixtureLabel',
                'Synthetic legacy person', 'literal', 1, 1, 1
            );",
        )
        .expect("WITHOUT ROWID test data");
    let original_triple_count: i64 = connection
        .query_row("SELECT COUNT(*) FROM triples", [], |row| row.get(0))
        .expect("count source facts");
    drop(connection);
    assert!(!data_dir.join("foundation-identity-private.pem").exists());

    let output = Command::new(env!("CARGO_BIN_EXE_migrate_identity_database"))
        .args([
            "--offline-installation",
            "--confirm-foundation-stopped",
            "--db",
            database.to_str().expect("UTF-8 database path"),
            "--identity-dir",
            data_dir.to_str().expect("UTF-8 identity path"),
            "--backup-dir",
            backup_dir.to_str().expect("UTF-8 backup path"),
            "--log-file",
            log_file.to_str().expect("UTF-8 log path"),
            "--commit",
            "--heartbeat-seconds",
            "1",
        ])
        .output()
        .expect("launch fixture migration CLI");
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let durable_log = fs::read_to_string(&log_file).expect("read persistent migration log");
    assert!(
        output.status.success(),
        "migration CLI failed (exit {:?}): {stdout}{stderr}",
        output.status.code()
    );
    for phase in [
        "phase=source_snapshot",
        "phase=backup_verify",
        "phase=fact_migration",
        "phase=signature_verify",
        "event=promotion_verified",
        "event=offline_installation_complete backup_retained=true",
        "event=success exit_code=0",
    ] {
        assert!(
            stderr.contains(phase),
            "missing safe progress marker {phase}"
        );
        assert!(
            durable_log.contains(phase),
            "persistent log missing {phase}"
        );
    }
    assert!(durable_log.contains("event=raw_backup_verified files="));
    assert!(!durable_log.contains("Synthetic legacy person"));
    let manifest = fs::read_to_string(backup_dir.join("backup-manifest.txt"))
        .expect("read private backup manifest");
    assert!(manifest.contains("foundation_identity_backup_format=1"));

    let backup = backup_dir.join("fixture.sqlite");
    assert!(backup.is_file(), "verified SQLite backup is retained");
    let digest = Sha256::digest(fs::read(&backup).expect("read fixture backup bytes"));
    let digest_hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    assert!(manifest.contains(&format!("sha256={digest_hex}")));
    assert!(backup.is_file(), "verified backup is preserved");
    let restored = fixture_root.join("restored-from-backup.sqlite");
    fs::copy(&backup, &restored).expect("restore verified backup into a separate fixture path");
    let restored_connection = Connection::open_with_flags(
        &restored,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .expect("open restored backup");
    let restored_count: i64 = restored_connection
        .query_row("SELECT COUNT(*) FROM triples", [], |row| row.get(0))
        .expect("count restored facts");
    let dirty_rows: i64 = restored_connection
        .query_row("SELECT COUNT(*) FROM current_links_dirty", [], |row| {
            row.get(0)
        })
        .expect("read restored WITHOUT ROWID table");
    assert_eq!(restored_count, original_triple_count);
    assert_eq!(dirty_rows, 3);
    drop(restored_connection);

    let migrated = Connection::open(&database).expect("reopen committed fixture database");
    let unsigned_rows: i64 = migrated
        .query_row(
            "SELECT COUNT(*) FROM triples
             WHERE author_fingerprint IS NULL OR signature IS NULL OR canonicalization_version IS NULL",
            [],
            |row| row.get(0),
        )
        .expect("check migrated signatures");
    let migrated_count: i64 = migrated
        .query_row("SELECT COUNT(*) FROM triples", [], |row| row.get(0))
        .expect("count migrated facts");
    assert_eq!(unsigned_rows, 0);
    assert_eq!(migrated_count, original_triple_count);

    let identity = initialize_identity_at(&data_dir).expect("activate fixture identity");
    let reused = get_or_create_identity(&data_dir).expect("reuse fixture identity");
    assert_eq!(identity.fingerprint(), reused.fingerprint());
    let legacy_rowid: i64 = migrated
        .query_row(
            "SELECT rowid FROM triples ORDER BY rowid LIMIT 1",
            [],
            |row| row.get(0),
        )
        .expect("select migrated legacy fact");
    verify_signed_row(&migrated, legacy_rowid, &identity);
    drop(migrated);

    let mut reopened = Connection::open(&database).expect("reopen identity-ready database");
    let logical_fact = Triple::new(
        "foundation:IdentityFixturePerson",
        "foundation:fixtureLabel",
        Object::Literal {
            value: "Synthetic identity migration proof".into(),
            datatype: Some("xsd:string".into()),
            language: None,
        },
    );
    assert_triples(
        &mut reopened,
        &[logical_fact.clone()],
        "identity-fixture-proof",
    )
    .expect("assert a new signed fixture fact");
    let physical_subject = identity.localize_iri(&logical_fact.subject);
    let physical_predicate = identity.localize_iri(&logical_fact.predicate);
    let asserted_rowid: i64 = reopened
        .query_row(
            "SELECT rowid FROM triples WHERE subject=?1 AND predicate=?2 AND retracted=0 ORDER BY rowid DESC LIMIT 1",
            [&physical_subject, &physical_predicate],
            |row| row.get(0),
        )
        .expect("find newly signed fixture fact");
    verify_signed_row(&reopened, asserted_rowid, &identity);

    retract_triples(&mut reopened, &[logical_fact], "identity-fixture-proof")
        .expect("retract with a signed fixture tombstone");
    let tombstone_rowid: i64 = reopened
        .query_row(
            "SELECT rowid FROM triples WHERE subject=?1 AND predicate=?2 AND retracted=1 ORDER BY rowid DESC LIMIT 1",
            [&physical_subject, &physical_predicate],
            |row| row.get(0),
        )
        .expect("find signed fixture tombstone");
    verify_signed_row(&reopened, tombstone_rowid, &identity);
}

#[test]
fn cli_resumes_verified_partial_staging_and_promotes_only_after_attestation() {
    let fixture = tempfile::tempdir().expect("temporary fixture");
    let root = fixture.path().canonicalize().expect("canonical fixture");
    let db_dir = root.join("database");
    let backup_dir = root.join("private-backup");
    let identity_dir = root.join("identity");
    fs::create_dir(&db_dir).unwrap();
    fs::create_dir(&backup_dir).unwrap();
    fs::create_dir(&identity_dir).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&backup_dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let database = db_dir.join("fixture.sqlite");
    let backup = backup_dir.join("fixture.sqlite");
    let log = backup_dir.join("resume.log");
    {
        let connection = Connection::open(&database).unwrap();
        connection.execute_batch(
            "CREATE TABLE origins(id INTEGER PRIMARY KEY, name TEXT NOT NULL);
             CREATE TABLE transactions(tx INTEGER PRIMARY KEY, origin TEXT NOT NULL, created_at INTEGER NOT NULL);
             CREATE TABLE triples(
                 subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT, object_value TEXT,
                 object_datatype TEXT, object_language TEXT, object_type TEXT NOT NULL,
                 object_number REAL, object_integer INTEGER, object_boolean INTEGER,
                 tx INTEGER NOT NULL, origin_id INTEGER NOT NULL, retracted INTEGER NOT NULL,
                 is_current INTEGER NOT NULL, created_at INTEGER NOT NULL
             );
             INSERT INTO origins VALUES(1,'synthetic');
             INSERT INTO transactions VALUES(1,'synthetic',1);
             INSERT INTO triples(subject,predicate,object_value,object_type,tx,origin_id,
                 retracted,is_current,created_at)
             VALUES('foundation:Subject','foundation:value','synthetic','literal',1,1,0,1,1);",
        ).unwrap();
        connection
            .execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
            .unwrap();
    }
    fs::copy(&database, &backup).unwrap();
    let backup_bytes = fs::read(&backup).unwrap();
    let digest = Sha256::digest(&backup_bytes);
    let digest_hex: String = digest.iter().map(|byte| format!("{byte:02x}")).collect();
    fs::write(
        backup_dir.join("backup-manifest.txt"),
        format!(
            "foundation_identity_backup_format=1\nfile=fixture.sqlite size={} sha256={}\nsource_sidecars_captured=0\n",
            backup_bytes.len(), digest_hex
        ),
    ).unwrap();
    let identity = get_or_create_identity(&identity_dir).unwrap();
    let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _ = migrate_identity_database_offline_with_progress(
            &database,
            &backup,
            &identity,
            |event| {
                if event.phase == "fact_migration" && event.processed == Some(1) {
                    panic!("synthetic interruption after committed migration batch");
                }
            },
        );
    }));
    assert!(interrupted.is_err());
    let staging = fs::read_dir(&db_dir)
        .unwrap()
        .filter_map(Result::ok)
        .map(|entry| entry.path())
        .find(|path| {
            path.file_name()
                .unwrap()
                .to_string_lossy()
                .starts_with(".foundation-identity-staging-")
        })
        .expect("preserved partial staging file");
    let source_before_resume = Connection::open(&database).unwrap();
    assert_eq!(
        source_before_resume
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name='signature'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
        0,
        "partial staging must not alter the source before promotion"
    );
    drop(source_before_resume);

    let output = Command::new(env!("CARGO_BIN_EXE_migrate_identity_database"))
        .args([
            "--offline-installation",
            "--confirm-foundation-stopped",
            "--db",
            database.to_str().unwrap(),
            "--identity-dir",
            identity_dir.to_str().unwrap(),
            "--backup-dir",
            backup_dir.to_str().unwrap(),
            "--log-file",
            log.to_str().unwrap(),
            "--verified-backup",
            backup.to_str().unwrap(),
            "--resume-staging",
            staging.to_str().unwrap(),
            "--commit",
            "--heartbeat-seconds",
            "1",
        ])
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "resume failed: {}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    let promoted = Connection::open(&database).unwrap();
    verify_signed_row(&promoted, 1, &identity);
    assert_eq!(
        promoted
            .query_row(
                "SELECT COUNT(*) FROM foundation_identity_migrations",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
        1,
    );
    assert!(log.exists(), "resume emitted durable operation evidence");
}
