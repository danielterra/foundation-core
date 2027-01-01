#[cfg(any(test, feature = "test-helpers"))]
use rusqlite::Connection;

#[cfg(any(test, feature = "test-helpers"))]
use super::{Object, Triple};

/// Opens a previously initialized temporary fixture without running application startup.
#[cfg(any(test, feature = "test-helpers"))]
pub fn open_isolated_fixture_executor(path: &std::path::Path) -> Result<super::DbExecutor, String> {
    validate_fixture_path(path)?;
    let conn = Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)
        .map_err(|error| error.to_string())?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA journal_size_limit=33554432;",
    )
    .map_err(|error| error.to_string())?;
    conn.busy_timeout(std::time::Duration::from_secs(30))
        .map_err(|error| error.to_string())?;
    Ok(super::DbExecutor::new(conn, path.to_path_buf()))
}

/// Checkpoints and copies an isolated fixture while its serialized writer is held.
#[cfg(any(test, feature = "test-helpers"))]
pub async fn snapshot_isolated_fixture(
    executor: &super::DbExecutor,
    source: &std::path::Path,
    destination: &std::path::Path,
) -> Result<(), String> {
    validate_fixture_path(source)?;
    validate_fixture_path(destination)?;
    if source == destination {
        return Err("fixture source and destination must differ".into());
    }
    if std::fs::symlink_metadata(destination).is_ok() {
        return Err("fixture snapshot destination already exists".into());
    }
    let source = source.to_path_buf();
    let destination = destination.to_path_buf();
    executor
        .write(move |conn| {
            let actual_path: String = conn
                .query_row("PRAGMA database_list", [], |row| row.get(2))
                .map_err(|error| error.to_string())?;
            let actual = std::fs::canonicalize(actual_path).map_err(|error| error.to_string())?;
            let expected = std::fs::canonicalize(&source).map_err(|error| error.to_string())?;
            if actual != expected {
                return Err("fixture source does not belong to this executor".into());
            }
            let (busy, _, _): (i64, i64, i64) = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .map_err(|error| error.to_string())?;
            if busy != 0 {
                return Err("fixture WAL checkpoint has active readers".into());
            }
            let mut input = std::fs::File::open(&source).map_err(|error| error.to_string())?;
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&destination)
                .map_err(|error| error.to_string())?;
            std::io::copy(&mut input, &mut output).map_err(|error| error.to_string())?;
            Ok(String::new())
        })
        .await?;
    Ok(())
}

#[cfg(any(test, feature = "test-helpers"))]
fn validate_fixture_path(path: &std::path::Path) -> Result<(), String> {
    let temp = std::fs::canonicalize(std::env::temp_dir()).map_err(|error| error.to_string())?;
    let parent = path
        .parent()
        .ok_or_else(|| "fixture path has no parent".to_string())?;
    let parent = std::fs::canonicalize(parent).map_err(|error| error.to_string())?;
    if !parent.starts_with(temp) {
        return Err("fixture must be inside the temporary directory".into());
    }
    if path.exists() {
        let resolved = std::fs::canonicalize(path).map_err(|error| error.to_string())?;
        let temp =
            std::fs::canonicalize(std::env::temp_dir()).map_err(|error| error.to_string())?;
        if !resolved.starts_with(temp) {
            return Err("fixture must not resolve outside the temporary directory".into());
        }
    }
    Ok(())
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn setup_test_db() -> Connection {
    let conn = Connection::open_in_memory().expect("Failed to open in-memory database");

    conn.execute_batch(
        r#"
        CREATE TABLE IF NOT EXISTS origins (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            name TEXT UNIQUE NOT NULL,
            description TEXT
        );

        CREATE TABLE IF NOT EXISTS transactions (
            tx INTEGER PRIMARY KEY AUTOINCREMENT,
            origin TEXT NOT NULL,
            created_at INTEGER NOT NULL
        );

        CREATE TABLE IF NOT EXISTS triples (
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
            is_current INTEGER NOT NULL DEFAULT 1,
            FOREIGN KEY (tx) REFERENCES transactions(tx),
            FOREIGN KEY (origin_id) REFERENCES origins(id)
        );

        CREATE INDEX IF NOT EXISTS idx_triples_subject ON triples(subject);
        CREATE INDEX IF NOT EXISTS idx_triples_predicate ON triples(predicate);
        CREATE INDEX IF NOT EXISTS idx_triples_object ON triples(object);
        CREATE INDEX IF NOT EXISTS idx_triples_tx ON triples(tx);
        CREATE INDEX IF NOT EXISTS idx_predicate_tx_positive ON triples(predicate, tx) WHERE tx > 0;
        CREATE INDEX IF NOT EXISTS idx_triples_retracted ON triples(retracted);
        CREATE INDEX IF NOT EXISTS idx_spr ON triples(subject, predicate, retracted, tx);
        CREATE INDEX IF NOT EXISTS idx_backlinks_active ON triples(object, subject, predicate, tx)
            WHERE retracted=0 AND object_type='iri' AND predicate!='rdf:type';

        CREATE VIEW IF NOT EXISTS triples_current AS
        SELECT subject, predicate, object, object_value, object_datatype, object_language,
               object_number, object_integer, object_boolean, tx, origin_id, object_type, created_at
        FROM triples
        WHERE is_current = 1 AND retracted = 0;

        CREATE TABLE IF NOT EXISTS metadata (
            key TEXT PRIMARY KEY,
            value TEXT NOT NULL,
            updated_at INTEGER NOT NULL
        );

        INSERT INTO metadata (key, value, updated_at) VALUES
            ('schema_version', '2', 0),
            ('ontology_imported', 'false', 0);

        INSERT INTO origins (name, description) VALUES
            ('test', 'Test origin for unit tests');
        "#,
    )
    .expect("Failed to create test schema");

    conn
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn create_test_triples() -> Vec<Triple> {
    vec![
        Triple {
            subject: "foundation:TestClass".to_string(),
            predicate: "rdf:type".to_string(),
            object: Object::Iri("owl:Class".to_string()),
            tx: 0,
            created_at: 1000,
            origin_id: 1,
            retracted: false,
        },
        Triple {
            subject: "foundation:TestClass".to_string(),
            predicate: "rdfs:label".to_string(),
            object: Object::Literal {
                value: "Test Class".to_string(),
                datatype: Some("xsd:string".to_string()),
                language: None,
            },
            tx: 0,
            created_at: 1000,
            origin_id: 1,
            retracted: false,
        },
        Triple {
            subject: "foundation:TestProperty".to_string(),
            predicate: "foundation:someValue".to_string(),
            object: Object::Integer(42),
            tx: 0,
            created_at: 1000,
            origin_id: 1,
            retracted: false,
        },
    ]
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn assert_triple_exists(conn: &Connection, subject: &str, predicate: &str) {
    let count: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM triples_current WHERE subject = ? AND predicate = ?",
            [subject, predicate],
            |row| row.get(0),
        )
        .expect("Failed to query triple");

    assert!(count > 0, "Triple not found: {} {}", subject, predicate);
}

#[cfg(any(test, feature = "test-helpers"))]
pub fn get_active_triple_count(conn: &Connection) -> i64 {
    conn.query_row("SELECT COUNT(*) FROM triples_current", [], |row| row.get(0))
        .expect("Failed to count triples")
}

#[cfg(test)]
mod isolated_fixture_tests {
    use super::*;

    #[tokio::test]
    async fn snapshot_preserves_committed_wal_facts_and_production_indexes() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.sqlite");
        let copy = directory.path().join("copy.sqlite");
        let conn = super::super::initialize_db(&source).unwrap();
        let executor = super::super::DbExecutor::new(conn, source.clone());
        executor
            .write(|conn| {
                super::super::store::assert_triples(
                    conn,
                    &[Triple::new(
                        "test:fixture",
                        "test:value",
                        Object::Integer(37),
                    )],
                    "isolated-fixture-test",
                )
                .map_err(|error| error.to_string())?;
                Ok(String::new())
            })
            .await
            .unwrap();
        snapshot_isolated_fixture(&executor, &source, &copy)
            .await
            .unwrap();
        assert!(snapshot_isolated_fixture(&executor, &source, &copy)
            .await
            .is_err());
        let wrong_source = directory.path().join("wrong.sqlite");
        std::fs::write(&wrong_source, b"not the executor database").unwrap();
        assert!(snapshot_isolated_fixture(
            &executor,
            &wrong_source,
            &directory.path().join("wrong-copy.sqlite")
        )
        .await
        .is_err());
        let copied = open_isolated_fixture_executor(&copy).unwrap();
        let result = copied
            .read(|conn| {
                let count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM triples_current WHERE subject='test:fixture' AND predicate='test:value'",
                    [],
                    |row| row.get(0),
                ).map_err(|error| error.to_string())?;
                let index_count: i64 = conn.query_row(
                    "SELECT COUNT(*) FROM sqlite_master WHERE type='index' AND name='idx_cur_pos'",
                    [],
                    |row| row.get(0),
                ).map_err(|error| error.to_string())?;
                let mode: String = conn.query_row("PRAGMA journal_mode", [], |row| row.get(0))
                    .map_err(|error| error.to_string())?;
                Ok(format!("{count}:{index_count}:{mode}"))
            })
            .await
            .unwrap();
        assert_eq!(result, "1:1:wal");
        assert!(open_isolated_fixture_executor(&directory.path().join("missing.sqlite")).is_err());
        #[cfg(unix)]
        {
            let outside = std::env::current_exe().unwrap();
            if !outside.starts_with(std::env::temp_dir()) {
                let link = directory.path().join("outside-link.sqlite");
                std::os::unix::fs::symlink(outside, &link).unwrap();
                assert!(open_isolated_fixture_executor(&link).is_err());
            }
        }
    }
}

/// Opt-in synthetic fixture with the production indexes required by bulk retract.
#[cfg(any(test, feature = "test-helpers"))]
pub fn setup_bulk_test_db() -> Connection {
    let c = setup_test_db();
    c.execute_batch(
        "CREATE INDEX IF NOT EXISTS idx_osp ON triples(object,subject,predicate,tx,origin_id) WHERE object_type='iri';
         CREATE INDEX IF NOT EXISTS idx_ops ON triples(object,predicate,subject,tx,origin_id) WHERE object_type='iri';
         CREATE INDEX IF NOT EXISTS idx_cur_spo ON triples(subject,predicate) WHERE is_current=1 AND retracted=0;
         CREATE INDEX IF NOT EXISTS idx_cur_pos ON triples(predicate,object,object_value) WHERE is_current=1 AND retracted=0;"
    ).unwrap();
    c
}
