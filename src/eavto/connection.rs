use crate::diagnostics::log_backend;
use rusqlite::{Connection, Result};
use std::error::Error;
use std::fmt;
use std::fs;
use std::path::{Path, PathBuf};

const DB_BUSY_TIMEOUT_SECS: u64 = 30;

/// PRAGMA user_version value written after the one-time startup VACUUM completes.
/// Any value >= this means the VACUUM already ran — skip on subsequent boots.
const USER_VERSION_VACUUM_DONE: i64 = 1;

#[derive(Debug)]
pub enum DbError {
    ConnectionError(rusqlite::Error),
    SchemaError(String),
    IoError(std::io::Error),
}

impl fmt::Display for DbError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            DbError::ConnectionError(e) => write!(f, "Database connection error: {}", e),
            DbError::SchemaError(msg) => write!(f, "Database schema error: {}", msg),
            DbError::IoError(e) => write!(f, "IO error: {}", e),
        }
    }
}

impl Error for DbError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        match self {
            DbError::ConnectionError(e) => Some(e),
            DbError::IoError(e) => Some(e),
            DbError::SchemaError(_) => None,
        }
    }
}

impl From<rusqlite::Error> for DbError {
    fn from(err: rusqlite::Error) -> Self {
        DbError::ConnectionError(err)
    }
}

impl From<std::io::Error> for DbError {
    fn from(err: std::io::Error) -> Self {
        DbError::IoError(err)
    }
}

pub fn get_db_path() -> Result<PathBuf, DbError> {
    let foundation_dir = dirs::document_dir()
        .ok_or_else(|| {
            DbError::IoError(std::io::Error::new(
                std::io::ErrorKind::NotFound,
                "Could not determine Documents directory",
            ))
        })?
        .join(crate::paths::app_dir_name());
    get_db_path_for_dir(&foundation_dir)
}

pub fn get_db_path_for_dir(foundation_dir: &std::path::Path) -> Result<PathBuf, DbError> {
    if !foundation_dir.exists() {
        log_backend(
            "info",
            &format!("Creating Foundation directory: {:?}", foundation_dir),
        );
        fs::create_dir_all(foundation_dir)?;
    }
    let db_path = foundation_dir.join(crate::paths::db_filename());
    log_backend("info", &format!("Using database: {:?}", db_path));
    Ok(db_path)
}

const SCHEMA_SQL: &str = include_str!("../../assets/schema.sql");
const ONTOLOGY_SQL: &str = include_str!("../../assets/ontology.sql");

fn create_schema(conn: &Connection) -> Result<(), DbError> {
    log_backend("info", "Creating schema");
    conn.execute_batch(SCHEMA_SQL)?;
    log_backend("info", "Schema created");
    Ok(())
}

fn import_ontology_sql(conn: &Connection) -> Result<(), DbError> {
    log_backend("info", "Importing core ontology from SQL");
    conn.execute_batch("PRAGMA foreign_keys = OFF;")?;
    conn.execute_batch(ONTOLOGY_SQL)
        .map_err(|e| DbError::SchemaError(format!("Ontology import failed: {}", e)))?;
    conn.execute_batch("PRAGMA foreign_keys = ON;")?;
    log_backend("info", "Core ontology imported");
    Ok(())
}

/// Builds the full-text index in a background thread so boot never blocks on it.
/// Existing legacy indexes are preserved for controlled recovery.
#[cfg(all(not(test), not(feature = "test-helpers")))]
fn spawn_background_search_init(db_path: &Path, t_startup: std::time::Instant) {
    let search_dir = dirs::data_local_dir()
        .map(|p| p.join(crate::paths::app_namespace()).join("search"))
        .unwrap_or_else(|| std::path::PathBuf::from("search"));
    if let Err(e) = std::fs::create_dir_all(&search_dir) {
        log_backend(
            "warn",
            &format!(
                "[SEARCH] Failed to create app-data search dir {:?}: {}",
                search_dir, e
            ),
        );
    }

    let search_db_path = db_path.to_path_buf();
    std::thread::spawn(move || {
        let t = std::time::Instant::now();
        log_backend("info", "[SEARCH] Background init starting");
        match Connection::open(&search_db_path) {
            Ok(bg_conn) => {
                crate::search::init(&search_dir, &bg_conn);
                log_backend(
                    "info",
                    &format!(
                        "[SEARCH] Background init complete in {}ms",
                        t.elapsed().as_millis()
                    ),
                );
            }
            Err(e) => {
                log_backend("error", &format!("[SEARCH] Background init failed: {}", e));
            }
        }
    });
    log_backend(
        "info",
        &format!(
            "[STARTUP] search_init=spawned ({}ms)",
            t_startup.elapsed().as_millis()
        ),
    );
}

/// Test consumers must initialize any search index explicitly in an isolated
/// directory. `cfg(test)` alone does not propagate to dependent crates.
#[cfg(any(test, feature = "test-helpers"))]
fn spawn_background_search_init(_db_path: &Path, _t_startup: std::time::Instant) {}

/// Initialize the database at `db_path`, running schema creation and migrations.
/// The optional `emit_fn` callback is called with `(event_name, payload)` to notify
/// callers about startup progress (e.g. "import-complete"). Pass `None` when no
/// progress notification is needed (CLI tools, tests).
pub fn initialize_db(db_path: &Path) -> Result<Connection, DbError> {
    initialize_db_with_emit(db_path, None::<fn(&str, serde_json::Value)>)
}

pub fn initialize_db_with_emit<F>(db_path: &Path, emit_fn: Option<F>) -> Result<Connection, DbError>
where
    F: Fn(&str, serde_json::Value),
{
    initialize_db_with_emit_mode(db_path, emit_fn, false)
}

/// Initialize the database's required schema and ontology while skipping
/// optional startup housekeeping in the application startup path.
pub fn initialize_db_with_emit_deferred<F>(
    db_path: &Path,
    emit_fn: Option<F>,
) -> Result<Connection, DbError>
where
    F: Fn(&str, serde_json::Value),
{
    initialize_db_with_emit_mode(db_path, emit_fn, true)
}

fn initialize_db_with_emit_mode<F>(
    db_path: &Path,
    emit_fn: Option<F>,
    defer_housekeeping: bool,
) -> Result<Connection, DbError>
where
    F: Fn(&str, serde_json::Value),
{
    log_backend("info", &format!("Using database: {:?}", db_path));
    let conn = Connection::open(db_path)?;
    conn.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA journal_size_limit=33554432;",
    )?;
    conn.busy_timeout(std::time::Duration::from_secs(DB_BUSY_TIMEOUT_SECS))
        .map_err(|e| DbError::ConnectionError(e))?;

    if !defer_housekeeping {
        checkpoint_wal(&conn);
    } else {
        log_backend(
            "info",
            "[STARTUP] WAL checkpoint skipped for deferred application startup",
        );
    }

    #[cfg(feature = "local-identity")]
    let initial_identity_schema = super::identity::identity_schema_state(&conn)?;
    #[cfg(feature = "local-identity")]
    if let super::identity::IdentitySchemaState::Partial(reason) = &initial_identity_schema {
        return Err(DbError::SchemaError(format!(
            "Identity schema is partial or incompatible: {reason}"
        )));
    }

    let ontology_present = conn.query_row(
        "SELECT COUNT(*) FROM triples WHERE subject='foundation:Person' AND predicate='rdf:type' AND object='owl:Class' LIMIT 1",
        [],
        |row| row.get::<_, i64>(0),
    ).map(|c| c > 0).unwrap_or(false);

    // An empty SQLite file is a new database. Existing legacy databases stay
    // legacy until the explicit staged migration workflow is used.
    #[cfg(feature = "local-identity")]
    let is_new_database = matches!(
        initial_identity_schema,
        super::identity::IdentitySchemaState::New
    );

    if !ontology_present {
        log_backend("info", "Ontology not present — initializing database");

        create_schema(&conn)?;
        #[cfg(feature = "local-identity")]
        if is_new_database && super::identity::identity_is_active() {
            ensure_identity_columns(&conn)?;
        }
        import_ontology_sql(&conn)?;

        conn.execute(
            "UPDATE metadata SET value = 'true', updated_at = ? WHERE key = 'ontology_imported'",
            [std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("system clock is before Unix epoch")
                .as_millis() as i64],
        )?;

        log_backend("info", "Database initialization complete");
    } else {
        log_backend("info", "Ontology already present, skipping import");
    }

    #[cfg(feature = "local-identity")]
    if let super::identity::IdentitySchemaState::Partial(reason) =
        super::identity::identity_schema_state(&conn)?
    {
        return Err(DbError::SchemaError(format!(
            "Identity schema is partial or incompatible: {reason}"
        )));
    }

    let t_startup = std::time::Instant::now();

    run_migrations(&conn, !defer_housekeeping)?;
    if !defer_housekeeping {
        ensure_query_stats(&conn);
    } else {
        log_backend(
            "info",
            "[STARTUP] Query-stat ANALYZE skipped for deferred application startup",
        );
    }
    log_backend(
        "info",
        &format!("[STARTUP] migrations={}ms", t_startup.elapsed().as_millis()),
    );

    if !defer_housekeeping {
        run_vacuum_once(
            &conn,
            emit_fn
                .as_ref()
                .map(|f| f as &dyn Fn(&str, serde_json::Value)),
        );
    } else {
        log_backend(
            "info",
            "[STARTUP] One-time VACUUM skipped for deferred application startup",
        );
    }

    if defer_housekeeping {
        log_backend(
            "info",
            "[STARTUP] Search index initialization deferred until UI is available",
        );
    } else {
        spawn_background_search_init(db_path, t_startup);
    }

    if let Some(f) = emit_fn {
        f("import-complete", serde_json::Value::Null);
    }

    Ok(conn)
}

/// Start search index initialization after the application's UI has been released.
/// The index is derived state and does not hold the database writer during startup.
pub fn start_background_search_init(db_path: &Path) {
    spawn_background_search_init(db_path, std::time::Instant::now());
}

fn checkpoint_wal(conn: &Connection) {
    if let Ok(busy) = conn.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| {
        r.get::<_, i64>(0)
    }) {
        if busy > 0 {
            log_backend(
                "warn",
                &format!(
                    "[STARTUP] WAL checkpoint: {} busy readers, WAL not fully truncated",
                    busy
                ),
            );
        } else {
            log_backend("info", "[STARTUP] WAL truncated");
        }
    }
}

fn ensure_query_stats(conn: &Connection) {
    let has_stats = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_stat1 WHERE tbl = 'triples'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    if !has_stats {
        let t = std::time::Instant::now();
        log_backend(
            "info",
            "[STARTUP] sqlite_stat1 absent — running ANALYZE triples",
        );
        if let Err(e) = conn.execute_batch("ANALYZE triples;") {
            log_backend("warn", &format!("[STARTUP] ANALYZE failed: {}", e));
        } else {
            log_backend(
                "info",
                &format!(
                    "[STARTUP] ANALYZE complete in {}ms",
                    t.elapsed().as_millis()
                ),
            );
        }
    }
}

fn drop_object_datetime_if_exists(conn: &Connection) -> Result<(), DbError> {
    let col_exists: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name = 'object_datetime'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    if !col_exists {
        return Ok(());
    }

    log_backend(
        "info",
        "Migrating: dropping object_datetime column from triples table",
    );

    // @story foundation:UserStory_1797084466314
    let has_identity_columns = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name = 'author_fingerprint'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .unwrap_or(0)
        > 0;
    let identity_columns_sql = if has_identity_columns {
        ", author_fingerprint TEXT, signature BLOB, canonicalization_version INTEGER"
    } else {
        ""
    };
    let identity_select_sql = if has_identity_columns {
        ", author_fingerprint, signature, canonicalization_version"
    } else {
        ""
    };

    conn.execute_batch("PRAGMA foreign_keys = OFF")?;
    let migration_sql = format!(
        r#"
        BEGIN;

        DROP VIEW IF EXISTS triples_current;
        DROP VIEW IF EXISTS entities;
        DROP VIEW IF EXISTS ontology_classes;
        DROP VIEW IF EXISTS ontology_properties;

        CREATE TABLE triples_new (
            subject TEXT NOT NULL,
            predicate TEXT NOT NULL,
            object TEXT,
            object_value TEXT,
            object_datatype TEXT,
            object_language TEXT,
            object_type TEXT NOT NULL CHECK(object_type IN ('iri', 'literal', 'blank')),
            object_number REAL,
            object_integer INTEGER,
            object_boolean INTEGER,
            tx INTEGER NOT NULL,
            origin_id INTEGER NOT NULL,
            retracted INTEGER NOT NULL DEFAULT 0,
            created_at INTEGER NOT NULL{identity_columns_sql},
            FOREIGN KEY (origin_id) REFERENCES origins(id),
            CHECK (
                (object_type = 'iri' AND object IS NOT NULL AND object_value IS NULL) OR
                (object_type = 'literal' AND object_value IS NOT NULL AND object_datatype IS NOT NULL AND object IS NULL) OR
                (object_type = 'blank' AND object IS NOT NULL AND object_value IS NULL)
            ),
            CHECK (
                (object_datatype IN ('xsd:decimal', 'xsd:double', 'xsd:float') AND object_number IS NOT NULL) OR
                (object_datatype IN ('xsd:integer', 'xsd:int', 'xsd:long') AND object_integer IS NOT NULL) OR
                (object_datatype = 'xsd:boolean' AND object_boolean IS NOT NULL) OR
                (object_datatype NOT IN ('xsd:decimal', 'xsd:double', 'xsd:float', 'xsd:integer', 'xsd:int', 'xsd:long', 'xsd:boolean'))
            )
        );

        INSERT INTO triples_new
        SELECT subject, predicate, object, object_value, object_datatype, object_language,
               object_type, object_number, object_integer, object_boolean,
               tx, origin_id, retracted, created_at{identity_select_sql}
        FROM triples;

        DROP TABLE triples;
        ALTER TABLE triples_new RENAME TO triples;

        DROP INDEX IF EXISTS idx_predicate_datetime;

        CREATE INDEX IF NOT EXISTS idx_spo ON triples(subject, predicate, object, object_value, tx, origin_id);
        CREATE INDEX IF NOT EXISTS idx_pos ON triples(predicate, object, object_value, subject, tx, origin_id);
        CREATE INDEX IF NOT EXISTS idx_osp ON triples(object, subject, predicate, tx, origin_id) WHERE object_type = 'iri';
        CREATE INDEX IF NOT EXISTS idx_ops ON triples(object, predicate, subject, tx, origin_id) WHERE object_type = 'iri';
        CREATE INDEX IF NOT EXISTS idx_predicate_number ON triples(predicate, object_number, tx)
            WHERE object_type = 'literal' AND object_datatype IN ('xsd:decimal', 'xsd:double', 'xsd:float') AND retracted = 0;
        CREATE INDEX IF NOT EXISTS idx_predicate_integer ON triples(predicate, object_integer, tx)
            WHERE object_type = 'literal' AND object_datatype IN ('xsd:integer', 'xsd:int', 'xsd:long') AND retracted = 0;
        CREATE INDEX IF NOT EXISTS idx_subject_retracted ON triples(subject, retracted, tx);
        CREATE INDEX IF NOT EXISTS idx_tx ON triples(tx);

        COMMIT;
    "#
    );
    conn.execute_batch(&migration_sql)?;
    conn.execute_batch("PRAGMA foreign_keys = ON")?;

    log_backend("info", "Migration complete: object_datetime column removed");
    Ok(())
}

/// One-shot migration: adds the `is_current` column and backfills it.
pub(crate) fn migrate_is_current(conn: &Connection) -> Result<(), DbError> {
    migrate_is_current_with_analyze(conn, true)
}

fn migrate_is_current_with_analyze(conn: &Connection, run_analyze: bool) -> Result<(), DbError> {
    let col_exists: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name = 'is_current'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    if col_exists {
        return Ok(());
    }

    let t = std::time::Instant::now();
    log_backend(
        "info",
        "[STARTUP] is_current migration: adding column and backfilling",
    );

    conn.execute_batch(
        "
        BEGIN;
        ALTER TABLE triples ADD COLUMN is_current INTEGER NOT NULL DEFAULT 1;
        UPDATE triples SET is_current = 0
        WHERE rowid IN (
            SELECT t.rowid
            FROM triples t
            JOIN (
                SELECT subject, predicate, MAX(tx) AS max_tx
                FROM triples
                GROUP BY subject, predicate
            ) m ON m.subject = t.subject AND m.predicate = t.predicate
            WHERE t.tx < m.max_tx
        );
        COMMIT;
    ",
    )?;

    let demoted: i64 = conn
        .query_row(
            "SELECT COUNT(*) FROM triples WHERE is_current = 0",
            [],
            |row| row.get(0),
        )
        .unwrap_or(0);
    log_backend(
        "info",
        &format!(
            "[STARTUP] is_current migration: {} rows demoted in {}ms",
            demoted,
            t.elapsed().as_millis(),
        ),
    );

    if !run_analyze {
        log_backend(
            "info",
            "[STARTUP] is_current migration ANALYZE skipped for deferred application startup",
        );
        return Ok(());
    }

    let t_analyze = std::time::Instant::now();
    if let Err(e) = conn.execute_batch("ANALYZE triples;") {
        log_backend(
            "warn",
            &format!("[STARTUP] is_current migration ANALYZE failed: {}", e),
        );
    } else {
        log_backend(
            "info",
            &format!(
                "[STARTUP] is_current migration ANALYZE complete in {}ms",
                t_analyze.elapsed().as_millis(),
            ),
        );
    }

    Ok(())
}

fn run_vacuum_once(conn: &Connection, emit_fn: Option<&dyn Fn(&str, serde_json::Value)>) {
    let user_version: i64 = conn
        .query_row("PRAGMA user_version", [], |r| r.get(0))
        .unwrap_or(0);

    if user_version >= USER_VERSION_VACUUM_DONE {
        log_backend(
            "debug",
            "[STARTUP] VACUUM already done (user_version >= 1), skipping",
        );
        return;
    }

    let pages_before: i64 = conn
        .query_row("PRAGMA page_count", [], |r| r.get(0))
        .unwrap_or(0);
    let page_size: i64 = conn
        .query_row("PRAGMA page_size", [], |r| r.get(0))
        .unwrap_or(4096);
    let bytes_before = pages_before * page_size;

    if let Some(f) = emit_fn {
        f(
            "import-progress",
            serde_json::json!({ "stage": "Compacting database" }),
        );
    }

    log_backend(
        "info",
        &format!(
            "[STARTUP] VACUUM starting — DB size before: {:.1} MB",
            bytes_before as f64 / 1_048_576.0,
        ),
    );

    let t = std::time::Instant::now();
    match conn.execute_batch("VACUUM") {
        Ok(()) => {
            let elapsed = t.elapsed().as_millis();
            let pages_after: i64 = conn
                .query_row("PRAGMA page_count", [], |r| r.get(0))
                .unwrap_or(0);
            let bytes_after = pages_after * page_size;
            log_backend("info", &format!(
                "[STARTUP] VACUUM complete in {}ms — before: {:.1} MB, after: {:.1} MB, freed: {:.1} MB",
                elapsed,
                bytes_before as f64 / 1_048_576.0,
                bytes_after as f64 / 1_048_576.0,
                (bytes_before - bytes_after) as f64 / 1_048_576.0,
            ));

            if let Err(e) = conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)") {
                log_backend(
                    "warn",
                    &format!("[STARTUP] WAL checkpoint after VACUUM failed: {}", e),
                );
            }

            if let Err(e) = conn.execute_batch(&format!(
                "PRAGMA user_version = {}",
                USER_VERSION_VACUUM_DONE
            )) {
                log_backend(
                    "warn",
                    &format!("[STARTUP] Failed to set user_version after VACUUM: {}", e),
                );
            }
        }
        Err(e) => {
            log_backend(
                "warn",
                &format!("[STARTUP] VACUUM failed (will retry next boot): {}", e,),
            );
        }
    }
}

const CURRENT_VIEWS: &[(&str, &str)] = &[
    (
        "triples_current",
        "CREATE VIEW triples_current AS
         SELECT subject, predicate, object, object_value, object_datatype, object_language,
                object_number, object_integer, object_boolean, tx, origin_id, object_type, created_at
         FROM triples
         WHERE is_current = 1 AND retracted = 0",
    ),
    (
        "entities",
        "CREATE VIEW entities AS SELECT DISTINCT subject FROM triples_current",
    ),
    (
        "ontology_classes",
        "CREATE VIEW ontology_classes AS
         SELECT DISTINCT subject as class_id,
           (SELECT object_value FROM triples_current
            WHERE subject = class_id AND predicate = 'rdfs:label' LIMIT 1) as label,
           (SELECT object_value FROM triples_current
            WHERE subject = class_id AND predicate = 'rdfs:comment' LIMIT 1) as comment,
           (SELECT object FROM triples_current
            WHERE subject = class_id AND predicate = 'rdfs:subClassOf' LIMIT 1) as parent_class
         FROM triples_current
         WHERE predicate = 'rdf:type'
           AND object IN ('owl:Class', 'rdfs:Class')",
    ),
    (
        "ontology_properties",
        "CREATE VIEW ontology_properties AS
         SELECT DISTINCT subject as property_id,
           (SELECT object FROM triples_current
            WHERE subject = property_id AND predicate = 'rdf:type' LIMIT 1) as property_type,
           (SELECT object_value FROM triples_current
            WHERE subject = property_id AND predicate = 'rdfs:label' LIMIT 1) as label,
           (SELECT object FROM triples_current
            WHERE subject = property_id AND predicate = 'rdfs:domain' LIMIT 1) as domain,
           (SELECT object FROM triples_current
            WHERE subject = property_id AND predicate = 'rdfs:range' LIMIT 1) as range
         FROM triples_current
         WHERE predicate = 'rdf:type'
           AND object IN ('owl:ObjectProperty', 'owl:DatatypeProperty',
                          'owl:AnnotationProperty', 'rdf:Property')",
    ),
];

fn ensure_current_views(conn: &Connection) -> Result<(), DbError> {
    use rusqlite::OptionalExtension;

    let mut ddl = String::new();
    let mut definition =
        conn.prepare("SELECT sql FROM sqlite_schema WHERE type='view' AND name=?1")?;
    for &(view, expected) in CURRENT_VIEWS {
        let existing: Option<String> = definition.query_row([view], |row| row.get(0)).optional()?;
        let matches = existing.is_some_and(|sql| {
            sql.split_ascii_whitespace()
                .eq(expected.split_ascii_whitespace())
        });
        if !matches {
            use std::fmt::Write;
            writeln!(ddl, "DROP VIEW IF EXISTS {view};\n{expected};")
                .expect("writing to String cannot fail");
        }
    }
    drop(definition);
    // Opening a database that already has these views needs no schema write.
    if !ddl.is_empty() {
        let transaction = conn.unchecked_transaction()?;
        transaction.execute_batch(&ddl)?;
        transaction.commit()?;
    }
    Ok(())
}

fn run_migrations(conn: &Connection, run_optional_analyze: bool) -> Result<(), DbError> {
    let started = std::time::Instant::now();
    drop_object_datetime_if_exists(conn)?;
    if run_optional_analyze {
        migrate_is_current(conn)?;
    } else {
        migrate_is_current_with_analyze(conn, false)?;
    }
    let legacy_ms = started.elapsed().as_millis();
    let views_started = std::time::Instant::now();
    ensure_current_views(conn)?;
    let views_ms = views_started.elapsed().as_millis();
    let indexes_started = std::time::Instant::now();
    conn.execute_batch(
        "
        CREATE INDEX IF NOT EXISTS idx_cur_spo ON triples(subject, predicate)
            WHERE is_current = 1 AND retracted = 0;
        CREATE INDEX IF NOT EXISTS idx_cur_pos ON triples(predicate, object, object_value)
            WHERE is_current = 1 AND retracted = 0;
        CREATE INDEX IF NOT EXISTS idx_predicate_integer_current ON triples(predicate, object_integer DESC, subject ASC)
            WHERE object_type = 'literal' AND object_datatype IN ('xsd:integer', 'xsd:int', 'xsd:long') AND is_current = 1 AND retracted = 0;
    ",
    )?;

    conn.execute_batch(
        "
        CREATE INDEX IF NOT EXISTS idx_backlinks_active ON triples(object, subject, predicate, tx)
        WHERE retracted = 0 AND object_type = 'iri' AND predicate != 'rdf:type';
    ",
    )?;

    conn.execute_batch(
        "
        CREATE INDEX IF NOT EXISTS idx_spr ON triples(subject, predicate, retracted, tx);
    ",
    )?;

    crate::search::ensure_access_table(conn).map_err(DbError::ConnectionError)?;
    let indexes_and_access_ms = indexes_started.elapsed().as_millis();
    if started.elapsed().as_millis() >= 100 {
        log_backend("debug", &format!("[STARTUP] migration_work legacy_ms={legacy_ms} views_ms={views_ms} indexes_and_access_ms={indexes_and_access_ms}"));
    }

    Ok(())
}

#[cfg(feature = "local-identity")]
fn ensure_identity_columns(conn: &Connection) -> Result<(), DbError> {
    for (name, sql_type) in [
        ("author_fingerprint", "TEXT"),
        ("signature", "BLOB"),
        ("canonicalization_version", "INTEGER"),
    ] {
        let exists = conn.query_row(
            "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name = ?1",
            [name],
            |row| row.get::<_, i64>(0),
        )? > 0;
        if !exists {
            conn.execute_batch(&format!("ALTER TABLE triples ADD COLUMN {name} {sql_type}"))?;
        }
    }
    Ok(())
}

pub fn get_connection() -> Result<Connection, DbError> {
    let db_path = get_db_path()?;
    initialize_db(&db_path)
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn test_db_error_from_rusqlite() {
        let rusqlite_err = rusqlite::Error::InvalidQuery;
        let db_err: DbError = rusqlite_err.into();

        match db_err {
            DbError::ConnectionError(_) => {}
            _ => panic!("Expected ConnectionError"),
        }
    }

    #[test]
    fn test_db_error_from_io() {
        let io_err = std::io::Error::new(std::io::ErrorKind::NotFound, "test error");
        let db_err: DbError = io_err.into();

        match db_err {
            DbError::IoError(_) => {}
            _ => panic!("Expected IoError"),
        }
    }

    #[test]
    fn test_create_schema() {
        let conn = Connection::open_in_memory().expect("Failed to create in-memory db");
        let result = create_schema(&conn);

        assert!(result.is_ok());

        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'",
                [],
                |row| row.get(0),
            )
            .expect("Failed to query tables");

        assert!(count > 0, "Schema should create tables");
    }

    #[test]
    fn current_views_are_only_rebuilt_for_legacy_definitions() {
        let conn = Connection::open_in_memory().unwrap();
        create_schema(&conn).unwrap();
        let schema_version = || {
            conn.pragma_query_value(None, "schema_version", |row| row.get::<_, i64>(0))
                .unwrap()
        };
        let version = schema_version();
        ensure_current_views(&conn).unwrap();
        assert_eq!(schema_version(), version);

        conn.execute_batch(
            "DROP VIEW entities; CREATE VIEW entities AS SELECT DISTINCT subject FROM triples;",
        )
        .unwrap();
        let legacy_version = schema_version();
        ensure_current_views(&conn).unwrap();
        let repaired_version = schema_version();
        assert!(repaired_version > legacy_version);
        ensure_current_views(&conn).unwrap();
        assert_eq!(schema_version(), repaired_version);
    }

    #[test]
    fn test_initialize_db_creates_new_database() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let db_path = temp_dir.path().join("test.db");

        assert!(!db_path.exists(), "Database should not exist initially");

        let result = initialize_db(&db_path);

        assert!(
            result.is_ok(),
            "Database initialization should succeed: {:?}",
            result.err()
        );
        assert!(db_path.exists(), "Database file should be created");

        let conn = Connection::open(&db_path).expect("Should open created database");
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table'",
                [],
                |row| row.get(0),
            )
            .expect("Failed to query tables");

        assert!(count > 0, "Initialized database should have tables");
    }

    #[test]
    fn test_initialize_db_reuses_existing_database() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let db_path = temp_dir.path().join("existing.db");

        {
            let conn = Connection::open(&db_path).expect("Failed to create initial db");
            conn.execute_batch(SCHEMA_SQL)
                .expect("Failed to create schema");
        }

        assert!(db_path.exists(), "Database should exist");

        let result = initialize_db(&db_path);

        assert!(result.is_ok(), "Should reuse existing database");
    }

    #[test]
    fn deferred_startup_skips_housekeeping_when_search_init_is_requested() {
        let temp_dir = TempDir::new().expect("Failed to create temp dir");
        let db_path = temp_dir.path().join("deferred.db");
        let conn = initialize_db_with_emit_deferred(&db_path, None::<fn(&str, serde_json::Value)>)
            .expect("required schema initialization should succeed");
        let vacuum_marker: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            vacuum_marker, 0,
            "VACUUM must not run in fast initialization"
        );
        let query_stats_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_stat1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            query_stats_table, 0,
            "ANALYZE must not run in fast initialization"
        );
        drop(conn);

        start_background_search_init(&db_path);
        let conn = Connection::open(&db_path).unwrap();
        let vacuum_marker: i64 = conn
            .query_row("PRAGMA user_version", [], |row| row.get(0))
            .unwrap();
        assert_eq!(vacuum_marker, 0, "deferred startup must never run VACUUM");
        let query_stats_table: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'sqlite_stat1'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(
            query_stats_table, 0,
            "search initialization must not run ANALYZE"
        );
    }

    #[test]
    fn test_get_db_path_returns_path() {
        let result = get_db_path();
        assert!(result.is_ok(), "get_db_path should return a valid path");

        let path = result.unwrap();
        assert!(path.to_str().is_some(), "Path should be valid UTF-8");
        assert!(path.file_name().is_some(), "Path should have a filename");
    }
}
