//! Trusted writes of values computed for calculated OWL properties.
//!
//! Ordinary `Individual::add_property` continues to reject calculated properties.
//! Formula/aggregation workers use this narrow API after computing a result.

use crate::eavto::{DbExecutor, Object, Triple};
use rusqlite::params;

/// The calculated-property metadata the caller resolved for this predicate.
/// This explicit classification keeps the materialization path unavailable to
/// ordinary property writes without introducing Foundation-specific IRIs here.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ComputedPropertyKind {
    Formula,
    Aggregation,
}

/// Append one materialized value using the normal executor/store write path.
///
/// `kind` is the generic property-type metadata resolved by the caller. The
/// property definition itself remains owned by the ontology; this API is a
/// trusted worker boundary and deliberately does not repeat OWL validation.
/// `assert_triples` preserves the existing replacement semantics for a
/// single-valued calculated result, and its write notifications are drained
/// and delivered by `DbExecutor` as usual.
pub async fn write_computed_property(
    executor: &DbExecutor,
    subject: String,
    predicate: String,
    value: String,
    datatype: String,
    kind: ComputedPropertyKind,
    formula_metadata_predicate: String,
    aggregation_metadata_predicate: String,
) -> Result<i64, String> {
    let calculated_metadata_predicate = match kind {
        ComputedPropertyKind::Formula => formula_metadata_predicate,
        ComputedPropertyKind::Aggregation => aggregation_metadata_predicate,
    };
    let result = executor
        .write(move |conn| {
            let metadata = crate::eavto::query::get_by_entity_predicate(
                conn,
                &predicate,
                &calculated_metadata_predicate,
            )
            .map_err(|error| error.to_string())?;
            if metadata.triples.is_empty() {
                return Err(format!(
                    "Property '{}' is not marked as the requested calculated property type",
                    predicate
                ));
            }
            let fact = Triple::new(
                &subject,
                &predicate,
                Object::Literal {
                    value,
                    datatype: Some(datatype),
                    language: None,
                },
            );
            crate::owl::assert_raw_triples(conn, &[fact], "formula_worker").map(|tx| tx.to_string())
        })
        .await?;
    result.parse::<i64>().map_err(|error| error.to_string())
}

/// Atomically append a calculated numeric value and its generic replay
/// watermark. Both facts share one EAVTO transaction, so a restart cannot leave
/// the checkpoint ahead of the value (or vice versa).
pub async fn write_computed_property_and_watermark(
    executor: &DbExecutor,
    subject: String,
    predicate: String,
    value: i64,
    checkpoint_subject: String,
    checkpoint_value_predicate: String,
    processed_through_tx: i64,
    checkpoint_identity: Vec<Triple>,
    kind: ComputedPropertyKind,
    formula_metadata_predicate: String,
    aggregation_metadata_predicate: String,
) -> Result<i64, String> {
    if processed_through_tx < 0 {
        return Err("calculated-property watermark cannot be negative".into());
    }
    let calculated_metadata_predicate = match kind {
        ComputedPropertyKind::Formula => formula_metadata_predicate,
        ComputedPropertyKind::Aggregation => aggregation_metadata_predicate,
    };
    executor
        .write(move |conn| {
            let metadata = crate::eavto::query::get_by_entity_predicate(
                conn,
                &predicate,
                &calculated_metadata_predicate,
            )
            .map_err(|error| error.to_string())?;
            if metadata.triples.is_empty() {
                return Err(format!(
                    "Property '{}' is not marked as a calculated property",
                    predicate
                ));
            }
            let value_fact = Triple::new(&subject, &predicate, Object::Integer(value));
            let watermark_fact = Triple::new(
                &checkpoint_subject,
                &checkpoint_value_predicate,
                Object::Integer(processed_through_tx),
            );
            let mut facts = checkpoint_identity;
            facts.push(value_fact);
            facts.push(watermark_fact);
            crate::owl::assert_raw_triples(conn, &facts, "calculated_count")
                .map(|tx| tx.to_string())
                .map_err(|e| e.to_string())
        })
        .await?
        .parse::<i64>()
        .map_err(|error| error.to_string())
}

/// Append a computed formula value and caller-owned provenance facts only when
/// none of the dependencies read at `source_snapshot_tx` changed in between.
/// Dependency identifiers are generic subject/predicate pairs. An empty
/// subject checks the whole predicate, for dependencies whose affected owner
/// cannot be narrowed from the formula definition. Domain meaning and
/// provenance vocabulary remain owned by the caller.
pub async fn write_computed_property_if_snapshot_current(
    executor: &DbExecutor,
    subject: String,
    predicate: String,
    value: String,
    datatype: String,
    source_snapshot_tx: i64,
    dependencies: Vec<(String, String)>,
    companion_facts: Vec<Triple>,
    kind: ComputedPropertyKind,
    formula_metadata_predicate: String,
    aggregation_metadata_predicate: String,
) -> Result<i64, String> {
    if source_snapshot_tx < 0 {
        return Err("calculated-property source snapshot cannot be negative".into());
    }
    let calculated_metadata_predicate = match kind {
        ComputedPropertyKind::Formula => formula_metadata_predicate,
        ComputedPropertyKind::Aggregation => aggregation_metadata_predicate,
    };
    executor
        .write(move |conn| {
            crate::eavto::store::with_transaction(conn, |conn| {
                if crate::eavto::query::current_snapshot_tx(conn)
                    .map_err(|error| error.to_string())?
                    < source_snapshot_tx
                {
                    return Err("calculated-property source snapshot is in the future".into());
                }
                for (dependency_subject, dependency_predicate) in &dependencies {
                    let changed: bool = if dependency_subject.is_empty() {
                        // A valid snapshot is nonnegative, so later tx values are positive.
                        // The partial index does not alter historical subject-query plans.
                        conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_predicate_tx_positive WHERE predicate=?1 AND tx>?2 AND tx>0 LIMIT 1)",
                            params![dependency_predicate, source_snapshot_tx],
                            |row| row.get(0),
                        )
                    } else {
                        conn.query_row(
                            "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate=?2 AND tx>?3 LIMIT 1)",
                            params![dependency_subject, dependency_predicate, source_snapshot_tx],
                            |row| row.get(0),
                        )
                    }
                    .map_err(|error| error.to_string())?;
                    if changed {
                        return Err(format!("calculated-property snapshot conflict for {dependency_subject} / {dependency_predicate}"));
                    }
                }
                let metadata = crate::eavto::query::get_by_entity_predicate(
                    conn,
                    &predicate,
                    &calculated_metadata_predicate,
                )
                .map_err(|error| error.to_string())?;
                if metadata.triples.is_empty() {
                    return Err(format!(
                        "Property '{}' is not marked as the requested calculated property type",
                        predicate
                    ));
                }
                let mut facts = companion_facts;
                facts.push(Triple::new(
                    &subject,
                    &predicate,
                    Object::Literal {
                        value,
                        datatype: Some(datatype),
                        language: None,
                    },
                ));
                crate::owl::assert_raw_triples(conn, &facts, "formula_worker")
                    .map(|tx| tx.to_string())
            })
        })
        .await?
        .parse::<i64>()
        .map_err(|error| error.to_string())
}

/// Read dependencies for a calculated value. Query membership proofs are
/// checked inside the same transaction as the value and its observation.
#[derive(Default)]
pub struct SnapshotDependencies {
    pub keys: Vec<(Option<String>, String)>,
    pub queries: Vec<super::query_property::QuerySnapshot>,
}

impl SnapshotDependencies {
    pub fn changed_since(&self, conn: &rusqlite::Connection, snapshot: i64) -> Result<bool, String> {
        if dependencies_changed_since(conn, snapshot, &self.keys)? {
            return Ok(true);
        }
        for query in &self.queries {
            if query.changed_since(conn, snapshot)? {
                return Ok(true);
            }
        }
        Ok(false)
    }
}

impl From<Vec<(String, String)>> for SnapshotDependencies {
    fn from(keys: Vec<(String, String)>) -> Self {
        Self {
            keys: keys.into_iter().map(|(subject, predicate)| {
                ((!subject.is_empty()).then_some(subject), predicate)
            }).collect(),
            queries: Vec::new(),
        }
    }
}

impl From<Vec<(Option<String>, String)>> for SnapshotDependencies {
    fn from(keys: Vec<(Option<String>, String)>) -> Self {
        Self { keys, queries: Vec::new() }
    }
}

/// Persist a calculated-property state for the exact source snapshot that was
/// evaluated. `value` is absent when an input is not available. In that case,
/// any prior materialized value is retracted in the same transaction as the
/// state marker, so readers never mistake a stale value for a current result.
/// The state predicate and companion facts are caller-owned vocabulary.
pub async fn write_computed_property_state_if_snapshot_current(
    executor: &DbExecutor,
    subject: String,
    predicate: String,
    value: Option<(String, String)>,
    state_subject: String,
    state_predicate: String,
    state: String,
    source_snapshot_tx: i64,
    dependencies: Vec<(String, String)>,
    companion_facts: Vec<Triple>,
    kind: ComputedPropertyKind,
    formula_metadata_predicate: String,
    aggregation_metadata_predicate: String,
) -> Result<i64, String> {
    write_computed_property_state_with_dependencies(
        executor, subject, predicate, value, state_subject, state_predicate, state,
        source_snapshot_tx, dependencies.into(), companion_facts, kind,
        formula_metadata_predicate, aggregation_metadata_predicate,
    ).await
}

/// Persist a calculated value and its observation using key and query dependencies.
pub async fn write_computed_property_state_with_dependencies(
    executor: &DbExecutor,
    subject: String,
    predicate: String,
    value: Option<(String, String)>,
    state_subject: String,
    state_predicate: String,
    state: String,
    source_snapshot_tx: i64,
    dependencies: SnapshotDependencies,
    mut companion_facts: Vec<Triple>,
    kind: ComputedPropertyKind,
    formula_metadata_predicate: String,
    aggregation_metadata_predicate: String,
) -> Result<i64, String> {
    if source_snapshot_tx < 0 {
        return Err("calculated-property source snapshot cannot be negative".into());
    }
    let calculated_metadata_predicate = match kind {
        ComputedPropertyKind::Formula => formula_metadata_predicate,
        ComputedPropertyKind::Aggregation => aggregation_metadata_predicate,
    };
    executor.write(move |conn| {
        crate::eavto::store::with_transaction(conn, |conn| {
            if crate::eavto::query::current_snapshot_tx(conn)
                .map_err(|error| error.to_string())? < source_snapshot_tx
            {
                return Err("calculated-property source snapshot is in the future".into());
            }
            if dependencies.changed_since(conn, source_snapshot_tx)? {
                return Err("calculated-property snapshot conflict: source dependencies changed".into());
            }
            let metadata = crate::eavto::query::get_by_entity_predicate(
                conn,
                &predicate,
                &calculated_metadata_predicate,
            ).map_err(|error| error.to_string())?;
            if metadata.triples.is_empty() {
                return Err(format!("Property '{}' is not marked as the requested calculated property type", predicate));
            }

            if let Some((value, datatype)) = value {
                companion_facts.push(Triple::new(
                    &subject,
                    &predicate,
                    Object::Literal { value, datatype: Some(datatype), language: None },
                ));
            } else {
                let prior = crate::eavto::query::get_by_entity_predicate(conn, &subject, &predicate)
                    .map_err(|error| error.to_string())?;
                if !prior.triples.is_empty() {
                    crate::eavto::store::retract_triples(conn, &prior.triples, "formula_worker")
                        .map_err(|error| error.to_string())?;
                }
            }
            companion_facts.push(Triple::new(
                &state_subject,
                &state_predicate,
                Object::Literal { value: state, datatype: Some("xsd:string".into()), language: None },
            ));
            crate::owl::assert_raw_triples(conn, &companion_facts, "formula_worker")
                .map(|tx| tx.to_string())
                .map_err(|error| error.to_string())
        })
    }).await?.parse::<i64>().map_err(|error| error.to_string())
}

/// Reports whether any immutable fact for the supplied dependency keys was
/// appended after a materialization snapshot. Retractions are rows too, so
/// this check catches removals as well as additions and replacements.
pub fn dependencies_changed_since(
    conn: &rusqlite::Connection,
    source_snapshot_tx: i64,
    dependencies: &[(Option<String>, String)],
) -> Result<bool, String> {
    if source_snapshot_tx < 0 {
        return Err("calculated-property source snapshot cannot be negative".into());
    }
    for (subject, predicate) in dependencies {
        let changed: bool = if let Some(subject) = subject {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND predicate=?2 AND tx>?3 LIMIT 1)",
                params![subject, predicate, source_snapshot_tx],
                |row| row.get(0),
            )
        } else {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_predicate_tx_positive WHERE predicate=?1 AND tx>?2 AND tx>0 LIMIT 1)",
                params![predicate, source_snapshot_tx],
                |row| row.get(0),
            )
        }
        .map_err(|error| error.to_string())?;
        if changed {
            return Ok(true);
        }
    }
    Ok(false)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{initialize_db, query};
    use std::{collections::HashMap, path::PathBuf};
    use tokio::sync::mpsc;

    // Profile the actual guard statement on the real writer connection.
    static GUARD_STEPS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    static GUARD_NS: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

    unsafe extern "C" fn profile_guard(_: u32, _: *mut std::ffi::c_void, statement: *mut std::ffi::c_void, duration: *mut std::ffi::c_void) -> i32 {
        let stmt = statement.cast::<rusqlite::ffi::sqlite3_stmt>();
        let sql = std::ffi::CStr::from_ptr(rusqlite::ffi::sqlite3_sql(stmt)).to_string_lossy();
        if sql.starts_with("SELECT EXISTS(SELECT 1 FROM triples") && sql.contains("predicate=?1 AND tx>?2") {
            GUARD_STEPS.store(rusqlite::ffi::sqlite3_stmt_status(stmt, rusqlite::ffi::SQLITE_STMTSTATUS_VM_STEP, 0) as usize, std::sync::atomic::Ordering::Relaxed);
            GUARD_NS.store(*duration.cast::<u64>(), std::sync::atomic::Ordering::Relaxed);
        }
        0
    }

    async fn run_global_guard_fixture(history: usize, suffix: usize) -> (usize, u64, std::time::Duration) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("guard.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, path, None);
        executor.write(move |conn| {
            conn.execute_batch("BEGIN; INSERT INTO transactions(origin,created_at) VALUES ('fixture',0);")
                .map_err(|e| e.to_string())?;
            let tx = conn.last_insert_rowid();
            {
                let mut insert = conn.prepare("INSERT INTO triples(subject,predicate,object,object_type,origin_id,tx,created_at,retracted) VALUES (?1,'rdf:type','test:Class','iri',1,?2,0,0)").map_err(|e| e.to_string())?;
                for i in 0..history {
                    insert.execute(params![format!("test:historical:{i}"), tx]).map_err(|e| e.to_string())?;
                }
            }
            conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
            crate::owl::assert_raw_triples(conn, &[Triple::new("test:computed", "test:aggregation", Object::Literal { value: "count".into(), datatype: Some("xsd:string".into()), language: None })], "fixture")?;
            // Fixed, synthetic stale planner statistics model a predicate-selective database.
            // Keep them identical while only the old type history grows.
            conn.execute_batch("ANALYZE; UPDATE sqlite_stat1 SET stat='1000000 100' WHERE idx='idx_pos'; UPDATE sqlite_stat1 SET stat='1000000 100000' WHERE idx='idx_tx'; ANALYZE sqlite_schema;").map_err(|e| e.to_string())?;
            let plan: String = conn.query_row("EXPLAIN QUERY PLAN SELECT 1 FROM triples WHERE predicate=?1 AND tx>?2 LIMIT 1", params!["rdf:type", tx], |r| r.get(3)).map_err(|e| e.to_string())?;
            eprintln!("fixture {history}: {plan}");
            Ok(String::new())
        }).await.unwrap();
        let snapshot = executor.current_snapshot_tx().await.unwrap();
        executor.write(move |conn| {
            crate::owl::assert_raw_triples(conn, &[Triple::new("test:other", "test:unrelated", Object::Integer(1))], "fixture")?;
            if suffix > 0 {
                conn.execute_batch("BEGIN; INSERT INTO transactions(origin,created_at) VALUES ('fixture-suffix',0)").map_err(|e| e.to_string())?;
                let tx = conn.last_insert_rowid();
                {
                    let mut insert = conn.prepare("INSERT INTO triples(subject,predicate,object,object_type,origin_id,tx,created_at,retracted) VALUES (?1,'test:unrelated','test:Value','iri',1,?2,0,0)").map_err(|e| e.to_string())?;
                    for i in 0..suffix { insert.execute(params![format!("test:suffix:{i}"), tx]).map_err(|e| e.to_string())?; }
                }
                conn.execute_batch("COMMIT").map_err(|e| e.to_string())?;
            }
            GUARD_STEPS.store(0, std::sync::atomic::Ordering::Relaxed);
            GUARD_NS.store(0, std::sync::atomic::Ordering::Relaxed);
            unsafe { rusqlite::ffi::sqlite3_trace_v2(conn.handle(), rusqlite::ffi::SQLITE_TRACE_PROFILE, Some(profile_guard), std::ptr::null_mut()); }
            Ok(String::new())
        }).await.unwrap();
        let started = std::time::Instant::now();
        write_computed_property_if_snapshot_current(
            &executor, "test:owner".into(), "test:computed".into(), "0".into(),
            "xsd:integer".into(), snapshot, vec![(String::new(), "rdf:type".into())], vec![],
            ComputedPropertyKind::Aggregation, "test:formula".into(), "test:aggregation".into(),
        ).await.unwrap();
        let elapsed = started.elapsed();
        let steps = executor.write(|conn| {
            unsafe { rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut()); }
            Ok(GUARD_STEPS.load(std::sync::atomic::Ordering::Relaxed).to_string())
        }).await.unwrap().parse().unwrap();
        let guard_ns = GUARD_NS.load(std::sync::atomic::Ordering::Relaxed);
        assert!(steps > 0, "guard SQL was not profiled");
        (steps, guard_ns, elapsed)
    }

    #[tokio::test]
    async fn global_guard_work_does_not_scale_with_old_type_history() {
        let small = run_global_guard_fixture(1_000, 0).await;
        let large = run_global_guard_fixture(10_000, 0).await;
        eprintln!("guard on writer: 1k={} VM steps, {} ns; 10k={} VM steps, {} ns; call latency {:?} / {:?}", small.0, small.1, large.0, large.1, small.2, large.2);
        assert!(large.0 <= small.0 + 1_000, "old history increased writer work: {small:?} -> {large:?}");
        let long_suffix = run_global_guard_fixture(10_000, 10_000).await;
        eprintln!("guard with 10k unrelated subsequent facts: {} VM steps, {} ns, call {:?}", long_suffix.0, long_suffix.1, long_suffix.2);
        assert!(long_suffix.0 <= large.0 + 1_000, "unrelated suffix increased writer work: {large:?} -> {long_suffix:?}");
    }

    #[test]
    fn global_guard_matches_original_for_old_and_recent_ranges() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE triples(subject TEXT, predicate TEXT, tx INTEGER, retracted INTEGER); CREATE INDEX idx_tx ON triples(tx); CREATE INDEX idx_pos ON triples(predicate,subject,tx); CREATE INDEX idx_predicate_tx_positive ON triples(predicate,tx) WHERE tx > 0;").unwrap();
        // Insertions, a retraction and reclassification occupy distinct revisions.
        conn.execute_batch("INSERT INTO triples VALUES
            ('legacy-negative','rdf:type',-1,0), ('legacy-zero','rdf:type',0,0),
            ('member','rdf:type',1,0), ('member','test:status',2,0),
            ('member','rdf:type',3,1), ('member','rdf:type',4,0),
            ('other','test:noise',5,0), ('other','test:status',6,0);").unwrap();
        for snapshot in 0..=7 {
            for predicate in ["rdf:type", "test:status", "test:noise", "test:absent"] {
                let original: bool = conn.query_row(
                    "SELECT EXISTS(SELECT 1 FROM triples WHERE predicate=?1 AND tx>?2 LIMIT 1)",
                    params![predicate, snapshot], |row| row.get(0),
                ).unwrap();
                let actual = dependencies_changed_since(&conn, snapshot, &[(None, predicate.into())]).unwrap();
                assert_eq!(actual, original, "snapshot={snapshot}, predicate={predicate}");
            }
        }
        assert!(!dependencies_changed_since(&conn, 4, &[(Some("member".into()), "test:status".into())]).unwrap());
        assert!(dependencies_changed_since(&conn, 1, &[(Some("member".into()), "test:status".into())]).unwrap());
        assert!(dependencies_changed_since(&conn, -1, &[]).is_err());
    }

    #[test]
    fn old_snapshot_reports_long_unrelated_suffix_tradeoff() {
        use rusqlite::StatementStatus;
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE triples(subject TEXT, predicate TEXT, tx INTEGER); CREATE INDEX idx_tx ON triples(tx); CREATE INDEX idx_pos ON triples(predicate,subject,tx); INSERT INTO triples VALUES('member','rdf:type',1); WITH RECURSIVE n(x) AS (SELECT 2 UNION ALL SELECT x+1 FROM n WHERE x<10001) INSERT INTO triples SELECT 'other','noise',x FROM n;").unwrap();
        let measure = |sql: &str| {
            let mut stmt = conn.prepare(sql).unwrap();
            let changed: bool = stmt.query_row(params!["rdf:type", 1], |r| r.get(0)).unwrap();
            (changed, stmt.get_status(StatementStatus::VmStep))
        };
        let baseline = measure("SELECT EXISTS(SELECT 1 FROM triples WHERE predicate=?1 AND tx>?2 LIMIT 1)");
        let candidate = measure("SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_tx WHERE predicate=?1 AND tx>?2 LIMIT 1)");
        conn.execute_batch("CREATE INDEX idx_predicate_tx_positive ON triples(predicate,tx) WHERE tx > 0").unwrap();
        let bounded = measure("SELECT EXISTS(SELECT 1 FROM triples INDEXED BY idx_predicate_tx_positive WHERE predicate=?1 AND tx>?2 AND tx>0 LIMIT 1)");
        assert_eq!(baseline.0, candidate.0);
        assert_eq!(baseline.0, bounded.0);
        assert!(!candidate.0);
        assert!(bounded.1 <= baseline.1 + 10, "bounded index regressed old snapshot: {baseline:?} -> {bounded:?}");
        eprintln!("old snapshot, 10k unrelated subsequent facts: baseline={} tx={} composite={} VM steps", baseline.1, candidate.1, bounded.1);
    }

    #[tokio::test]
    async fn global_guard_rejects_post_snapshot_type_changes_without_writing_stale_value() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("global-conflict.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, path, None);
        executor.write(|conn| {
            crate::owl::assert_raw_triples(conn, &[Triple::new("test:computed", "test:aggregation", Object::Literal { value: "count".into(), datatype: Some("xsd:string".into()), language: None })], "fixture")?;
            Ok(String::new())
        }).await.unwrap();
        let snapshot = executor.current_snapshot_tx().await.unwrap();
        executor.write(|conn| {
            crate::owl::assert_raw_triples(conn, &[Triple::new("test:member", "rdf:type", Object::Iri("test:Entry".into()))], "fixture")?;
            Ok(String::new())
        }).await.unwrap();
        let error = write_computed_property_if_snapshot_current(
            &executor, "test:owner".into(), "test:computed".into(), "0".into(), "xsd:integer".into(),
            snapshot, vec![(String::new(), "rdf:type".into())], vec![], ComputedPropertyKind::Aggregation,
            "test:formula".into(), "test:aggregation".into(),
        ).await.unwrap_err();
        assert!(error.starts_with("calculated-property snapshot conflict"), "{error}");
        let values = executor.read(|conn| query::get_by_entity_predicate(conn, "test:owner", "test:computed").map(|r| r.triples).map_err(|e| e.to_string())).await.unwrap();
        assert!(values.is_empty());
    }

    #[tokio::test]
    async fn global_guard_rejects_retraction_and_reclassification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("type-events.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, path, None);
        executor.write(|conn| {
            crate::owl::assert_raw_triples(conn, &[
                Triple::new("test:computed", "test:aggregation", Object::Literal { value: "count".into(), datatype: Some("xsd:string".into()), language: None }),
                Triple::new("test:member", "rdf:type", Object::Iri("test:First".into())),
            ], "fixture")?;
            Ok(String::new())
        }).await.unwrap();
        for retraction in [true, false] {
            let snapshot = executor.current_snapshot_tx().await.unwrap();
            executor.write(move |conn| {
                let fact = Triple::new("test:member", "rdf:type", Object::Iri(if retraction { "test:First" } else { "test:Second" }.into()));
                if retraction { crate::eavto::store::retract_triples(conn, &[fact], "fixture").map_err(|e| e.to_string())?; }
                else { crate::owl::assert_raw_triples(conn, &[fact], "fixture")?; }
                Ok(String::new())
            }).await.unwrap();
            let result = write_computed_property_if_snapshot_current(&executor, "test:owner".into(), "test:computed".into(), "0".into(), "xsd:integer".into(), snapshot, vec![(String::new(), "rdf:type".into())], vec![], ComputedPropertyKind::Aggregation, "test:formula".into(), "test:aggregation".into()).await;
            assert!(result.unwrap_err().starts_with("calculated-property snapshot conflict"));
        }
        let values = executor.read(|conn| query::get_by_entity_predicate(conn, "test:owner", "test:computed").map(|r| r.triples).map_err(|e| e.to_string())).await.unwrap();
        assert!(values.is_empty());
    }

    struct PausedGuard {
        entered: std::sync::mpsc::Sender<()>,
        release: std::sync::mpsc::Receiver<()>,
    }

    unsafe extern "C" fn pause_guard(_: u32, context: *mut std::ffi::c_void, statement: *mut std::ffi::c_void, _: *mut std::ffi::c_void) -> i32 {
        let stmt = statement.cast::<rusqlite::ffi::sqlite3_stmt>();
        let sql = std::ffi::CStr::from_ptr(rusqlite::ffi::sqlite3_sql(stmt)).to_string_lossy();
        if sql.starts_with("SELECT EXISTS(SELECT 1 FROM triples") && sql.contains("predicate=?1 AND tx>?2") {
            let hook = &*context.cast::<PausedGuard>();
            let _ = hook.entered.send(());
            let _ = hook.release.recv();
        }
        0
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn global_guard_serializes_an_independent_writer_through_commit() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("guard-concurrency.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, path.clone(), None);
        executor.write(|conn| {
            crate::owl::assert_raw_triples(conn, &[Triple::new("test:computed", "test:aggregation", Object::Literal { value: "count".into(), datatype: Some("xsd:string".into()), language: None })], "fixture")?;
            Ok(String::new())
        }).await.unwrap();
        let snapshot = executor.current_snapshot_tx().await.unwrap();
        let (entered_tx, entered_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let hook = Box::into_raw(Box::new(PausedGuard { entered: entered_tx, release: release_rx })) as usize;
        executor.write(move |conn| {
            unsafe { rusqlite::ffi::sqlite3_trace_v2(conn.handle(), rusqlite::ffi::SQLITE_TRACE_PROFILE, Some(pause_guard), hook as *mut _); }
            Ok(String::new())
        }).await.unwrap();
        let writer = executor.clone();
        let pending = tokio::spawn(async move {
            write_computed_property_if_snapshot_current(&writer, "test:owner".into(), "test:computed".into(), "0".into(), "xsd:integer".into(), snapshot, vec![(String::new(), "rdf:type".into())], vec![], ComputedPropertyKind::Aggregation, "test:formula".into(), "test:aggregation".into()).await
        });
        entered_rx.recv_timeout(std::time::Duration::from_secs(10)).unwrap();
        let mut other = rusqlite::Connection::open(&path).unwrap();
        other.busy_timeout(std::time::Duration::ZERO).unwrap();
        let competing = crate::owl::assert_raw_triples(&mut other, &[Triple::new("test:member", "rdf:type", Object::Iri("test:Entry".into()))], "fixture");
        release_tx.send(()).unwrap();
        let outcome = pending.await.unwrap();
        executor.write(move |conn| {
            unsafe {
                rusqlite::ffi::sqlite3_trace_v2(conn.handle(), 0, None, std::ptr::null_mut());
                drop(Box::from_raw(hook as *mut PausedGuard));
            }
            Ok(String::new())
        }).await.unwrap();
        let error = competing.expect_err("independent writer committed between guard and value");
        assert!(error.contains("locked") || error.contains("busy"), "unexpected competing writer error: {error}");
        assert!(outcome.is_ok(), "{outcome:?}");
    }

    #[tokio::test]
    async fn writes_computed_fact_and_notifies_through_executor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("materialization.db");
        let conn = initialize_db(&path).unwrap();
        let (notify_tx, mut notify_rx) = mpsc::unbounded_channel::<(
            HashMap<String, Vec<String>>,
            Vec<String>,
            Vec<crate::eavto::store::WrittenTriple>,
        )>();
        let executor = DbExecutor::new_with_notify(conn, PathBuf::from(&path), Some(notify_tx));
        executor
            .write(|conn| {
                let marker = Triple::new(
                    "test:computed",
                    "test:formula",
                    Object::Literal {
                        value: "1 + 1".into(),
                        datatype: Some("xsd:string".into()),
                        language: None,
                    },
                );
                crate::owl::assert_raw_triples(conn, &[marker], "test").map(|_| String::new())
            })
            .await
            .unwrap();
        let _ = notify_rx.try_recv().unwrap();

        let tx = write_computed_property(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            "42".into(),
            "xsd:integer".into(),
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap();

        let current = executor
            .read(move |conn| {
                query::get_by_entity_predicate(conn, "test:instance", "test:computed")
                    .map(|result| result.triples)
                    .map_err(|error| error.to_string())
            })
            .await
            .unwrap();
        assert_eq!(current.len(), 1);
        assert_eq!(current[0].tx, tx);
        assert_eq!(current[0].object.as_literal(), Some("42".into()));

        let (subjects, _, written) = notify_rx.try_recv().unwrap();
        assert_eq!(subjects.get("test:instance").unwrap(), &["test:computed"]);
        assert_eq!(written.len(), 1);
        assert_eq!(written[0].tx, tx);
        assert_eq!(written[0].object_value.as_deref(), Some("42"));

        let watermark_tx = write_computed_property_and_watermark(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            43,
            "test:checkpoint".into(),
            "test:processedThroughTx".into(),
            100,
            vec![Triple::new(
                "test:checkpoint",
                "test:forInstance",
                Object::Iri("test:instance".into()),
            )],
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap();
        let pair = executor
            .read(move |conn| {
                let value = query::get_by_entity_predicate(conn, "test:instance", "test:computed")
                    .map_err(|error| error.to_string())?
                    .triples;
                let watermark = query::get_by_entity_predicate(
                    conn,
                    "test:checkpoint",
                    "test:processedThroughTx",
                )
                .map_err(|error| error.to_string())?
                .triples;
                Ok((value, watermark))
            })
            .await
            .unwrap();
        assert_eq!(pair.0[0].tx, watermark_tx);
        assert_eq!(pair.1[0].tx, watermark_tx);
        assert_eq!(pair.0[0].object.as_literal().as_deref(), Some("43"));
        assert_eq!(pair.1[0].object.as_literal().as_deref(), Some("100"));
        let _ = notify_rx.try_recv().unwrap();
    }

    #[tokio::test]
    async fn awaiting_input_retracts_old_value_and_persists_state_with_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("awaiting_materialization.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, PathBuf::from(&path), None);
        executor
            .write(|conn| {
                crate::owl::assert_raw_triples(
                    conn,
                    &[Triple::new(
                        "test:computed",
                        "test:formula",
                        Object::Literal {
                            value: "{{test:input}} + 1".into(),
                            datatype: Some("xsd:string".into()),
                            language: None,
                        },
                    )],
                    "test",
                )
                .map(|_| String::new())
            })
            .await
            .unwrap();

        let marker_facts = |snapshot| {
            vec![
                Triple::new(
                    "test:materialization",
                    "rdf:type",
                    Object::Iri("test:Materialization".into()),
                ),
                Triple::new(
                    "test:materialization",
                    "test:sourceSnapshotTx",
                    Object::Integer(snapshot),
                ),
            ]
        };
        write_computed_property_state_if_snapshot_current(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            Some(("7".into(), "xsd:integer".into())),
            "test:materialization".into(),
            "test:state".into(),
            "current".into(),
            0,
            vec![],
            marker_facts(0),
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap();

        let snapshot = executor.current_snapshot_tx().await.unwrap();
        write_computed_property_state_if_snapshot_current(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            None,
            "test:materialization".into(),
            "test:state".into(),
            "awaiting_input".into(),
            snapshot,
            vec![],
            marker_facts(snapshot),
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap();

        let (value, state) = executor
            .read(|conn| {
                let value = query::get_by_entity_predicate(conn, "test:instance", "test:computed")
                    .map_err(|error| error.to_string())?
                    .triples;
                let state =
                    query::get_by_entity_predicate(conn, "test:materialization", "test:state")
                        .map_err(|error| error.to_string())?
                        .triples;
                Ok((value, state))
            })
            .await
            .unwrap();
        assert!(value.is_empty());
        assert_eq!(
            state.last().unwrap().object.as_literal().as_deref(),
            Some("awaiting_input")
        );
    }

    #[tokio::test]
    async fn formula_snapshot_conflicts_retry_and_commit_result_with_provenance() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("formula-snapshot.db");
        let conn = initialize_db(&path).unwrap();
        let executor = DbExecutor::new_with_notify(conn, PathBuf::from(&path), None);
        executor
            .write(|conn| {
                crate::owl::assert_raw_triples(
                    conn,
                    &[Triple::new(
                        "test:computed",
                        "test:formula",
                        Object::Literal {
                            value: "{{test:input}} * 2".into(),
                            datatype: Some("xsd:string".into()),
                            language: None,
                        },
                    )],
                    "test",
                )
                .map(|_| String::new())
            })
            .await
            .unwrap();
        let stale_snapshot = executor.current_snapshot_tx().await.unwrap();
        executor
            .write(|conn| {
                crate::owl::assert_raw_triples(
                    conn,
                    &[Triple::new(
                        "test:instance",
                        "test:input",
                        Object::Integer(7),
                    )],
                    "test",
                )
                .map(|_| String::new())
            })
            .await
            .unwrap();

        let stale = write_computed_property_if_snapshot_current(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            "12".into(),
            "xsd:integer".into(),
            stale_snapshot,
            vec![("test:instance".into(), "test:input".into())],
            vec![Triple::new(
                "test:materialization",
                "test:sourceSnapshotTx",
                Object::Integer(stale_snapshot),
            )],
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap_err();
        assert!(stale.starts_with("calculated-property snapshot conflict"));

        let fresh_snapshot = executor.current_snapshot_tx().await.unwrap();
        let write_tx = write_computed_property_if_snapshot_current(
            &executor,
            "test:instance".into(),
            "test:computed".into(),
            "14".into(),
            "xsd:integer".into(),
            fresh_snapshot,
            vec![("test:instance".into(), "test:input".into())],
            vec![Triple::new(
                "test:materialization",
                "test:sourceSnapshotTx",
                Object::Integer(fresh_snapshot),
            )],
            ComputedPropertyKind::Formula,
            "test:formula".into(),
            "test:aggregation".into(),
        )
        .await
        .unwrap();
        let pair = executor
            .read(|conn| {
                let result = query::get_by_entity_predicate(conn, "test:instance", "test:computed")
                    .map_err(|error| error.to_string())?
                    .triples;
                let stamp = query::get_by_entity_predicate(
                    conn,
                    "test:materialization",
                    "test:sourceSnapshotTx",
                )
                .map_err(|error| error.to_string())?
                .triples;
                Ok((result, stamp))
            })
            .await
            .unwrap();
        assert_eq!(pair.0[0].tx, write_tx);
        assert_eq!(pair.1[0].tx, write_tx);
        assert_eq!(pair.0[0].object.as_literal().as_deref(), Some("14"));
        assert_eq!(
            pair.1[0]
                .object
                .as_literal()
                .and_then(|value| value.parse::<i64>().ok()),
            Some(fresh_snapshot)
        );

        executor.write(|conn| {
            conn.execute(
                "INSERT INTO transactions (origin, created_at) VALUES ('test-retraction', 0)",
                [],
            ).map_err(|error| error.to_string())?;
            let tx = conn.last_insert_rowid();
            conn.execute(
                "INSERT INTO triples (subject,predicate,object_value,object_type,object_datatype,object_integer,origin_id,tx,created_at,retracted,is_current) VALUES ('test:instance','test:input','7','literal','xsd:integer',7,1,?1,0,1,0)",
                [tx],
            ).map_err(|error| error.to_string())?;
            Ok(String::new())
        }).await.unwrap();
        let changed = executor
            .read(move |conn| {
                dependencies_changed_since(
                    conn,
                    fresh_snapshot,
                    &[(Some("test:instance".into()), "test:input".into())],
                )
            })
            .await
            .unwrap();
        assert!(
            changed,
            "a retraction must invalidate the prior source snapshot"
        );
    }

    #[test]
    fn ordinary_property_write_still_rejects_formula_properties() {
        use crate::owl::{Class, ClassType, Individual, Property, PropertyType};
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        Class::new("test:Class")
            .assert(
                &mut conn,
                ClassType::OwlClass,
                "Class",
                "https://example.com/icon.svg",
                None,
                "test",
            )
            .unwrap();
        Property::new("test:computed")
            .assert(
                &mut conn,
                PropertyType::DatatypeProperty,
                "computed",
                None,
                &["test:Class"],
                Some("xsd:integer"),
                Some("unit:Count"),
                "test",
            )
            .unwrap();
        let subject = Individual::new("test:instance");
        subject
            .assert(
                &mut conn,
                "test:Class",
                "Instance",
                "https://example.com/icon.svg",
                "test",
            )
            .unwrap();
        conn.execute(
            "INSERT INTO transactions (origin, created_at) VALUES ('test', 0)",
            [],
        )
        .unwrap();
        let tx = conn.last_insert_rowid();
        conn.execute(
            "INSERT INTO triples (subject, predicate, object_value, object_type, object_datatype, origin_id, tx, created_at, retracted) VALUES ('test:computed', 'foundation:formula', '1 + 1', 'literal', 'xsd:string', 1, ?1, 0, 0)",
            [tx],
        )
        .unwrap();

        let result = subject.add_property(
            &mut conn,
            "test:computed",
            vec![Object::Literal {
                value: "2".into(),
                datatype: Some("xsd:integer".into()),
                language: None,
            }],
            "test",
        );
        assert!(matches!(
            result,
            Err(crate::owl::OwlError::ValidationError(_))
        ));
    }
}
