//! Exact, rebuildable indexes for current relationship reads. Facts remain authoritative.

use rusqlite::{params, Connection, OptionalExtension};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use std::time::{Duration, Instant};

const VERSION: i64 = 1;
const BACKFILL_SUBJECTS: usize = 32;
const MAINTENANCE_BUDGET: Duration = Duration::from_millis(12);
const RECLAIM_ROWS: i64 = 256;

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct OrderedRelationshipRule {
    pub relation_predicate: String,
    pub related_class_iri: String,
    pub order_predicate: String,
}

struct Manifest {
    version: i64,
    generation: i64,
    schema_cookie: i64,
    state: String,
    after: Option<String>,
}

const SCHEMA: &str = "
    CREATE TABLE IF NOT EXISTS current_links_manifest (
        id INTEGER PRIMARY KEY CHECK (id=1), version INTEGER NOT NULL,
        generation INTEGER NOT NULL, schema_cookie INTEGER NOT NULL,
        state TEXT NOT NULL CHECK (state IN ('inactive','building','ready')),
        after TEXT, write_epoch INTEGER NOT NULL
    );
    CREATE TABLE IF NOT EXISTS current_links_rules (
        relation TEXT NOT NULL, class TEXT NOT NULL, ordering TEXT NOT NULL,
        PRIMARY KEY (relation,class,ordering)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS current_links_dirty (
        generation INTEGER NOT NULL, epoch INTEGER NOT NULL, subject TEXT NOT NULL,
        PRIMARY KEY (generation,epoch,subject)
    ) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS current_links_grouped (
        generation INTEGER NOT NULL, subject TEXT NOT NULL, target TEXT NOT NULL,
        predicate TEXT NOT NULL, class TEXT, last_tx INTEGER NOT NULL,
        PRIMARY KEY (generation,subject,target,predicate)
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS current_links_grouped_cover
      ON current_links_grouped (generation,target,predicate,class,last_tx DESC,subject);
    CREATE TABLE IF NOT EXISTS current_links_ordered (
        generation INTEGER NOT NULL, subject TEXT NOT NULL, target TEXT NOT NULL,
        relation TEXT NOT NULL, class TEXT NOT NULL, ordering TEXT NOT NULL,
        sort TEXT NOT NULL, copies INTEGER NOT NULL,
        PRIMARY KEY (generation,subject,target,relation,class,ordering)
    ) WITHOUT ROWID;
    CREATE INDEX IF NOT EXISTS current_links_ordered_cover
      ON current_links_ordered (generation,relation,class,ordering,target,sort DESC,subject,copies);
";

fn capture(row: &str) -> String {
    format!(
        "INSERT OR IGNORE INTO current_links_dirty
         SELECT generation,write_epoch,{row}.subject FROM current_links_manifest
         WHERE id=1 AND state IN ('building','ready') AND {row}.is_current=1 AND {row}.retracted=0
           AND (({row}.object_type='iri' AND ({row}.predicate='rdf:type' OR {row}.object!={row}.subject
                 OR {row}.predicate IN (SELECT relation FROM current_links_rules)))
                OR {row}.predicate IN (SELECT ordering FROM current_links_rules));"
    )
}

fn install_triggers(conn: &Connection) -> rusqlite::Result<()> {
    let old = capture("OLD");
    let new = capture("NEW");
    conn.execute_batch(&format!(
        "DROP TRIGGER IF EXISTS current_links_capture_insert;
         DROP TRIGGER IF EXISTS current_links_capture_update;
         DROP TRIGGER IF EXISTS current_links_capture_delete;
         CREATE TRIGGER current_links_capture_insert AFTER INSERT ON triples BEGIN {new} END;
         CREATE TRIGGER current_links_capture_update AFTER UPDATE ON triples BEGIN {old} {new} END;
         CREATE TRIGGER current_links_capture_delete AFTER DELETE ON triples BEGIN {old} END;"
    ))
}

fn schema_cookie(conn: &Connection) -> rusqlite::Result<i64> {
    conn.pragma_query_value(None, "schema_version", |row| row.get(0))
}

fn load_manifest(conn: &Connection) -> rusqlite::Result<Option<Manifest>> {
    let exists = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type='table' AND name='current_links_manifest')"
    )?.query_row([], |row| row.get::<_, bool>(0))?;
    if !exists {
        return Ok(None);
    }

    conn.prepare_cached(
        "SELECT version,generation,schema_cookie,state,after FROM current_links_manifest WHERE id=1"
    )?.query_row([], |row| Ok(Manifest {
        version: row.get(0)?,
        generation: row.get(1)?,
        schema_cookie: row.get(2)?,
        state: row.get(3)?,
        after: row.get(4)?,
    })).optional()
}

fn load_rules(conn: &Connection) -> rusqlite::Result<Vec<OrderedRelationshipRule>> {
    let mut stmt = conn.prepare_cached(
        "SELECT relation,class,ordering FROM current_links_rules ORDER BY relation,class,ordering",
    )?;
    let rows = stmt.query_map([], |row| {
        Ok(OrderedRelationshipRule {
            relation_predicate: row.get(0)?,
            related_class_iri: row.get(1)?,
            order_predicate: row.get(2)?,
        })
    })?;
    rows.collect()
}

fn compatible(conn: &Connection, manifest: &Manifest) -> rusqlite::Result<bool> {
    Ok(manifest.version == VERSION && manifest.schema_cookie == schema_cookie(conn)?)
}

fn dirty_exists(conn: &Connection, generation: i64) -> rusqlite::Result<bool> {
    conn.prepare_cached("SELECT EXISTS(SELECT 1 FROM current_links_dirty WHERE generation=?1)")?
        .query_row([generation], |row| row.get(0))
}

fn ready_generation(conn: &Connection) -> rusqlite::Result<Option<i64>> {
    let Some(manifest) = load_manifest(conn)? else {
        return Ok(None);
    };
    if manifest.state != "ready"
        || !compatible(conn, &manifest)?
        || dirty_exists(conn, manifest.generation)?
    {
        return Ok(None);
    }
    Ok(Some(manifest.generation))
}

/// Whether this pinned snapshot can use the exact derived relationships.
pub fn current_relationship_projections_ready(conn: &Connection) -> bool {
    !conn.is_autocommit() && ready_generation(conn).is_ok_and(|generation| generation.is_some())
}

fn arm(conn: &Connection, rules: &[OrderedRelationshipRule]) -> rusqlite::Result<()> {
    let previous = load_manifest(conn)?;
    if previous
        .as_ref()
        .is_some_and(|manifest| manifest.version > VERSION)
    {
        return Err(rusqlite::Error::InvalidQuery);
    }
    if let Some(current) = &previous {
        if current.state != "inactive" && compatible(conn, current)? && load_rules(conn)? == rules {
            return Ok(());
        }
    }
    conn.execute_batch(SCHEMA)?;
    install_triggers(conn)?;
    conn.execute("DELETE FROM current_links_rules", [])?;
    for rule in rules {
        conn.execute(
            "INSERT INTO current_links_rules VALUES (?1,?2,?3)",
            params![
                rule.relation_predicate,
                rule.related_class_iri,
                rule.order_predicate
            ],
        )?;
    }
    let generation = previous.map_or(1, |old| old.generation + 1);
    conn.execute(
        "INSERT INTO current_links_manifest VALUES (1,?1,?2,?3,'building',NULL,0)
         ON CONFLICT(id) DO UPDATE SET version=excluded.version,generation=excluded.generation,
           schema_cookie=excluded.schema_cookie,state='building',after=NULL,write_epoch=0",
        params![VERSION, generation, schema_cookie(conn)?],
    )?;
    Ok(())
}

fn refresh_subject(conn: &Connection, generation: i64, subject: &str) -> rusqlite::Result<()> {
    conn.prepare_cached(
        "DELETE FROM current_links_grouped AS prior WHERE generation=?1 AND subject=?2 AND NOT EXISTS (
             SELECT 1 FROM triples t INDEXED BY idx_spo
             WHERE t.subject=?2 AND t.predicate=prior.predicate AND t.object=prior.target
               AND t.object_type='iri' AND t.is_current=1 AND t.retracted=0
         )"
    )?.execute(params![generation, subject])?;
    conn.prepare_cached(
        "INSERT INTO current_links_grouped(generation,subject,target,predicate,class,last_tx)
         SELECT ?1,t.subject,t.object,t.predicate,(
            SELECT MIN(typ.object) FROM triples typ INDEXED BY idx_cur_spo
            WHERE typ.subject=?2 AND typ.predicate='rdf:type' AND typ.object_type='iri'
              AND typ.is_current=1 AND typ.retracted=0
         ), MAX(t.tx)
         FROM triples t INDEXED BY idx_cur_spo
         WHERE t.subject=?2 AND t.object_type='iri' AND t.predicate!='rdf:type' AND t.object!=?2
           AND t.is_current=1 AND t.retracted=0
         GROUP BY t.object,t.predicate
         ON CONFLICT(generation,subject,target,predicate) DO UPDATE SET class=excluded.class,last_tx=excluded.last_tx
         WHERE current_links_grouped.class IS NOT excluded.class OR current_links_grouped.last_tx != excluded.last_tx"
    )?.execute(params![generation, subject])?;

    conn.prepare_cached(
        "DELETE FROM current_links_ordered AS prior WHERE generation=?1 AND subject=?2 AND NOT EXISTS (
             SELECT 1 FROM triples rel INDEXED BY idx_spo
             CROSS JOIN triples typ INDEXED BY idx_cur_spo ON typ.subject=?2 AND typ.predicate='rdf:type'
               AND typ.object=prior.class AND typ.object_type='iri' AND typ.is_current=1 AND typ.retracted=0
             CROSS JOIN triples ord INDEXED BY idx_cur_spo ON ord.subject=?2 AND ord.predicate=prior.ordering
               AND ord.is_current=1 AND ord.retracted=0
               AND COALESCE(ord.object_value,ord.object_integer,ord.object_number,ord.object_boolean,ord.object) IS NOT NULL
             WHERE rel.subject=?2 AND rel.predicate=prior.relation AND rel.object=prior.target
               AND rel.object_type='iri' AND rel.is_current=1 AND rel.retracted=0
         )"
    )?.execute(params![generation, subject])?;
    conn.prepare_cached(
        "WITH candidates AS MATERIALIZED (
             SELECT rel.object AS target,r.relation,r.class,r.ordering,COUNT(*) AS copies,(
                 SELECT MIN(COALESCE(ord.object_value,CAST(ord.object_integer AS TEXT),
                            CAST(ord.object_number AS TEXT),CAST(ord.object_boolean AS TEXT),ord.object))
                 FROM triples ord INDEXED BY idx_cur_spo
                 WHERE ord.subject=?2 AND ord.predicate=r.ordering AND ord.is_current=1 AND ord.retracted=0
             ) AS sort
             FROM current_links_rules r
             CROSS JOIN triples rel INDEXED BY idx_cur_spo ON rel.subject=?2 AND rel.predicate=r.relation
               AND rel.is_current=1 AND rel.retracted=0 AND rel.object_type='iri'
             CROSS JOIN triples typ INDEXED BY idx_cur_spo ON typ.subject=?2 AND typ.predicate='rdf:type'
               AND typ.object=r.class AND typ.is_current=1 AND typ.retracted=0 AND typ.object_type='iri'
             GROUP BY rel.object,r.relation,r.class,r.ordering
         )
         INSERT INTO current_links_ordered (generation,subject,target,relation,class,ordering,sort,copies)
         SELECT ?1,?2,target,relation,class,ordering,sort,copies FROM candidates WHERE sort IS NOT NULL
         ON CONFLICT(generation,subject,target,relation,class,ordering) DO UPDATE SET sort=excluded.sort,copies=excluded.copies
         WHERE current_links_ordered.sort != excluded.sort OR current_links_ordered.copies != excluded.copies"
    )?.execute(params![generation, subject])?;
    Ok(())
}

#[derive(Clone, Copy)]
pub(crate) struct WriteEpoch {
    generation: i64,
    epoch: i64,
}

/// Mark the boundary so a managed commit does not drain unbounded work left by an old binary.
pub(crate) fn begin_write(conn: &Connection) -> rusqlite::Result<Option<WriteEpoch>> {
    let Some(manifest) = load_manifest(conn)? else {
        return Ok(None);
    };
    if manifest.state == "inactive" || !compatible(conn, &manifest)? {
        return Ok(None);
    }
    let epoch = conn.prepare_cached(
        "UPDATE current_links_manifest SET write_epoch=write_epoch+1 WHERE id=1 RETURNING write_epoch"
    )?.query_row([], |row| row.get(0))?;
    Ok(Some(WriteEpoch {
        generation: manifest.generation,
        epoch,
    }))
}

pub(crate) fn finish_write(conn: &Connection, epoch: Option<WriteEpoch>) -> rusqlite::Result<()> {
    // Source facts are authoritative. Projection refresh belongs exclusively
    // to the background maintenance worker; never hold the caller's write
    // transaction open to update derived rows.
    let _ = (conn, epoch);
    Ok(())
}

thread_local! {
    static MANAGED_CONNECTION: std::cell::Cell<*const Connection> = const { std::cell::Cell::new(std::ptr::null()) };
}

pub(crate) struct WriteScope {
    previous: *const Connection,
    epoch: Option<WriteEpoch>,
}

impl Drop for WriteScope {
    fn drop(&mut self) {
        MANAGED_CONNECTION.set(self.previous);
    }
}

pub(crate) fn covered_write<T>(
    conn: &mut Connection,
    operation: impl FnOnce(&mut Connection) -> Result<T, String>,
) -> Result<T, String> {
    let connection = conn as *const Connection;
    if MANAGED_CONNECTION.get() == connection {
        return operation(conn);
    }
    let epoch = begin_write(conn).map_err(|error| error.to_string())?;
    let scope = WriteScope {
        previous: MANAGED_CONNECTION.replace(connection),
        epoch,
    };
    let result = operation(conn)?;
    finish_write(conn, scope.epoch).map_err(|error| error.to_string())?;
    Ok(result)
}

pub(crate) fn covered_write_ref<T, E>(
    conn: &Connection,
    operation: impl FnOnce() -> Result<T, E>,
) -> Result<T, E>
where
    E: From<rusqlite::Error>,
{
    if std::ptr::eq(MANAGED_CONNECTION.get(), conn) {
        return operation();
    }
    let epoch = begin_write(conn)?;
    let scope = WriteScope {
        previous: MANAGED_CONNECTION.replace(conn),
        epoch,
    };
    let result = operation()?;
    finish_write(conn, scope.epoch)?;
    Ok(result)
}

fn next_subjects(conn: &Connection, after: Option<&str>) -> rusqlite::Result<Vec<String>> {
    // Seek between distinct subjects without stepping through their historical facts.
    let mut stmt = conn.prepare_cached(
        "WITH RECURSIVE page(subject,n) AS (
             SELECT CASE WHEN ?1 IS NULL THEN (SELECT MIN(subject) FROM triples INDEXED BY idx_spo)
                         ELSE (SELECT MIN(subject) FROM triples INDEXED BY idx_spo WHERE subject>?1) END, 1
             UNION ALL
             SELECT (SELECT MIN(t.subject) FROM triples t INDEXED BY idx_spo WHERE t.subject>p.subject), p.n+1
             FROM page p WHERE p.subject IS NOT NULL AND p.n<?2
         ) SELECT subject FROM page WHERE subject IS NOT NULL ORDER BY n"
    )?;
    let rows = stmt.query_map(params![after, BACKFILL_SUBJECTS as i64], |row| row.get(0))?;
    rows.collect()
}

fn repair_dirty_page(conn: &Connection, generation: i64) -> rusqlite::Result<bool> {
    let mut stmt = conn.prepare_cached(
        "SELECT epoch,subject FROM current_links_dirty WHERE generation=?1 ORDER BY epoch,subject LIMIT ?2"
    )?;
    let rows = stmt
        .query_map(params![generation, 1i64], |row| {
            Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (epoch, subject) in &rows {
        let unit_started = Instant::now();
        refresh_subject(conn, generation, subject)?;
        let elapsed = unit_started.elapsed();
        if elapsed > MAINTENANCE_BUDGET {
            crate::diagnostics::log_backend(
                "warn",
                &format!(
                    "[EAVTO] current relationship refresh unit exceeded budget duration_ms={:.1}",
                    elapsed.as_secs_f64() * 1000.0,
                ),
            );
        }
        conn.prepare_cached(
            "DELETE FROM current_links_dirty WHERE generation=?1 AND epoch=?2 AND subject=?3",
        )?
        .execute(params![generation, epoch, subject])?;
    }
    Ok(!rows.is_empty())
}

fn reclaim_inactive(conn: &Connection, generation: i64) -> rusqlite::Result<bool> {
    for (table, key) in [
        ("current_links_dirty", "generation,epoch,subject"),
        (
            "current_links_grouped",
            "generation,subject,target,predicate",
        ),
        (
            "current_links_ordered",
            "generation,subject,target,relation,class,ordering",
        ),
    ] {
        let removed = conn.execute(
            &format!("DELETE FROM {table} WHERE ({key}) IN (SELECT {key} FROM {table} WHERE generation<?1 LIMIT ?2)"),
            params![generation, RECLAIM_ROWS],
        )?;
        if removed > 0 {
            return Ok(true);
        }
    }
    Ok(false)
}

fn step(conn: &Connection, rules: &[OrderedRelationshipRule]) -> rusqlite::Result<bool> {
    if load_manifest(conn)?.is_some_and(|manifest| manifest.state == "inactive") {
        return Ok(false);
    }
    arm(conn, rules)?;
    let manifest = load_manifest(conn)?.ok_or(rusqlite::Error::InvalidQuery)?;
    if repair_dirty_page(conn, manifest.generation)? {
        return Ok(true);
    }
    if manifest.state == "ready" {
        return reclaim_inactive(conn, manifest.generation);
    }

    let subjects = next_subjects(conn, manifest.after.as_deref())?;
    let mut completed = 0;
    for subject in &subjects {
        let unit_started = Instant::now();
        refresh_subject(conn, manifest.generation, subject)?;
        completed += 1;
        let elapsed = unit_started.elapsed();
        if elapsed > MAINTENANCE_BUDGET {
            crate::diagnostics::log_backend(
                "warn",
                &format!(
                    "[EAVTO] current relationship backfill unit exceeded budget duration_ms={:.1}",
                    elapsed.as_secs_f64() * 1000.0,
                ),
            );
        }
        // A single complete source subject is the maintenance unit. Commit it
        // before the writer considers another P2 unit or any queued P0 write.
        break;
    }
    if completed == subjects.len() && subjects.len() < BACKFILL_SUBJECTS {
        conn.execute(
            "UPDATE current_links_manifest SET state='ready',after=NULL WHERE id=1",
            [],
        )?;
    } else {
        conn.execute(
            "UPDATE current_links_manifest SET after=?1 WHERE id=1",
            [subjects.get(completed - 1)],
        )?;
    }
    Ok(true)
}

/// Stop using derived rows without deleting facts or leaving capture triggers active.
pub fn disable_current_relationship_projections(conn: &Connection) -> rusqlite::Result<()> {
    if load_manifest(conn)?.is_some_and(|manifest| manifest.state != "inactive") {
        conn.execute(
            "UPDATE current_links_manifest SET state='inactive' WHERE id=1",
            [],
        )?;
    }
    Ok(())
}

pub fn start_current_relationship_projection_worker(
    executor: super::DbExecutor,
    mut rules: Vec<OrderedRelationshipRule>,
) {
    rules.sort_unstable();
    rules.dedup();
    if rules.len() > 16
        || rules.iter().any(|rule| {
            rule.relation_predicate.is_empty()
                || rule.related_class_iri.is_empty()
                || rule.order_predicate.is_empty()
        })
    {
        crate::diagnostics::log_backend("warn", "[EAVTO] Invalid current relationship rules");
        return;
    }

    let running = executor.relationship_worker_running.clone();
    if running.swap(true, Ordering::Relaxed) {
        return;
    }
    struct WorkerLease(Arc<AtomicBool>);
    impl Drop for WorkerLease {
        fn drop(&mut self) {
            self.0.store(false, Ordering::Relaxed);
        }
    }
    let lease = WorkerLease(running);
    tokio::spawn(async move {
        let _lease = lease;
        let pid = std::process::id();
        let started = Instant::now();
        let mut last_report = started;
        let mut committed_steps: u64 = 0;
        let mut activating = true;
        loop {
            let known_rules = rules.clone();
            let result = executor
                .write_with_priority(2, move |conn| {
                    // Index-only maintenance does not use the ontology facts transaction helper.
                    let tx = conn
                        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
                        .map_err(|error| error.to_string())?;
                    // Start is an explicit enable. Later maintenance ticks respect a disable.
                    let previous = load_manifest(&tx).map_err(|error| error.to_string())?;
                    let activation;
                    if activating {
                        arm(&tx, &known_rules).map_err(|error| error.to_string())?;
                        let armed = load_manifest(&tx).map_err(|error| error.to_string())?
                            .ok_or_else(|| "Current relationship manifest missing after activation".to_string())?;
                        let resumed_keyset = previous.is_some_and(|manifest| {
                            manifest.generation == armed.generation && manifest.after.is_some()
                        });
                        activation = Some((armed.generation, resumed_keyset));
                    } else {
                        if previous.is_some_and(|manifest| manifest.state == "inactive") {
                            return Ok("inactive".into());
                        }
                        activation = None;
                    }
                    let was_ready = ready_generation(&tx)
                        .map_err(|error| error.to_string())?
                        .is_some();
                    let changed = step(&tx, &known_rules).map_err(|error| error.to_string())?;
                    let ready = ready_generation(&tx)
                        .map_err(|error| error.to_string())?
                        .is_some();
                    tx.commit().map_err(|error| error.to_string())?;
                    if let Some((generation, resumed_keyset)) = activation {
                        crate::diagnostics::log_backend("info", &format!(
                            "[EAVTO] Current relationship projections activated pid={pid} generation={generation} resumed_keyset={resumed_keyset}",
                        ));
                    }
                    Ok(if !was_ready && ready {
                        "published"
                    } else if changed {
                        "progressed"
                    } else {
                        "idle"
                    }
                    .into())
                })
                .await;
            if result.is_ok() {
                activating = false;
            }
            match result.as_deref() {
                Ok("inactive") => {
                    crate::diagnostics::log_backend(
                        "info",
                        &format!("[EAVTO] Current relationship projections disabled pid={pid}"),
                    );
                    break;
                }
                Ok(outcome @ ("progressed" | "published")) => {
                    committed_steps += 1;
                    if committed_steps == 1
                        || outcome == "published"
                        || last_report.elapsed() >= Duration::from_secs(30)
                    {
                        crate::diagnostics::log_backend("info", &format!(
                            "[EAVTO] Current relationship projections {outcome} pid={pid} committed_steps={committed_steps} elapsed_ms={}",
                            started.elapsed().as_millis(),
                        ));
                        last_report = Instant::now();
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
                Ok(_) => tokio::time::sleep(Duration::from_secs(15)).await,
                Err(error) => {
                    crate::diagnostics::log_backend(
                        "warn",
                        &format!(
                            "[EAVTO] Current relationships maintenance failed pid={pid}: {error}"
                        ),
                    );
                    tokio::time::sleep(Duration::from_secs(15)).await;
                }
            }
        }
    });
}

pub(crate) fn grouped(
    conn: &Connection,
    target: &str,
    limit: usize,
) -> rusqlite::Result<Option<Vec<super::query::BacklinkRow>>> {
    // Trust readiness and index rows only when the caller pinned both together.
    if conn.is_autocommit() {
        return Ok(None);
    }
    let Some(generation) = ready_generation(conn)? else {
        return Ok(None);
    };
    let started = Instant::now();
    let mut groups = conn.prepare_cached(
        "SELECT predicate,class,COUNT(*) FROM current_links_grouped INDEXED BY current_links_grouped_cover
         WHERE generation=?1 AND target=?2 GROUP BY predicate,class"
    )?;
    let group_rows = groups
        .query_map(params![generation, target], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, Option<String>>(1)?,
                row.get::<_, i64>(2)? as usize,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    let counted = Instant::now();
    let group_count = group_rows.len();
    let largest_group = group_rows
        .iter()
        .map(|(_, _, count)| *count)
        .max()
        .unwrap_or(0);
    let mut first = conn.prepare_cached(
        "SELECT subject,last_tx FROM current_links_grouped INDEXED BY current_links_grouped_cover
         WHERE generation=?1 AND target=?2 AND predicate=?3 AND class IS ?4
         ORDER BY last_tx DESC,subject ASC LIMIT ?5",
    )?;
    let mut result = Vec::new();
    for (predicate, source_class, group_total) in group_rows {
        let rows = first.query_map(
            params![generation, target, predicate, source_class, limit as i64],
            |row| {
                Ok(super::query::BacklinkRow {
                    subject: row.get(0)?,
                    predicate: predicate.clone(),
                    source_class: source_class.clone(),
                    group_total,
                    last_tx: row.get(1)?,
                })
            },
        )?;
        for row in rows {
            result.push(row?);
        }
    }
    let selected = Instant::now();
    result.sort_unstable_by(|a, b| {
        b.last_tx
            .cmp(&a.last_tx)
            .then_with(|| a.subject.cmp(&b.subject))
            .then_with(|| a.predicate.cmp(&b.predicate))
            .then_with(|| a.source_class.cmp(&b.source_class))
    });
    if largest_group >= 2_048 || started.elapsed().as_millis() >= 100 {
        crate::diagnostics::log_backend("info", &format!(
            "[EAVTO] grouped_backlinks_derived largest_group={largest_group} groups={group_count} emitted={} count_us={} top_us={} elapsed_us={}",
            result.len(), counted.duration_since(started).as_micros(), selected.duration_since(counted).as_micros(), started.elapsed().as_micros(),
        ));
    }
    Ok(Some(result))
}

pub(crate) type OrderedPage = (i64, Vec<(String, String)>);

pub(crate) fn ordered_first_generation(
    conn: &Connection,
    relation: &str,
    class: &str,
    ordering: &str,
) -> rusqlite::Result<(Option<i64>, &'static str)> {
    if conn.is_autocommit() {
        return Ok((None, "no_transaction"));
    }
    let available: bool = conn.query_row("SELECT (SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('current_links_manifest','current_links_dirty','current_links_rules','current_links_ordered'))=4 AND EXISTS(SELECT 1 FROM sqlite_master WHERE type='index' AND name='current_links_ordered_cover')", [], |r| r.get(0))?;
    if !available {
        return Ok((None, "structure_missing"));
    }
    let Some(manifest) = load_manifest(conn)? else { return Ok((None, "manifest_missing")); };
    if manifest.state != "ready" { return Ok((None, "generation_not_ready")); }
    if !compatible(conn, &manifest)? { return Ok((None, "generation_incompatible")); }
    if dirty_exists(conn, manifest.generation)? { return Ok((None, "generation_dirty")); }
    let generation = manifest.generation;
    let registered: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM current_links_rules WHERE relation=?1 AND class=?2 AND ordering=?3)", params![relation,class,ordering], |r| r.get(0))?;
    if !registered {
        return Ok((None, "rule_missing"));
    }
    Ok((Some(generation), "index_ready"))
}

pub(crate) fn ordered_first(conn: &Connection, generation: i64, target: &str, relation: &str, class: &str, ordering: &str) -> rusqlite::Result<Option<String>> {
    use rusqlite::OptionalExtension;
    conn.query_row("SELECT subject FROM current_links_ordered INDEXED BY current_links_ordered_cover WHERE generation=?1 AND relation=?2 AND class=?3 AND ordering=?4 AND target=?5 ORDER BY sort DESC,subject ASC LIMIT 1", params![generation,relation,class,ordering,target], |r| r.get(0)).optional()
}

pub(crate) fn ordered(
    conn: &Connection,
    target: &str,
    relation: &str,
    class: &str,
    ordering: &str,
    cursor: Option<(&str, &str)>,
    limit: usize,
) -> rusqlite::Result<Option<OrderedPage>> {
    if conn.is_autocommit() {
        return Ok(None);
    }
    let Some(generation) = ready_generation(conn)? else {
        return Ok(None);
    };
    let registered = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM current_links_rules WHERE relation=?1 AND class=?2 AND ordering=?3)"
    )?.query_row(params![relation, class, ordering], |row| row.get::<_, bool>(0))?;
    if !registered {
        return Ok(None);
    }
    let total = conn.prepare_cached(
        "SELECT COALESCE(SUM(copies),0) FROM current_links_ordered INDEXED BY current_links_ordered_cover
         WHERE generation=?1 AND relation=?2 AND class=?3 AND ordering=?4 AND target=?5"
    )?.query_row(params![generation, relation, class, ordering, target], |row| row.get(0))?;
    let mut stmt = conn.prepare_cached(
        "SELECT subject,sort,copies FROM current_links_ordered INDEXED BY current_links_ordered_cover
         WHERE generation=?1 AND relation=?2 AND class=?3 AND ordering=?4 AND target=?5
           AND (?6 IS NULL OR sort<?6 OR (sort=?6 AND subject>?7))
         ORDER BY sort DESC,subject ASC LIMIT ?8"
    )?;
    let mut rows = stmt.query(params![
        generation,
        relation,
        class,
        ordering,
        target,
        cursor.map(|key| key.0),
        cursor.map(|key| key.1),
        limit as i64
    ])?;
    let mut page = Vec::with_capacity(limit);
    while let Some(row) = rows.next()? {
        let item = (row.get::<_, String>(0)?, row.get::<_, String>(1)?);
        let copies = (row.get::<_, i64>(2)? as usize).min(limit - page.len());
        page.extend(std::iter::repeat_n(item, copies));
        if page.len() == limit {
            break;
        }
    }
    Ok(Some((total, page)))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::eavto::{initialize_db, query, snapshot::with_read_snapshot, store, Object, Triple};

    fn rule() -> OrderedRelationshipRule {
        OrderedRelationshipRule {
            relation_predicate: "test:parent".into(),
            related_class_iri: "test:Message".into(),
            order_predicate: "test:date".into(),
        }
    }

    fn iri(subject: &str, predicate: &str, object: &str) -> Triple {
        Triple::new(subject, predicate, Object::Iri(object.into()))
    }

    fn value(subject: &str, predicate: &str, value: &str) -> Triple {
        Triple::new(
            subject,
            predicate,
            Object::Literal {
                value: value.into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        )
    }

    fn record(subject: &str, target: &str, date: &str) -> Vec<Triple> {
        vec![
            iri(subject, "rdf:type", "test:Message"),
            iri(subject, "test:parent", target),
            value(subject, "test:date", date),
            value(subject, "test:preview", "Content from facts"),
        ]
    }

    fn maintenance_step(conn: &mut Connection) -> bool {
        let tx = conn
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)
            .unwrap();
        let changed = step(&tx, &[rule()]).unwrap();
        tx.commit().unwrap();
        changed
    }

    fn finish_build(conn: &mut Connection) {
        for _ in 0..2_000 {
            if !maintenance_step(conn) {
                return;
            }
        }
        panic!("relationship maintenance made no bounded completion progress");
    }

    #[test]
    fn ordered_first_reports_categorical_availability() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../assets/schema.sql")).unwrap();
        let get = |c: &Connection| ordered_first_generation(c, "test:parent", "test:Message", "test:date").unwrap().1;
        assert_eq!(get(&conn), "no_transaction");
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "structure_missing");
        conn.execute_batch("ROLLBACK").unwrap();
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "manifest_missing");
        conn.execute_batch("ROLLBACK").unwrap();
        arm(&conn, &[rule()]).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "generation_not_ready");
        conn.execute_batch("ROLLBACK").unwrap();
        finish_build(&mut conn);
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "index_ready");
        assert_eq!(ordered_first_generation(&conn, "test:other", "test:Message", "test:date").unwrap().1, "rule_missing");
        conn.execute_batch("ROLLBACK").unwrap();
        conn.execute("INSERT INTO current_links_dirty SELECT generation, 1, 'test:child' FROM current_links_manifest", []).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "generation_dirty");
        conn.execute_batch("ROLLBACK").unwrap();
        conn.execute("DELETE FROM current_links_dirty", []).unwrap();
        conn.execute("UPDATE current_links_manifest SET schema_cookie = schema_cookie + 1", []).unwrap();
        conn.execute_batch("BEGIN").unwrap();
        assert_eq!(get(&conn), "generation_incompatible");
        conn.execute_batch("ROLLBACK").unwrap();
    }

    #[test]
    fn latest_index_multivalued_replacement_matches_historical_fallback() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../assets/schema.sql")).unwrap();
        let mut facts = record("t:child", "t:a", "2027-01");
        facts.extend(record("t:tie", "t:a", "2027-01"));
        store::assert_triples(&mut conn, &facts, "fixture").unwrap();
        arm(&conn, &[rule()]).unwrap();
        finish_build(&mut conn);
        let single = query::current_snapshot_tx(&conn).unwrap();
        store::assert_triples(&mut conn, &[iri("t:child", "test:parent", "t:a"), iri("t:child", "test:parent", "t:b")], "fixture").unwrap();
        finish_build(&mut conn);
        let multi = query::current_snapshot_tx(&conn).unwrap();
        let fields = [query::RelatedProjectionField { key: "preview".into(), predicate: "test:preview".into() }];
        let parents = ["t:a".into(), "t:b".into()];
        let read = |conn: &Connection, snapshot| query::get_current_incoming_top_one(conn, "incoming", "desc", &parents, "test:parent", "test:Message", "test:date", &fields, snapshot).unwrap();
        let indexed = read(&conn, multi);
        assert_eq!(read(&conn, single).len(), 1);
        assert_eq!(indexed.len(), 2);
        assert_eq!(indexed[0].related_entity_iri, "t:child");
        assert_eq!(indexed[1].related_entity_iri, "t:child");
        conn.execute("UPDATE current_links_manifest SET state='building' WHERE id=1", []).unwrap();
        assert_eq!(read(&conn, multi), indexed);
        conn.execute("UPDATE current_links_manifest SET state='ready' WHERE id=1", []).unwrap();
        store::assert_triples(&mut conn, &[iri("t:child", "test:parent", "t:b")], "fixture").unwrap();
        finish_build(&mut conn);
        let replaced = query::current_snapshot_tx(&conn).unwrap();
        let after = read(&conn, replaced);
        assert_eq!(after.len(), 2);
        assert_eq!(after[0].related_entity_iri, "t:tie");
        assert_eq!(after[1].related_entity_iri, "t:child");
        assert_eq!(read(&conn, multi), indexed);
        conn.execute("UPDATE current_links_manifest SET state='building' WHERE id=1", []).unwrap();
        assert_eq!(read(&conn, replaced), after);
    }

    #[test]
    fn latest_index_real_worker_backfill_and_write() {
        let mut conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(include_str!("../../assets/schema.sql")).unwrap();
        store::assert_triples(&mut conn, &record("t:one", "t:parent", "2026-01"), "fixture").unwrap();
        arm(&conn, &[rule()]).unwrap();
        finish_build(&mut conn);
        let snap = query::current_snapshot_tx(&conn).unwrap();
        let fields = [query::RelatedProjectionField { key:"preview".into(), predicate:"test:preview".into() }];
        let result = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).unwrap();
        assert_eq!(result[0].related_entity_iri,"t:one");
        assert!(query::get_current_incoming_top_one(&conn, "outgoing", "desc", &["t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).is_err());
        assert!(query::get_current_incoming_top_one(&conn, "incoming", "asc", &["t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).is_err());
        store::assert_triples(&mut conn, &record("t:two", "t:parent", "2027-01"), "fixture").unwrap();
        finish_build(&mut conn);
        let snap = query::current_snapshot_tx(&conn).unwrap();
        let result = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).unwrap();
        assert_eq!(result[0].related_entity_iri,"t:two");
        store::assert_triples(&mut conn, &[iri("t:undated","rdf:type","test:Message"),iri("t:undated","test:parent","t:parent"),iri("t:other","rdf:type","test:Other"),iri("t:other","test:parent","t:parent"),value("t:other","test:date","9999-01")], "fixture").unwrap();
        let snap = query::current_snapshot_tx(&conn).unwrap();
        let fields = [query::RelatedProjectionField { key:"missing".into(), predicate:"test:missing".into() }];
        let result = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["t:parent".into(),"t:empty".into(),"t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).unwrap();
        assert_eq!(result.len(),1);
        assert_eq!(result[0].related_entity_iri,"t:two");
        assert!(result[0].fields.is_empty());
        finish_build(&mut conn);
        let indexed = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["t:parent".into()], "test:parent", "test:Message", "test:date", &fields, snap).unwrap();
        assert_eq!(indexed[0].related_entity_iri,"t:two");
    }

    #[test]
    fn latest_index_pilot_compare_snapshot() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = initialize_db(&dir.path().join("synthetic.sqlite")).unwrap();
        let parents: Vec<String> = (0..20).map(|i| format!("test:p{i:02}")).collect();
        let mut facts = Vec::new();
        for (i, parent) in parents.iter().enumerate() {
            for n in 0..if i == 0 { 1000 } else { 25 } {
                let subject = format!("test:m{i:02}_{n:04}");
                facts.extend(record(
                    &subject,
                    parent,
                    &format!("2026-01-{:04}", if i == 0 && n == 997 { 998 } else { n }),
                ));
            }
        }
        store::assert_triples(&mut conn, &facts, "fixture").unwrap();
        for k in 0..3 {
            let updates: Vec<_> = (0..200)
                .map(|n| {
                    value(
                        &format!("test:m00_{n:04}"),
                        "test:preview",
                        &format!("revision-{k}"),
                    )
                })
                .collect();
            store::assert_triples(&mut conn, &updates, "fixture").unwrap();
        }
        conn.execute_batch(SCHEMA).unwrap();
        conn.execute(
            "INSERT INTO current_links_rules VALUES ('test:parent','test:Message','test:date')",
            [],
        )
        .unwrap();
        conn.execute("INSERT INTO current_links_ordered SELECT 1, rel.subject,rel.object,'test:parent','test:Message','test:date',ord.object_value,1 FROM triples_current rel JOIN triples_current ord ON ord.subject=rel.subject AND ord.predicate='test:date' WHERE rel.predicate='test:parent'", []).unwrap();
        let cookie = schema_cookie(&conn).unwrap();
        conn.execute(
            "INSERT INTO current_links_manifest VALUES (1,1,1,?1,'ready',NULL,0)",
            [cookie],
        )
        .unwrap();
        let snap = query::current_snapshot_tx(&conn).unwrap();
        let cfields = vec![query::RelatedCollectionField {
            key: "preview".into(),
            predicate: "test:preview".into(),
            kind: query::RelatedCollectionFieldKind::Literal,
        }];
        let pfields = vec![query::RelatedProjectionField {
            key: "preview".into(),
            predicate: "test:preview".into(),
        }];
        with_read_snapshot(&conn, |conn, _| {
            assert!(current_relationship_projections_ready(conn));
            let plan = conn.prepare("EXPLAIN QUERY PLAN SELECT subject FROM current_links_ordered INDEXED BY current_links_ordered_cover WHERE generation=1 AND relation='test:parent' AND class='test:Message' AND ordering='test:date' AND target='test:p00' ORDER BY sort DESC,subject ASC LIMIT 1").unwrap().query_map([], |r| r.get::<_,String>(3)).unwrap().collect::<rusqlite::Result<Vec<_>>>().unwrap();
            assert!(plan.iter().any(|line| line.contains("current_links_ordered_cover")));
            eprintln!("INDEX_PLAN {}", plan.join(" | "));
            let t = std::time::Instant::now();
            let collection = query::get_related_collection_pages(conn,&parents,"test:parent","incoming","test:Message","test:date","desc",&[],&cfields,1,snap).unwrap();
            let a = t.elapsed();
            let api_started = std::time::Instant::now();
            let api = query::get_current_incoming_top_one(conn, "incoming", "desc",&parents,"test:parent","test:Message","test:date",&pfields,snap).unwrap();
            eprintln!("EXPLICIT_API parents=20 elapsed_us={}",api_started.elapsed().as_micros());
            for page in &collection { assert!(api.iter().any(|item| item.parent_iri == page.parent_iri && item.related_entity_iri == page.items[0].related_entity_iri)); }
            let indexed_start = std::time::Instant::now();
            for page in &collection {
                let indexed: Option<String> = conn.query_row("SELECT subject FROM current_links_ordered INDEXED BY current_links_ordered_cover WHERE generation=1 AND relation=?1 AND class=?2 AND ordering=?3 AND target=?4 ORDER BY sort DESC,subject ASC LIMIT 1", rusqlite::params!["test:parent","test:Message","test:date",page.parent_iri], |row| row.get(0)).ok();
                assert_eq!(indexed.as_deref(), page.items.first().map(|item| item.related_entity_iri.as_str()));
                let value: String = conn.query_row("SELECT object_value FROM triples_current WHERE subject=?1 AND predicate='test:preview' LIMIT 1", [indexed.as_deref().unwrap()], |row| row.get(0)).unwrap();
                assert_eq!(page.items[0].fields.get("preview"), Some(&query::RelatedCollectionValue::Literal { value, datatype: Some("xsd:string".into()) }));
                let absent: bool = conn.query_row("SELECT EXISTS(SELECT 1 FROM triples_current WHERE subject=?1 AND predicate='test:absent')", [indexed.as_deref().unwrap()], |row| row.get(0)).unwrap();
                assert!(!absent);
            }
            eprintln!("INDEX_ONLY parents=20 top_one_us={} includes_preview_and_absent=true", indexed_start.elapsed().as_micros());
            let t = std::time::Instant::now();
            let projected = query::get_related_projection_page(conn,&parents,"test:parent","incoming","test:Message","test:date","desc",&pfields,1,snap).unwrap();
            let b = t.elapsed();
            assert_eq!(collection.len(),20); assert_eq!(projected.len(),20);
            for page in &collection { assert!(projected.iter().any(|row| row.parent_iri==page.parent_iri && row.related_entity_iri==page.items[0].related_entity_iri)); }
            eprintln!("SYNTHETIC parents=20 high=1000 low=25 historical_updates=600 generation_ready=true collection_us={} projection_us={}",a.as_micros(),b.as_micros());
            Ok(())
        }).unwrap();
        with_read_snapshot(&conn, |conn, _| {
            assert!(ordered(
                conn,
                "test:empty",
                "test:parent",
                "test:Message",
                "test:date",
                None,
                1
            )
            .unwrap()
            .unwrap()
            .1
            .is_empty());
            Ok(())
        })
        .unwrap();
        conn.execute(
            "UPDATE current_links_manifest SET state='building' WHERE id=1",
            [],
        )
        .unwrap();
        with_read_snapshot(&conn, |conn, _| {
            assert!(ordered(
                conn,
                "test:p00",
                "test:parent",
                "test:Message",
                "test:date",
                None,
                1
            )
            .unwrap()
            .is_none());
            let fallback = query::get_related_collection_pages(
                conn,
                &["test:p00".into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &[],
                &cfields,
                1,
                snap,
            )
            .unwrap();
            assert_eq!(fallback[0].items[0].related_entity_iri, "test:m00_0999");
            assert_eq!(
                query::get_current_incoming_top_one(
                    conn, "incoming", "desc",
                    &["test:p00".into()],
                    "test:parent",
                    "test:Message",
                    "test:date",
                    &pfields,
                    snap
                )
                .unwrap()[0]
                    .related_entity_iri,
                "test:m00_0999"
            );
            Ok(())
        })
        .unwrap();
        conn.execute(
            "UPDATE current_links_manifest SET state='ready' WHERE id=1",
            [],
        )
        .unwrap();
        let before_move = snap;
        store::assert_triples(
            &mut conn,
            &[iri("test:m00_0999", "test:parent", "test:p01")],
            "fixture",
        )
        .unwrap();
        conn.execute(
            "DELETE FROM current_links_ordered WHERE generation=1 AND subject='test:m00_0999'",
            [],
        )
        .unwrap();
        conn.execute("INSERT INTO current_links_ordered VALUES (1,'test:m00_0999','test:p01','test:parent','test:Message','test:date','2026-01-0999',1)", []).unwrap();
        let current = query::current_snapshot_tx(&conn).unwrap();
        with_read_snapshot(&conn, |conn, _| {
            let current_indexed = ordered(
                conn,
                "test:p00",
                "test:parent",
                "test:Message",
                "test:date",
                None,
                1,
            )
            .unwrap()
            .unwrap()
            .1;
            let current_correct = query::get_related_collection_pages(
                conn,
                &["test:p00".into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &[],
                &cfields,
                1,
                current,
            )
            .unwrap();
            let historic_correct = query::get_related_collection_pages(
                conn,
                &["test:p00".into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &[],
                &cfields,
                1,
                before_move,
            )
            .unwrap();
            let reference = query::get_related_projection_page(
                conn,
                &["test:p00".into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &pfields,
                1,
                current,
            )
            .unwrap();
            assert_eq!(
                current_indexed[0].0,
                current_correct[0].items[0].related_entity_iri
            );
            assert_eq!(
                historic_correct[0].items[0].related_entity_iri,
                "test:m00_0999"
            );
            assert_eq!(reference[0].related_entity_iri, "test:m00_0999");
            assert_ne!(reference[0].related_entity_iri, current_indexed[0].0);
            assert_eq!(
                query::get_current_incoming_top_one(
                    conn, "incoming", "desc",
                    &["test:p00".into()],
                    "test:parent",
                    "test:Message",
                    "test:date",
                    &pfields,
                    current
                )
                .unwrap()[0]
                    .related_entity_iri,
                current_indexed[0].0
            );
            assert_eq!(
                query::get_current_incoming_top_one(
                    conn, "incoming", "desc",
                    &["test:p00".into()],
                    "test:parent",
                    "test:Message",
                    "test:date",
                    &pfields,
                    before_move
                )
                .unwrap()[0]
                    .related_entity_iri,
                "test:m00_0999"
            );
            assert_eq!(
                current_indexed[0].0, "test:m00_0997",
                "tie must be broken by subject ascending"
            );
            eprintln!("MOVED semantic divergence confirmed; historic fallback preserved snapshot");
            Ok(())
        })
        .unwrap();
        store::retract_triples(
            &mut conn,
            &[iri("test:m00_0997", "test:parent", "test:p00")],
            "fixture",
        )
        .unwrap();
        conn.execute(
            "DELETE FROM current_links_ordered WHERE generation=1 AND subject='test:m00_0997'",
            [],
        )
        .unwrap();
        let after_retract = query::current_snapshot_tx(&conn).unwrap();
        with_read_snapshot(&conn, |conn, _| {
            let indexed = ordered(
                conn,
                "test:p00",
                "test:parent",
                "test:Message",
                "test:date",
                None,
                1,
            )
            .unwrap()
            .unwrap()
            .1;
            let fallback = query::get_related_collection_pages(
                conn,
                &["test:p00".into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &[],
                &cfields,
                1,
                after_retract,
            )
            .unwrap();
            assert_eq!(indexed[0].0, fallback[0].items[0].related_entity_iri);
            assert_eq!(indexed[0].0, "test:m00_0998");
            let api = query::get_current_incoming_top_one(conn, "incoming", "desc",&["test:p00".into()],"test:parent","test:Message","test:date",&pfields,after_retract).unwrap();
            assert_eq!(api[0].related_entity_iri,"test:m00_0998");
            Ok(())
        })
        .unwrap();
        conn.execute_batch("DROP INDEX current_links_ordered_cover").unwrap();
        let absent_index = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["test:p00".into()], "test:parent", "test:Message", "test:date", &pfields, after_retract).unwrap();
        assert_eq!(absent_index[0].related_entity_iri, "test:m00_0998");
        conn.execute_batch("DROP TABLE current_links_manifest").unwrap();
        let absent_manifest = query::get_current_incoming_top_one(&conn, "incoming", "desc", &["test:p00".into()], "test:parent", "test:Message", "test:date", &pfields, after_retract).unwrap();
        assert_eq!(absent_manifest[0].related_entity_iri, "test:m00_0998");
    }

    #[test]
    fn source_write_leaves_projection_refresh_to_background_worker() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = initialize_db(&dir.path().join("eventual.sqlite")).unwrap();
        // Arm the projection and process one background unit; do not backfill
        // the full application ontology just to test the write/worker boundary.
        assert!(maintenance_step(&mut conn));
        let generation = load_manifest(&conn).unwrap().unwrap().generation;
        store::assert_triples(
            &mut conn,
            &record("A:second", "test:target", "2026-12-02"),
            "test",
        )
        .unwrap();
        assert!(dirty_exists(&conn, generation).unwrap());
        let projected_before = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_links_grouped WHERE generation=?1 AND subject='A:second')",
            [generation],
            |row| row.get::<_, bool>(0),
        ).unwrap();
        assert!(!projected_before);

        assert!(maintenance_step(&mut conn));
        assert!(!dirty_exists(&conn, generation).unwrap());
        let projected_after = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM current_links_grouped WHERE generation=?1 AND subject='A:second')",
            [generation],
            |row| row.get::<_, bool>(0),
        ).unwrap();
        assert!(projected_after);
    }

    fn assert_parity(conn: &mut Connection, target: &str) {
        let source = query::get_backlinks_grouped_limited(conn, target, 5).unwrap();
        let indexed = with_read_snapshot(conn, |conn, _| {
            Ok(grouped(conn, target, 5)
                .unwrap()
                .expect("grouped index ready"))
        })
        .unwrap();
        let key = |rows: Vec<query::BacklinkRow>| {
            rows.into_iter()
                .map(|r| {
                    (
                        r.subject,
                        r.predicate,
                        r.source_class,
                        r.group_total,
                        r.last_tx,
                    )
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(key(source), key(indexed));

        let read_page =
            |conn: &Connection, cursor: Option<query::RelatedCollectionCursor>, direction| {
                query::get_related_collection_pages(
                    conn,
                    &[target.to_string()],
                    "test:parent",
                    "incoming",
                    "test:Message",
                    "test:date",
                    direction,
                    &cursor.into_iter().collect::<Vec<_>>(),
                    &[query::RelatedCollectionField {
                        key: "preview".into(),
                        predicate: "test:preview".into(),
                        kind: query::RelatedCollectionFieldKind::Literal,
                    }],
                    2,
                    query::current_snapshot_tx(conn).unwrap(),
                )
                .unwrap()
            };
        let direct = with_read_snapshot(conn, |conn, _| {
            Ok(ordered(
                conn,
                target,
                "test:parent",
                "test:Message",
                "test:date",
                None,
                3,
            )
            .unwrap()
            .expect("ordered index ready"))
        })
        .unwrap();
        let page = read_page(conn, None, "desc");
        assert_eq!(page[0].total_count, direct.0 as usize);
        let cursor = page[0].next_cursor.clone();
        let continuation = read_page(conn, cursor.clone(), "desc");
        let asc = read_page(conn, None, "asc");

        let tx = conn.transaction().unwrap();
        disable_current_relationship_projections(&tx).unwrap();
        assert!(grouped(&tx, target, 5).unwrap().is_none());
        assert!(ordered(
            &tx,
            target,
            "test:parent",
            "test:Message",
            "test:date",
            None,
            3
        )
        .unwrap()
        .is_none());
        assert_eq!(page, read_page(&tx, None, "desc"));
        assert_eq!(continuation, read_page(&tx, cursor, "desc"));
        assert_eq!(asc, read_page(&tx, None, "asc"));
        tx.rollback().unwrap();
    }

    #[test]
    fn resumes_keyset_backfill_and_keeps_writes_before_cursor() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("resume.sqlite");
        let mut conn = initialize_db(&path).unwrap();
        assert!(load_manifest(&conn).unwrap().is_none());
        let mut facts = Vec::new();
        for i in 0..BACKFILL_SUBJECTS * 3 {
            facts.extend(record(&format!("A:{i:04}"), "test:target", "2026-01-01"));
        }
        // The Inspector groups by the minimum direct class. The ordered collection tests membership.
        facts.push(iri("A:0003", "rdf:type", "test:AAOtherClass"));
        facts.push(iri("A:0004", "test:parent", "test:target"));
        facts.push(value("A:0005", "test:date", "2026-03-02"));
        facts.push(iri("A:missing-date", "test:parent", "test:target"));
        facts.push(iri("A:missing-date", "rdf:type", "test:Message"));
        facts.push(iri("A:untyped", "test:parent", "test:target"));
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        assert!(maintenance_step(&mut conn));
        let building = load_manifest(&conn).unwrap().unwrap();
        assert_eq!(building.state, "building");
        let cursor = building.after.clone().unwrap();
        assert!(cursor.as_str() > "A:0000" && cursor.as_str() < "A:0090");
        assert!(ready_generation(&conn).unwrap().is_none());

        let new_subject = "A:!before";
        assert!(new_subject < cursor.as_str());
        let epoch = conn
            .query_row(
                "SELECT write_epoch FROM current_links_manifest",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap();
        store::with_transaction(&mut conn, |conn| {
            store::assert_triples(
                conn,
                &record(new_subject, "test:target", "2026-12-24"),
                "test",
            )
            .map_err(|e| e.to_string())?;
            store::append_triples(
                conn,
                &[value(new_subject, "test:date", "2026-12-19")],
                "test",
            )
            .map_err(|e| e.to_string())?;
            store::with_savepoint(conn, |conn| {
                store::retract_triples(
                    conn,
                    &[iri(new_subject, "test:parent", "test:target")],
                    "test",
                )
                .map_err(|e| e.to_string())?;
                Err::<(), _>("abandon nested change".into())
            })
            .unwrap_err();
            Ok(())
        })
        .unwrap();
        assert_eq!(
            conn.query_row(
                "SELECT write_epoch FROM current_links_manifest",
                [],
                |row| row.get::<_, i64>(0)
            )
            .unwrap(),
            epoch + 1
        );
        assert!(!dirty_exists(&conn, building.generation).unwrap());

        drop(conn);
        let mut conn = initialize_db(&path).unwrap();
        assert_eq!(
            load_manifest(&conn).unwrap().unwrap().after.as_deref(),
            Some(cursor.as_str())
        );
        finish_build(&mut conn);
        assert_parity(&mut conn, "test:target");
        assert_parity(&mut conn, "test:empty");
        assert_eq!(
            conn.query_row(
                "SELECT sort FROM current_links_ordered WHERE subject=?1",
                [new_subject],
                |r| r.get::<_, String>(0)
            )
            .unwrap(),
            "2026-12-19"
        );
    }

    #[test]
    fn legacy_write_reopen_and_schema_change_cannot_serve_stale_rows() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("legacy.sqlite");
        let mut conn = initialize_db(&path).unwrap();
        let facts = record("test:source", "test:old-parent", "2026-01-01");
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        finish_build(&mut conn);
        let generation = ready_generation(&conn).unwrap().unwrap();

        // Deliberately omit all Core helpers, as an older executable would do.
        let legacy = Connection::open(&path).unwrap();
        legacy.execute(
            "UPDATE triples SET object='test:new-parent' WHERE subject='test:source' AND predicate='test:parent' AND is_current=1", [],
        ).unwrap();
        drop(legacy);
        drop(conn);
        let mut conn = initialize_db(&path).unwrap();
        assert!(dirty_exists(&conn, generation).unwrap());
        assert!(ready_generation(&conn).unwrap().is_none());
        with_read_snapshot(&conn, |conn, _| {
            assert!(grouped(conn, "test:old-parent", 5).unwrap().is_none());
            assert!(
                query::get_backlinks_grouped_limited(conn, "test:old-parent", 5)
                    .unwrap()
                    .is_empty()
            );
            Ok(())
        })
        .unwrap();
        finish_build(&mut conn);
        assert_parity(&mut conn, "test:new-parent");
        assert_parity(&mut conn, "test:old-parent");

        conn.execute_batch("DROP TRIGGER current_links_capture_update")
            .unwrap();
        conn.execute(
            "UPDATE triples SET object='test:newer-parent' WHERE subject='test:source' AND predicate='test:parent' AND is_current=1", [],
        ).unwrap();
        assert!(ready_generation(&conn).unwrap().is_none());
        finish_build(&mut conn);
        assert_eq!(ready_generation(&conn).unwrap(), Some(generation + 1));
        assert_parity(&mut conn, "test:newer-parent");
        assert_parity(&mut conn, "test:new-parent");

        disable_current_relationship_projections(&conn).unwrap();
        store::assert_triples(
            &mut conn,
            &[iri("test:source", "test:parent", "test:inactive-parent")],
            "test",
        )
        .unwrap();
        assert!(!dirty_exists(&conn, generation + 1).unwrap());
        assert!(!maintenance_step(&mut conn));
        assert_eq!(load_manifest(&conn).unwrap().unwrap().state, "inactive");
        assert!(ready_generation(&conn).unwrap().is_none());
        let tx = conn.transaction().unwrap();
        arm(&tx, &[rule()]).unwrap();
        tx.commit().unwrap();
        assert!(ready_generation(&conn).unwrap().is_none());
        finish_build(&mut conn);
        assert_eq!(ready_generation(&conn).unwrap(), Some(generation + 2));
        assert_parity(&mut conn, "test:inactive-parent");
    }

    #[test]
    fn failed_delta_rolls_back_facts_and_manual_outer_transactions_remain_atomic() {
        let dir = tempfile::tempdir().unwrap();
        let mut conn = initialize_db(&dir.path().join("failed-delta.sqlite")).unwrap();
        finish_build(&mut conn);
        conn.execute_batch(
            "CREATE TRIGGER test_fail_ordered BEFORE INSERT ON current_links_ordered
             WHEN NEW.subject='test:delta-failure' BEGIN SELECT RAISE(ABORT,'forced delta failure'); END;",
        ).unwrap();
        finish_build(&mut conn);
        let generation = ready_generation(&conn).unwrap().unwrap();

        let facts = record("test:delta-failure", "test:target", "2026-01-01");
        let error = store::assert_triples(&mut conn, &facts, "test").unwrap_err();
        assert!(error.to_string().contains("forced delta failure"));
        assert_eq!(ready_generation(&conn).unwrap(), Some(generation));
        assert!(!dirty_exists(&conn, generation).unwrap());
        assert!(
            query::get_backlinks_grouped_limited(&conn, "test:target", 5)
                .unwrap()
                .is_empty()
        );

        let _batch = store::enter_batch_transaction();
        conn.execute_batch("BEGIN IMMEDIATE").unwrap();
        let facts = record("test:manual-outer", "test:target", "2026-01-01");
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        assert_eq!(grouped(&conn, "test:target", 5).unwrap().unwrap().len(), 1);
        conn.execute_batch("ROLLBACK").unwrap();
        assert_eq!(ready_generation(&conn).unwrap(), Some(generation));
        assert_parity(&mut conn, "test:target");
    }

    #[test]
    fn atomic_reflexive_delta_and_same_predicate_reclassification() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("atomic.sqlite");
        let mut conn = initialize_db(&path).unwrap();
        let subject = "test:high";
        let target = "test:690";
        let mut facts = record(subject, target, "2026-01-01");
        for i in 0..512 {
            facts.push(iri(subject, "test:parent", &format!("test:target-{i}")));
        }
        store::assert_triples(&mut conn, &facts, "test").unwrap();
        finish_build(&mut conn);
        let pinned = Connection::open(&path).unwrap();
        pinned.execute_batch("BEGIN").unwrap();
        assert_eq!(
            grouped(&pinned, target, 5).unwrap().unwrap()[0]
                .source_class
                .as_deref(),
            Some("test:Message")
        );
        let saved_revision = query::current_snapshot_tx(&pinned).unwrap();
        let page = |conn: &Connection, revision: i64| {
            query::get_related_collection_pages(
                conn,
                &[target.into()],
                "test:parent",
                "incoming",
                "test:Message",
                "test:date",
                "desc",
                &[],
                &[query::RelatedCollectionField {
                    key: "date".into(),
                    predicate: "test:date".into(),
                    kind: query::RelatedCollectionFieldKind::Literal,
                }],
                2,
                revision,
            )
            .unwrap()
        };
        let saved_page = page(&pinned, saved_revision);

        let self_ref = iri(subject, "test:parent", subject);
        store::append_triples(&mut conn, &[self_ref.clone()], "test").unwrap();
        with_read_snapshot(&conn, |conn, _| {
            assert!(grouped(conn, subject, 5).unwrap().unwrap().is_empty());
            assert_eq!(
                ordered(
                    conn,
                    subject,
                    "test:parent",
                    "test:Message",
                    "test:date",
                    None,
                    2
                )
                .unwrap()
                .unwrap()
                .0,
                1
            );
            Ok(())
        })
        .unwrap();
        store::retract_triples(&mut conn, &[self_ref], "test").unwrap();
        assert_parity(&mut conn, subject);

        let reclassify = iri(subject, "rdf:type", "test:Other");
        store::with_transaction(&mut conn, |conn| {
            store::assert_triples(conn, &[reclassify.clone()], "test")
                .map_err(|e| e.to_string())?;
            Err::<(), _>("abandon outer commit".into())
        })
        .unwrap_err();
        assert_parity(&mut conn, target);
        let started = std::time::Instant::now();
        store::assert_triples(&mut conn, &[reclassify], "test").unwrap();
        eprintln!(
            "reclassify_same_predicate_fanout=513 elapsed_ms={}",
            started.elapsed().as_secs_f64() * 1000.0
        );
        assert_parity(&mut conn, target);
        assert_parity(&mut conn, "test:target-511");
        assert_eq!(page(&conn, saved_revision), saved_page);
        assert!(page(&conn, query::current_snapshot_tx(&conn).unwrap())[0]
            .items
            .is_empty());
        assert_eq!(
            grouped(&pinned, target, 5).unwrap().unwrap()[0]
                .source_class
                .as_deref(),
            Some("test:Message")
        );
        pinned.execute_batch("ROLLBACK").unwrap();
        store::rename_iri(&mut conn, target, "test:renamed", "test").unwrap();
        assert_parity(&mut conn, target);
        assert_parity(&mut conn, "test:renamed");
    }
}
