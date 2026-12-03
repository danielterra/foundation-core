use std::io::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use rusqlite::Connection;
use tantivy::{
    collector::TopDocs,
    merge_policy::LogMergePolicy,
    query::{AllQuery, BooleanQuery, Occur, Query, QueryParser, TermQuery},
    schema::{
        Field, IndexRecordOption, Schema, TextFieldIndexing, TextOptions, Value, FAST, STORED,
        STRING, TEXT,
    },
    tokenizer::{LowerCaser, NgramTokenizer, TextAnalyzer},
    DocId, Index, IndexReader, IndexWriter, ReloadPolicy, Score, SegmentReader, TantivyDocument,
    Term,
};

use crate::diagnostics::log_backend;

const WRITER_HEAP_BYTES: usize = 50_000_000;
const COMPLETED_PENALTY: f32 = 0.2;
const ACCESS_BOOST_WEIGHT: f32 = 0.3;

struct SearchIndex {
    index: Index,
    writer: IndexWriter,
    reader: IndexReader,
    f_iri: Field,
    f_label: Field,
    f_comment: Field,
    f_props: Field,
    f_content: Field,
    f_concept: Field,
    f_is_class: Field,
    f_boost: Field,
    f_completed: Field,
}

lazy_static::lazy_static! {
    static ref SEARCH_INDEX: Mutex<Option<SearchIndex>> = Mutex::new(None);
}

#[cfg(feature = "test-helpers")]
pub mod test_helpers {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::MutexGuard;

    static INITIALIZATION_LOCK_ATTEMPTS: AtomicUsize = AtomicUsize::new(0);

    pub struct SearchIndexGuard(MutexGuard<'static, Option<super::SearchIndex>>);

    impl Drop for SearchIndexGuard {
        fn drop(&mut self) {
            let _ = &self.0;
        }
    }

    pub fn lock_search_index() -> SearchIndexGuard {
        SearchIndexGuard(super::SEARCH_INDEX.lock().expect("lock search index"))
    }

    pub fn initialization_lock_attempts() -> usize {
        INITIALIZATION_LOCK_ATTEMPTS.load(Ordering::SeqCst)
    }

    pub(super) fn note_initialization_lock_attempt() {
        INITIALIZATION_LOCK_ATTEMPTS.fetch_add(1, Ordering::SeqCst);
    }
}

static INDEX_WATERMARK_PATH: OnceLock<std::path::PathBuf> = OnceLock::new();
static INDEX_EXCLUSION_POLICY: OnceLock<IndexExclusionPolicy> = OnceLock::new();
static INDEX_INITIALIZING: AtomicBool = AtomicBool::new(false);

#[derive(Clone)]
pub struct IndexExclusionPolicy {
    pub annotation_predicate: String,
    pub always_excluded: Vec<String>,
    pub version: String,
}

pub fn configure_index_exclusion_policy(policy: IndexExclusionPolicy) -> Result<(), &'static str> {
    if policy.annotation_predicate.is_empty() || policy.version.is_empty()
        || !policy.version.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') {
        return Err("invalid index exclusion policy");
    }
    INDEX_EXCLUSION_POLICY.set(policy).map_err(|_| "index exclusion policy already configured")
}

fn excluded_predicates(conn: &Connection) -> rusqlite::Result<std::collections::HashSet<String>> {
    let Some(policy) = INDEX_EXCLUSION_POLICY.get() else { return Ok(Default::default()); };
    excluded_predicates_with_policy(conn, policy)
}

fn excluded_predicates_with_policy(conn: &Connection, policy: &IndexExclusionPolicy) -> rusqlite::Result<std::collections::HashSet<String>> {
    let mut excluded = policy.always_excluded.iter().cloned().collect::<std::collections::HashSet<_>>();
    let mut stmt = conn.prepare("SELECT subject, object_boolean, COALESCE(object_value, object) FROM triples WHERE predicate = ?1 AND is_current = 1 AND retracted = 0")?;
    let rows = stmt.query_map([&policy.annotation_predicate], |row| Ok((row.get::<_, String>(0)?, row.get::<_, Option<i64>>(1)?, row.get::<_, Option<String>>(2)?)))?;
    let mut seen = std::collections::HashSet::new();
    for row in rows {
        let (subject, boolean, literal) = row?;
        if !seen.insert(subject.clone()) { return Err(rusqlite::Error::InvalidQuery); }
        let is_excluded = match (boolean, literal.as_deref()) {
            (Some(1), _) | (None, Some("true" | "1")) => true,
            (Some(0), _) | (None, Some("false" | "0")) => false,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        if is_excluded { excluded.insert(subject); }
    }
    Ok(excluded)
}
static REINDEX_QUEUE: OnceLock<Arc<ReindexQueue>> = OnceLock::new();

const REINDEX_DEBOUNCE: Duration = Duration::from_millis(120);
const REINDEX_CHUNK_SIZE: usize = 32;

#[derive(Default)]
struct PendingReindex {
    target_tx: i64,
    coalesced_notifications: u64,
    explicit_subjects: std::collections::HashSet<String>,
    access_counts: std::collections::HashMap<String, u64>,
}

impl PendingReindex {
    fn track_access(&mut self, iri: &str) {
        let count = self.access_counts.entry(iri.to_string()).or_default();
        *count = count.saturating_add(1);
        self.explicit_subjects.insert(iri.to_string());
    }

    fn enqueue_subjects(&mut self, subjects: &[String]) {
        self.explicit_subjects.extend(subjects.iter().cloned());
    }

    fn note_tx(&mut self, tx: i64) {
        if tx <= 0 {
            return;
        }
        self.target_tx = self.target_tx.max(tx);
        self.coalesced_notifications = self.coalesced_notifications.saturating_add(1);
    }
}

struct ReindexQueue {
    pending: Mutex<PendingReindex>,
    changed: tokio::sync::Notify,
    started: AtomicBool,
}

impl Default for ReindexQueue {
    fn default() -> Self {
        Self {
            pending: Mutex::new(PendingReindex::default()),
            changed: tokio::sync::Notify::new(),
            started: AtomicBool::new(false),
        }
    }
}

fn reindex_queue() -> Arc<ReindexQueue> {
    REINDEX_QUEUE
        .get_or_init(|| Arc::new(ReindexQueue::default()))
        .clone()
}

const NGRAM_TOKENIZER_NAME: &str = "ngram_label";

fn build_schema() -> (
    Schema,
    Field,
    Field,
    Field,
    Field,
    Field,
    Field,
    Field,
    Field,
    Field,
) {
    let mut b = Schema::builder();
    let f_iri = b.add_text_field("iri", STRING | STORED);
    let label_opts = TextOptions::default().set_stored().set_indexing_options(
        TextFieldIndexing::default()
            .set_tokenizer(NGRAM_TOKENIZER_NAME)
            .set_index_option(IndexRecordOption::WithFreqsAndPositions),
    );
    let f_label = b.add_text_field("label", label_opts);
    let f_comment = b.add_text_field("comment", TEXT);
    let f_props = b.add_text_field("props", TEXT);
    let f_content = b.add_text_field("content", TEXT);
    let f_concept = b.add_text_field("concept", STRING);
    let f_is_class = b.add_text_field("is_class", STRING);
    let f_boost = b.add_u64_field("boost", FAST | STORED);
    let f_completed = b.add_u64_field("completed", FAST);
    (
        b.build(),
        f_iri,
        f_label,
        f_comment,
        f_props,
        f_content,
        f_concept,
        f_is_class,
        f_boost,
        f_completed,
    )
}

pub fn ensure_access_table(conn: &Connection) -> Result<(), rusqlite::Error> {
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS entity_access_count (
            iri   TEXT PRIMARY KEY,
            count INTEGER NOT NULL DEFAULT 0
        );",
    )
}

/// Queue a popularity increment without writing through a reader connection.
/// The app starts the single worker after constructing its DbExecutor.
pub fn track_access(iri: &str) {
    let queue = reindex_queue();
    if let Ok(mut pending) = queue.pending.lock() {
        pending.track_access(iri);
    }
    queue.changed.notify_one();
}

pub fn enqueue_reindex_subjects(subjects: &[String]) {
    if subjects.is_empty() {
        return;
    }
    let queue = reindex_queue();
    if let Ok(mut pending) = queue.pending.lock() {
        pending.enqueue_subjects(subjects);
    }
    queue.changed.notify_one();
}

pub fn note_committed_tx(tx: i64) {
    if tx <= 0 {
        return;
    }
    let queue = reindex_queue();
    if let Ok(mut pending) = queue.pending.lock() {
        pending.note_tx(tx);
    }
    queue.changed.notify_one();
}

/// Start the single coalescing search-index worker. The tx watermark makes
/// pending committed changes recoverable after an app restart.
pub fn start_reindex_worker(executor: crate::eavto::DbExecutor) {
    let queue = reindex_queue();
    if queue
        .started
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return;
    }

    tokio::spawn(async move {
        let mut startup_recovery_done = false;
        loop {
            if !startup_recovery_done {
                if !is_initialized() || INDEX_WATERMARK_PATH.get().is_none() {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    continue;
                }
                let watermark = read_index_watermark();
                match executor
                    .read(|conn| {
                        conn.query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
                            row.get::<_, i64>(0)
                        })
                        .map_err(|error| error.to_string())
                    })
                    .await
                {
                    Ok(max_tx) => {
                        if max_tx > watermark {
                            note_committed_tx(max_tx);
                        }
                        startup_recovery_done = true;
                    }
                    Err(error) => {
                        log_backend(
                            "warn",
                            &format!("[SEARCH] Startup index recovery check failed: {error}"),
                        );
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                }
            }

            queue.changed.notified().await;
            tokio::time::sleep(REINDEX_DEBOUNCE).await;
            let mut work = match queue.pending.lock() {
                Ok(mut pending) => std::mem::take(&mut *pending),
                Err(_) => {
                    log_backend("error", "[SEARCH] Reindex queue mutex poisoned");
                    continue;
                }
            };
            if work.target_tx == 0
                && work.explicit_subjects.is_empty()
                && work.access_counts.is_empty()
            {
                continue;
            }
            if !is_initialized() {
                requeue_work(&queue, work);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }

            let access_updates = work.access_counts.len();
            if access_updates > 0 {
                let access_counts = work.access_counts.clone();
                let access_write = executor
                    .write(move |conn| {
                        ensure_access_table(conn).map_err(|error| error.to_string())?;
                        let mut statement = conn
                            .prepare_cached(
                                "INSERT INTO entity_access_count (iri, count) VALUES (?1, ?2)
                                 ON CONFLICT(iri) DO UPDATE SET count = count + excluded.count",
                            )
                            .map_err(|error| error.to_string())?;
                        for (iri, count) in access_counts {
                            statement
                                .execute(rusqlite::params![iri, count.min(i64::MAX as u64) as i64])
                                .map_err(|error| error.to_string())?;
                        }
                        Ok("access counts persisted".to_string())
                    })
                    .await;
                if let Err(error) = access_write {
                    log_backend(
                        "warn",
                        &format!("[SEARCH] Access counter batch failed: {error}"),
                    );
                    requeue_work(&queue, work);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
                work.access_counts.clear();
            }

            let start = std::time::Instant::now();
            let watermark = read_index_watermark();
            let mut subjects = work.explicit_subjects.clone();
            if work.target_tx > watermark {
                let from_tx = watermark;
                let to_tx = work.target_tx;
                let annotation_predicate = INDEX_EXCLUSION_POLICY.get().map(|policy| policy.annotation_predicate.clone());
                match executor
                    .read(move |conn| {
                        let mut statement = conn
                            .prepare(
                                "SELECT DISTINCT subject FROM triples WHERE tx > ?1 AND tx <= ?2
                                 UNION SELECT DISTINCT value.subject FROM triples value
                                 WHERE value.is_current = 1 AND value.retracted = 0 AND value.predicate IN (
                                     SELECT subject FROM triples WHERE predicate = ?3 AND tx > ?1 AND tx <= ?2
                                 )",
                            )
                            .map_err(|error| error.to_string())?;
                        let rows = statement
                            .query_map(rusqlite::params![from_tx, to_tx, annotation_predicate], |row| row.get(0))
                            .map_err(|error| error.to_string())?;
                        rows.collect::<rusqlite::Result<Vec<String>>>()
                            .map_err(|error| error.to_string())
                    })
                    .await
                {
                    Ok(changed) => subjects.extend(changed),
                    Err(error) => {
                        log_backend(
                            "warn",
                            &format!("[SEARCH] Changed-subject scan failed: {error}"),
                        );
                        requeue_work(&queue, work);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    }
                }
            }

            let mut ordered_subjects: Vec<String> = subjects.into_iter().collect();
            ordered_subjects.sort_unstable();
            let mut failed = false;
            for chunk in ordered_subjects.chunks(REINDEX_CHUNK_SIZE) {
                let chunk = chunk.to_vec();
                match executor
                    .read(move |conn| reindex_subjects_now(conn, &chunk))
                    .await
                {
                    Ok(()) => {}
                    Err(error) => {
                        log_backend("warn", &format!("[SEARCH] Reindex chunk failed: {error}"));
                        failed = true;
                        break;
                    }
                }
                tokio::task::yield_now().await;
            }

            if failed {
                requeue_work(&queue, work);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }
            if work.target_tx > watermark {
                if let Err(error) = write_index_watermark(work.target_tx) {
                    log_backend(
                        "warn",
                        &format!("[SEARCH] Index watermark write failed: {error}"),
                    );
                    requeue_work(&queue, work);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            }
            log_backend(
                "info",
                &format!(
                    "[SEARCH] Coalesced reindex complete: subjects={} tx={} duration_ms={} access_updates={} write_batches={}",
                    ordered_subjects.len(),
                    work.target_tx,
                    start.elapsed().as_millis(),
                    access_updates,
                    work.coalesced_notifications,
                ),
            );
        }
    });
}

fn requeue_work(queue: &ReindexQueue, work: PendingReindex) {
    if let Ok(mut pending) = queue.pending.lock() {
        pending.target_tx = pending.target_tx.max(work.target_tx);
        pending.coalesced_notifications = pending
            .coalesced_notifications
            .saturating_add(work.coalesced_notifications);
        pending.explicit_subjects.extend(work.explicit_subjects);
        for (iri, count) in work.access_counts {
            let current = pending.access_counts.entry(iri).or_default();
            *current = current.saturating_add(count);
        }
    }
    queue.changed.notify_one();
}

fn read_index_watermark() -> i64 {
    INDEX_WATERMARK_PATH
        .get()
        .and_then(|path| std::fs::read_to_string(path).ok())
        .and_then(|value| value.trim().parse::<i64>().ok())
        .unwrap_or(0)
}

fn write_index_watermark(tx: i64) -> Result<(), String> {
    let path = INDEX_WATERMARK_PATH
        .get()
        .ok_or_else(|| "search index path is not initialized".to_string())?;
    let mut marker = std::fs::OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)
        .map_err(|error| error.to_string())?;
    marker
        .write_all(tx.to_string().as_bytes())
        .map_err(|error| error.to_string())?;
    marker.sync_all().map_err(|error| error.to_string())
}

fn get_access_count(conn: &Connection, iri: &str) -> u64 {
    conn.query_row(
        "SELECT count FROM entity_access_count WHERE iri = ?1",
        [iri],
        |row| row.get::<_, i64>(0),
    )
    .map(|c| c as u64)
    .unwrap_or(0)
}

fn get_class_iris(conn: &Connection, subject: &str) -> Vec<String> {
    let direct: Option<String> = conn
        .query_row(
            "SELECT object FROM triples
         WHERE subject = ?1 AND retracted = 0 AND predicate = 'rdf:type'
           AND object NOT LIKE 'owl:%'
           AND object NOT LIKE 'rdf:%'
           AND object NOT LIKE 'rdfs:%'
         LIMIT 1",
            [subject],
            |row| row.get(0),
        )
        .ok();

    let Some(root) = direct else { return vec![] };

    conn.prepare(
        "WITH RECURSIVE ancestors(iri) AS (
             SELECT ?1
             UNION ALL
             SELECT t.object FROM triples t
             JOIN ancestors a ON t.subject = a.iri
             WHERE t.predicate = 'rdfs:subClassOf' AND t.retracted = 0
               AND t.object NOT LIKE 'owl:%'
               AND t.object NOT LIKE 'rdf:%'
               AND t.object NOT LIKE 'rdfs:%'
         )
         SELECT DISTINCT iri FROM ancestors",
    )
    .ok()
    .and_then(|mut stmt| {
        stmt.query_map([&root], |row| row.get(0))
            .ok()
            .map(|iter| iter.filter_map(|r| r.ok()).collect())
    })
    .unwrap_or_else(|| vec![root])
}

pub fn init(index_dir: &Path, conn: &Connection) {
    let safe_index_dir = INDEX_EXCLUSION_POLICY.get().map(|policy| index_dir.join(format!("redacted-{}", policy.version)));
    let index_dir = safe_index_dir.as_deref().unwrap_or(index_dir);
    let _ = INDEX_WATERMARK_PATH.set(index_dir.join("foundation-indexed-tx"));
    if SEARCH_INDEX.lock().map(|guard| guard.is_some()).unwrap_or(true) {
        return;
    }
    if INDEX_INITIALIZING.compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire).is_err() {
        return;
    }
    struct InitializationGuard;
    impl Drop for InitializationGuard {
        fn drop(&mut self) { INDEX_INITIALIZING.store(false, Ordering::Release); }
    }
    let _initialization_guard = InitializationGuard;
    if SEARCH_INDEX.lock().map(|guard| guard.is_some()).unwrap_or(true) {
        return;
    }
    let t0 = std::time::Instant::now();
    log_backend(
        "info",
        &format!("[SEARCH] Initializing index at {:?}", index_dir),
    );
    match do_init(index_dir, conn) {
        Ok(idx) => {
            if let Ok(mut guard) = SEARCH_INDEX.lock() {
                *guard = Some(idx);
            }
            log_backend(
                "info",
                &format!("[SEARCH] Index ready in {}ms", t0.elapsed().as_millis()),
            );
        }
        Err(e) => {
            log_backend(
                "error",
                &format!(
                    "[SEARCH] Init failed after {}ms: {}",
                    t0.elapsed().as_millis(),
                    e
                ),
            );
        }
    }
}

fn do_init(index_dir: &Path, conn: &Connection) -> Result<SearchIndex, Box<dyn std::error::Error>> {
    try_open_index(index_dir, conn)
}

fn try_open_index(
    index_dir: &Path,
    conn: &Connection,
) -> Result<SearchIndex, Box<dyn std::error::Error>> {
    let (
        schema,
        f_iri,
        f_label,
        f_comment,
        f_props,
        f_content,
        f_concept,
        f_is_class,
        f_boost,
        f_completed,
    ) = build_schema();

    let t = std::time::Instant::now();
    let meta_json = index_dir.join("meta.json");
    let (index, needs_rebuild) = if meta_json.exists() {
        // meta.json present: directory holds a previously written index — safe to open.
        log_backend(
            "info",
            &format!("[SEARCH] meta.json found, opening index at {:?}", index_dir),
        );
        let existing = Index::open_in_dir(index_dir)?;
        if existing.schema() == schema {
            log_backend(
                "info",
                &format!(
                    "[SEARCH] open_in_dir OK, schema matches ({}ms)",
                    t.elapsed().as_millis()
                ),
            );
            (existing, false)
        } else {
            return Err("search index schema mismatch; index preserved for controlled rebuild".into());
        }
    } else {
        // No meta.json: directory absent or empty/fresh — create directly without opening.
        // Calling open_in_dir on a directory without meta.json would instantiate a
        // MmapDirectory watcher on Windows, holding a directory handle that prevents the
        // subsequent remove_dir_all (os error 32). Skipping open_in_dir avoids that entirely.
        log_backend("info", "[SEARCH] meta.json absent — creating fresh index");
        std::fs::create_dir_all(index_dir)?;
        (Index::create_in_dir(index_dir, schema)?, true)
    };

    index.tokenizers().register(
        NGRAM_TOKENIZER_NAME,
        TextAnalyzer::builder(NgramTokenizer::new(2, 10, false)?)
            .filter(LowerCaser)
            .build(),
    );

    log_backend(
        "info",
        &format!("[SEARCH] Acquiring writer ({}ms)", t.elapsed().as_millis()),
    );
    let writer: IndexWriter = index.writer(WRITER_HEAP_BYTES)?;
    writer.set_merge_policy(Box::new(LogMergePolicy::default()));
    log_backend(
        "info",
        &format!("[SEARCH] Writer ready ({}ms)", t.elapsed().as_millis()),
    );

    let seg_count = index.searchable_segment_ids()?.len();
    log_backend(
        "info",
        &format!(
            "[SEARCH] Segment count: {} ({}ms)",
            seg_count,
            t.elapsed().as_millis()
        ),
    );

    log_backend(
        "info",
        &format!("[SEARCH] Building reader ({}ms)", t.elapsed().as_millis()),
    );
    let reader = index
        .reader_builder()
        .reload_policy(ReloadPolicy::Manual)
        .try_into()?;
    log_backend(
        "info",
        &format!(
            "[SEARCH] Reader ready, needs_rebuild={} ({}ms)",
            needs_rebuild,
            t.elapsed().as_millis()
        ),
    );

    let mut idx = SearchIndex {
        index,
        writer,
        reader,
        f_iri,
        f_label,
        f_comment,
        f_props,
        f_content,
        f_concept,
        f_is_class,
        f_boost,
        f_completed,
    };

    if needs_rebuild {
        // Capture the source snapshot boundary before rebuilding. If normal
        // writes arrive while this background init runs, their tx remains above
        // this watermark and the worker will replay them after startup.
        let rebuild_start_tx: i64 =
            conn.query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
                row.get(0)
            })?;
        do_full_rebuild(&mut idx, conn)?;
        if let Err(error) = write_index_watermark(rebuild_start_tx) {
            log_backend(
                "warn",
                &format!("[SEARCH] Could not persist rebuild watermark: {error}"),
            );
        }
    }

    Ok(idx)
}

fn fetch_class_iris(conn: &Connection) -> std::collections::HashSet<String> {
    conn.prepare(
        "SELECT DISTINCT t1.subject FROM triples t1
         WHERE t1.predicate = 'rdf:type' AND t1.retracted = 0
           AND t1.object IN ('owl:Class', 'owl:ObjectProperty', 'owl:DatatypeProperty', 'owl:AnnotationProperty')
           AND NOT EXISTS (
               SELECT 1 FROM triples t2
               WHERE t2.subject = t1.subject AND t2.predicate = 'rdf:type' AND t2.retracted = 0
                 AND t2.object NOT LIKE 'owl:%'
                 AND t2.object NOT LIKE 'rdf:%'
                 AND t2.object NOT LIKE 'rdfs:%'
           )",
    )
    .ok()
    .and_then(|mut stmt| {
        stmt.query_map([], |row| row.get(0))
            .ok()
            .map(|iter| iter.filter_map(|r| r.ok()).collect())
    })
    .unwrap_or_default()
}

fn do_full_rebuild(
    idx: &mut SearchIndex,
    conn: &Connection,
) -> Result<(), Box<dyn std::error::Error>> {
    let t = std::time::Instant::now();
    log_backend("info", "[SEARCH] Full rebuild starting...");

    let mut stmt = conn.prepare(
        "SELECT DISTINCT subject FROM triples WHERE retracted = 0 AND predicate = 'rdfs:label'",
    )?;
    let labeled: Vec<String> = stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    log_backend(
        "info",
        &format!(
            "[SEARCH] Labeled subjects: {} ({}ms)",
            labeled.len(),
            t.elapsed().as_millis()
        ),
    );

    let mut msg_stmt = conn.prepare(
        "SELECT DISTINCT subject FROM triples WHERE retracted = 0
         AND predicate = 'rdf:type' AND object = 'foundation:AIConversationMessage'",
    )?;
    let messages: Vec<String> = msg_stmt
        .query_map([], |row| row.get(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    log_backend(
        "info",
        &format!(
            "[SEARCH] Message subjects: {} ({}ms)",
            messages.len(),
            t.elapsed().as_millis()
        ),
    );

    let mut seen = std::collections::HashSet::new();
    let subjects: Vec<String> = labeled
        .into_iter()
        .chain(messages)
        .filter(|s| seen.insert(s.clone()))
        .collect();

    log_backend(
        "info",
        &format!(
            "[SEARCH] Indexing {} total subjects ({}ms)",
            subjects.len(),
            t.elapsed().as_millis()
        ),
    );

    let class_iris = fetch_class_iris(conn);
    log_backend(
        "info",
        &format!(
            "[SEARCH] Class IRI fetch done ({}ms)",
            t.elapsed().as_millis()
        ),
    );

    let excluded = excluded_predicates(conn)?;
    idx.writer.delete_all_documents()?;

    for (i, subject) in subjects.iter().enumerate() {
        let is_class = class_iris.contains(subject.as_str());
        if let Some(doc) = build_document(idx, conn, subject, is_class, &excluded) {
            idx.writer.add_document(doc)?;
        }
        if i > 0 && i % 1000 == 0 {
            log_backend(
                "info",
                &format!(
                    "[SEARCH] Indexed {}/{} subjects ({}ms)",
                    i,
                    subjects.len(),
                    t.elapsed().as_millis()
                ),
            );
        }
    }
    log_backend(
        "info",
        &format!(
            "[SEARCH] All documents added, committing ({}ms)",
            t.elapsed().as_millis()
        ),
    );

    idx.writer.commit()?;
    idx.reader.reload()?;
    log_backend(
        "info",
        &format!(
            "[SEARCH] Full rebuild complete in {}ms",
            t.elapsed().as_millis()
        ),
    );
    Ok(())
}

fn is_completed_status(conn: &Connection, status_iri: &str) -> bool {
    let mut visited = std::collections::HashSet::new();
    let mut queue = vec![status_iri.to_string()];
    while let Some(iri) = queue.pop() {
        if !visited.insert(iri.clone()) {
            continue;
        }
        if iri == "foundation:Completed" {
            return true;
        }
        let parents: Vec<String> = conn
            .prepare(
                "SELECT object FROM triples
                 WHERE subject = ?1 AND predicate = 'rdfs:subClassOf' AND retracted = 0",
            )
            .ok()
            .and_then(|mut stmt| {
                stmt.query_map([&iri], |row| row.get(0))
                    .ok()
                    .map(|iter| iter.filter_map(|r| r.ok()).collect())
            })
            .unwrap_or_default();
        queue.extend(parents);
    }
    false
}

fn subject_is_class(conn: &Connection, subject: &str) -> bool {
    let has_instance_type: bool = conn
        .query_row(
            "SELECT COUNT(*) FROM triples
         WHERE subject = ?1 AND retracted = 0 AND predicate = 'rdf:type'
           AND object NOT LIKE 'owl:%'
           AND object NOT LIKE 'rdf:%'
           AND object NOT LIKE 'rdfs:%'",
            [subject],
            |row| row.get::<_, i64>(0),
        )
        .map(|c| c > 0)
        .unwrap_or(false);

    if has_instance_type {
        return false;
    }

    conn.query_row(
        "SELECT COUNT(*) FROM triples
         WHERE subject = ?1 AND retracted = 0 AND predicate = 'rdf:type'
           AND object IN ('owl:Class', 'owl:ObjectProperty', 'owl:DatatypeProperty', 'owl:AnnotationProperty')",
        [subject],
        |row| row.get::<_, i64>(0),
    ).map(|c| c > 0).unwrap_or(false)
}

fn subject_is_completed(conn: &Connection, subject: &str) -> bool {
    let status_iri = conn
        .query_row(
            "SELECT object FROM triples
         WHERE subject = ?1 AND predicate = 'foundation:hasStatus' AND retracted = 0 LIMIT 1",
            [subject],
            |row| row.get::<_, String>(0),
        )
        .ok();
    match status_iri {
        Some(iri) => is_completed_status(conn, &iri),
        None => false,
    }
}

fn build_document(
    idx: &SearchIndex,
    conn: &Connection,
    subject: &str,
    is_class: bool,
    excluded: &std::collections::HashSet<String>,
) -> Option<TantivyDocument> {
    let mut stmt = conn
        .prepare(
            "SELECT predicate, object_value
         FROM triples
         WHERE subject = ? AND retracted = 0
           AND object_type = 'literal'
           AND predicate NOT IN (
               'foundation:hasIcon',
               'foundation:partOfConversation',
               'foundation:sender',
               'foundation:receiver',
               'foundation:sentAt'
           )",
        )
        .ok()?;

    let rows: Vec<(String, String)> = stmt
        .query_map([subject], |row| Ok((row.get(0)?, row.get(1)?)))
        .ok()?
        .filter_map(|r| r.ok())
        .filter(|(predicate, v): &(String, String)| !v.is_empty() && !excluded.contains(predicate))
        .collect();

    let mut label = String::new();
    let mut comment = String::new();
    let mut props: Vec<String> = Vec::new();
    let mut content_raw = String::new();

    for (predicate, value) in &rows {
        match predicate.as_str() {
            "rdfs:label" => label = value.clone(),
            "rdfs:comment" => comment = value.clone(),
            "foundation:content" => content_raw = value.clone(),
            _ => props.push(value.clone()),
        }
    }

    // Index IRI-valued properties: predicate label + object label.
    // e.g. foundation:mother → Person makes "Mãe Andrea Terra Borlino" searchable.
    if let Ok(mut iri_stmt) = conn.prepare(
        "SELECT t.predicate, t.object FROM triples t
         WHERE t.subject = ?1 AND t.retracted = 0 AND t.object_type = 'iri'
           AND t.predicate NOT IN (
               'rdf:type', 'rdfs:subClassOf', 'owl:inverseOf',
               'rdfs:domain', 'rdfs:range', 'owl:inverseOf',
               'foundation:hasIcon', 'foundation:partOfConversation',
               'foundation:sender', 'foundation:receiver'
           )",
    ) {
        let iri_rows: Vec<(String, String)> = iri_stmt
            .query_map([subject], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .map(|rows| rows.filter_map(|r| r.ok()).collect())
            .unwrap_or_default();

        for (predicate, obj_iri) in &iri_rows {
            if excluded.contains(predicate) { continue; }
            let pred_label: Option<String> = conn
                .query_row(
                    "SELECT object_value FROM triples \
                 WHERE subject = ?1 AND predicate = 'rdfs:label' AND retracted = 0 LIMIT 1",
                    [predicate.as_str()],
                    |row| row.get(0),
                )
                .ok();
            let obj_label: Option<String> = conn
                .query_row(
                    "SELECT object_value FROM triples \
                 WHERE subject = ?1 AND predicate = 'rdfs:label' AND retracted = 0 LIMIT 1",
                    [obj_iri.as_str()],
                    |row| row.get(0),
                )
                .ok();
            if let Some(l) = pred_label {
                props.push(l);
            }
            if let Some(l) = obj_label {
                props.push(l);
            }
        }
    }

    let content_text = if content_raw.is_empty() {
        String::new()
    } else {
        extract_content_text(&content_raw)
    };

    if label.is_empty() {
        if content_text.is_empty() {
            return None;
        }
        label = content_text.chars().take(80).collect();
    }

    let access_count = get_access_count(conn, subject);
    let classes = get_class_iris(conn, subject);
    let completed = u64::from(subject_is_completed(conn, subject));

    let mut doc = TantivyDocument::default();
    doc.add_text(idx.f_iri, subject);
    doc.add_text(idx.f_label, &label);
    if !comment.is_empty() {
        doc.add_text(idx.f_comment, &comment);
    }
    if !props.is_empty() {
        doc.add_text(idx.f_props, &props.join(" "));
    }
    if !content_text.is_empty() {
        doc.add_text(idx.f_content, &content_text);
    }
    for c in &classes {
        doc.add_text(idx.f_concept, c);
    }
    doc.add_text(idx.f_is_class, if is_class { "1" } else { "0" });
    doc.add_u64(idx.f_boost, access_count);
    doc.add_u64(idx.f_completed, completed);
    Some(doc)
}

fn extract_content_text(raw: &str) -> String {
    if let Ok(value) = serde_json::from_str::<serde_json::Value>(raw) {
        if let Some(arr) = value.as_array() {
            let text: String = arr
                .iter()
                .filter_map(|b| b.get("text")?.as_str())
                .collect::<Vec<_>>()
                .join(" ");
            if !text.is_empty() {
                return text;
            }
        }
        if let Some(s) = value.as_str() {
            return s.to_string();
        }
    }
    raw.to_string()
}

pub fn remove_from_index(subjects: &[String]) {
    enqueue_reindex_subjects(subjects);
}

fn reindex_subjects_now(conn: &Connection, subjects: &[String]) -> Result<(), String> {
    if subjects.is_empty() {
        return Ok(());
    }

    let excluded = excluded_predicates(conn).map_err(|error| error.to_string())?;
    let mut guard = match SEARCH_INDEX.lock() {
        Ok(g) => g,
        Err(_) => return Err("search index mutex poisoned".to_string()),
    };
    let idx = match guard.as_mut() {
        Some(idx) => idx,
        None => return Err("search index is not initialized".to_string()),
    };

    let unique: std::collections::HashSet<&String> = subjects.iter().collect();

    for subject in unique {
        let term = Term::from_field_text(idx.f_iri, subject);
        idx.writer.delete_term(term);

        let is_class = subject_is_class(conn, subject);
        if let Some(doc) = build_document(idx, conn, subject, is_class, &excluded) {
            idx.writer
                .add_document(doc)
                .map_err(|error| format!("failed to add {subject}: {error}"))?;
        }
    }

    idx.writer
        .commit()
        .map_err(|error| format!("search index commit failed: {error}"))?;
    idx.reader
        .reload()
        .map_err(|error| format!("search index reader reload failed: {error}"))?;
    Ok(())
}

pub fn search(query: &str, class_iri: Option<&str>, limit: usize) -> Vec<String> {
    search_with_scores(query, class_iri, limit)
        .into_iter()
        .map(|(iri, _)| iri)
        .collect()
}

pub fn search_with_scores(
    query: &str,
    class_iri: Option<&str>,
    limit: usize,
) -> Vec<(String, f32)> {
    if query.trim().is_empty() {
        return vec![];
    }

    let guard = match SEARCH_INDEX.lock() {
        Ok(g) => g,
        Err(_) => return vec![],
    };
    let idx = match guard.as_ref() {
        Some(idx) => idx,
        None => return vec![],
    };

    let searcher = idx.reader.searcher();

    let mut parser = QueryParser::for_index(
        &idx.index,
        vec![idx.f_label, idx.f_comment, idx.f_props, idx.f_content],
    );
    parser.set_field_boost(idx.f_label, 3.0);
    parser.set_field_boost(idx.f_comment, 1.5);
    parser.set_field_boost(idx.f_content, 0.8);

    let safe_query = sanitize_query(&expand_camel_case(query));

    let text_query: Box<dyn Query> = match parser.parse_query(&safe_query) {
        Ok(q) => q,
        Err(_) => match parser.parse_query(&format!("\"{}\"", query.replace('"', ""))) {
            Ok(q) => q,
            Err(_) => return vec![],
        },
    };

    let final_query: Box<dyn Query> = match class_iri {
        Some(concept) => {
            let term = Term::from_field_text(idx.f_concept, concept);
            let concept_filter = TermQuery::new(term, IndexRecordOption::Basic);
            Box::new(BooleanQuery::new(vec![
                (Occur::Must, text_query),
                (Occur::Must, Box::new(concept_filter)),
            ]))
        }
        None => text_query,
    };

    let fetch_limit = (limit * 3).max(50);
    let top_docs_collector =
        TopDocs::with_limit(fetch_limit).tweak_score(move |seg_reader: &SegmentReader| {
            let boost_col = seg_reader.fast_fields().u64("boost").ok();
            let completed_col = seg_reader.fast_fields().u64("completed").ok();
            move |doc: DocId, score: Score| {
                let count = boost_col
                    .as_ref()
                    .and_then(|col| col.first(doc))
                    .unwrap_or(0);
                let is_completed = completed_col
                    .as_ref()
                    .and_then(|col| col.first(doc))
                    .unwrap_or(0);
                let boosted = score * (1.0 + (count as f32).ln_1p() * ACCESS_BOOST_WEIGHT);
                if is_completed > 0 {
                    boosted * COMPLETED_PENALTY
                } else {
                    boosted
                }
            }
        });

    let top_docs = match searcher.search(final_query.as_ref(), &top_docs_collector) {
        Ok(docs) => docs,
        Err(_) => return vec![],
    };

    let query_lower = query.trim().to_lowercase();

    let mut results: Vec<(String, f32)> = top_docs
        .into_iter()
        .filter_map(|(score, addr)| {
            let doc: TantivyDocument = searcher.doc(addr).ok()?;
            let iri = doc
                .get_first(idx.f_iri)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())?;
            let label = doc
                .get_first(idx.f_label)
                .and_then(|v| v.as_str())
                .unwrap_or("");
            let final_score = if label.trim().to_lowercase() == query_lower {
                score * 10.0
            } else {
                score
            };
            Some((iri, final_score))
        })
        .collect();

    results.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
    results.truncate(limit);
    results
}

pub fn is_initialized() -> bool {
    #[cfg(feature = "test-helpers")]
    test_helpers::note_initialization_lock_attempt();
    SEARCH_INDEX.lock().ok().map_or(false, |g| g.is_some())
}

pub fn search_all(class_iri: Option<&str>, limit: usize) -> Vec<String> {
    let guard = match SEARCH_INDEX.lock() {
        Ok(g) => g,
        Err(_) => return vec![],
    };
    let idx = match guard.as_ref() {
        Some(idx) => idx,
        None => return vec![],
    };

    let searcher = idx.reader.searcher();

    let final_query: Box<dyn Query> = match class_iri {
        Some(concept) => {
            let term = Term::from_field_text(idx.f_concept, concept);
            let concept_filter = TermQuery::new(term, IndexRecordOption::Basic);
            Box::new(BooleanQuery::new(vec![
                (Occur::Must, Box::new(AllQuery) as Box<dyn Query>),
                (Occur::Must, Box::new(concept_filter)),
            ]))
        }
        None => Box::new(AllQuery),
    };

    let top_docs_collector =
        TopDocs::with_limit(limit).tweak_score(move |seg_reader: &SegmentReader| {
            let boost_col = seg_reader.fast_fields().u64("boost").ok();
            move |doc: DocId, score: Score| {
                let count = boost_col
                    .as_ref()
                    .and_then(|col| col.first(doc))
                    .unwrap_or(0);
                score * (1.0 + (count as f32).ln_1p() * ACCESS_BOOST_WEIGHT)
            }
        });

    match searcher.search(final_query.as_ref(), &top_docs_collector) {
        Ok(top_docs) => top_docs
            .into_iter()
            .filter_map(|(_, addr)| {
                let doc: TantivyDocument = searcher.doc(addr).ok()?;
                doc.get_first(idx.f_iri)
                    .and_then(|v| v.as_str())
                    .map(|s| s.to_string())
            })
            .collect(),
        Err(_) => vec![],
    }
}

pub fn search_concepts_with_scores(query: &str, limit: usize) -> Vec<(String, f32)> {
    if query.trim().is_empty() {
        return vec![];
    }

    let guard = match SEARCH_INDEX.lock() {
        Ok(g) => g,
        Err(_) => return vec![],
    };
    let idx = match guard.as_ref() {
        Some(idx) => idx,
        None => return vec![],
    };

    let searcher = idx.reader.searcher();

    let mut parser = QueryParser::for_index(&idx.index, vec![idx.f_label, idx.f_comment]);
    parser.set_field_boost(idx.f_label, 3.0);
    parser.set_field_boost(idx.f_comment, 1.5);

    let safe_query = sanitize_query(&expand_camel_case(query));

    let text_query: Box<dyn Query> = match parser.parse_query(&safe_query) {
        Ok(q) => q,
        Err(_) => match parser.parse_query(&format!("\"{}\"", query.replace('"', ""))) {
            Ok(q) => q,
            Err(_) => return vec![],
        },
    };

    let class_term = Term::from_field_text(idx.f_is_class, "1");
    let class_filter = TermQuery::new(class_term, IndexRecordOption::Basic);
    let final_query: Box<dyn Query> = Box::new(BooleanQuery::new(vec![
        (Occur::Must, text_query),
        (Occur::Must, Box::new(class_filter)),
    ]));

    let top_docs_collector = TopDocs::with_limit(limit);

    let top_docs = match searcher.search(final_query.as_ref(), &top_docs_collector) {
        Ok(docs) => docs,
        Err(_) => return vec![],
    };

    top_docs
        .into_iter()
        .filter_map(|(score, addr)| {
            let doc: TantivyDocument = searcher.doc(addr).ok()?;
            let iri = doc
                .get_first(idx.f_iri)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())?;
            Some((iri, score))
        })
        .collect()
}

/// Inserts spaces before uppercase letters in CamelCase runs so that
/// e.g. "ErrorHandler" becomes "Error Handler" before Tantivy tokenisation.
fn expand_camel_case(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 8);
    let chars: Vec<char> = s.chars().collect();
    for (i, &c) in chars.iter().enumerate() {
        if i > 0 && c.is_uppercase() {
            let prev = chars[i - 1];
            if prev.is_lowercase() || prev.is_ascii_digit() {
                out.push(' ');
            }
        }
        out.push(c);
    }
    out
}

fn sanitize_query(query: &str) -> String {
    let special = [
        ':', '/', '\\', '(', ')', '[', ']', '{', '}', '!', '^', '"', '~', '*', '?', '+', '-',
    ];
    let has_special = query.chars().any(|c| special.contains(&c));
    if has_special {
        query
            .split_whitespace()
            .map(|t| {
                let clean = t.replace('"', "");
                if clean.is_empty() {
                    String::new()
                } else {
                    format!("\"{}\"", clean)
                }
            })
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .join(" ")
    } else {
        query.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::{reindex_queue, track_access, PendingReindex, SEARCH_INDEX};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn exclusion_policy_fails_closed_and_excludes_marked_properties_from_documents() {
        use crate::eavto::{Object, Triple};
        use tantivy::schema::Document;
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        let policy = super::IndexExclusionPolicy {
            annotation_predicate: "test:private".into(),
            always_excluded: vec!["test:always".into()],
            version: "test-v1".into(),
        };
        crate::eavto::store::assert_triples(&mut conn, &[
            Triple::new("test:secret", "test:private", Object::Boolean(true)),
            Triple::new("test:subject", "rdfs:label", Object::Literal { value: "visible label".into(), datatype: None, language: None }),
            Triple::new("test:subject", "test:secret", Object::Literal { value: "hidden marker".into(), datatype: None, language: None }),
            Triple::new("test:subject", "test:always", Object::Literal { value: "always hidden".into(), datatype: None, language: None }),
            Triple::new("test:subject", "test:public", Object::Literal { value: "public marker".into(), datatype: None, language: None }),
        ], "test").unwrap();
        let excluded = super::excluded_predicates_with_policy(&conn, &policy).unwrap();
        assert!(excluded.contains("test:secret"));
        assert!(excluded.contains("test:always"));
        let dir = tempfile::tempdir().unwrap();
        let index = super::do_init(dir.path(), &conn).unwrap();
        let doc = super::build_document(&index, &conn, "test:subject", false, &excluded).unwrap();
        let json = doc.to_json(&index.index.schema());
        assert!(json.contains("public marker"));
        assert!(!json.contains("hidden marker"));
        assert!(!json.contains("always hidden"));
        let empty = rusqlite::Connection::open_in_memory().unwrap();
        assert!(super::excluded_predicates_with_policy(&empty, &policy).is_err());
        crate::eavto::store::assert_triples(&mut conn, &[
            Triple::new("test:invalid", "test:private", Object::Literal { value: "invalid".into(), datatype: None, language: None }),
        ], "test").unwrap();
        assert!(super::excluded_predicates_with_policy(&conn, &policy).is_err());
    }

    #[test]
    fn occupied_search_index_is_never_deleted_on_open_failure() {
        const CHILD_PATH: &str = "FOUNDATION_SEARCH_LOCK_TEST_PATH";
        if let Some(path) = std::env::var_os(CHILD_PATH) {
            let conn = rusqlite::Connection::open_in_memory().unwrap();
            assert!(super::do_init(std::path::Path::new(&path), &conn).is_err());
            return;
        }
        let dir = tempfile::tempdir().unwrap();
        let index = tantivy::Index::create_in_dir(dir.path(), super::build_schema().0).unwrap();
        let writer = index.writer::<tantivy::TantivyDocument>(super::WRITER_HEAP_BYTES).unwrap();
        let sentinel = dir.path().join("sentinel");
        std::fs::write(&sentinel, b"preserve").unwrap();
        let before = std::fs::read(dir.path().join("meta.json")).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "search::tests::occupied_search_index_is_never_deleted_on_open_failure"])
            .env(CHILD_PATH, dir.path())
            .output().unwrap();
        assert!(output.status.success(), "{}", String::from_utf8_lossy(&output.stderr));
        assert_eq!(std::fs::read(&sentinel).unwrap(), b"preserve");
        assert_eq!(std::fs::read(dir.path().join("meta.json")).unwrap(), before);
        drop(writer);
        assert!(tantivy::Index::open_in_dir(dir.path()).is_ok());
    }

    #[test]
    fn incompatible_or_invalid_index_is_preserved() {
        let dir = tempfile::tempdir().unwrap();
        let mut builder = tantivy::schema::Schema::builder();
        builder.add_text_field("different", tantivy::schema::TEXT);
        let index = tantivy::Index::create_in_dir(dir.path(), builder.build()).unwrap();
        let writer = index.writer::<tantivy::TantivyDocument>(super::WRITER_HEAP_BYTES).unwrap();
        let before = std::fs::read(dir.path().join("meta.json")).unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        assert!(super::do_init(dir.path(), &conn).is_err());
        assert_eq!(std::fs::read(dir.path().join("meta.json")).unwrap(), before);
        drop(writer);
        let bad = tempfile::tempdir().unwrap();
        std::fs::write(bad.path().join("meta.json"), b"invalid").unwrap();
        assert!(super::do_init(bad.path(), &conn).is_err());
        assert_eq!(std::fs::read(bad.path().join("meta.json")).unwrap(), b"invalid");
    }

    #[test]
    fn fresh_isolated_index_can_be_built() {
        let dir = tempfile::tempdir().unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE triples (subject TEXT, predicate TEXT, object TEXT, retracted INTEGER, tx INTEGER);").unwrap();
        let index = super::do_init(dir.path(), &conn).expect("fresh index should build");
        assert!(dir.path().join("meta.json").is_file());
        drop(index);
        assert!(tantivy::Index::open_in_dir(dir.path()).is_ok());
    }

    #[test]
    fn track_access_updates_counter_without_waiting_for_search_index_lock() {
        let index_guard = SEARCH_INDEX.lock().expect("lock search index");
        let (completed_tx, completed_rx) = mpsc::channel();

        let worker = std::thread::spawn(move || {
            track_access("foundation:access-test");
            let queue = reindex_queue();
            let pending = queue.pending.lock().expect("read pending queue");
            completed_tx
                .send(pending.access_counts["foundation:access-test"])
                .expect("send queued access count");
        });

        assert_eq!(
            completed_rx
                .recv_timeout(Duration::from_secs(1))
                .expect("access tracking must not wait for the Tantivy mutex"),
            1u64
        );
        drop(index_guard);
        worker.join().expect("join access tracking worker");
    }

    #[test]
    fn queue_deduplicates_subjects_and_keeps_highest_committed_tx() {
        let mut pending = PendingReindex::default();
        let first = "foundation:reindex-queue-test-a".to_string();
        let second = "foundation:reindex-queue-test-b".to_string();
        pending.enqueue_subjects(&[first.clone(), first.clone(), second.clone()]);
        pending.note_tx(12);
        pending.note_tx(9);
        assert_eq!(pending.explicit_subjects.len(), 2);
        assert_eq!(pending.target_tx, 12);
        assert_eq!(pending.coalesced_notifications, 2);
        assert!(pending.explicit_subjects.contains(&first));
        assert!(pending.explicit_subjects.contains(&second));
    }
}
