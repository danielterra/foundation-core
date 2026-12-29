mod recovery;
use std::io::Write as _;
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, OnceLock, RwLock, RwLockReadGuard, RwLockWriteGuard};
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
    DocId, Index, IndexReader, IndexWriter, ReloadPolicy, Score, Searcher, SegmentReader,
    TantivyDocument, Term,
};

use crate::diagnostics::log_backend;

const WRITER_HEAP_BYTES: usize = 50_000_000;
const COMPLETED_PENALTY: f32 = 0.2;
const ACCESS_BOOST_WEIGHT: f32 = 0.3;

struct SearchIndex {
    generation: String,
    index: Index,
    writer: IndexWriter,
    reader: IndexReader,
    fields: SearchFields,
}

#[derive(Clone, Copy)]
struct SearchFields {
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

#[derive(Clone)]
struct PublishedSearch {
    index: Index,
    searcher: Searcher,
    fields: SearchFields,
}

impl SearchIndex {
    fn published_view(&self) -> PublishedSearch {
        PublishedSearch {
            index: self.index.clone(),
            searcher: self.reader.searcher(),
            fields: self.fields,
        }
    }
}

lazy_static::lazy_static! {
    static ref SEARCH_INDEX: Mutex<Option<SearchIndex>> = Mutex::new(None);
    static ref PUBLISHED_SEARCH: RwLock<Option<PublishedSearch>> = RwLock::new(None);
}

fn lock_recover_poison<'a, T>(mutex: &'a Mutex<T>, lock_name: &str) -> MutexGuard<'a, T> {
    match mutex.lock() {
        Ok(guard) => guard,
        Err(poisoned) => {
            let guard = poisoned.into_inner();
            mutex.clear_poison();
            log_backend(
                "warn",
                &format!(
                    "[SEARCH] Recovered poisoned {lock_name} mutex; pending work can be replayed"
                ),
            );
            guard
        }
    }
}

fn lock_search_index() -> MutexGuard<'static, Option<SearchIndex>> {
    lock_recover_poison(&SEARCH_INDEX, "index")
}

fn read_recover_poison<'a, T>(lock: &'a RwLock<T>, lock_name: &str) -> RwLockReadGuard<'a, T> {
    match lock.read() {
        Ok(guard) => guard,
        Err(poisoned) => {
            let guard = poisoned.into_inner();
            lock.clear_poison();
            log_backend("warn", &format!("[SEARCH] Recovered poisoned {lock_name} read lock"));
            guard
        }
    }
}

fn write_recover_poison<'a, T>(lock: &'a RwLock<T>, lock_name: &str) -> RwLockWriteGuard<'a, T> {
    match lock.write() {
        Ok(guard) => guard,
        Err(poisoned) => {
            let guard = poisoned.into_inner();
            lock.clear_poison();
            log_backend("warn", &format!("[SEARCH] Recovered poisoned {lock_name} write lock"));
            guard
        }
    }
}

fn published_search() -> Option<PublishedSearch> {
    read_recover_poison(&PUBLISHED_SEARCH, "published search").clone()
}

#[cfg(feature = "test-helpers")]
pub mod test_helpers {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::MutexGuard;

    static PUBLISHED_VIEW_CHECKS: AtomicUsize = AtomicUsize::new(0);

    pub struct SearchIndexGuard(MutexGuard<'static, Option<super::SearchIndex>>);

    impl Drop for SearchIndexGuard {
        fn drop(&mut self) {
            let _ = &self.0;
        }
    }

    pub fn lock_search_index() -> SearchIndexGuard {
        SearchIndexGuard(super::lock_search_index())
    }

    pub fn published_view_checks() -> usize {
        PUBLISHED_VIEW_CHECKS.load(Ordering::SeqCst)
    }

    pub(super) fn note_published_view_check() {
        PUBLISHED_VIEW_CHECKS.fetch_add(1, Ordering::SeqCst);
    }
}

static INDEX_WATERMARK_PATH: OnceLock<std::path::PathBuf> = OnceLock::new();
static INDEX_GENERATION: OnceLock<String> = OnceLock::new();
static INDEX_EXCLUSION_POLICY: OnceLock<IndexExclusionPolicy> = OnceLock::new();
static INDEX_INITIALIZING: AtomicBool = AtomicBool::new(false);

#[derive(Clone)]
pub struct IndexExclusionPolicy {
    pub annotation_predicate: String,
    pub always_excluded: Vec<String>,
    pub version: String,
}

pub fn configure_index_exclusion_policy(policy: IndexExclusionPolicy) -> Result<(), &'static str> {
    if policy.annotation_predicate.is_empty()
        || policy.version.is_empty()
        || !policy
            .version
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return Err("invalid index exclusion policy");
    }
    INDEX_EXCLUSION_POLICY
        .set(policy)
        .map_err(|_| "index exclusion policy already configured")
}

fn excluded_predicates(conn: &Connection) -> rusqlite::Result<std::collections::HashSet<String>> {
    let Some(policy) = INDEX_EXCLUSION_POLICY.get() else {
        return Ok(Default::default());
    };
    excluded_predicates_with_policy(conn, policy)
}

fn excluded_predicates_with_policy(
    conn: &Connection,
    policy: &IndexExclusionPolicy,
) -> rusqlite::Result<std::collections::HashSet<String>> {
    let mut excluded = policy
        .always_excluded
        .iter()
        .cloned()
        .collect::<std::collections::HashSet<_>>();
    let mut stmt = conn.prepare("SELECT subject, object_boolean, COALESCE(object_value, object) FROM triples WHERE predicate = ?1 AND is_current = 1 AND retracted = 0")?;
    let rows = stmt.query_map([&policy.annotation_predicate], |row| {
        Ok((
            row.get::<_, String>(0)?,
            row.get::<_, Option<i64>>(1)?,
            row.get::<_, Option<String>>(2)?,
        ))
    })?;
    let mut seen = std::collections::HashSet::new();
    for row in rows {
        let (subject, boolean, literal) = row?;
        if !seen.insert(subject.clone()) {
            return Err(rusqlite::Error::InvalidQuery);
        }
        let is_excluded = match (boolean, literal.as_deref()) {
            (Some(1), _) | (None, Some("true" | "1")) => true,
            (Some(0), _) | (None, Some("false" | "0")) => false,
            _ => return Err(rusqlite::Error::InvalidQuery),
        };
        if is_excluded {
            excluded.insert(subject);
        }
    }
    Ok(excluded)
}
static REINDEX_QUEUE: OnceLock<Arc<ReindexQueue>> = OnceLock::new();

const REINDEX_DEBOUNCE: Duration = Duration::from_millis(120);
const REINDEX_SOURCE_RETRY_INITIAL: Duration = Duration::from_secs(2);
const REINDEX_SOURCE_RETRY_MAX: Duration = Duration::from_secs(30);
// Publish a bounded but substantially larger batch so Tantivy does not create
// and reload one tiny segment every few dozen entities during large reindexes.
// This only batches search-index work; ontology reads and writes remain on
// their existing independent paths.
const REINDEX_CHUNK_SIZE: usize = 256;
const ACCESS_COUNT_BATCH_SIZE: usize = 32;
const REINDEX_DISCOVERY_PAGE_SIZE: usize = REINDEX_CHUNK_SIZE;
const REINDEX_DISCOVERY_FACTS: usize = 2_048;
const SEARCH_INIT_RETRY_INITIAL: Duration = Duration::from_millis(500);
const SEARCH_INIT_RETRY_MAX: Duration = Duration::from_secs(30);

#[derive(Debug)]
struct SearchInitError {
    message: String,
    retryable_resource: bool,
}

fn is_retryable_resource_error(error: &(dyn std::error::Error + 'static)) -> bool {
    let rendered = error.to_string().to_ascii_lowercase();
    if rendered.contains("too many open files") || rendered.contains("toomanyopenfiles") {
        return true;
    }
    let mut current = Some(error);
    while let Some(cause) = current {
        if let Some(io_error) = cause.downcast_ref::<std::io::Error>() {
            if matches!(
                io_error.kind(),
                std::io::ErrorKind::Interrupted | std::io::ErrorKind::WouldBlock
            )
                || is_too_many_open_files_code(io_error.raw_os_error())
            {
                return true;
            }
        }
        current = cause.source();
    }
    #[cfg(unix)]
    if rendered.contains("os error 23")
        || rendered.contains("code: 23")
        || rendered.contains("os error 24")
        || rendered.contains("code: 24")
    {
        return true;
    }
    #[cfg(windows)]
    if rendered.contains("os error 4)") || rendered.contains("code: 4,") {
        return true;
    }
    false
}

#[cfg(unix)]
fn is_too_many_open_files_code(code: Option<i32>) -> bool {
    matches!(code, Some(23 | 24)) // ENFILE | EMFILE
}

#[cfg(windows)]
fn is_too_many_open_files_code(code: Option<i32>) -> bool {
    matches!(code, Some(4)) // ERROR_TOO_MANY_OPEN_FILES
}

#[cfg(not(any(unix, windows)))]
fn is_too_many_open_files_code(_code: Option<i32>) -> bool {
    false
}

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
    access_changed: tokio::sync::Notify,
    started: AtomicBool,
}

impl Default for ReindexQueue {
    fn default() -> Self {
        Self {
            pending: Mutex::new(PendingReindex::default()),
            changed: tokio::sync::Notify::new(),
            access_changed: tokio::sync::Notify::new(),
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
    lock_recover_poison(&queue.pending, "reindex queue").track_access(iri);
    queue.access_changed.notify_one();
}

pub fn enqueue_reindex_subjects(subjects: &[String]) {
    if subjects.is_empty() {
        return;
    }
    let queue = reindex_queue();
    lock_recover_poison(&queue.pending, "reindex queue").enqueue_subjects(subjects);
    queue.changed.notify_one();
}

pub fn note_committed_tx(tx: i64) {
    if tx <= 0 {
        return;
    }
    let queue = reindex_queue();
    lock_recover_poison(&queue.pending, "reindex queue").note_tx(tx);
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
    start_access_count_worker(executor.clone(), queue.clone());

    tokio::spawn(async move {
        let source = loop {
            if INDEX_INITIALIZING.load(Ordering::Acquire)
                || !is_initialized()
                || INDEX_WATERMARK_PATH.get().is_none()
            {
                tokio::time::sleep(Duration::from_millis(250)).await;
                continue;
            }
            let reader_executor = executor.clone();
            let opened =
                tokio::task::spawn_blocking(move || reader_executor.open_maintenance_reader())
                    .await;
            match opened {
                Ok(Ok(connection)) => break Arc::new(Mutex::new(connection)),
                error => {
                    log_backend(
                        "warn",
                        &format!("[SEARCH] Maintenance reader unavailable: {error:?}"),
                    );
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
            }
        };
        let mut startup_recovery_done = false;
        let mut source_boundary_checked = false;
        let mut search_init_retry_delay = SEARCH_INIT_RETRY_INITIAL;
        let mut source_retry_delay = REINDEX_SOURCE_RETRY_INITIAL;
        loop {
            if !startup_recovery_done {
                let watermark = read_index_watermark();
                match read_index_source(&source, |conn| {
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

            if published_search().is_none() {
                let Some(index_dir) = INDEX_WATERMARK_PATH
                    .get()
                    .and_then(|path| path.parent())
                    .map(Path::to_path_buf)
                else {
                    tokio::time::sleep(search_init_retry_delay).await;
                    continue;
                };
                let init_source = source.clone();
                let initialized = tokio::task::spawn_blocking(move || {
                    let conn = lock_recover_poison(&init_source, "index source reader");
                    initialize_search_index(&index_dir, &conn)
                })
                .await;
                match initialized {
                    Ok(Ok(_)) if published_search().is_some() => {
                        search_init_retry_delay = SEARCH_INIT_RETRY_INITIAL;
                    }
                    Ok(Ok(_)) => {
                        // Another caller currently owns initialization. Back off
                        // rather than spinning while its index files are opening.
                        tokio::time::sleep(search_init_retry_delay).await;
                        search_init_retry_delay = search_init_retry_delay
                            .checked_mul(2)
                            .unwrap_or(SEARCH_INIT_RETRY_MAX)
                            .min(SEARCH_INIT_RETRY_MAX);
                        continue;
                    }
                    Ok(Err(error)) if error.retryable_resource => {
                        log_backend(
                            "warn",
                            &format!(
                                "[SEARCH] Transient index initialization resource failure; retrying in {}ms: {}",
                                search_init_retry_delay.as_millis(),
                                error.message
                            ),
                        );
                        tokio::time::sleep(search_init_retry_delay).await;
                        search_init_retry_delay = search_init_retry_delay
                            .checked_mul(2)
                            .unwrap_or(SEARCH_INIT_RETRY_MAX)
                            .min(SEARCH_INIT_RETRY_MAX);
                        continue;
                    }
                    Ok(Err(error)) => {
                        log_backend(
                            "error",
                            &format!(
                                "[SEARCH] Index initialization failed with a non-retryable error; preserving index and waiting for a new change: {}",
                                error.message
                            ),
                        );
                        queue.changed.notified().await;
                        continue;
                    }
                    Err(error) => {
                        log_backend(
                            "error",
                            &format!(
                                "[SEARCH] Index initialization task failed; preserving index and waiting for a new change: {error}"
                            ),
                        );
                        queue.changed.notified().await;
                        continue;
                    }
                }
            }

            if !source_boundary_checked {
                if let Some(watermark) = read_index_watermark_option() {
                    let max_tx = read_index_source(&source, |conn| {
                        conn.query_row("SELECT COALESCE(MAX(tx),0) FROM triples", [], |r| r.get::<_,i64>(0))
                            .map_err(|e| e.to_string())
                    }).await;
                    match max_tx {
                        Ok(max_tx) if max_tx < watermark => {
                            let invalidate = async {
                                let path = recovery_path()?;
                                blocking_recovery(move || recovery::invalidate(&path)).await?;
                                let marker = INDEX_WATERMARK_PATH.get().ok_or("search index path is not initialized")?.clone();
                                blocking_recovery(move || write_marker_atomically(&marker, b"invalid-source-boundary")).await
                            }.await;
                            if let Err(error) = invalidate {
                                log_backend("warn", &format!("[SEARCH] Could not invalidate restored source checkpoint: {error}"));
                                tokio::time::sleep(Duration::from_secs(2)).await;
                                continue;
                            }
                            log_backend("warn", "[SEARCH] Source transaction precedes index checkpoint; reconciling published index");
                        }
                        Ok(_) => {}
                        Err(error) => {
                            log_backend("warn", &format!("[SEARCH] Source boundary check failed: {error}"));
                            tokio::time::sleep(Duration::from_secs(2)).await;
                            continue;
                        }
                    }
                }
                source_boundary_checked = true;
            }

            if read_index_watermark_option().is_none() {
                let Some(fields) = published_search().map(|view| view.fields) else { continue };
                let mut timings = IndexCycleTimings::default();
                match publish_recovery_window(&source, fields, None, None, &mut timings).await {
                    Ok(tx) => log_backend("info", &format!(
                        "[SEARCH] Initial index coverage recovered: tx={tx} subjects={}", timings.subjects)),
                    Err(error) => {
                        log_backend("warn", &format!("[SEARCH] Index coverage recovery failed: {error}"));
                        tokio::time::sleep(Duration::from_secs(2)).await;
                        continue;
                    }
                }
            }

            queue.changed.notified().await;
            tokio::time::sleep(REINDEX_DEBOUNCE).await;
            let work = {
                let mut pending = lock_recover_poison(&queue.pending, "reindex queue");
                PendingReindex {
                    target_tx: std::mem::take(&mut pending.target_tx),
                    coalesced_notifications: std::mem::take(&mut pending.coalesced_notifications),
                    explicit_subjects: std::mem::take(&mut pending.explicit_subjects),
                    ..PendingReindex::default()
                }
            };
            if work.target_tx == 0 && work.explicit_subjects.is_empty() {
                continue;
            }
            if !is_initialized() {
                requeue_work(&queue, work);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            }

            let start = std::time::Instant::now();
            let watermark = read_index_watermark();
            let Some(fields) = published_search().map(|view| view.fields) else {
                requeue_work(&queue, work);
                tokio::time::sleep(Duration::from_millis(500)).await;
                continue;
            };
            let mut timings = IndexCycleTimings::default();
            let through = match publish_index_work(&source, &fields, &work, watermark, &mut timings).await {
                Ok(through) => through,
                Err(error) => {
                    log_backend("warn", &format!("[SEARCH] Reindex work failed: {error}"));
                    requeue_work(&queue, work);
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    continue;
                }
            };
            if through < work.target_tx {
                if through > watermark {
                    source_retry_delay = REINDEX_SOURCE_RETRY_INITIAL;
                }
                if source_retry_delay == REINDEX_SOURCE_RETRY_INITIAL {
                    log_backend("info", &format!(
                        "[SEARCH] Reindex waiting for visible transactions: published_through={} requested_through={}",
                        through, work.target_tx
                    ));
                }
                // Explicit subjects and the visible prefix have been published.
                // Wait for the missing tail without repeating already published work.
                requeue_work(&queue, PendingReindex { target_tx: work.target_tx, ..Default::default() });
                tokio::time::sleep(source_retry_delay).await;
                source_retry_delay = (source_retry_delay * 2).min(REINDEX_SOURCE_RETRY_MAX);
                continue;
            }
            source_retry_delay = REINDEX_SOURCE_RETRY_INITIAL;
            log_backend(
                "info",
                &format!(
                    "[SEARCH] Coalesced reindex complete: subjects={} tx={} duration_ms={} changed_subject_scan_ms={} projection_ms={} commit_publish_ms={} write_batches={}",
                    timings.subjects,
                    work.target_tx,
                    start.elapsed().as_millis(),
                    timings.scan_ms,
                    timings.projection_ms,
                    timings.commit_ms,
                    work.coalesced_notifications,
                ),
            );
        }
    });
}

// Access counts affect ranking only. A queued counter update must not delay
// publication of facts that have already committed.
fn start_access_count_worker(executor: crate::eavto::DbExecutor, queue: Arc<ReindexQueue>) {
    tokio::spawn(async move {
        loop {
            queue.access_changed.notified().await;
            tokio::time::sleep(REINDEX_DEBOUNCE).await;
            let mut counts = lock_recover_poison(&queue.pending, "reindex queue")
                .access_counts.drain().collect::<Vec<_>>().into_iter();
            loop {
                let chunk: Vec<_> = counts.by_ref().take(ACCESS_COUNT_BATCH_SIZE).collect();
                if chunk.is_empty() {
                    break;
                }
                let write_batch = chunk.clone();
                let result =
                    executor
                        .write(move |conn| {
                            crate::eavto::store::with_transaction(conn, |conn| {
                                let mut statement = conn.prepare_cached(
                            "INSERT INTO entity_access_count (iri, count) VALUES (?1, ?2)
                             ON CONFLICT(iri) DO UPDATE SET count = count + excluded.count",
                        ).map_err(|error| error.to_string())?;
                                for (iri, count) in write_batch {
                                    statement
                                        .execute(rusqlite::params![
                                            iri,
                                            count.min(i64::MAX as u64) as i64
                                        ])
                                        .map_err(|error| error.to_string())?;
                                }
                                Ok(String::new())
                            })
                        })
                        .await;
                if let Err(error) = result {
                    log_backend(
                        "warn",
                        &format!("[SEARCH] Access counter batch failed: {error}"),
                    );
                    {
                        let mut pending = lock_recover_poison(&queue.pending, "reindex queue");
                        for (iri, count) in chunk.into_iter().chain(counts) {
                            let current = pending.access_counts.entry(iri).or_default();
                            *current = current.saturating_add(count);
                        }
                    }
                    queue.access_changed.notify_one();
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    break;
                }
                let subjects: Vec<_> = chunk.into_iter().map(|(iri, _)| iri).collect();
                enqueue_reindex_subjects(&subjects);
            }
        }
    });
}

#[derive(Default)]
struct IndexCycleTimings {
    subjects: usize,
    scan_ms: u128,
    projection_ms: u128,
    commit_ms: u128,
}

async fn publish_index_work(
    source: &Arc<Mutex<Connection>>,
    fields: &SearchFields,
    work: &PendingReindex,
    watermark: i64,
    timings: &mut IndexCycleTimings,
) -> Result<i64, String> {
    let mut explicit: Vec<_> = work.explicit_subjects.iter().cloned().collect();
    explicit.sort_unstable();
    for chunk in explicit.chunks(REINDEX_CHUNK_SIZE) {
        publish_index_chunk(source, *fields, chunk.to_vec(), timings).await?;
    }
    let mut lower = watermark;
    while lower < work.target_tx {
        let published = publish_recovery_window(source, *fields, Some(lower), Some(work.target_tx), timings).await?;
        if published == lower {
            break;
        }
        lower = published;
    }
    Ok(lower)
}

fn recovery_path() -> Result<std::path::PathBuf, String> {
    INDEX_WATERMARK_PATH.get()
        .map(|path| path.with_file_name("foundation-index-recovery.sqlite"))
        .ok_or_else(|| "search index path is not initialized".into())
}

async fn blocking_recovery<T: Send + 'static>(
    operation: impl FnOnce() -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    tokio::task::spawn_blocking(operation).await.map_err(|error| error.to_string())?
}

async fn publish_recovery_window(
    source: &Arc<Mutex<Connection>>,
    fields: SearchFields,
    from: Option<i64>,
    target: Option<i64>,
    timings: &mut IndexCycleTimings,
) -> Result<i64, String> {
    let path = recovery_path()?;
    let generation = INDEX_GENERATION.get().ok_or("search generation is not initialized")?.clone();
    let annotation = INDEX_EXCLUSION_POLICY.get().map(|p| p.annotation_predicate.clone());
    let index_opstamp = published_search().ok_or("search view is not initialized")?.index.load_metas()
        .map_err(|e| e.to_string())?.opstamp;
    let init_path = path.clone();
    let upper = read_index_source(source, move |conn|
        recovery::ensure_visible_window(&init_path, conn, &generation, from, target, annotation.as_deref(), index_opstamp)
    ).await?;
    if from == Some(upper) {
        return Ok(upper);
    }
    loop {
        let stage_path = path.clone();
        let stage = blocking_recovery(move || recovery::stage(&stage_path)).await?;
        match stage {
            0 | 1 => {
                let scan_path = path.clone();
                let started = std::time::Instant::now();
                read_index_source(source, move |conn| recovery::scan_page(&scan_path, conn)).await?;
                timings.scan_ms += started.elapsed().as_millis();
            }
            2 => {
                let view = published_search().ok_or("search view is not initialized")?;
                let add_path = path.clone();
                blocking_recovery(move || recovery::add_published(&add_path, &view)).await?;
            }
            3 => {
                let batch_path = path.clone();
                let subjects = blocking_recovery(move || recovery::batch(&batch_path)).await?;
                if subjects.is_empty() { break; }
                publish_index_chunk(source, fields, subjects.clone(), timings).await?;
                let ack_path = path.clone();
                let opstamp = published_search().ok_or("search view is not initialized")?.index.load_metas()
                    .map_err(|e| e.to_string())?.opstamp;
                blocking_recovery(move || recovery::acknowledge(&ack_path, &subjects, opstamp)).await?;
            }
            _ => return Err("invalid search recovery stage".into()),
        }
    }
    blocking_recovery(move || write_index_watermark(upper)).await?;
    Ok(upper)
}

fn next_index_watermark(conn: &Connection, lower: i64, target: i64) -> rusqlite::Result<i64> {
    conn.query_row(
        "SELECT COALESCE((
             SELECT tx FROM triples WHERE tx > ?1 AND tx <= ?2 ORDER BY tx LIMIT 1 OFFSET ?3
         ), ?2)",
        rusqlite::params![lower, target, (REINDEX_DISCOVERY_FACTS - 1) as i64],
        |row| row.get(0),
    )
}

#[cfg(test)]
fn changed_index_subjects(
    conn: &Connection,
    from_tx: i64,
    to_tx: i64,
    after: Option<&str>,
) -> rusqlite::Result<Vec<String>> {
    let annotation = INDEX_EXCLUSION_POLICY
        .get()
        .map(|policy| policy.annotation_predicate.as_str());
    let mut statement = conn.prepare_cached(
        "WITH RECURSIVE changed_classes(iri) AS (
             SELECT subject FROM triples
             WHERE predicate = 'rdfs:subClassOf' AND tx > ?1 AND tx <= ?2
             UNION
             SELECT child.subject FROM triples child JOIN changed_classes parent
               ON child.predicate = 'rdfs:subClassOf' AND child.object = parent.iri
             WHERE child.is_current = 1 AND child.retracted = 0
         )
         SELECT subject FROM triples WHERE tx > ?1 AND tx <= ?2
           AND (?4 IS NULL OR subject > ?4)
         UNION
         SELECT member.subject FROM triples member JOIN changed_classes class ON member.object = class.iri
         WHERE member.predicate = 'rdf:type' AND member.is_current = 1 AND member.retracted = 0
           AND (?4 IS NULL OR member.subject > ?4)
         UNION
         SELECT value.subject FROM triples value
         WHERE value.is_current = 1 AND value.retracted = 0 AND (?4 IS NULL OR value.subject > ?4)
           AND value.predicate IN (
               SELECT subject FROM triples WHERE predicate = ?3 AND tx > ?1 AND tx <= ?2
           )
         ORDER BY subject LIMIT ?5",
    )?;
    let rows = statement.query_map(
        rusqlite::params![
            from_tx,
            to_tx,
            annotation,
            after,
            REINDEX_DISCOVERY_PAGE_SIZE as i64
        ],
        |row| row.get(0),
    )?;
    rows.collect()
}

async fn publish_index_chunk(
    source: &Arc<Mutex<Connection>>,
    fields: SearchFields,
    subjects: Vec<String>,
    timings: &mut IndexCycleTimings,
) -> Result<(), String> {
    let size = subjects.len();
    let projection_started = std::time::Instant::now();
    let documents = read_index_source(source, move |conn| {
        prepare_index_documents(conn, &fields, &subjects)
    })
    .await?;
    timings.projection_ms += projection_started.elapsed().as_millis();

    let commit_started = std::time::Instant::now();
    tokio::task::spawn_blocking(move || {
        let mut guard = lock_search_index();
        let index = guard.as_mut().ok_or("search index is not initialized")?;
        let committed = commit_index_documents(index, documents)?;
        publish_search_view(&PUBLISHED_SEARCH, committed)
    })
    .await
    .map_err(|error| error.to_string())??;
    timings.commit_ms += commit_started.elapsed().as_millis();
    timings.subjects += size;
    tokio::task::yield_now().await;
    Ok(())
}

async fn read_index_source<T: Send + 'static>(
    source: &Arc<Mutex<Connection>>,
    operation: impl FnOnce(&Connection) -> Result<T, String> + Send + 'static,
) -> Result<T, String> {
    let source = source.clone();
    tokio::task::spawn_blocking(move || {
        let conn = lock_recover_poison(&source, "index source reader");
        crate::eavto::snapshot::with_read_snapshot(&conn, |conn, _| operation(conn))
    })
    .await
    .map_err(|error| error.to_string())?
}

fn requeue_work(queue: &ReindexQueue, work: PendingReindex) {
    let mut pending = lock_recover_poison(&queue.pending, "reindex queue");
    pending.target_tx = pending.target_tx.max(work.target_tx);
    pending.coalesced_notifications = pending
        .coalesced_notifications
        .saturating_add(work.coalesced_notifications);
    pending.explicit_subjects.extend(work.explicit_subjects);
    queue.changed.notify_one();
}

fn commit_with_generation(writer: &mut IndexWriter, generation: &str) -> tantivy::Result<()> {
    let mut commit = writer.prepare_commit()?;
    commit.set_payload(generation);
    commit.commit()?;
    Ok(())
}

fn read_index_watermark() -> i64 {
    read_index_watermark_option().unwrap_or(0)
}

fn parse_index_watermark(contents: &str, generation: &str, meta: &tantivy::IndexMeta) -> Option<i64> {
    let mut parts = contents.split_whitespace();
    let stored_generation = parts.next()?;
    let tx = parts.next()?.parse::<i64>().ok()?;
    let committed_opstamp = parts.next()?.parse::<u64>().ok()?;
    if parts.next().is_some() || stored_generation != generation || tx < 0
        || meta.opstamp < committed_opstamp || meta.payload.as_deref() != Some(generation) {
        return None;
    }
    Some(tx)
}

fn read_index_watermark_option() -> Option<i64> {
    let generation = INDEX_GENERATION.get()?;
    let contents = std::fs::read_to_string(INDEX_WATERMARK_PATH.get()?).ok()?;
    let meta = published_search()?.index.load_metas().ok()?;
    parse_index_watermark(&contents, generation, &meta)
}

fn write_index_watermark(tx: i64) -> Result<(), String> {
    if tx < 0 { return Err("invalid search index watermark".into()); }
    let path = INDEX_WATERMARK_PATH.get().ok_or("search index path is not initialized")?;
    let generation = INDEX_GENERATION.get().ok_or("search index generation is not initialized")?;
    let meta = published_search().ok_or("search view is not initialized")?.index.load_metas()
        .map_err(|error| error.to_string())?;
    if meta.payload.as_deref() != Some(generation.as_str()) {
        return Err("search index generation changed".into());
    }
    write_marker_atomically(path, format!("{generation} {tx} {}", meta.opstamp).as_bytes())
}

fn write_marker_atomically(path: &Path, contents: &[u8]) -> Result<(), String> {
    let tmp = path.with_extension("tmp");
    let mut file = std::fs::OpenOptions::new().create(true).truncate(true).write(true)
        .open(&tmp).map_err(|error| error.to_string())?;
    file.write_all(contents).and_then(|_| file.sync_all()).map_err(|error| error.to_string())?;
    drop(file);
    std::fs::rename(&tmp, path).map_err(|error| error.to_string())?;
    #[cfg(unix)]
    if let Some(parent) = path.parent() {
        std::fs::File::open(parent).and_then(|dir| dir.sync_all()).map_err(|error| error.to_string())?;
    }
    Ok(())
}

#[cfg(test)]
fn write_index_watermark_at(path: &Path, tx: i64) -> Result<(), String> {
    write_marker_atomically(path, tx.to_string().as_bytes())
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
    conn.prepare(
        "WITH RECURSIVE ancestors(iri) AS (
             SELECT object FROM triples
             WHERE subject = ?1 AND is_current = 1 AND retracted = 0
               AND predicate = 'rdf:type' AND object_type = 'iri'
               AND object NOT LIKE 'owl:%' AND object NOT LIKE 'rdf:%'
               AND object NOT LIKE 'rdfs:%'
             UNION
             SELECT t.object FROM triples t JOIN ancestors a ON t.subject = a.iri
             WHERE t.predicate = 'rdfs:subClassOf' AND t.is_current = 1
               AND t.retracted = 0 AND t.object_type = 'iri'
         ) SELECT iri FROM ancestors",
    )
    .ok()
    .and_then(|mut stmt| {
        stmt.query_map([subject], |row| row.get(0))
            .ok()
            .map(|iter| iter.filter_map(|r| r.ok()).collect())
    })
    .unwrap_or_default()
}

pub fn init(index_dir: &Path, conn: &Connection) {
    let safe_index_dir = INDEX_EXCLUSION_POLICY.get().map_or_else(
        || index_dir.join("all-types-v2"),
        |policy| index_dir.join(format!("redacted-{}-all-types-v2", policy.version)),
    );
    let index_dir = safe_index_dir.as_path();
    let _ = INDEX_WATERMARK_PATH.set(index_dir.join("foundation-indexed-tx"));
    if published_search().is_some() {
        return;
    }
    match initialize_search_index(index_dir, conn) {
        Ok(_) => {}
        Err(error) => log_backend(
            "error",
            &format!(
                "[SEARCH] Init failed (retryable_resource={}): {}",
                error.retryable_resource, error.message
            ),
        ),
    }
}

fn initialize_search_index(index_dir: &Path, conn: &Connection) -> Result<bool, SearchInitError> {
    if published_search().is_some() {
        return Ok(false);
    }
    if INDEX_INITIALIZING
        .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
        .is_err()
    {
        return Ok(false);
    }
    struct InitializationGuard;
    impl Drop for InitializationGuard {
        fn drop(&mut self) {
            INDEX_INITIALIZING.store(false, Ordering::Release);
        }
    }
    let _initialization_guard = InitializationGuard;
    if published_search().is_some() {
        return Ok(false);
    }
    let t0 = std::time::Instant::now();
    log_backend(
        "info",
        &format!("[SEARCH] Initializing index at {:?}", index_dir),
    );
    let (idx, rebuild_tx) = do_init(index_dir, conn).map_err(|error| SearchInitError {
        retryable_resource: is_retryable_resource_error(error.as_ref()),
        message: format!("after {}ms: {error}", t0.elapsed().as_millis()),
    })?;
    let _ = INDEX_GENERATION.set(idx.generation.clone());
    let view = idx.published_view();
    let mut writer = lock_search_index();
    *writer = Some(idx);
    drop(writer);
    if let Err(error) = publish_search_view(&PUBLISHED_SEARCH, view) {
        return Err(SearchInitError {
            message: error,
            retryable_resource: false,
        });
    }
    if let Some(tx) = rebuild_tx {
        if let Err(error) = write_index_watermark(tx) {
            log_backend(
                "warn",
                &format!("[SEARCH] Could not persist rebuild watermark: {error}"),
            );
        }
    }
    log_backend(
        "info",
        &format!("[SEARCH] Index ready in {}ms", t0.elapsed().as_millis()),
    );
    Ok(true)
}

fn do_init(
    index_dir: &Path,
    conn: &Connection,
) -> Result<(SearchIndex, Option<i64>), Box<dyn std::error::Error>> {
    try_open_index(index_dir, conn)
}

fn try_open_index(
    index_dir: &Path,
    conn: &Connection,
) -> Result<(SearchIndex, Option<i64>), Box<dyn std::error::Error>> {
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
            return Err(
                "search index schema mismatch; index preserved for controlled rebuild".into(),
            );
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

    let previous_generation = index.load_metas()?.payload
        .filter(|payload| payload.starts_with("foundation-generation-v1:"));
    let generation = match previous_generation.as_deref() {
        Some(payload) => payload.to_string(),
        _ => format!("foundation-generation-v1:{}:{}", std::process::id(),
            std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_nanos()),
    };
    let mut idx = SearchIndex {
        generation,
        index,
        writer,
        reader,
        fields: SearchFields {
            f_iri,
            f_label,
            f_comment,
            f_props,
            f_content,
            f_concept,
            f_is_class,
            f_boost,
            f_completed,
        },
    };

    let rebuild_tx = if needs_rebuild {
        // Capture the source snapshot boundary before rebuilding. If normal
        // writes arrive while this background init runs, their tx remains above
        // this watermark and the worker will replay them after startup.
        let rebuild_start_tx: i64 =
            conn.query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
                row.get(0)
            })?;
        do_full_rebuild(&mut idx, conn)?;
        Some(rebuild_start_tx)
    } else {
        None
    };

    // Preserve a generation in the index metadata. A copied or replaced
    // index must never inherit a checkpoint for a different index.
    if previous_generation.is_none() || needs_rebuild {
        commit_with_generation(&mut idx.writer, &idx.generation)?;
        idx.reader.reload()?;
    }
    Ok((idx, rebuild_tx))
}

fn fetch_class_iris(conn: &Connection) -> std::collections::HashSet<String> {
    conn.prepare(
        "SELECT DISTINCT t1.subject FROM triples t1
         WHERE t1.predicate = 'rdf:type' AND t1.is_current = 1 AND t1.retracted = 0
           AND t1.object IN ('owl:Class', 'owl:ObjectProperty', 'owl:DatatypeProperty', 'owl:AnnotationProperty')
           AND NOT EXISTS (
               SELECT 1 FROM triples t2
               WHERE t2.subject = t1.subject AND t2.predicate = 'rdf:type' AND t2.is_current = 1 AND t2.retracted = 0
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
        "SELECT DISTINCT subject FROM triples WHERE is_current = 1 AND retracted = 0 AND predicate IN ('rdfs:label', 'rdf:type')",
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
        "SELECT DISTINCT subject FROM triples WHERE is_current = 1 AND retracted = 0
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
        if let Some(doc) = build_document(&idx.fields, conn, subject, is_class, &excluded)? {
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
                 WHERE subject = ?1 AND predicate = 'rdfs:subClassOf' AND is_current = 1 AND retracted = 0",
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
         WHERE subject = ?1 AND is_current = 1 AND retracted = 0 AND predicate = 'rdf:type'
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
         WHERE subject = ?1 AND is_current = 1 AND retracted = 0 AND predicate = 'rdf:type'
           AND object IN ('owl:Class', 'owl:ObjectProperty', 'owl:DatatypeProperty', 'owl:AnnotationProperty')",
        [subject],
        |row| row.get::<_, i64>(0),
    ).map(|c| c > 0).unwrap_or(false)
}

fn subject_is_completed(conn: &Connection, subject: &str) -> bool {
    let status_iri = conn
        .query_row(
            "SELECT object FROM triples
         WHERE subject = ?1 AND predicate = 'foundation:hasStatus' AND is_current = 1 AND retracted = 0 LIMIT 1",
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
    fields: &SearchFields,
    conn: &Connection,
    subject: &str,
    is_class: bool,
    excluded: &std::collections::HashSet<String>,
) -> rusqlite::Result<Option<TantivyDocument>> {
    use rusqlite::OptionalExtension;

    let mut stmt = conn.prepare(
        "SELECT predicate, object_value
         FROM triples
         WHERE subject = ? AND is_current = 1 AND retracted = 0 AND object_value IS NOT NULL
           AND object_type = 'literal'
           AND predicate NOT IN (
               'foundation:hasIcon',
               'foundation:partOfConversation',
               'foundation:sender',
               'foundation:receiver',
               'foundation:sentAt'
           )",
    )?;

    let rows: Vec<(String, String)> = stmt
        .query_map([subject], |row| Ok((row.get(0)?, row.get(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?
        .into_iter()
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
    let mut iri_stmt = conn.prepare(
        "SELECT t.predicate, t.object FROM triples t
         WHERE t.subject = ?1 AND t.is_current = 1 AND t.retracted = 0 AND t.object_type = 'iri'
           AND t.predicate NOT IN (
               'rdf:type', 'rdfs:subClassOf', 'owl:inverseOf',
               'rdfs:domain', 'rdfs:range', 'owl:inverseOf',
               'foundation:hasIcon', 'foundation:partOfConversation',
               'foundation:sender', 'foundation:receiver'
           )",
    )?;
    {
        let iri_rows: Vec<(String, String)> = iri_stmt
            .query_map([subject], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        for (predicate, obj_iri) in &iri_rows {
            if excluded.contains(predicate) {
                continue;
            }
            let pred_label: Option<String> = conn
                .query_row(
                    "SELECT object_value FROM triples \
                 WHERE subject = ?1 AND predicate = 'rdfs:label' AND is_current = 1 AND retracted = 0
                   AND object_type = 'literal' AND object_value IS NOT NULL LIMIT 1",
                    [predicate.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
            let obj_label: Option<String> = conn
                .query_row(
                    "SELECT object_value FROM triples \
                 WHERE subject = ?1 AND predicate = 'rdfs:label' AND is_current = 1 AND retracted = 0
                   AND object_type = 'literal' AND object_value IS NOT NULL LIMIT 1",
                    [obj_iri.as_str()],
                    |row| row.get(0),
                )
                .optional()?;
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
        label = if content_text.is_empty() {
            subject.to_string()
        } else {
            content_text.chars().take(80).collect()
        };
    }

    let access_count = get_access_count(conn, subject);
    let classes = get_class_iris(conn, subject);
    let completed = u64::from(subject_is_completed(conn, subject));

    let mut doc = TantivyDocument::default();
    doc.add_text(fields.f_iri, subject);
    doc.add_text(fields.f_label, &label);
    if !comment.is_empty() {
        doc.add_text(fields.f_comment, &comment);
    }
    if !props.is_empty() {
        doc.add_text(fields.f_props, &props.join(" "));
    }
    if !content_text.is_empty() {
        doc.add_text(fields.f_content, &content_text);
    }
    for c in &classes {
        doc.add_text(fields.f_concept, c);
    }
    doc.add_text(fields.f_is_class, if is_class { "1" } else { "0" });
    doc.add_u64(fields.f_boost, access_count);
    doc.add_u64(fields.f_completed, completed);
    Ok(Some(doc))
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

type IndexDocuments = Vec<(String, Option<TantivyDocument>)>;

fn prepare_index_documents(
    conn: &Connection,
    fields: &SearchFields,
    subjects: &[String],
) -> Result<IndexDocuments, String> {
    let excluded = excluded_predicates(conn).map_err(|error| error.to_string())?;
    let mut exists = conn.prepare_cached(
        "SELECT EXISTS(SELECT 1 FROM triples WHERE subject=?1 AND is_current=1 AND retracted=0)"
    ).map_err(|error| error.to_string())?;

    subjects
        .iter()
        .map(|subject| {
            let present: bool = exists.query_row([subject], |row| row.get(0)).map_err(|error| error.to_string())?;
            if !present { return Ok((subject.clone(), None)); }
            let is_class = subject_is_class(conn, subject);
            let document = build_document(fields, conn, subject, is_class, &excluded)
                .map_err(|error| error.to_string())?;
            Ok((subject.clone(), document))
        })
        .collect()
}

fn commit_index_documents(
    idx: &mut SearchIndex,
    documents: IndexDocuments,
) -> Result<PublishedSearch, String> {
    for (subject, document) in documents {
        let term = Term::from_field_text(idx.fields.f_iri, &subject);
        idx.writer.delete_term(term);
        if let Some(doc) = document {
            if let Err(error) = idx.writer.add_document(doc) {
                let rollback = idx.writer.rollback();
                return Err(format!(
                    "failed to index {subject}: {error}; rollback: {rollback:?}"
                ));
            }
        }
    }

    if let Err(error) = commit_with_generation(&mut idx.writer, &idx.generation) {
        let rollback = idx.writer.rollback();
        return Err(format!(
            "search index commit failed: {error}; rollback: {rollback:?}"
        ));
    }
    idx.reader
        .reload()
        .map_err(|error| format!("search index reader reload failed: {error}"))?;
    Ok(idx.published_view())
}

fn publish_search_view(
    published: &RwLock<Option<PublishedSearch>>,
    committed: PublishedSearch,
) -> Result<(), String> {
    let mut view = write_recover_poison(published, "published search");
    let previous = view.replace(committed);
    drop(view);
    drop(previous);
    Ok(())
}

pub fn search(query: &str, class_iri: Option<&str>, limit: usize) -> Vec<String> {
    search_with_scores(query, class_iri, limit)
        .into_iter()
        .map(|(iri, _)| iri)
        .collect()
}

/// Take one published snapshot. Each distinct term can contribute at most one
/// point across all fields. The caller checks current facts and ranks within
/// coverage tiers before slicing a page. An exhausted work budget is explicit.
/// @ac foundation:AcceptanceCriterion_1797103014579
pub fn coverage_candidates(
    query: &str,
    class_iri: Option<&str>,
    is_class: Option<bool>,
    budget: usize,
) -> Option<(Vec<String>, bool)> {
    let view = published_search()?;
    coverage_view(&view, query, class_iri, is_class, budget).ok()
}

fn coverage_view(
    view: &PublishedSearch,
    query: &str,
    class_iri: Option<&str>,
    is_class: Option<bool>,
    budget: usize,
) -> tantivy::Result<(Vec<String>, bool)> {
    use tantivy::{collector::Count, query::ConstScoreQuery};
    let f = view.fields;
    let parser = QueryParser::for_index(
        &view.index,
        vec![f.f_comment, f.f_props, f.f_content],
    );
    let exact = |field, value: &str| -> Box<dyn Query> {
        Box::new(TermQuery::new(Term::from_field_text(field, value), IndexRecordOption::Basic))
    };
    let mut seen = std::collections::HashSet::new();
    let mut groups: Vec<Box<dyn Query>> = Vec::new();
    for word in query.split_whitespace() {
        let lower = word.to_lowercase();
        if !seen.insert(lower.clone()) {
            continue;
        }
        let mut fields = vec![exact(f.f_iri, word)];
        // The label tokenizer produces 2..=10 character substrings. Query
        // a stored gram once, rather than boosting repeated substrings.
        // A longer match necessarily includes the first ten characters.
        // The caller verifies the complete term against current literals.
        let gram: String = lower.chars().take(10).collect();
        if gram.chars().count() >= 2 {
            fields.push(exact(f.f_label, &gram));
        }
        let safe = sanitize_query(&expand_camel_case(&lower));
        if let Ok(q) = parser.parse_query(&safe) {
            fields.push(q);
        }
        groups.push(Box::new(ConstScoreQuery::new(
            Box::new(BooleanQuery::union(fields)), 1.0,
        )));
    }
    if groups.is_empty() {
        return Ok((vec![], false));
    }
    let mut required: Vec<Box<dyn Query>> = vec![Box::new(BooleanQuery::union(groups))];
    if let Some(class) = class_iri {
        required.push(Box::new(ConstScoreQuery::new(exact(f.f_concept, class), 0.0)));
    }
    if let Some(value) = is_class {
        required.push(Box::new(ConstScoreQuery::new(
            exact(f.f_is_class, if value { "1" } else { "0" }), 0.0,
        )));
    }
    let q = BooleanQuery::intersection(required);
    let limit = budget.min(view.searcher.num_docs() as usize);
    if limit == 0 {
        return Ok((vec![], view.searcher.search(&q, &Count)? != 0));
    }
    let (total, docs) = view.searcher.search(&q, &(Count, TopDocs::with_limit(limit)))?;
    let mut unique = std::collections::HashSet::new();
    let mut ids = Vec::with_capacity(docs.len());
    for (_, addr) in docs {
        let doc: TantivyDocument = view.searcher.doc(addr)?;
        if let Some(iri) = doc.get_first(f.f_iri).and_then(|v| v.as_str()) {
            if unique.insert(iri.to_owned()) {
                ids.push(iri.to_owned());
            }
        }
    }
    Ok((ids, total > limit))
}

/// Capture and query one published generation. `None` means no generation is available yet.
pub fn search_published(query: &str, limit: usize) -> Option<Vec<String>> {
    search_published_by_class(query, None, limit)
}

/// Search the published generation with an optional ontology class filter.
pub fn search_published_by_class(query: &str, class_iri: Option<&str>, limit: usize) -> Option<Vec<String>> {
    let view = published_search()?;
    Some(
        search_published_view(&view, query, class_iri, limit)
            .into_iter()
            .map(|(iri, _)| iri)
            .collect(),
    )
}

pub fn search_with_scores(
    query: &str,
    class_iri: Option<&str>,
    limit: usize,
) -> Vec<(String, f32)> {
    let Some(view) = published_search() else {
        return vec![];
    };
    search_published_view(&view, query, class_iri, limit)
}

fn search_published_view(
    idx: &PublishedSearch,
    query: &str,
    class_iri: Option<&str>,
    limit: usize,
) -> Vec<(String, f32)> {
    if query.trim().is_empty() {
        return vec![];
    }
    let searcher = &idx.searcher;

    let mut parser = QueryParser::for_index(
        &idx.index,
        vec![
            idx.fields.f_label,
            idx.fields.f_comment,
            idx.fields.f_props,
            idx.fields.f_content,
        ],
    );
    parser.set_field_boost(idx.fields.f_label, 3.0);
    parser.set_field_boost(idx.fields.f_comment, 1.5);
    parser.set_field_boost(idx.fields.f_content, 0.8);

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
            let term = Term::from_field_text(idx.fields.f_concept, concept);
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
                .get_first(idx.fields.f_iri)
                .and_then(|v| v.as_str())
                .map(|s| s.to_string())?;
            let label = doc
                .get_first(idx.fields.f_label)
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
    test_helpers::note_published_view_check();
    published_search().is_some()
}

pub fn search_all(class_iri: Option<&str>, limit: usize) -> Vec<String> {
    let Some(idx) = published_search() else {
        return vec![];
    };
    let searcher = &idx.searcher;

    let final_query: Box<dyn Query> = match class_iri {
        Some(concept) => {
            let term = Term::from_field_text(idx.fields.f_concept, concept);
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
                doc.get_first(idx.fields.f_iri)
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

    let Some(idx) = published_search() else {
        return vec![];
    };
    let searcher = &idx.searcher;

    let mut parser =
        QueryParser::for_index(&idx.index, vec![idx.fields.f_label, idx.fields.f_comment]);
    parser.set_field_boost(idx.fields.f_label, 3.0);
    parser.set_field_boost(idx.fields.f_comment, 1.5);

    let safe_query = sanitize_query(&expand_camel_case(query));

    let text_query: Box<dyn Query> = match parser.parse_query(&safe_query) {
        Ok(q) => q,
        Err(_) => match parser.parse_query(&format!("\"{}\"", query.replace('"', ""))) {
            Ok(q) => q,
            Err(_) => return vec![],
        },
    };

    let class_term = Term::from_field_text(idx.fields.f_is_class, "1");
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
                .get_first(idx.fields.f_iri)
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
    use super::{lock_search_index, reindex_queue, track_access, PendingReindex, SEARCH_INDEX};
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn indexes_every_type_and_ancestor_without_looping_on_cycles() {
        use crate::eavto::{Object, Triple};
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        crate::eavto::store::assert_triples(
            &mut conn,
            &[
                Triple::new("test:item", "rdf:type", Object::Iri("test:A".into())),
                Triple::new("test:item", "rdf:type", Object::Iri("test:B".into())),
                Triple::new("test:A", "rdfs:subClassOf", Object::Iri("test:Parent".into())),
                Triple::new("test:Parent", "rdfs:subClassOf", Object::Iri("test:A".into())),
            ],
            "test",
        ).unwrap();
        let classes: std::collections::HashSet<_> = super::get_class_iris(&conn, "test:item").into_iter().collect();
        assert_eq!(classes, ["test:A", "test:B", "test:Parent"].into_iter().map(str::to_owned).collect());
    }

    #[test]
    fn hierarchy_change_reindexes_existing_descendant_instances() {
        use crate::eavto::{Object, Triple};
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        crate::eavto::store::assert_triples(&mut conn, &[
            Triple::new("test:leaf", "rdfs:subClassOf", Object::Iri("test:child".into())),
            Triple::new("test:item", "rdf:type", Object::Iri("test:leaf".into())),
        ], "test").unwrap();
        let before: i64 = conn.query_row("SELECT MAX(tx) FROM triples", [], |row| row.get(0)).unwrap();
        crate::eavto::store::assert_triples(&mut conn, &[
            Triple::new("test:child", "rdfs:subClassOf", Object::Iri("test:parent".into())),
        ], "test").unwrap();
        let after: i64 = conn.query_row("SELECT MAX(tx) FROM triples", [], |row| row.get(0)).unwrap();
        let subjects = super::changed_index_subjects(&conn, before, after, None).unwrap();
        assert!(subjects.contains(&"test:item".to_string()));
    }

    // @ac foundation:AcceptanceCriterion_1797103014579
    #[test]
    fn coverage_is_by_distinct_term_before_boost_cutoff_and_filters() {
        use crate::eavto::{Object, Triple};
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        super::ensure_access_table(&conn).unwrap();
        let lit = |value: &str| Object::Literal {
            value: value.into(), datatype: None, language: None,
        };
        let mut triples = vec![];
        for i in 0..240 {
            let id = format!("test:item{i}");
            let kind = if i == 0 { "owl:Class" } else { "test:Item" };
            triples.push(Triple::new(&id, "rdf:type", Object::Iri(kind.into())));
            triples.push(Triple::new(&id, "rdfs:label", lit("Alfa")));
            if i < 3 {
                triples.push(Triple::new(&id, "rdfs:comment",
                    lit(if i == 2 { "beta" } else { "beta gama" })));
            }
        }
        crate::eavto::store::assert_triples(&mut conn, &triples, "test").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (index, _) = super::do_init(dir.path(), &conn).unwrap();
        let view = index.published_view();
        let collect = |q, scope, kind, size| super::coverage_view(&view, q, scope, kind, size).unwrap();
        let (items, partial) = collect("Alfa beta gama alfa", None, Some(false), 2);
        assert_eq!(items, ["test:item1", "test:item2"]);
        assert!(partial);
        assert_eq!(collect("alfa beta gama", Some("test:Item"), None, 2).0, items);
        assert_eq!(collect("alfa beta gama", None, Some(true), 3), (vec!["test:item0".to_string()], false));
        assert_eq!(collect("alfa beta gama", Some("test:Other"), None, 10), (Vec::new(), false));
        assert_eq!(collect("test:item22", None, Some(false), 10).0[0], "test:item22");
        assert_eq!(collect("Alfa", None, Some(false), 0), (vec![], true));
        assert!(collect("unmatchedtoken", None, None, 20).0.is_empty());
        assert_eq!(collect("alfa beta gama", None, Some(false), 2), (items, true));
        let full = collect("alfa beta gama", None, None, 300);
        assert!(!full.1);
        assert_eq!(full.0.len(), 240);
        assert_eq!(collect("alfa beta gama", None, None, 300), full);
        for legacy in [true, false] {
            let mut times = vec![];
            for i in 0..32 {
                let start = std::time::Instant::now();
                let count = if legacy {
                    super::search_published_view(&view, "alfa beta gama", None, 300).len()
                } else {
                    collect("alfa beta gama", None, None, 300).0.len()
                };
                if i != 0 { times.push(start.elapsed().as_micros()); }
                assert!(count > 0);
            }
            times.sort();
            eprintln!("coverage synthetic n=31 legacy={legacy} p50_us={} p95_us={}", times[15], times[29]);
        }
    }

    #[test]
    fn class_filtered_search_finds_secondary_type_and_subclass() {
        use crate::eavto::{Object, Triple};
        let mut conn = crate::eavto::test_helpers::setup_test_db();
        super::ensure_access_table(&conn).unwrap();
        crate::eavto::store::assert_triples(&mut conn, &[
            Triple::new("test:item", "rdf:type", Object::Iri("test:Other".into())),
            Triple::new("test:item", "rdf:type", Object::Iri("test:Child".into())),
            Triple::new("test:Child", "rdfs:subClassOf", Object::Iri("test:Parent".into())),
            Triple::new("test:item", "rdfs:label", Object::Literal { value: "uniqueapple".into(), datatype: None, language: None }),
        ], "test").unwrap();
        let dir = tempfile::tempdir().unwrap();
        let (index, _) = super::do_init(dir.path(), &conn).unwrap();
        let found = super::search_published_view(&index.published_view(), "uniqueapple", Some("test:Parent"), 10);
        assert!(found.iter().any(|(iri, _)| iri == "test:item"));
        let absent = super::search_published_view(&index.published_view(), "uniqueapple", Some("test:Unrelated"), 10);
        assert!(absent.is_empty());
    }

    #[test]
    fn poisoned_search_mutex_can_be_recovered_for_replay() {
        let mutex = std::sync::Mutex::new(7usize);
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = mutex.lock().unwrap();
            panic!("simulate a panic while an index operation holds the mutex");
        }));
        assert!(panic.is_err());

        {
            let mut recovered = super::lock_recover_poison(&mutex, "test index");
            assert_eq!(*recovered, 7);
            *recovered = 8;
        }

        assert_eq!(*mutex.lock().expect("poison flag should be cleared"), 8);
    }

    #[test]
    fn poisoned_published_view_lock_is_recovered() {
        let lock = std::sync::RwLock::new(Some(7usize));
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _guard = lock.write().unwrap();
            panic!("simulate a panic while publishing a search view");
        }));
        assert!(panic.is_err());

        assert_eq!(*super::read_recover_poison(&lock, "test published view"), Some(7));
        assert!(lock.read().is_ok(), "poison flag should be cleared");
    }

    #[test]
    fn reindex_work_survives_a_poisoned_pending_queue() {
        let queue = super::ReindexQueue::default();
        let panic = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let mut pending = queue.pending.lock().unwrap();
            pending.target_tx = 7;
            panic!("simulate a panic while updating reindex work");
        }));
        assert!(panic.is_err());

        super::requeue_work(
            &queue,
            PendingReindex {
                target_tx: 15,
                ..PendingReindex::default()
            },
        );
        let pending = super::lock_recover_poison(&queue.pending, "test reindex queue");
        assert_eq!(pending.target_tx, 15);
    }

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
        crate::eavto::store::assert_triples(
            &mut conn,
            &[
                Triple::new("test:secret", "test:private", Object::Boolean(true)),
                Triple::new(
                    "test:subject",
                    "rdfs:label",
                    Object::Literal {
                        value: "visible label".into(),
                        datatype: None,
                        language: None,
                    },
                ),
                Triple::new(
                    "test:subject",
                    "test:secret",
                    Object::Literal {
                        value: "hidden marker".into(),
                        datatype: None,
                        language: None,
                    },
                ),
                Triple::new(
                    "test:subject",
                    "test:always",
                    Object::Literal {
                        value: "always hidden".into(),
                        datatype: None,
                        language: None,
                    },
                ),
                Triple::new(
                    "test:subject",
                    "test:public",
                    Object::Literal {
                        value: "public marker".into(),
                        datatype: None,
                        language: None,
                    },
                ),
                Triple::new(
                    "test:subject",
                    "test:reference",
                    Object::Iri("test:malformed-label".into()),
                ),
                Triple::new(
                    "test:malformed-label",
                    "rdfs:label",
                    Object::Iri("test:nonliteral-label".into()),
                ),
            ],
            "test",
        )
        .unwrap();
        let excluded = super::excluded_predicates_with_policy(&conn, &policy).unwrap();
        assert!(excluded.contains("test:secret"));
        assert!(excluded.contains("test:always"));
        let dir = tempfile::tempdir().unwrap();
        let (index, _) = super::do_init(dir.path(), &conn).unwrap();
        let doc = super::build_document(&index.fields, &conn, "test:subject", false, &excluded)
            .unwrap()
            .unwrap();
        let json = doc.to_json(&index.index.schema());
        assert!(json.contains("public marker"));
        assert!(!json.contains("hidden marker"));
        assert!(!json.contains("always hidden"));
        assert!(!json.contains("nonliteral-label"));
        let empty = rusqlite::Connection::open_in_memory().unwrap();
        assert!(super::excluded_predicates_with_policy(&empty, &policy).is_err());
        crate::eavto::store::assert_triples(
            &mut conn,
            &[Triple::new(
                "test:invalid",
                "test:private",
                Object::Literal {
                    value: "invalid".into(),
                    datatype: None,
                    language: None,
                },
            )],
            "test",
        )
        .unwrap();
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
        let writer = index
            .writer::<tantivy::TantivyDocument>(super::WRITER_HEAP_BYTES)
            .unwrap();
        let sentinel = dir.path().join("sentinel");
        std::fs::write(&sentinel, b"preserve").unwrap();
        let before = std::fs::read(dir.path().join("meta.json")).unwrap();
        let output = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "search::tests::occupied_search_index_is_never_deleted_on_open_failure",
            ])
            .env(CHILD_PATH, dir.path())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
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
        let writer = index
            .writer::<tantivy::TantivyDocument>(super::WRITER_HEAP_BYTES)
            .unwrap();
        let before = std::fs::read(dir.path().join("meta.json")).unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        assert!(super::do_init(dir.path(), &conn).is_err());
        assert_eq!(std::fs::read(dir.path().join("meta.json")).unwrap(), before);
        drop(writer);
        let bad = tempfile::tempdir().unwrap();
        std::fs::write(bad.path().join("meta.json"), b"invalid").unwrap();
        assert!(super::do_init(bad.path(), &conn).is_err());
        assert_eq!(
            std::fs::read(bad.path().join("meta.json")).unwrap(),
            b"invalid"
        );
    }

    #[test]
    fn fresh_isolated_index_can_be_built() {
        let dir = tempfile::tempdir().unwrap();
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        conn.execute_batch("CREATE TABLE triples (subject TEXT, predicate TEXT, object TEXT, retracted INTEGER, tx INTEGER, is_current INTEGER);").unwrap();
        let index = super::do_init(dir.path(), &conn).expect("fresh index should build");
        assert!(dir.path().join("meta.json").is_file());
        drop(index);
        assert!(tantivy::Index::open_in_dir(dir.path()).is_ok());
    }

    #[cfg(unix)]
    #[test]
    fn reindex_batches_remain_searchable_under_low_file_descriptor_limit() {
        const CHILD: &str = "FOUNDATION_SEARCH_FD_PRESSURE_CHILD";
        const TEST_NAME: &str =
            "search::tests::reindex_batches_remain_searchable_under_low_file_descriptor_limit";

        if std::env::var_os(CHILD).is_some() {
            let dir = tempfile::tempdir().unwrap();
            let conn = crate::eavto::test_helpers::setup_test_db();
            let (mut index, _) = super::do_init(dir.path(), &conn).unwrap();
            const TOTAL_SUBJECTS: usize = 8_192;
            let total = TOTAL_SUBJECTS;
            for start in (0..total).step_by(super::REINDEX_CHUNK_SIZE) {
                let end = (start + super::REINDEX_CHUNK_SIZE).min(total);
                let documents = (start..end)
                    .map(|ordinal| {
                        let subject = format!("test:fd-pressure-{ordinal:05}");
                        let mut document = tantivy::TantivyDocument::default();
                        document.add_text(index.fields.f_iri, &subject);
                        document.add_text(
                            index.fields.f_label,
                            format!("fd-pressure searchable record {ordinal:05}"),
                        );
                        (subject, Some(document))
                    })
                    .collect();
                let published = super::commit_index_documents(&mut index, documents).unwrap();
                drop(published);
            }

            let segment_count = index.index.searchable_segment_ids().unwrap().len();
            assert!(
                segment_count <= 32,
                "bounded reindexing should keep this pressure fixture within 32 segments: {segment_count}"
            );
            drop(index);

            // Exhaust the child process's descriptor budget and verify an open
            // failure is classified for retry. Once resources return, the same
            // index initializes and serves searches without a rebuild or deletion.
            let mut held_descriptors = Vec::new();
            while let Ok(file) = std::fs::File::open("/dev/null") {
                held_descriptors.push(file);
            }
            let failure = super::initialize_search_index(dir.path(), &conn)
                .expect_err("opening with no free descriptors should fail");
            assert!(
                failure.retryable_resource,
                "descriptor exhaustion must be retried, got: {}",
                failure.message
            );
            drop(held_descriptors);
            assert!(super::initialize_search_index(dir.path(), &conn).unwrap());

            // The recovered index must remain useful to readers, not merely open.
            let matches =
                super::search_published("fd pressure searchable record 00031", 10).unwrap();
            assert!(matches
                .iter()
                .any(|iri| iri == "test:fd-pressure-00031"));
            return;
        }

        let executable = std::env::current_exe().unwrap();
        let output = std::process::Command::new("sh")
            .arg("-c")
            .arg("ulimit -n 64; exec \"$@\"")
            .arg("sh")
            .arg(executable)
            .args(["--exact", TEST_NAME, "--nocapture"])
            .env(CHILD, "1")
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "low-descriptor reindex child failed:\n{}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn ontology_and_published_search_remain_available_during_held_writes() {
        use crate::eavto::{self, query, store, DbExecutor, Object, Triple};
        use std::sync::{Arc, Mutex, RwLock};
        use tokio::sync::oneshot;
        use tokio::time::timeout;

        const SUBJECT: &str = "test:search-gate";
        const SECOND: &str = "test:priority-write";
        const WAIT: Duration = Duration::from_secs(5);
        let label = |iri, value: &str| {
            Triple::new(
                iri,
                "rdfs:label",
                Object::Literal {
                    value: value.to_owned(),
                    datatype: Some("xsd:string".into()),
                    language: None,
                },
            )
        };
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("gate.sqlite");
        let mut conn = eavto::initialize_db(&path).unwrap();
        let old = label(SUBJECT, "saffron");
        let replacement = label(SUBJECT, "cobalt");
        let first_tx = store::assert_triples(&mut conn, &[old.clone()], "test").unwrap();
        let (idx, rebuild_tx) = super::do_init(&dir.path().join("index"), &conn).unwrap();
        assert_eq!(rebuild_tx, Some(first_tx));
        let fields = idx.fields;
        let published = Arc::new(RwLock::new(Some(idx.published_view())));
        let index = Arc::new(Mutex::new(idx));
        let watermark = dir.path().join("watermark");
        super::write_index_watermark_at(&watermark, first_tx).unwrap();
        let executor = DbExecutor::new(conn, path);
        let maintenance = Arc::new(Mutex::new(executor.open_maintenance_reader().unwrap()));
        let find = |query, expected_iri| {
            let view = published.read().unwrap().clone().unwrap();
            super::search_published_view(&view, query, None, 10)
                .iter()
                .any(|(iri, _)| iri == expected_iri)
        };
        let read = |subject| {
            executor.read(move |conn| {
                query::get_by_entity_predicate(conn, subject, "rdfs:label")
                    .map(|result| {
                        result
                            .triples
                            .first()
                            .and_then(|triple| triple.object.as_literal())
                    })
                    .map_err(|error| error.to_string())
            })
        };

        let (write_entered, written) = oneshot::channel();
        let (release_write, commit_write) = mpsc::channel();
        let writer = executor.clone();
        let replacement_for_writer = replacement.clone();
        let open_write = tokio::spawn(async move {
            writer
                .write(move |conn| {
                    store::with_transaction(conn, |conn| {
                        store::retract_triples(conn, &[old], "test")
                            .map_err(|error| error.to_string())?;
                        store::assert_triples(conn, &[replacement_for_writer], "test")
                            .map_err(|error| error.to_string())?;
                        write_entered
                            .send(())
                            .map_err(|_| "write gate dropped".to_string())?;
                        commit_write
                            .recv_timeout(WAIT)
                            .map_err(|error| error.to_string())?;
                        Ok(String::new())
                    })
                })
                .await
        });
        timeout(WAIT, written).await.unwrap().unwrap();
        assert_eq!(
            timeout(WAIT, read(SUBJECT))
                .await
                .unwrap()
                .unwrap()
                .as_deref(),
            Some("saffron")
        );
        assert!(find("saffron", SUBJECT));
        assert!(!find("cobalt", SUBJECT));
        release_write.send(()).unwrap();
        open_write.await.unwrap().unwrap();
        assert_eq!(read(SUBJECT).await.unwrap().as_deref(), Some("cobalt"));

        let changed = vec![SUBJECT.to_string()];
        let (source_tx, batch) = super::read_index_source(&maintenance, move |conn| {
            let source_tx = query::current_snapshot_tx(conn).map_err(|error| error.to_string())?;
            Ok((
                source_tx,
                super::prepare_index_documents(conn, &fields, &changed)?,
            ))
        })
        .await
        .unwrap();
        let (index_entered, indexed) = oneshot::channel();
        let (release_publish, can_publish) = mpsc::channel();
        let writer = index.clone();
        let gate = tokio::task::spawn_blocking(move || {
            let mut writer = writer.lock().unwrap();
            let prepared = super::commit_index_documents(&mut writer, batch).unwrap();
            index_entered.send(()).unwrap();
            can_publish.recv_timeout(WAIT).unwrap();
            // Simulate an interrupted cycle after commit and reload, before publication.
            drop(prepared);
        });
        timeout(WAIT, indexed).await.unwrap().unwrap();
        assert!(maintenance.try_lock().unwrap().is_autocommit());
        assert!(find("saffron", SUBJECT));
        assert!(!find("cobalt", SUBJECT));
        let priority_label = label(SECOND, "emerald");
        timeout(
            WAIT,
            executor.write_with_priority(0, move |conn| {
                store::assert_triples(conn, &[priority_label], "test")
                    .map(|_| String::new())
                    .map_err(|error| error.to_string())
            }),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            timeout(WAIT, read(SECOND))
                .await
                .unwrap()
                .unwrap()
                .as_deref(),
            Some("emerald")
        );
        assert!(!find("emerald", SECOND));
        assert_eq!(
            std::fs::read_to_string(&watermark).unwrap(),
            first_tx.to_string()
        );
        release_publish.send(()).unwrap();
        gate.await.unwrap();
        assert!(find("saffron", SUBJECT));

        let document_subjects = vec![SUBJECT.to_string(), SECOND.to_string()];
        let (next_tx, batch) = super::read_index_source(&maintenance, move |conn| {
            let tx = query::current_snapshot_tx(conn).map_err(|error| error.to_string())?;
            Ok((
                tx,
                super::prepare_index_documents(conn, &fields, &document_subjects)?,
            ))
        })
        .await
        .unwrap();
        assert!(next_tx > source_tx);
        let next = super::commit_index_documents(&mut index.lock().unwrap(), batch).unwrap();
        super::publish_search_view(&published, next).unwrap();
        super::write_index_watermark_at(&watermark, next_tx).unwrap();
        assert!(!find("saffron", SUBJECT));
        assert!(find("cobalt", SUBJECT));
        assert!(find("emerald", SECOND));
        assert_eq!(
            std::fs::read_to_string(&watermark).unwrap(),
            next_tx.to_string()
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn committed_facts_are_indexed_while_access_counts_wait_for_the_writer() {
        use crate::eavto::{self, store, DbExecutor, Object, Triple};
        use tokio::sync::oneshot;
        use tokio::time::{sleep, timeout};

        const CHILD: &str = "FOUNDATION_INDEX_ACCESS_GATE_CHILD";
        if std::env::var_os(CHILD).is_none() {
            let output = std::process::Command::new(std::env::current_exe().unwrap())
                .args(["--exact", "search::tests::committed_facts_are_indexed_while_access_counts_wait_for_the_writer"])
                .env(CHILD, "1").output().unwrap();
            assert!(
                output.status.success(),
                "{}\n{}",
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr)
            );
            return;
        }

        const SUBJECT: &str = "test:new-indexed-fact";
        const WAIT: Duration = Duration::from_secs(10);
        let dir = tempfile::tempdir().unwrap();
        crate::paths::set_foundation_dir(dir.path().join("logs"));
        let path = dir.path().join("access-gate.sqlite");
        let conn = eavto::initialize_db(&path).unwrap();
        super::init(&dir.path().join("index"), &conn);
        assert!(super::is_initialized());
        let executor = DbExecutor::new(conn, path);
        let tx = executor
            .write(|conn| {
                store::assert_triples(
                    conn,
                    &[Triple::new(
                        SUBJECT,
                        "rdfs:label",
                        Object::Literal {
                            value: "chronalquartz".into(),
                            datatype: Some("xsd:string".into()),
                            language: None,
                        },
                    )],
                    "search-test",
                )
                .map(|tx| tx.to_string())
                .map_err(|error| error.to_string())
            })
            .await
            .unwrap()
            .parse()
            .unwrap();

        let (entered, writer_is_held) = oneshot::channel();
        let (release_write, can_commit) = mpsc::channel();
        let writer = executor.clone();
        let gated = tokio::spawn(async move {
            writer
                .write(move |conn| {
                    store::with_transaction(conn, |_| {
                        entered
                            .send(())
                            .map_err(|_| "dropped transaction gate".to_string())?;
                        can_commit
                            .recv_timeout(WAIT)
                            .map_err(|error| error.to_string())?;
                        Ok(String::new())
                    })
                })
                .await
        });
        timeout(WAIT, writer_is_held).await.unwrap().unwrap();

        super::track_access(SUBJECT);
        super::note_committed_tx(tx);
        super::start_reindex_worker(executor.clone());
        timeout(WAIT, async {
            while executor.queued_writes_for_test() == 0 {
                sleep(Duration::from_millis(5)).await;
            }
            while !super::search("chronalquartz", None, 10)
                .iter()
                .any(|iri| iri == SUBJECT)
            {
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("committed facts must be searchable while access counts are queued");
        assert_eq!(
            executor
                .read(|conn| Ok(super::get_access_count(conn, SUBJECT)))
                .await
                .unwrap(),
            0
        );
        release_write.send(()).unwrap();
        gated.await.unwrap().unwrap();
        timeout(WAIT, async {
            loop {
                let view = super::published_search().unwrap();
                let query = tantivy::query::TermQuery::new(
                    tantivy::Term::from_field_text(view.fields.f_iri, SUBJECT),
                    tantivy::schema::IndexRecordOption::Basic,
                );
                let matches = view
                    .searcher
                    .search(&query, &tantivy::collector::TopDocs::with_limit(1))
                    .unwrap();
                let recorded = matches.first().and_then(|(_, address)| {
                    use tantivy::schema::Value;
                    let doc = view
                        .searcher
                        .doc::<tantivy::TantivyDocument>(*address)
                        .ok()?;
                    doc.get_first(view.fields.f_boost)
                        .and_then(|field| field.as_u64())
                });
                if recorded == Some(1) {
                    break;
                }
                sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the index must eventually publish the persisted access count");
    }

    #[test]
    fn track_access_updates_counter_without_waiting_for_search_index_lock() {
        let index_guard = lock_search_index();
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

    #[test]
    fn discovery_pages_distinct_subjects_up_to_fixed_transaction() {
        use crate::eavto::{store, Object, Triple};

        let mut conn = crate::eavto::test_helpers::setup_test_db();
        let count = super::REINDEX_DISCOVERY_PAGE_SIZE + 3;
        let subjects: Vec<_> = (0..count).map(|i| format!("test:changed-{i:03}")).collect();
        let facts: Vec<_> = subjects
            .iter()
            .flat_map(|subject| {
                ["test:property-a", "test:property-b"].map(|predicate| {
                    Triple::new(subject, predicate, Object::Iri("test:value".into()))
                })
            })
            .collect();
        let upper = store::assert_triples(&mut conn, &facts, "search-test").unwrap();
        let first = super::changed_index_subjects(&conn, 0, upper, None).unwrap();
        assert_eq!(first, subjects[..count - 3]);
        let later = Triple::new(
            "test:later",
            "test:property-a",
            Object::Iri("test:value".into()),
        );
        store::assert_triples(&mut conn, &[later], "search-test").unwrap();
        let second =
            super::changed_index_subjects(&conn, 0, upper, first.last().map(String::as_str))
                .unwrap();
        assert_eq!(second, subjects[count - 3..]);
    }
}
