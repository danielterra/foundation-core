// ============================================================================
// EAVTO Executor Module
// ============================================================================
// Provides async execution for database operations to avoid blocking the caller
//
// Architecture:
// - Single writer thread with sequential queue for writes
// - Read pool of N pre-warmed persistent connections (N = clamp(2× logical cores,
//   min 8, max 16)) — avoids the WAL scan overhead on every call (SQLite must scan
//   the entire WAL to build a read snapshot when opening a new connection; with a
//   large WAL this dominates read latency)
// - Admission control: read() acquires a semaphore permit (capacity = N) BEFORE
//   spawn_blocking, so at most N reads are in flight at any time. Callers queue
//   instead of opening unbounded temporary connections, which would cause WAL
//   oversubscription and read-mark buildup
// - WAL checkpoints run on one coalescing maintenance worker with a separate
//   connection; they never occupy the prioritized writer queue or drain readers
// - WAL mode allows concurrent reads and writes at the SQLite file level
// - All operations are async to avoid blocking the caller's async runtime
// ============================================================================

use crate::eavto::store::WrittenTriple;
use rusqlite::Connection;
use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch, OwnedSemaphorePermit, Semaphore};

const WAL_PASSIVE_INTERVAL: u32 = 50;
const WAL_IDLE_CHECKPOINT_INTERVAL: std::time::Duration = std::time::Duration::from_secs(30);
const WAL_JOURNAL_SIZE_LIMIT_BYTES: i64 = 32 * 1024 * 1024;
const DEFAULT_WRITE_PRIORITY: u8 = 1;

#[cfg(test)]
thread_local! { static TEST_FAIL_WRITER_ROLLBACK: std::cell::Cell<bool> = const { std::cell::Cell::new(false) }; }

fn rollback_unsafe_writer(conn: &Connection) -> Result<(), String> {
    #[cfg(test)]
    if TEST_FAIL_WRITER_ROLLBACK.with(|flag| flag.replace(false)) {
        return Err("injected writer rollback failure".into());
    }
    conn.execute_batch("ROLLBACK").map_err(|e| e.to_string())?;
    if !conn.is_autocommit() {
        return Err("writer transaction remains open".into());
    }
    Ok(())
}

/// Warn when a read caller waits this long for a semaphore permit — indicates
/// sustained overload or a permit leak.
const PERMIT_WARN_SECS: u64 = 1;

fn compute_pool_size() -> usize {
    let cores = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4);
    (cores * 2).clamp(8, 16)
}

/// Executor for database operations.
/// Writes are sequential (single writer thread). Reads reuse a pool of
/// pre-warmed persistent connections; admission is controlled by a semaphore
/// so at most N reads are in flight concurrently.
pub struct DbExecutor {
    write_tx: mpsc::UnboundedSender<WriteTask>,
    db_path: PathBuf,
    /// Sends (subject_predicates, iri_objects, written_triples) written by each transaction so callers can emit events.
    notify_tx: Option<
        mpsc::UnboundedSender<(
            HashMap<String, Vec<String>>,
            Vec<String>,
            Vec<WrittenTriple>,
        )>,
    >,
    read_pool: Arc<Mutex<Vec<Connection>>>,
    /// Limits concurrent reads to pool capacity — callers wait here instead of
    /// opening unbounded temporary connections.
    read_semaphore: Arc<Semaphore>,
    /// Pre-warmed pool capacity (= semaphore permits = N).
    read_pool_cap: usize,
    /// Dedicated read connection for background reactors (e.g. query_worker).
    /// Held outside the shared pool and semaphore so reactor reads never compete
    /// with foreground reads for permits, preventing pool starvation on bulk writes.
    /// The Mutex is the single-at-a-time guard; the worker is sequential so there
    /// is no real contention — the lock just upholds the "one reader per connection"
    /// SQLite invariant.
    unmetered_conn: Arc<Mutex<Connection>>,
    pending_writes: Arc<std::sync::atomic::AtomicUsize>,
    next_write_sequence: Arc<std::sync::atomic::AtomicU64>,
    write_submission_lock: Arc<Mutex<()>>,
    pub(crate) relationship_worker_running: Arc<std::sync::atomic::AtomicBool>,
    wal_checkpoint_worker: Option<Arc<WalCheckpointWorker>>,
}

/// A write task to be executed sequentially
struct WriteTask {
    operation: Box<dyn FnOnce(&mut Connection) -> Result<String, String> + Send>,
    result_tx: oneshot::Sender<Result<String, String>>,
    enqueued_at: std::time::Instant,
    priority: u8,
    sequence: u64,
    source_file: &'static str,
    source_line: u32,
    queued_depth: usize,
    _wal_activity: Option<WalActivityGuard>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WalCheckpointRequest {
    WriteInterval(u32),
    BackgroundBoundary,
    Shutdown,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum WalCheckpointOrigin {
    WriteInterval(u32),
    Idle,
}

struct WalCheckpointWorker {
    requests: std::sync::mpsc::SyncSender<WalCheckpointRequest>,
    coalesced_requests: Arc<std::sync::atomic::AtomicU64>,
    pending_interval: Arc<AtomicU32>,
    activity: Arc<WalActivity>,
    boundary: Arc<Mutex<WalBoundary>>,
    boundary_wait: Duration,
    shutdown_sent: std::sync::atomic::AtomicBool,
    shutdown_send_lock: Mutex<()>,
    join_lock: Mutex<()>,
    join_handle: Mutex<Option<std::thread::JoinHandle<()>>>,
}

#[derive(Default)]
struct WalActivity {
    active: AtomicUsize,
    admissions: AtomicU64,
    stopping: AtomicBool,
    waiting_for_idle: AtomicBool,
    maintenance_thread: OnceLock<std::thread::Thread>,
}

impl WalActivity {
    fn enter(self: &Arc<Self>) -> WalActivityGuard {
        self.active.fetch_add(1, Ordering::SeqCst);
        self.admissions.fetch_add(1, Ordering::SeqCst);
        WalActivityGuard(self.clone())
    }

    fn is_quiet(&self, admissions: u64) -> bool {
        !self.stopping.load(Ordering::Acquire)
            && self.active.load(Ordering::SeqCst) == 0
            && self.admissions.load(Ordering::SeqCst) == admissions
    }

    fn wake_maintenance(&self) {
        if self.waiting_for_idle.swap(false, Ordering::SeqCst) {
            if let Some(thread) = self.maintenance_thread.get() {
                thread.unpark();
            }
        }
    }

    fn quiet_admissions(&self, deadline: Instant, quiet_interval: Duration) -> Option<u64> {
        self.maintenance_thread.get_or_init(std::thread::current);
        while self.active.load(Ordering::SeqCst) != 0 && !self.stopping.load(Ordering::Acquire) {
            let remaining = deadline.checked_duration_since(Instant::now())?;
            self.waiting_for_idle.store(true, Ordering::SeqCst);
            // Recheck after arming: the last operation may finish before the flag is visible.
            if self.active.load(Ordering::SeqCst) != 0 && !self.stopping.load(Ordering::Acquire) {
                std::thread::park_timeout(remaining);
            }
            self.waiting_for_idle.store(false, Ordering::SeqCst);
        }

        let admissions = self.admissions.load(Ordering::SeqCst);
        if !self.is_quiet(admissions) || Instant::now().checked_add(quiet_interval)? >= deadline {
            return None;
        }
        std::thread::sleep(quiet_interval);
        (Instant::now() < deadline && self.is_quiet(admissions)).then_some(admissions)
    }
}

struct WalActivityGuard(Arc<WalActivity>);

impl Drop for WalActivityGuard {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::SeqCst) == 1
            && self.0.waiting_for_idle.load(Ordering::SeqCst)
        {
            self.0.wake_maintenance();
        }
    }
}

#[derive(Clone, Copy)]
struct WalReclamation {
    pressure_bytes: u64,
    retry_cooldown: Duration,
    resample_cooldown: Duration,
    opportunity: Duration,
    quiet_interval: Duration,
}

const WAL_RECLAMATION: WalReclamation = WalReclamation {
    pressure_bytes: 512 * 1024 * 1024,
    retry_cooldown: Duration::from_secs(120),
    resample_cooldown: Duration::from_secs(2),
    opportunity: Duration::from_millis(250),
    quiet_interval: Duration::from_millis(5),
};

const WAL_SMALL_BACKLOG_PAGES: i32 = 32;
const WAL_BOUNDARY_HINT_MAX_AGE: Duration = Duration::from_secs(10);

#[derive(Default)]
struct WalReclamationAttempts {
    sampled: Option<Instant>,
    truncated: Option<Instant>,
}

#[derive(Clone)]
struct WalBoundaryRequest {
    deadline: Instant,
    completed: watch::Sender<bool>,
}

#[derive(Default)]
struct WalBoundary {
    eligible: Option<std::ops::Range<Instant>>,
    pending: Option<WalBoundaryRequest>,
}

impl WalBoundary {
    fn request(&mut self, opportunity: Duration) -> Option<(WalBoundaryRequest, bool)> {
        let now = Instant::now();
        if let Some(pending) = &self.pending {
            return (now < pending.deadline).then(|| (pending.clone(), false));
        }
        if !self
            .eligible
            .as_ref()
            .is_some_and(|window| window.contains(&now))
        {
            return None;
        }
        let mut request = WalBoundaryRequest {
            deadline: now + opportunity,
            completed: watch::channel(false).0,
        };
        // A hint that expires during the opportunity cannot extend its eligibility.
        if let Some(eligible) = &self.eligible {
            request.deadline = request.deadline.min(eligible.end);
        }
        self.pending = Some(request.clone());
        Some((request, true))
    }

    fn complete_pending(&mut self) {
        if let Some(request) = self.pending.take() {
            request.completed.send_replace(true);
        }
    }
}

type WalCheckpointHook = Arc<dyn Fn(WalCheckpointOrigin) + Send + Sync>;

static WAL_CHECKPOINT_WORKERS: OnceLock<Mutex<HashMap<PathBuf, Arc<WalCheckpointWorker>>>> =
    OnceLock::new();

fn normalized_database_path(path: &Path) -> Option<PathBuf> {
    if path == Path::new(":memory:") {
        return None;
    }

    path.canonicalize().ok().or_else(|| {
        if path.is_absolute() {
            Some(path.to_path_buf())
        } else {
            std::env::current_dir()
                .ok()
                .map(|current| current.join(path))
        }
    })
}

fn wal_checkpoint_worker_for_path(path: &Path) -> Option<Arc<WalCheckpointWorker>> {
    let normalized_path = normalized_database_path(path)?;
    let registry = WAL_CHECKPOINT_WORKERS.get_or_init(|| Mutex::new(HashMap::new()));
    let mut registry = registry.lock().unwrap_or_else(|error| error.into_inner());

    if let Some(worker) = registry.get(&normalized_path) {
        if !worker.is_stopping() {
            return Some(worker.clone());
        }
        // Shutdown is terminal for the app. Avoid starting a replacement until
        // the registered worker has actually joined and its entry is removed.
        return None;
    }

    let worker = WalCheckpointWorker::spawn(
        normalized_path.clone(),
        WAL_IDLE_CHECKPOINT_INTERVAL,
        Some(WAL_RECLAMATION),
        None,
    )?;
    registry.insert(normalized_path, worker.clone());
    Some(worker)
}

/// Stop all registered WAL maintenance workers and wait for their threads to exit.
/// Call this from the application's final shutdown lifecycle, never from a UI action.
/// Repeated and concurrent calls are safe; joins happen outside the global registry lock.
pub fn shutdown_wal_checkpoint_workers() {
    let workers = {
        let registry = WAL_CHECKPOINT_WORKERS.get_or_init(|| Mutex::new(HashMap::new()));
        let registry = registry.lock().unwrap_or_else(|error| error.into_inner());
        let workers = registry
            .iter()
            .map(|(path, worker)| (path.clone(), worker.clone()))
            .collect::<Vec<_>>();
        for (_, worker) in &workers {
            worker.mark_stopping();
        }
        workers
    };

    for (path, worker) in workers {
        worker.shutdown_and_join();
        remove_registered_worker(&path, &worker);
    }
}

#[cfg(test)]
fn shutdown_registered_worker(path: &Path) {
    let Some(normalized_path) = normalized_database_path(path) else {
        return;
    };
    let worker = {
        let Some(registry) = WAL_CHECKPOINT_WORKERS.get() else {
            return;
        };
        let registry = registry.lock().unwrap_or_else(|error| error.into_inner());
        let Some(worker) = registry.get(&normalized_path).cloned() else {
            return;
        };
        worker.mark_stopping();
        worker
    };
    worker.shutdown_and_join();
    remove_registered_worker(&normalized_path, &worker);
}

fn remove_registered_worker(path: &Path, worker: &Arc<WalCheckpointWorker>) {
    let Some(registry) = WAL_CHECKPOINT_WORKERS.get() else {
        return;
    };
    let mut registry = registry.lock().unwrap_or_else(|error| error.into_inner());
    if registry
        .get(path)
        .is_some_and(|registered| Arc::ptr_eq(registered, worker))
    {
        registry.remove(path);
    }
}

impl WalCheckpointWorker {
    fn spawn(
        path: PathBuf,
        idle_interval: std::time::Duration,
        reclamation: Option<WalReclamation>,
        before_checkpoint: Option<WalCheckpointHook>,
    ) -> Option<Arc<Self>> {
        let (request_tx, request_rx) = std::sync::mpsc::sync_channel(1);
        let coalesced_requests = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let coalesced_for_thread = coalesced_requests.clone();
        let pending_interval = Arc::new(AtomicU32::new(0));
        let interval_for_thread = pending_interval.clone();
        let activity = Arc::new(WalActivity::default());
        let activity_for_thread = activity.clone();
        let boundary = Arc::new(Mutex::new(WalBoundary::default()));
        let boundary_for_thread = boundary.clone();
        let worker = Arc::new(Self {
            requests: request_tx,
            coalesced_requests,
            pending_interval,
            activity,
            boundary,
            boundary_wait: reclamation.map_or(Duration::ZERO, |policy| policy.opportunity),
            shutdown_sent: std::sync::atomic::AtomicBool::new(false),
            shutdown_send_lock: Mutex::new(()),
            join_lock: Mutex::new(()),
            join_handle: Mutex::new(None),
        });

        let spawn_result = std::thread::Builder::new()
            .name("wal-passive-checkpoint".into())
            .spawn(move || {
                run_wal_checkpoint_worker(
                    path,
                    request_rx,
                    coalesced_for_thread,
                    interval_for_thread,
                    idle_interval,
                    before_checkpoint,
                    reclamation,
                    activity_for_thread,
                    boundary_for_thread,
                );
            });
        match spawn_result {
            Ok(join_handle) => {
                *worker
                    .join_handle
                    .lock()
                    .unwrap_or_else(|error| error.into_inner()) = Some(join_handle);
            }
            Err(error) => {
                crate::diagnostics::log_backend(
                    "error",
                    &format!("[WAL] Failed to start passive checkpoint worker: {error}"),
                );
                return None;
            }
        }
        Some(worker)
    }

    fn request(&self, request: WalCheckpointRequest) {
        if self.is_stopping() {
            return;
        }
        if let WalCheckpointRequest::WriteInterval(write_count) = request {
            self.pending_interval.store(write_count, Ordering::Release);
        }
        match self.requests.try_send(request) {
            Ok(()) => {}
            Err(std::sync::mpsc::TrySendError::Full(_)) => {
                self.coalesced_requests
                    .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            }
            Err(std::sync::mpsc::TrySendError::Disconnected(_)) => {
                crate::diagnostics::log_backend(
                    "warn",
                    "[WAL] Passive checkpoint request skipped: maintenance worker stopped",
                );
            }
        }
    }

    fn is_stopping(&self) -> bool {
        self.activity.stopping.load(Ordering::Acquire)
    }

    fn mark_stopping(&self) {
        self.activity.stopping.store(true, Ordering::Release);
        self.activity.wake_maintenance();
        self.boundary
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .complete_pending();
    }

    fn shutdown_and_join(&self) {
        self.mark_stopping();
        {
            let _send_guard = self
                .shutdown_send_lock
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if !self
                .shutdown_sent
                .swap(true, std::sync::atomic::Ordering::AcqRel)
                && self.requests.send(WalCheckpointRequest::Shutdown).is_err()
            {
                crate::diagnostics::log_backend(
                    "debug",
                    "[WAL] Maintenance worker channel already closed during shutdown",
                );
            }
        }
        let _join_guard = self
            .join_lock
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let join_handle = self
            .join_handle
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .take();
        if let Some(join_handle) = join_handle {
            if join_handle.join().is_err() {
                crate::diagnostics::log_backend(
                    "warn",
                    "[WAL] Passive checkpoint worker panicked while shutting down",
                );
            }
        }
    }

    #[cfg(test)]
    fn is_joined(&self) -> bool {
        self.join_handle
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .is_none()
    }

    #[cfg(test)]
    fn shutdown_local(&self) {
        self.shutdown_and_join();
    }
}

fn open_wal_checkpoint_connection(path: &Path) -> Result<Connection, String> {
    let connection = Connection::open(path).map_err(|error| error.to_string())?;
    // PASSIVE checkpoints never invoke the busy handler, but keep this connection's
    // timeout bounded in case a future maintenance pragma unexpectedly needs a lock.
    connection
        .busy_timeout(std::time::Duration::ZERO)
        .map_err(|error| error.to_string())?;
    connection
        .execute_batch("PRAGMA wal_autocheckpoint = 0;")
        .map_err(|error| error.to_string())?;
    let journal_size_limit = connection
        .query_row(
            &format!("PRAGMA journal_size_limit = {WAL_JOURNAL_SIZE_LIMIT_BYTES}"),
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(|error| error.to_string())?;
    if journal_size_limit != WAL_JOURNAL_SIZE_LIMIT_BYTES {
        return Err(format!(
            "journal_size_limit configured as {journal_size_limit}, expected {WAL_JOURNAL_SIZE_LIMIT_BYTES}"
        ));
    }
    Ok(connection)
}

#[derive(Clone, Copy, Debug)]
struct WalCheckpointPages {
    busy: bool,
    log: i32,
    checkpointed: i32,
}

impl WalCheckpointPages {
    fn drained(&self) -> bool {
        self.backlog() == Some(0)
    }

    fn backlog(&self) -> Option<i32> {
        (!self.busy && self.checkpointed >= 0 && self.log >= self.checkpointed)
            .then(|| self.log - self.checkpointed)
    }
}

fn read_checkpoint_pages(conn: &Connection, pragma: &str) -> rusqlite::Result<WalCheckpointPages> {
    conn.query_row(pragma, [], |row| {
        Ok(WalCheckpointPages {
            busy: row.get::<_, i32>(0)? != 0,
            log: row.get(1)?,
            checkpointed: row.get(2)?,
        })
    })
}

fn wal_bytes(wal_path: &Path) -> std::io::Result<u64> {
    match std::fs::metadata(wal_path) {
        Ok(metadata) => Ok(metadata.len()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(0),
        Err(error) => Err(error),
    }
}

fn consider_wal_reclamation(
    conn: &Connection,
    wal_path: &Path,
    passive: &WalCheckpointPages,
    activity: &WalActivity,
    policy: WalReclamation,
    attempts: &mut WalReclamationAttempts,
    deadline: Instant,
) {
    if Instant::now() >= deadline {
        return;
    }
    let Ok(before) = wal_bytes(wal_path) else {
        return;
    };
    if before < policy.pressure_bytes
        || attempts
            .truncated
            .is_some_and(|attempt| attempt.elapsed() < policy.retry_cooldown)
        || attempts
            .sampled
            .is_some_and(|attempt| attempt.elapsed() < policy.resample_cooldown)
    {
        return;
    }

    let defer = |reason: &str| {
        crate::diagnostics::log_backend(
            "debug",
            &format!("[WAL] TRUNCATE deferred reason={reason} wal_bytes={before}"),
        );
    };
    if !passive
        .backlog()
        .is_some_and(|pages| pages <= WAL_SMALL_BACKLOG_PAGES)
    {
        defer("passive_backlog");
        return;
    }

    let window_start = Instant::now();
    attempts.sampled = Some(window_start);
    // Observe a natural gap on this dedicated thread. New operations are always admitted.
    let Some(admissions) = activity.quiet_admissions(deadline, policy.quiet_interval) else {
        defer("no_quiet_window");
        return;
    };
    let eligible = || Instant::now() < deadline && activity.is_quiet(admissions);
    let tail = match read_checkpoint_pages(conn, "PRAGMA main.wal_checkpoint(NOOP)") {
        Ok(probe) => probe.backlog(),
        _ => None,
    };
    let Some(tail) = tail.filter(|pages| *pages <= WAL_SMALL_BACKLOG_PAGES) else {
        defer("probe_busy_or_backlog_changed");
        return;
    };
    if !eligible() {
        defer("eligibility_changed");
        return;
    }

    if tail > 0 {
        let started_at = Instant::now();
        let tail_drain = read_checkpoint_pages(conn, "PRAGMA main.wal_checkpoint(PASSIVE)");
        crate::diagnostics::log_backend(
            if started_at.elapsed() >= policy.opportunity || tail_drain.is_err() {
                "warn"
            } else {
                "debug"
            },
            &format!(
                "[WAL] Tail PASSIVE duration_ms={} pending_pages={tail} result={tail_drain:?}",
                started_at.elapsed().as_millis()
            ),
        );
        if !eligible() || !tail_drain.is_ok_and(|pages| pages.drained()) {
            defer("tail_not_drained_or_window_closed");
            return;
        }
    }

    let verification = read_checkpoint_pages(conn, "PRAGMA main.wal_checkpoint(NOOP)");
    let Ok(verification) = verification else {
        defer("final_probe_unavailable");
        return;
    };
    if !verification.drained() {
        defer("final_probe_busy_or_backlog_changed");
        return;
    }
    if !wal_bytes(wal_path).is_ok_and(|bytes| bytes >= policy.pressure_bytes) || !eligible() {
        defer("eligibility_changed");
        return;
    }

    // New arrivals and external connections remain admissible. SQLite arbitrates
    // contention with a zero busy timeout; the file operation itself may take time.
    let start = Instant::now();
    attempts.truncated = Some(start);
    let result = read_checkpoint_pages(conn, "PRAGMA main.wal_checkpoint(TRUNCATE)");
    let after = wal_bytes(wal_path);
    crate::diagnostics::log_backend(
        if start.elapsed() >= Duration::from_secs(1) || result.is_err() || after.is_err() {
            "warn"
        } else {
            "info"
        },
        &format!(
            "[WAL] TRUNCATE duration_ms={} window_wait_ms={} drained_pages={} wal_bytes_before={before} wal_bytes_after={} result={result:?}",
            start.elapsed().as_millis(),
            (start - window_start).as_millis(),
            verification.checkpointed,
            after.map_or_else(|error| format!("unavailable({error})"), |bytes| bytes.to_string()),
        ),
    );
}

fn run_wal_checkpoint_worker(
    path: PathBuf,
    request_rx: std::sync::mpsc::Receiver<WalCheckpointRequest>,
    coalesced_requests: Arc<std::sync::atomic::AtomicU64>,
    pending_interval: Arc<AtomicU32>,
    idle_interval: std::time::Duration,
    before_checkpoint: Option<WalCheckpointHook>,
    reclamation: Option<WalReclamation>,
    activity: Arc<WalActivity>,
    boundary: Arc<Mutex<WalBoundary>>,
) {
    let mut wal_path = path.as_os_str().to_os_string();
    wal_path.push("-wal");
    let wal_path = PathBuf::from(wal_path);
    let mut connection = None;
    let mut attempts = WalReclamationAttempts::default();
    let mut last_passive = None;
    loop {
        let idle = match request_rx.recv_timeout(idle_interval) {
            Ok(
                WalCheckpointRequest::WriteInterval(_) | WalCheckpointRequest::BackgroundBoundary,
            ) => false,
            Ok(WalCheckpointRequest::Shutdown) => break,
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => true,
            Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
        };
        let origin = match pending_interval.swap(0, Ordering::AcqRel) {
            0 => idle.then_some(WalCheckpointOrigin::Idle),
            count => Some(WalCheckpointOrigin::WriteInterval(count)),
        };

        if connection.is_none() {
            match open_wal_checkpoint_connection(&path) {
                Ok(opened) => {
                    crate::diagnostics::log_backend(
                        "info",
                        "[WAL] Dedicated passive checkpoint connection ready; journal_size_limit=33554432",
                    );
                    connection = Some(opened);
                }
                Err(error) => {
                    crate::diagnostics::log_backend(
                        "warn",
                        &format!("[WAL] Could not open passive checkpoint connection: {error}"),
                    );
                    boundary
                        .lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .complete_pending();
                    continue;
                }
            }
        }
        let conn = connection
            .as_ref()
            .expect("checkpoint connection was opened");
        let pending = boundary
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .pending
            .clone();
        if let Some(request) = pending {
            if let (Some(policy), Some((_, pages))) = (reclamation, last_passive) {
                let previous_truncate = attempts.truncated;
                consider_wal_reclamation(
                    conn,
                    &wal_path,
                    &pages,
                    &activity,
                    policy,
                    &mut attempts,
                    request.deadline,
                );
                attempts.sampled = Some(Instant::now());
                crate::diagnostics::log_backend(
                    "debug",
                    &format!(
                        "[WAL] Background boundary finished truncate_attempted={}",
                        attempts.truncated != previous_truncate
                    ),
                );
            }
            if let Some(policy) = reclamation {
                publish_wal_boundary_hint(
                    &boundary,
                    &wal_path,
                    last_passive,
                    &attempts,
                    policy,
                    true,
                );
            }
        }
        let Some(origin) = origin else { continue };

        if let Some(hook) = &before_checkpoint {
            hook(origin);
        }

        let started_at = std::time::Instant::now();
        let result = read_checkpoint_pages(conn, "PRAGMA main.wal_checkpoint(PASSIVE)");
        let duration = started_at.elapsed();
        last_passive = result.as_ref().ok().map(|pages| (Instant::now(), *pages));
        let coalesced = coalesced_requests.swap(0, std::sync::atomic::Ordering::Relaxed);
        match result {
            Ok(pages) => {
                let result = if pages.drained() {
                    "complete"
                } else {
                    "partial"
                };
                crate::diagnostics::log_backend(
                    if duration >= std::time::Duration::from_secs(1) {
                        "warn"
                    } else {
                        "debug"
                    },
                    &format!(
                        "[WAL] PASSIVE checkpoint origin={origin:?} duration_ms={} log_pages={} checkpointed_pages={} coalesced_requests={} result={result}",
                        duration.as_millis(),
                        pages.log,
                        pages.checkpointed,
                        coalesced
                    ),
                );
                if let Some(policy) = reclamation {
                    consider_wal_reclamation(
                        conn,
                        &wal_path,
                        &pages,
                        &activity,
                        policy,
                        &mut attempts,
                        Instant::now() + policy.opportunity,
                    );
                }
            }
            Err(error) => crate::diagnostics::log_backend(
                "warn",
                &format!(
                    "[WAL] PASSIVE checkpoint origin={origin:?} duration_ms={} coalesced_requests={} result=error error={error}",
                    duration.as_millis(),
                    coalesced
                ),
            ),
        }
        if let Some(policy) = reclamation {
            publish_wal_boundary_hint(&boundary, &wal_path, last_passive, &attempts, policy, false);
        }
    }
}

fn publish_wal_boundary_hint(
    boundary: &Mutex<WalBoundary>,
    wal_path: &Path,
    passive: Option<(Instant, WalCheckpointPages)>,
    attempts: &WalReclamationAttempts,
    policy: WalReclamation,
    complete_pending: bool,
) {
    let eligibility = passive
        .filter(|(_, pages)| {
            pages
                .backlog()
                .is_some_and(|pages| pages <= WAL_SMALL_BACKLOG_PAGES)
        })
        .filter(|_| wal_bytes(wal_path).is_ok_and(|bytes| bytes >= policy.pressure_bytes))
        .map(|(checked_at, _)| {
            let after_sample = attempts
                .sampled
                .map_or(checked_at, |sampled| sampled + policy.resample_cooldown);
            let after_truncate = attempts
                .truncated
                .map_or(checked_at, |truncated| truncated + policy.retry_cooldown);
            checked_at.max(after_sample).max(after_truncate)..checked_at + WAL_BOUNDARY_HINT_MAX_AGE
        });
    let mut boundary = boundary.lock().unwrap_or_else(|error| error.into_inner());
    boundary.eligible = eligibility;
    if complete_pending {
        boundary.complete_pending();
    }
}

fn checkpoint_trigger(write_count: u32) -> Option<WalCheckpointRequest> {
    if write_count > 0 && write_count % WAL_PASSIVE_INTERVAL == 0 {
        Some(WalCheckpointRequest::WriteInterval(write_count))
    } else {
        None
    }
}

fn write_log_message(
    source_file: &str,
    source_line: u32,
    priority: u8,
    queued_depth: usize,
    queue_wait: std::time::Duration,
    operation_duration: std::time::Duration,
    result: &Result<String, String>,
) -> String {
    let status = match result {
        Ok(_) => "result=ok".to_string(),
        Err(error) => format!(
            "result=error error={error:?}"
        ),
    };
    format!(
        "[DB_EXECUTOR] write operation={source_file}:{source_line} priority={priority} queued_depth={queued_depth} queue_wait_ms={} write_ms={} result={} {status}",
        queue_wait.as_millis(),
        operation_duration.as_millis(),
        if result.is_ok() { "ok" } else { "error" }
    )
}

fn open_pool_connection(db_path: &PathBuf) -> Option<Connection> {
    let conn = Connection::open(db_path).ok()?;
    conn.busy_timeout(std::time::Duration::from_secs(30)).ok()?;
    Some(conn)
}

impl DbExecutor {
    #[cfg(test)]
    pub(crate) fn queued_writes_for_test(&self) -> usize {
        self.pending_writes
            .load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn open_maintenance_reader(&self) -> rusqlite::Result<Connection> {
        let conn = Connection::open_with_flags(
            &self.db_path,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )?;
        conn.busy_timeout(std::time::Duration::from_secs(30))?;
        Ok(conn)
    }

    /// Offer WAL maintenance the gap between safely deferrable background units.
    /// Call before starting work, never while holding a transaction or other lock.
    /// The hint is advisory and shares an absolute deadline with other callers.
    pub async fn yield_to_wal_maintenance(&self) {
        let Some(worker) = self.wal_checkpoint_worker.as_ref() else {
            return;
        };
        if worker.is_stopping() {
            return;
        }
        let request = {
            let mut boundary = worker
                .boundary
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if worker.is_stopping() {
                return;
            }
            boundary.request(worker.boundary_wait)
        };
        let Some((request, first)) = request else {
            return;
        };
        let mut completed = request.completed.subscribe();
        if first {
            worker.request(WalCheckpointRequest::BackgroundBoundary);
        }
        let deadline = tokio::time::Instant::from_std(request.deadline);
        let _ = tokio::time::timeout_at(deadline, completed.wait_for(|completed| *completed)).await;
    }

    /// Create a new executor. The given `conn` becomes the dedicated write connection.
    /// `db_path` is used by the read pool to open persistent connections at startup.
    pub fn new(conn: Connection, db_path: PathBuf) -> Self {
        Self::new_with_notify(conn, db_path, None)
    }

    /// Like `new`, but also sends (subject_predicates, iri_objects, written_triples) to `notify_tx` after each write.
    /// The receiver emits `entity-updated` for subjects, `entity-referenced` for iri_objects, and
    /// matches creation-queries using written_triples.
    pub fn new_with_notify(
        conn: Connection,
        db_path: PathBuf,
        notify_tx: Option<
            mpsc::UnboundedSender<(
                HashMap<String, Vec<String>>,
                Vec<String>,
                Vec<WrittenTriple>,
            )>,
        >,
    ) -> Self {
        let wal_checkpoint_worker = wal_checkpoint_worker_for_path(&db_path);
        Self::new_with_notify_and_checkpoint_worker(conn, db_path, notify_tx, wal_checkpoint_worker)
    }

    fn new_with_notify_and_checkpoint_worker(
        conn: Connection,
        db_path: PathBuf,
        notify_tx: Option<
            mpsc::UnboundedSender<(
                HashMap<String, Vec<String>>,
                Vec<String>,
                Vec<WrittenTriple>,
            )>,
        >,
        wal_checkpoint_worker: Option<Arc<WalCheckpointWorker>>,
    ) -> Self {
        let (write_tx, mut write_rx) = mpsc::unbounded_channel::<WriteTask>();
        let notify_tx_thread = notify_tx.clone();
        let pending_writes = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let pending_writes_thread = pending_writes.clone();
        let next_write_sequence = Arc::new(std::sync::atomic::AtomicU64::new(0));
        let write_submission_lock = Arc::new(Mutex::new(()));
        let write_queue_selection_lock = write_submission_lock.clone();

        let pool_cap = compute_pool_size();
        let read_semaphore = Arc::new(Semaphore::new(pool_cap));

        // Pre-warm the pool with N persistent connections so the first burst of
        // reads does not pay the WAL-scan cost of opening fresh connections.
        let read_pool = Arc::new(Mutex::new(Vec::<Connection>::with_capacity(pool_cap)));
        {
            let mut guard = read_pool.lock().unwrap_or_else(|e| e.into_inner());
            let mut opened = 0usize;
            for _ in 0..pool_cap {
                match open_pool_connection(&db_path) {
                    Some(c) => {
                        guard.push(c);
                        opened += 1;
                    }
                    None => {
                        crate::diagnostics::log_backend(
                            "warn",
                            "[DB] Pre-warm: failed to open a connection, continuing with fewer",
                        );
                    }
                }
            }
            crate::diagnostics::log_backend(
                "info",
                &format!("[DB] Read pool ready: cap={} warmed={}", pool_cap, opened),
            );
        }

        // Open a dedicated read connection for background reactors (query_worker).
        // Kept outside the shared pool and semaphore so reactor reads never starve
        // foreground callers. PRAGMA query_only prevents accidental writes through
        // this connection; busy_timeout is already set by open_pool_connection.
        let unmetered_conn: Arc<Mutex<Connection>> = {
            let conn = open_pool_connection(&db_path)
                .expect("[DB] Failed to open dedicated unmetered read connection — cannot start");
            let _ = conn.execute_batch("PRAGMA query_only = ON;");
            Arc::new(Mutex::new(conn))
        };

        let checkpoint_worker_for_writer = wal_checkpoint_worker.clone();

        std::thread::spawn(move || {
            let mut write_conn = conn;
            // Disable SQLite's built-in auto-checkpoint (default: 1000 pages).
            // WAL maintenance is signalled to a separate worker below; no checkpoint
            // work is performed inline between application write tasks.
            let _ = write_conn.execute_batch("PRAGMA wal_autocheckpoint = 0;");
            let mut write_count: u32 = 0;
            let mut unsafe_writer = false;
            let mut pending_tasks = BTreeMap::<(u8, u64), WriteTask>::new();
            loop {
                if pending_tasks.is_empty() {
                    match write_rx.blocking_recv() {
                        Some(task) => insert_pending_write(&mut pending_tasks, task),
                        None => break,
                    }
                }

                // Admission and selection share a short mutex, so writes cannot
                // slip into the channel between draining admitted work and picking
                // the next task. The running write is never preempted.
                let task = {
                    let _selection_guard = write_queue_selection_lock
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    while let Ok(task) = write_rx.try_recv() {
                        insert_pending_write(&mut pending_tasks, task);
                    }
                    take_next_write(&mut pending_tasks)
                        .expect("pending write queue must contain a task")
                };
                pending_writes_thread.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                let queue_wait = task.enqueued_at.elapsed();
                let operation_started_at = std::time::Instant::now();
                let mut result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                    (task.operation)(&mut write_conn)
                }))
                .unwrap_or_else(|e| {
                    let msg = e
                        .downcast_ref::<&str>()
                        .copied()
                        .or_else(|| e.downcast_ref::<String>().map(|s| s.as_str()))
                        .unwrap_or("unknown panic");
                    Err(format!("write operation panicked: {}", msg))
                });
                if !write_conn.is_autocommit() {
                    let rollback = rollback_unsafe_writer(&write_conn);
                    crate::eavto::store::drain_written_subject_predicates();
                    crate::eavto::store::drain_written_iri_objects();
                    crate::eavto::store::drain_written_triples();
                    result = Err(match rollback {
                        Ok(()) => "write left a transaction open; transaction rolled back".into(),
                        Err(error) => {
                            unsafe_writer = true;
                            format!("unsafe writer: rollback failed: {error}")
                        }
                    });
                }
                let operation_duration = operation_started_at.elapsed();
                crate::diagnostics::log_backend(
                    if result.is_err() {
                        "error"
                    } else if queue_wait >= Duration::from_secs(1)
                        || operation_duration >= Duration::from_secs(1)
                    {
                        "warn"
                    } else {
                        "debug"
                    },
                    &write_log_message(
                        task.source_file,
                        task.source_line,
                        task.priority,
                        task.queued_depth,
                        queue_wait,
                        operation_duration,
                        &result,
                    ),
                );
                if let Some(ref tx) = notify_tx_thread {
                    let subject_predicates =
                        crate::eavto::store::drain_written_subject_predicates();
                    let iri_objects = crate::eavto::store::drain_written_iri_objects();
                    let written_triples = crate::eavto::store::drain_written_triples();
                    if !subject_predicates.is_empty()
                        || !iri_objects.is_empty()
                        || !written_triples.is_empty()
                    {
                        let _ = tx.send((subject_predicates, iri_objects, written_triples));
                    }
                }
                let _ = task.result_tx.send(result);

                if unsafe_writer {
                    let _selection_guard = write_queue_selection_lock
                        .lock()
                        .unwrap_or_else(|error| error.into_inner());
                    write_rx.close();
                    for (_, pending) in std::mem::take(&mut pending_tasks) {
                        pending_writes_thread.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                        let _ = pending
                            .result_tx
                            .send(Err("writer disabled after rollback failure".into()));
                    }
                    while let Ok(pending) = write_rx.try_recv() {
                        pending_writes_thread.fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                        let _ = pending
                            .result_tx
                            .send(Err("writer disabled after rollback failure".into()));
                    }
                    break;
                }

                write_count += 1;
                if let (Some(request), Some(worker)) = (
                    checkpoint_trigger(write_count),
                    checkpoint_worker_for_writer.as_ref(),
                ) {
                    worker.request(request);
                }
            }
            // Runs once as the app exits: asks SQLite to update sqlite_stat1 only
            // for tables/indexes that accumulated enough new data to be worth it.
            // Cheap (sub-millisecond when nothing changed significantly) and keeps
            // query-planner estimates fresh across sessions without a full ANALYZE.
            if !unsafe_writer {
                let _ = write_conn.execute_batch("PRAGMA optimize;");
            }
        });

        Self {
            write_tx,
            db_path,
            notify_tx,
            read_pool,
            read_semaphore,
            read_pool_cap: pool_cap,
            unmetered_conn,
            pending_writes,
            next_write_sequence,
            write_submission_lock,
            relationship_worker_running: Arc::default(),
            wal_checkpoint_worker,
        }
    }

    /// Create an executor backed by an in-memory database (for CI/test use only).
    /// Each read connection is an independent empty in-memory DB — only the write
    /// connection holds state, so reads return empty results. This matches the
    /// previous behaviour and is intentional for isolation in unit tests.
    pub fn new_in_memory(conn: Connection) -> Self {
        Self::new(conn, PathBuf::from(":memory:"))
    }

    /// Execute a read operation using a pooled connection.
    ///
    /// Acquires a semaphore permit before spawning the blocking task so at most
    /// N reads are in flight concurrently. If the pool is empty (e.g. right after
    /// a checkpoint drain) a new connection is opened — the semaphore ensures this
    /// is bounded.
    #[track_caller]
    pub fn read<F, R>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<R, String>> + Send + 'static
    where
        F: FnOnce(&Connection) -> Result<R, String> + Send + 'static,
        R: Send + 'static,
    {
        let source = std::panic::Location::caller();
        let source_file = source.file();
        let source_line = source.line();
        let path = self.db_path.clone();
        let pool = self.read_pool.clone();
        let cap = self.read_pool_cap;
        let semaphore = self.read_semaphore.clone();
        let checkpoint_worker = self.wal_checkpoint_worker.clone();

        async move {
            let wal_activity = checkpoint_worker
                .as_ref()
                .map(|worker| worker.activity.enter());
            // Acquire permit before spawn_blocking. This is the admission gate: if all
            // N connections are in use, the caller suspends here rather than opening an
            // extra connection that would inflate WAL read-marks and cause oversubscription.
            let t0 = std::time::Instant::now();
            let permit: OwnedSemaphorePermit =
                semaphore.acquire_owned().await.map_err(|e| e.to_string())?;
            let wait = t0.elapsed();

            let spawn_submitted_at = std::time::Instant::now();
            tokio::task::spawn_blocking(move || {
            let _wal_activity = wal_activity;
            let spawn_wait = spawn_submitted_at.elapsed();
            // Permit lives inside spawn_blocking so it is released only after the
            // connection is back in the pool, keeping the invariant: permit held ↔
            // connection in use.
            let _permit = permit;

            let conn = match pool.lock().map(|mut g| g.pop()).unwrap_or(None) {
                Some(c) => c,
                None => {
                    // Pool was drained by a checkpoint. Open a fresh connection — bounded
                    // by the semaphore, so this cannot cause unbounded oversubscription.
                    let c = Connection::open(&path).map_err(|e| e.to_string())?;
                    c.busy_timeout(std::time::Duration::from_secs(30))
                        .map_err(|e| e.to_string())?;
                    c
                }
            };

            let initial_query_only: bool = conn.query_row("PRAGMA query_only", [], |row| row.get(0)).map_err(|e| e.to_string())?;

            let operation_started_at = std::time::Instant::now();
            let result = operation(&conn);
            let operation_duration = operation_started_at.elapsed();

            // Release WAL read mark before returning to pool so idle connections
            // do not block TRUNCATE checkpoints and grow the WAL.
            let query_only_after: bool = conn.query_row("PRAGMA query_only", [], |row| row.get(0)).map_err(|e| e.to_string())?;
            if !conn.is_autocommit() || query_only_after != initial_query_only {
                return Err("read connection left in an unsafe state; discarded".to_string());
            }
            conn.execute_batch("BEGIN DEFERRED; COMMIT;").map_err(|e| format!("read connection cleanup failed; discarded: {e}"))?;
            if let Ok(mut guard) = pool.lock() {
                if guard.len() < cap {
                    guard.push(conn);
                }
                // Silently drop if pool is at capacity (can happen transiently after
                // a checkpoint re-opens connections beyond the original warmed set).
            }

            if wait.as_secs() >= PERMIT_WARN_SECS
                || spawn_wait.as_secs() >= PERMIT_WARN_SECS
                || operation_duration.as_secs() >= PERMIT_WARN_SECS
            {
                crate::diagnostics::log_backend(
                    "warn",
                    &format!(
                        "[DB_EXECUTOR] slow read semaphore_wait_ms={} spawn_wait_ms={} operation_ms={} source={}:{}",
                        wait.as_millis(),
                        spawn_wait.as_millis(),
                        operation_duration.as_millis(),
                        source_file,
                        source_line
                    ),
                );
            }

            result
        })
        .await
        .map_err(|e| e.to_string())?
        }
    }

    /// Execute a read operation using the dedicated unmetered connection.
    ///
    /// Unlike `read()`, this method does NOT acquire a semaphore permit and does NOT
    /// use the shared pool. It is intended for background reactors (e.g. query_worker)
    /// that must not compete with foreground reads for pool permits. The Mutex ensures
    /// only one unmetered read runs at a time, matching the sequential nature of the
    /// query_worker loop.
    ///
    /// WAL read-mark release (BEGIN DEFERRED; COMMIT;) is performed after each operation
    /// to prevent the persistent connection from pinning a WAL snapshot and blocking
    /// TRUNCATE checkpoints.
    #[track_caller]
    pub fn read_unmetered<F, R>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<R, String>> + Send + 'static
    where
        F: FnOnce(&Connection) -> Result<R, String> + Send + 'static,
        R: Send + 'static,
    {
        let source = std::panic::Location::caller();
        let source_file = source.file();
        let source_line = source.line();
        let conn_arc = self.unmetered_conn.clone();
        let checkpoint_worker = self.wal_checkpoint_worker.clone();

        async move {
            let wal_activity = checkpoint_worker
                .as_ref()
                .map(|worker| worker.activity.enter());
            tokio::task::spawn_blocking(move || {
            let _wal_activity = wal_activity;
            let lock_wait_started_at = std::time::Instant::now();
            let guard = conn_arc.lock().map_err(|e| e.to_string())?;
            let lock_wait = lock_wait_started_at.elapsed();
            let operation_started_at = std::time::Instant::now();
            let result = operation(&*guard);
            let operation_duration = operation_started_at.elapsed();
            let _ = guard.execute_batch("BEGIN DEFERRED; COMMIT;");
            if lock_wait.as_secs() >= PERMIT_WARN_SECS
                || operation_duration.as_secs() >= PERMIT_WARN_SECS
            {
                crate::diagnostics::log_backend(
                    "warn",
                    &format!(
                        "[DB_EXECUTOR] slow unmetered read lock_wait_ms={} operation_ms={} source={}:{}",
                        lock_wait.as_millis(),
                        operation_duration.as_millis(),
                        source_file,
                        source_line
                    ),
                );
            }
            result
        })
        .await
        .map_err(|e| e.to_string())?
        }
    }

    /// Execute a write operation (sequential, queued).
    #[track_caller]
    pub fn write<F>(&self, operation: F) -> impl Future<Output = Result<String, String>> + Send + '_
    where
        F: FnOnce(&mut Connection) -> Result<String, String> + Send + 'static,
    {
        self.write_with_priority(DEFAULT_WRITE_PRIORITY, operation)
    }

    /// Execute a write with an explicit queue priority. Lower numeric values run
    /// before higher values among operations that have not started. Equal
    /// priorities preserve submission order; an operation already in progress is
    /// never interrupted. Existing callers should keep using `write()` (priority 1).
    #[track_caller]
    pub fn write_with_priority<F>(
        &self,
        priority: u8,
        operation: F,
    ) -> impl Future<Output = Result<String, String>> + Send + '_
    where
        F: FnOnce(&mut Connection) -> Result<String, String> + Send + 'static,
    {
        let source = std::panic::Location::caller();
        let source_file = source.file();
        let source_line = source.line();
        async move {
            let (result_tx, result_rx) = oneshot::channel();
            let _submission_guard = self
                .write_submission_lock
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let sequence = self
                .next_write_sequence
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
            let queued_depth = self
                .pending_writes
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel)
                + 1;
            let task = WriteTask {
                operation: Box::new(operation),
                result_tx,
                enqueued_at: std::time::Instant::now(),
                priority,
                sequence,
                source_file,
                source_line,
                queued_depth,
                _wal_activity: self
                    .wal_checkpoint_worker
                    .as_ref()
                    .map(|worker| worker.activity.enter()),
            };

            if let Err(error) = self.write_tx.send(task) {
                self.pending_writes
                    .fetch_sub(1, std::sync::atomic::Ordering::AcqRel);
                return Err(error.to_string());
            }
            drop(_submission_guard);
            result_rx.await.map_err(|e| e.to_string())?
        }
    }

    /// Returns the largest committed triple transaction without exposing the
    /// SQLite connection to the caller.
    pub async fn current_snapshot_tx(&self) -> Result<i64, String> {
        self.read(|conn| {
            conn.query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
                row.get(0)
            })
            .map_err(|e| e.to_string())
        })
        .await
    }
}

// Make DbExecutor cloneable so it can be shared across commands
impl Clone for DbExecutor {
    fn clone(&self) -> Self {
        Self {
            write_tx: self.write_tx.clone(),
            db_path: self.db_path.clone(),
            notify_tx: self.notify_tx.clone(),
            read_pool: self.read_pool.clone(),
            read_semaphore: self.read_semaphore.clone(),
            read_pool_cap: self.read_pool_cap,
            unmetered_conn: self.unmetered_conn.clone(),
            pending_writes: self.pending_writes.clone(),
            next_write_sequence: self.next_write_sequence.clone(),
            write_submission_lock: self.write_submission_lock.clone(),
            relationship_worker_running: self.relationship_worker_running.clone(),
            wal_checkpoint_worker: self.wal_checkpoint_worker.clone(),
        }
    }
}

fn insert_pending_write(pending: &mut BTreeMap<(u8, u64), WriteTask>, task: WriteTask) {
    pending.insert((task.priority, task.sequence), task);
}

fn take_next_write(pending: &mut BTreeMap<(u8, u64), WriteTask>) -> Option<WriteTask> {
    pending.pop_first().map(|(_, task)| task)
}

#[cfg(test)]
mod priority_queue_tests {
    use rusqlite::types::Type::Null;

use super::*;

    fn task(priority: u8, sequence: u64) -> WriteTask {
        let (result_tx, _result_rx) = oneshot::channel();
        WriteTask {
            operation: Box::new(|_| Ok(String::new())),
            result_tx,
            enqueued_at: std::time::Instant::now(),
            priority,
            sequence,
            source_file: "test",
            source_line: 0,
            queued_depth: 0,
            _wal_activity: None,
        }
    }

    #[test]
    fn pending_work_is_globally_ordered_by_priority_then_fifo() {
        let mut pending = BTreeMap::new();
        for task in [task(2, 0), task(1, 1), task(0, 2), task(1, 3)] {
            insert_pending_write(&mut pending, task);
        }
        let priorities_and_sequences = std::iter::from_fn(|| {
            take_next_write(&mut pending).map(|task| (task.priority, task.sequence))
        })
        .collect::<Vec<_>>();

        assert_eq!(
            priorities_and_sequences,
            vec![(0, 2), (1, 1), (1, 3), (2, 0)]
        );
    }

    #[test]
    fn queue_selection_never_changes_a_write_already_taken_for_execution() {
        let in_flight = task(2, 0);
        let mut pending = BTreeMap::new();
        insert_pending_write(&mut pending, task(1, 1));
        insert_pending_write(&mut pending, task(0, 2));
        let first_pending = take_next_write(&mut pending).unwrap();

        assert_eq!(in_flight.priority, 2);
        assert_eq!(first_pending.priority, 0);
        assert_eq!(pending.len(), 1);
        assert_eq!(take_next_write(&mut pending).unwrap().priority, 1);
    }

    #[test]
    fn equal_priority_is_fifo_even_when_targets_are_not_known_to_the_executor() {
        let mut pending = BTreeMap::new();
        for task in [task(1, 12), task(1, 10), task(1, 11)] {
            insert_pending_write(&mut pending, task);
        }
        let sequence =
            std::iter::from_fn(|| take_next_write(&mut pending).map(|task| task.sequence))
                .collect::<Vec<_>>();

        assert_eq!(sequence, vec![10, 11, 12]);
    }

    #[test]
    fn legacy_write_default_priority_remains_one() {
        assert_eq!(DEFAULT_WRITE_PRIORITY, 1);
    }

    #[test]
    fn interval_checkpoint_requests_are_single_and_coalescible() {
        assert_eq!(checkpoint_trigger(0), None);
        assert_eq!(checkpoint_trigger(49), None);
        assert_eq!(
            checkpoint_trigger(50),
            Some(WalCheckpointRequest::WriteInterval(50))
        );
        assert_eq!(
            checkpoint_trigger(150),
            Some(WalCheckpointRequest::WriteInterval(150))
        );
        // A 200-write boundary requests one maintenance run, not both interval jobs.
        assert_eq!(
            checkpoint_trigger(200),
            Some(WalCheckpointRequest::WriteInterval(200))
        );
    }

    #[test]
    fn write_failure_log_has_timing_and_result_without_payload() {
        let message = write_log_message(
            "src/eavto/executor.rs",
            123,
            2,
            4,
            std::time::Duration::from_millis(17),
            std::time::Duration::from_millis(23),
            &Err("injected failure".into()),
        );

        assert!(message.contains("operation=src/eavto/executor.rs:123"));
        assert!(message.contains("priority=2"));
        assert!(message.contains("queued_depth=4"));
        assert!(message.contains("queue_wait_ms=17"));
        assert!(message.contains("write_ms=23"));
        assert!(message.contains("result=error"));
        assert!(!message.contains("payload"));
    }

    #[test]
    fn checkpoint_worker_is_singleton_per_canonical_database_path() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("checkpoint-singleton.sqlite");
        drop(create_wal_fixture(&db_path));

        let first = wal_checkpoint_worker_for_path(&db_path).unwrap();
        let second = wal_checkpoint_worker_for_path(&db_path.canonicalize().unwrap()).unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        shutdown_registered_worker(&db_path);
        assert!(first.is_joined());
    }

    #[test]
    fn checkpoint_worker_shutdown_is_idempotent_and_reinit_waits_for_join() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("checkpoint-reinit.sqlite");
        drop(create_wal_fixture(&db_path));

        let first = wal_checkpoint_worker_for_path(&db_path).unwrap();
        shutdown_registered_worker(&db_path);
        shutdown_registered_worker(&db_path);
        assert!(first.is_joined(), "shutdown must join before returning");

        let second = wal_checkpoint_worker_for_path(&db_path).unwrap();
        assert!(!Arc::ptr_eq(&first, &second));
        assert!(first.is_joined(), "replacement must not overlap old worker");
        shutdown_registered_worker(&db_path);
        assert!(second.is_joined());
    }

    #[test]
    fn concurrent_local_shutdown_calls_wait_for_worker_join() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory
            .path()
            .join("checkpoint-concurrent-shutdown.sqlite");
        drop(create_wal_fixture(&db_path));

        let (checkpoint_entered_tx, checkpoint_entered_rx) = std::sync::mpsc::channel();
        let (release_checkpoint_tx, release_checkpoint_rx) = std::sync::mpsc::channel();
        let release_checkpoint_rx = Mutex::new(release_checkpoint_rx);
        let hook: WalCheckpointHook = Arc::new(move |_| {
            checkpoint_entered_tx.send(()).unwrap();
            release_checkpoint_rx
                .lock()
                .unwrap()
                .recv()
                .expect("test releases worker before joining");
        });
        let worker = WalCheckpointWorker::spawn(
            db_path,
            std::time::Duration::from_secs(60),
            None,
            Some(hook),
        )
        .unwrap();
        worker.request(WalCheckpointRequest::WriteInterval(50));
        checkpoint_entered_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();

        let (shutdown_returned_tx, shutdown_returned_rx) = std::sync::mpsc::channel();
        let first_worker = worker.clone();
        let first_returned = shutdown_returned_tx.clone();
        let first_shutdown = std::thread::spawn(move || {
            first_worker.shutdown_local();
            first_returned.send(()).unwrap();
        });
        let second_worker = worker.clone();
        let second_shutdown = std::thread::spawn(move || {
            second_worker.shutdown_local();
            shutdown_returned_tx.send(()).unwrap();
        });

        assert!(shutdown_returned_rx
            .recv_timeout(std::time::Duration::from_millis(50))
            .is_err());
        release_checkpoint_tx.send(()).unwrap();
        shutdown_returned_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        shutdown_returned_rx
            .recv_timeout(std::time::Duration::from_secs(2))
            .unwrap();
        first_shutdown.join().unwrap();
        second_shutdown.join().unwrap();
        assert!(worker.is_joined());
    }

    fn create_wal_fixture(path: &Path) -> Connection {
        let conn = Connection::open(path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             PRAGMA synchronous=NORMAL;
             PRAGMA journal_size_limit=33554432;
             CREATE TABLE checkpoint_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL);",
        )
        .unwrap();
        conn
    }

    #[tokio::test]
    async fn snapshot_pool_reuse_and_unsafe_connection_discard() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("snapshot-pool.sqlite");
        let conn = create_wal_fixture(&path);
        conn.execute_batch(
            "CREATE TABLE triples(tx INTEGER NOT NULL); INSERT INTO triples VALUES(1);",
        )
        .unwrap();
        let executor = DbExecutor::new(conn, path.clone());
        {
            let mut pool = executor.read_pool.lock().unwrap();
            pool.clear();
            let reader = Connection::open(&path).unwrap();
            reader.execute_batch("PRAGMA query_only=ON").unwrap();
            pool.push(reader);
        }
        assert!(executor
            .read(
                |conn| super::super::snapshot::with_read_snapshot::<()>(conn, |_, _| Err(
                    "injected".into()
                ))
            )
            .await
            .is_err());
        assert!(executor
            .read(|conn| {
                let only: bool = conn
                    .query_row("PRAGMA query_only", [], |row| row.get(0))
                    .map_err(|e| e.to_string())?;
                Ok(conn.is_autocommit() && only)
            })
            .await
            .unwrap());
        assert!(executor
            .read(
                |conn| super::super::snapshot::with_read_snapshot::<()>(conn, |_, _| panic!(
                    "injected"
                ))
            )
            .await
            .is_err());
        assert!(executor
            .read(|conn| Ok(conn.is_autocommit()))
            .await
            .unwrap());
        assert!(executor
            .read(|conn| {
                conn.execute_batch("BEGIN").map_err(|e| e.to_string())?;
                Ok(())
            })
            .await
            .is_err());
        assert!(executor
            .read(|conn| Ok(conn.is_autocommit()))
            .await
            .unwrap());
    }

    #[tokio::test]
    async fn failed_writer_rollback_disables_queue_and_notifications() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("unsafe-writer.sqlite");
        let conn = super::super::initialize_db(&path).unwrap();
        let (notify_tx, mut notify_rx) = tokio::sync::mpsc::unbounded_channel();
        let executor = DbExecutor::new_with_notify(conn, path.clone(), Some(notify_tx));
        let result = executor
            .write(|conn| {
                conn.execute_batch("BEGIN IMMEDIATE")
                    .map_err(|e| e.to_string())?;
                let _batch = crate::eavto::store::enter_batch_transaction();
                crate::eavto::store::append_triples(
                    conn,
                    &[crate::eavto::Triple::new(
                        "test:unsafe",
                        "test:p",
                        crate::eavto::Object::Iri("test:value".into()),
                    )],
                    "test",
                )
                .map_err(|e| e.to_string())?;
                TEST_FAIL_WRITER_ROLLBACK.with(|flag| flag.set(true));
                Err("injected failure".into())
            })
            .await;
        assert!(result.unwrap_err().contains("rollback failed"));
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let ran_clone = ran.clone();
        let next = executor
            .write(move |_| {
                ran_clone.store(true, std::sync::atomic::Ordering::SeqCst);
                Ok(String::new())
            })
            .await;
        assert!(next.is_err());
        assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
        assert!(notify_rx.try_recv().is_err());
        let verifier = Connection::open(path).unwrap();
        let count: i64 = verifier
            .query_row(
                "SELECT COUNT(*) FROM triples WHERE subject='test:unsafe'",
                [],
                |row| row.get(0),
            )
            .unwrap();
        assert_eq!(count, 0);
    }

    #[tokio::test]
    async fn active_interval_checkpoint_does_not_block_p0_with_reader_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("checkpoint-interval.sqlite");
        let setup_conn = create_wal_fixture(&db_path);
        drop(setup_conn);

        let (checkpoint_entered_tx, checkpoint_entered_rx) = std::sync::mpsc::channel();
        let checkpoint_entered_rx = Arc::new(Mutex::new(checkpoint_entered_rx));
        let (release_checkpoint_tx, release_checkpoint_rx) = std::sync::mpsc::channel();
        let first_call = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let first_call_hook = first_call.clone();
        let hook_release_rx = Arc::new(Mutex::new(release_checkpoint_rx));
        let hook_release = hook_release_rx.clone();
        let hook: WalCheckpointHook = Arc::new(move |origin| {
            checkpoint_entered_tx.send(origin).unwrap();
            if first_call_hook.swap(false, std::sync::atomic::Ordering::AcqRel) {
                hook_release
                    .lock()
                    .unwrap()
                    .recv()
                    .expect("test releases maintenance barrier");
            }
        });

        let worker = WalCheckpointWorker::spawn(
            db_path.clone(),
            std::time::Duration::from_secs(60),
            None,
            Some(hook),
        )
        .expect("spawn dedicated WAL worker");
        let writer_conn = Connection::open(&db_path).unwrap();
        let executor = DbExecutor::new_with_notify_and_checkpoint_worker(
            writer_conn,
            db_path.clone(),
            None,
            Some(worker.clone()),
        );

        let reader = Connection::open(&db_path).unwrap();
        reader.execute_batch("BEGIN DEFERRED;").unwrap();
        let _: i64 = reader
            .query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| row.get(0))
            .unwrap();

        executor
            .write(|conn| {
                for id in 1..=8 {
                    conn.execute(
                        "INSERT INTO checkpoint_test (id, value) VALUES (?1, 'seed')",
                        [id],
                    )
                    .map_err(|error| error.to_string())?;
                }
                Ok(String::new())
            })
            .await
            .unwrap();

        worker.request(WalCheckpointRequest::WriteInterval(50));
        let first_run_rx = checkpoint_entered_rx.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || first_run_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(2)))
            .await
            .unwrap()
            .unwrap(),
            WalCheckpointOrigin::WriteInterval(50)
        );

        let p0_started = std::time::Instant::now();
        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            executor.write_with_priority(0, |conn| {
                conn.execute(
                    "INSERT INTO checkpoint_test (id, value) VALUES (9, 'p0')",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(String::new())
            }),
        )
        .await
        .expect("P0 write must finish while the maintenance worker is blocked")
        .unwrap();
        assert!(p0_started.elapsed() < std::time::Duration::from_secs(2));

        release_checkpoint_tx.send(()).unwrap();
        worker.request(WalCheckpointRequest::WriteInterval(100));
        let second_run_rx = checkpoint_entered_rx.clone();
        let second_run = tokio::task::spawn_blocking(move || {
            second_run_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(2))
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(second_run, WalCheckpointOrigin::WriteInterval(100));

        let journal_size_limit = open_wal_checkpoint_connection(&db_path)
            .unwrap()
            .query_row("PRAGMA journal_size_limit", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(journal_size_limit, WAL_JOURNAL_SIZE_LIMIT_BYTES);
        reader.execute_batch("ROLLBACK;").unwrap();
        drop(executor);
        worker.shutdown_local();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn automatic_wal_reclamation_preserves_readers_and_background_progress() {
        let policy = WalReclamation {
            pressure_bytes: 128 * 1024,
            retry_cooldown: Duration::from_millis(20),
            resample_cooldown: Duration::from_millis(20),
            quiet_interval: Duration::from_millis(2),
            ..WAL_RECLAMATION
        };
        for reclamation in [None, Some(policy)] {
            let directory = tempfile::tempdir().unwrap();
            let db_path = directory.path().join("fixture.sqlite");
            let wal_path = directory.path().join("fixture.sqlite-wal");
            let conn = create_wal_fixture(&db_path);
            let worker = WalCheckpointWorker::spawn(
                db_path.clone(),
                Duration::from_millis(20),
                reclamation,
                None,
            )
            .unwrap();
            let reader = Connection::open(&db_path).unwrap();
            let executor = DbExecutor::new_with_notify_and_checkpoint_worker(
                conn,
                db_path.clone(),
                None,
                Some(worker.clone()),
            );
            let count = |conn: &Connection| {
                conn.query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|error| error.to_string())
            };
            let append = |conn: &mut Connection| {
                conn.execute(
                    "INSERT INTO checkpoint_test(value) VALUES (hex(randomblob(8192)))",
                    [],
                )
                .map(|_| String::new())
                .map_err(|error| error.to_string())
            };
            executor.write(append).await.unwrap();
            reader.execute_batch("BEGIN DEFERRED").unwrap();
            assert_eq!(count(&reader).unwrap(), 1);
            for _ in 0..16 {
                executor.write_with_priority(2, append).await.unwrap();
            }
            let before = wal_bytes(&wal_path).unwrap();
            assert!(
                before > policy.pressure_bytes,
                "the held snapshot must pin a sized WAL"
            );

            let producer = executor.clone();
            let background = tokio::spawn(async move {
                for _ in 0..20 {
                    producer.write_with_priority(2, append).await.unwrap();
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            });
            let mut latencies = [Vec::new(), Vec::new(), Vec::new()];
            for phase in 0..2 {
                for _ in 0..8 {
                    let start = Instant::now();
                    assert!(executor.read(count).await.unwrap() >= 17);
                    latencies[0].push(start.elapsed());
                    let start = Instant::now();
                    executor.write(append).await.unwrap();
                    latencies[1].push(start.elapsed());
                    let start = Instant::now();
                    executor.write_with_priority(0, append).await.unwrap();
                    latencies[2].push(start.elapsed());
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                if phase == 0 {
                    assert_eq!(
                        count(&reader).unwrap(),
                        1,
                        "existing snapshot remains readable"
                    );
                    assert!(
                        wal_bytes(&wal_path).unwrap() >= before,
                        "the WAL is still pinned"
                    );
                    reader.execute_batch("ROLLBACK").unwrap();
                }
            }

            background.await.unwrap();
            let retained = if reclamation.is_some() {
                let deadline = Instant::now() + Duration::from_secs(2);
                loop {
                    let bytes = wal_bytes(&wal_path).unwrap();
                    if bytes < before / 2 || Instant::now() > deadline {
                        break bytes;
                    }
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            } else {
                tokio::time::sleep(Duration::from_millis(40)).await;
                wal_bytes(&wal_path).unwrap()
            };
            eprintln!(
                "reclamation={} wal_bytes_before={before} wal_bytes_after={retained}",
                reclamation.is_some()
            );
            for (kind, samples) in ["read", "agent_write", "p0_write"]
                .into_iter()
                .zip(&mut latencies)
            {
                samples.sort();
                let p95 = samples[(samples.len() * 95).div_ceil(100) - 1];
                eprintln!(
                    "{kind} p95_us={} max_us={}",
                    p95.as_micros(),
                    samples.last().unwrap().as_micros()
                );
                assert!(*samples.last().unwrap() < Duration::from_secs(2));
            }
            assert_eq!(executor.read(count).await.unwrap(), 69);
            if reclamation.is_some() {
                assert!(
                    retained < before / 2,
                    "checkpointing must reclaim physical bytes"
                );
            } else {
                assert!(
                    retained >= before,
                    "PASSIVE copies frames but retains the allocation"
                );
            }
            worker.shutdown_local();
        }
    }

    #[test]
    fn wal_reclamation_checks_foreground_arrivals_and_retries_busy_snapshot() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.sqlite");
        let wal_path = directory.path().join("fixture.sqlite-wal");
        let writer = create_wal_fixture(&path);
        writer
            .execute("INSERT INTO checkpoint_test(value) VALUES ('durable')", [])
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN DEFERRED").unwrap();
        let count = |conn: &Connection| {
            conn.query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
        };
        assert_eq!(count(&reader), 1);
        let checkpoint = open_wal_checkpoint_connection(&path).unwrap();
        let passive =
            read_checkpoint_pages(&checkpoint, "PRAGMA main.wal_checkpoint(PASSIVE)").unwrap();
        assert!(passive.drained());
        let before = wal_bytes(&wal_path).unwrap();
        let policy = WalReclamation {
            pressure_bytes: 1,
            retry_cooldown: Duration::ZERO,
            resample_cooldown: Duration::ZERO,
            opportunity: Duration::from_millis(20),
            quiet_interval: Duration::ZERO,
        };
        let activity = Arc::new(WalActivity::default());
        let admissions = activity.admissions.load(Ordering::SeqCst);
        let foreground = activity.enter();
        let mut attempt = WalReclamationAttempts::default();
        consider_wal_reclamation(
            &checkpoint,
            &wal_path,
            &passive,
            &activity,
            policy,
            &mut attempt,
            Instant::now() + policy.opportunity,
        );
        assert!(attempt.sampled.is_some());
        assert!(attempt.truncated.is_none());
        drop(foreground);
        assert!(
            !activity.is_quiet(admissions),
            "expired quiet observation must not be reused"
        );

        consider_wal_reclamation(
            &checkpoint,
            &wal_path,
            &passive,
            &activity,
            policy,
            &mut attempt,
            Instant::now() + policy.opportunity,
        );
        assert!(
            attempt.truncated.is_some(),
            "SQLite arbitrates snapshots outside the executor"
        );
        assert_eq!(wal_bytes(&wal_path).unwrap(), before);
        assert_eq!(count(&reader), 1);
        reader.execute_batch("ROLLBACK").unwrap();

        activity.stopping.store(true, Ordering::Release);
        attempt = WalReclamationAttempts::default();
        consider_wal_reclamation(
            &checkpoint,
            &wal_path,
            &passive,
            &activity,
            policy,
            &mut attempt,
            Instant::now() + policy.opportunity,
        );
        assert!(attempt.truncated.is_none());
        assert_eq!(wal_bytes(&wal_path).unwrap(), before);
        activity.stopping.store(false, Ordering::Release);
        consider_wal_reclamation(
            &checkpoint,
            &wal_path,
            &passive,
            &activity,
            policy,
            &mut attempt,
            Instant::now() + policy.opportunity,
        );
        assert_eq!(wal_bytes(&wal_path).unwrap(), 0);
        assert_eq!(count(&writer), 1);
    }

    #[test]
    fn small_wal_tail_drains_at_a_quiet_window_signaled_after_passive() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.sqlite");
        let wal_path = directory.path().join("fixture.sqlite-wal");
        let writer = create_wal_fixture(&path);
        writer
            .execute("INSERT INTO checkpoint_test(value) VALUES ('first')", [])
            .unwrap();
        let reader = Connection::open(&path).unwrap();
        reader.execute_batch("BEGIN DEFERRED").unwrap();
        let count = |conn: &Connection| {
            conn.query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| {
                row.get::<_, i64>(0)
            })
            .unwrap()
        };
        assert_eq!(count(&reader), 1);
        writer
            .execute("INSERT INTO checkpoint_test(value) VALUES ('urgent')", [])
            .unwrap();
        let checkpoint = open_wal_checkpoint_connection(&path).unwrap();
        let passive =
            read_checkpoint_pages(&checkpoint, "PRAGMA main.wal_checkpoint(PASSIVE)").unwrap();
        assert!(matches!(
            passive.backlog(),
            Some(1..=WAL_SMALL_BACKLOG_PAGES)
        ));
        let before = wal_bytes(&wal_path).unwrap();
        let activity = Arc::new(WalActivity::default());
        let foreground = activity.enter();
        let policy = WalReclamation {
            pressure_bytes: 1,
            ..WAL_RECLAMATION
        };

        std::thread::scope(|scope| {
            let activity = activity.clone();
            let observation = activity.clone();
            let wal_path = &wal_path;
            let maintenance = scope.spawn(move || {
                let mut attempts = WalReclamationAttempts::default();
                consider_wal_reclamation(
                    &checkpoint,
                    wal_path,
                    &passive,
                    &activity,
                    policy,
                    &mut attempts,
                    Instant::now() + policy.opportunity,
                );
                attempts
            });
            let deadline = Instant::now() + Duration::from_millis(150);
            while !observation.waiting_for_idle.load(Ordering::SeqCst) && Instant::now() < deadline
            {
                std::thread::yield_now();
            }
            assert!(observation.waiting_for_idle.load(Ordering::SeqCst));
            assert_eq!(count(&reader), 1);
            assert_eq!(wal_bytes(wal_path).unwrap(), before);
            reader.execute_batch("ROLLBACK").unwrap();
            drop(foreground);
            assert!(maintenance.join().unwrap().truncated.is_some());
        });
        assert_eq!(wal_bytes(&wal_path).unwrap(), 0);
        assert_eq!(count(&writer), 2);
    }

    #[test]
    fn held_snapshot_with_large_backlog_cannot_open_wal_reclamation_window() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.sqlite");
        let wal_path = directory.path().join("fixture.sqlite-wal");
        let writer = create_wal_fixture(&path);
        let reader = Connection::open(&path).unwrap();
        reader
            .execute_batch("BEGIN DEFERRED; SELECT COUNT(*) FROM checkpoint_test")
            .unwrap();
        writer
            .execute(
                "INSERT INTO checkpoint_test(value) VALUES (hex(randomblob(200000)))",
                [],
            )
            .unwrap();
        let checkpoint = open_wal_checkpoint_connection(&path).unwrap();
        let passive =
            read_checkpoint_pages(&checkpoint, "PRAGMA main.wal_checkpoint(PASSIVE)").unwrap();
        assert!(passive.backlog().unwrap() > WAL_SMALL_BACKLOG_PAGES);
        let before = wal_bytes(&wal_path).unwrap();
        let activity = WalActivity::default();
        let mut attempts = WalReclamationAttempts::default();
        let policy = WalReclamation {
            pressure_bytes: 1,
            ..WAL_RECLAMATION
        };
        consider_wal_reclamation(
            &checkpoint,
            &wal_path,
            &passive,
            &activity,
            policy,
            &mut attempts,
            Instant::now() + policy.opportunity,
        );
        assert!(attempts.sampled.is_none());
        assert_eq!(wal_bytes(&wal_path).unwrap(), before);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_background_boundary_reclaims_wal_without_the_next_periodic_checkpoint() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fixture.sqlite");
        let wal_path = directory.path().join("fixture.sqlite-wal");
        let writer = create_wal_fixture(&path);
        let policy = WalReclamation {
            pressure_bytes: 1,
            resample_cooldown: Duration::ZERO,
            opportunity: Duration::from_millis(200),
            ..WAL_RECLAMATION
        };
        let worker =
            WalCheckpointWorker::spawn(path.clone(), Duration::from_secs(60), Some(policy), None)
                .unwrap();
        let executor = DbExecutor::new_with_notify_and_checkpoint_worker(
            writer,
            path,
            None,
            Some(worker.clone()),
        );
        executor
            .write(|conn| {
                conn.execute("INSERT INTO checkpoint_test(value) VALUES ('first')", [])
                    .map_err(|e| e.to_string())?;
                Ok(String::new())
            })
            .await
            .unwrap();
        let (first_scan_tx, first_scan_rx) = oneshot::channel();
        let (release_first_scan_tx, release_first_scan_rx) = std::sync::mpsc::channel();
        let first_scan = tokio::spawn(executor.read(move |conn| {
            conn.execute_batch("BEGIN DEFERRED")
                .map_err(|e| e.to_string())?;
            let count = conn
                .query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|e| e.to_string())?;
            first_scan_tx.send(()).unwrap();
            release_first_scan_rx
                .recv_timeout(Duration::from_secs(2))
                .map_err(|e| e.to_string())?;
            conn.execute_batch("ROLLBACK").map_err(|e| e.to_string())?;
            Ok(count)
        }));
        first_scan_rx.await.unwrap();
        executor
            .write_with_priority(0, |conn| {
                conn.execute("INSERT INTO checkpoint_test(value) VALUES ('urgent')", [])
                    .map_err(|e| e.to_string())?;
                Ok(String::new())
            })
            .await
            .unwrap();
        worker.request(WalCheckpointRequest::WriteInterval(50));
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        loop {
            if worker.boundary.lock().unwrap().eligible.is_some() {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "worker must publish a hint after the first window"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert!(wal_bytes(&wal_path).unwrap() > 0);
        release_first_scan_tx.send(()).unwrap();
        assert_eq!(first_scan.await.unwrap().unwrap(), 1);
        executor.yield_to_wal_maintenance().await;
        assert_eq!(wal_bytes(&wal_path).unwrap(), 0);
        let second_scan = executor
            .read(|conn| {
                conn.query_row("SELECT COUNT(*) FROM checkpoint_test", [], |row| {
                    row.get::<_, i64>(0)
                })
                .map_err(|e| e.to_string())
            })
            .await
            .unwrap();
        assert_eq!(second_scan, 2);
        worker.shutdown_local();
    }

    #[test]
    fn coalesced_wal_boundaries_share_deadline_and_complete_without_renewal() {
        let now = Instant::now();
        let mut state = WalBoundary {
            eligible: Some(now..now + Duration::from_secs(1)),
            pending: None,
        };
        let (first, send_first) = state.request(Duration::from_millis(250)).unwrap();
        let (second, send_second) = state.request(Duration::from_millis(250)).unwrap();
        assert!(send_first);
        assert!(!send_second);
        assert_eq!(first.deadline, second.deadline);
        state.pending.as_mut().unwrap().deadline = Instant::now();
        assert!(state.request(Duration::from_millis(250)).is_none());
        let completed = second.completed.subscribe();
        state.complete_pending();
        assert!(*completed.borrow());
    }

    #[tokio::test]
    async fn idle_checkpoint_runs_on_worker_without_blocking_p0() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("checkpoint-idle.sqlite");
        drop(create_wal_fixture(&db_path));

        let (checkpoint_entered_tx, checkpoint_entered_rx) = std::sync::mpsc::channel();
        let checkpoint_entered_rx = Arc::new(Mutex::new(checkpoint_entered_rx));
        let (release_checkpoint_tx, release_checkpoint_rx) = std::sync::mpsc::channel();
        let first_call = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let first_call_hook = first_call.clone();
        let hook_release_rx = Arc::new(Mutex::new(release_checkpoint_rx));
        let hook_release = hook_release_rx.clone();
        let hook: WalCheckpointHook = Arc::new(move |origin| {
            checkpoint_entered_tx.send(origin).unwrap();
            if first_call_hook.swap(false, std::sync::atomic::Ordering::AcqRel) {
                hook_release
                    .lock()
                    .unwrap()
                    .recv()
                    .expect("test releases maintenance barrier");
            }
        });

        let worker = WalCheckpointWorker::spawn(
            db_path.clone(),
            std::time::Duration::from_millis(20),
            None,
            Some(hook),
        )
        .expect("spawn dedicated WAL worker");
        let writer_conn = Connection::open(&db_path).unwrap();
        let executor = DbExecutor::new_with_notify_and_checkpoint_worker(
            writer_conn,
            db_path,
            None,
            Some(worker.clone()),
        );

        let idle_run_rx = checkpoint_entered_rx.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || idle_run_rx
                .lock()
                .unwrap()
                .recv_timeout(std::time::Duration::from_secs(2)))
            .await
            .unwrap()
            .unwrap(),
            WalCheckpointOrigin::Idle
        );

        tokio::time::timeout(
            std::time::Duration::from_secs(2),
            executor.write_with_priority(0, |conn| {
                conn.execute(
                    "INSERT INTO checkpoint_test (id, value) VALUES (1, 'idle-p0')",
                    [],
                )
                .map_err(|error| error.to_string())?;
                Ok(String::new())
            }),
        )
        .await
        .expect("idle maintenance must not occupy the writer queue")
        .unwrap();

        release_checkpoint_tx.send(()).unwrap();
        drop(executor);
        worker.shutdown_local();
    }

    #[tokio::test]
    async fn higher_priority_pending_write_runs_first_even_for_the_same_target() {
        let directory = tempfile::tempdir().unwrap();
        let db_path = directory.path().join("priority.sqlite");
        let conn = Connection::open(&db_path).unwrap();
        let executor = DbExecutor::new(conn, db_path);

        let (in_flight_started_tx, in_flight_started_rx) = std::sync::mpsc::channel();
        let (release_in_flight_tx, release_in_flight_rx) = std::sync::mpsc::channel();
        let in_flight_executor = executor.clone();
        let in_flight = tokio::spawn(async move {
            in_flight_executor
                .write_with_priority(1, move |conn| {
                    conn.execute_batch(
                        "CREATE TABLE IF NOT EXISTS priority_test (id INTEGER PRIMARY KEY, value TEXT NOT NULL)",
                    )
                    .map_err(|error| error.to_string())?;
                    in_flight_started_tx.send(()).unwrap();
                    release_in_flight_rx.recv().unwrap();
                    conn.execute(
                        "INSERT OR REPLACE INTO priority_test (id, value) VALUES (1, 'in-flight')",
                        [],
                    )
                    .map_err(|error| error.to_string())?;
                    Ok(String::new())
                })
                .await
        });

        tokio::task::spawn_blocking(move || in_flight_started_rx.recv().unwrap())
            .await
            .unwrap();

        let (completed_tx, completed_rx) = std::sync::mpsc::channel();
        let priority_two_executor = executor.clone();
        let priority_two_completed = completed_tx.clone();
        let priority_two = tokio::spawn(async move {
            priority_two_executor
                .write_with_priority(2, move |conn| {
                    conn.execute(
                        "INSERT OR REPLACE INTO priority_test (id, value) VALUES (1, 'priority-2')",
                        [],
                    )
                    .map_err(|error| error.to_string())?;
                    priority_two_completed.send(2).unwrap();
                    Ok(String::new())
                })
                .await
        });
        let priority_zero_executor = executor.clone();
        let priority_zero_completed = completed_tx;
        let priority_zero = tokio::spawn(async move {
            priority_zero_executor
                .write_with_priority(0, move |conn| {
                    conn.execute(
                        "INSERT OR REPLACE INTO priority_test (id, value) VALUES (1, 'priority-0')",
                        [],
                    )
                    .map_err(|error| error.to_string())?;
                    priority_zero_completed.send(0).unwrap();
                    Ok(String::new())
                })
                .await
        });

        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while executor
                .pending_writes
                .load(std::sync::atomic::Ordering::Acquire)
                < 2
            {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("priority writes should be queued while the first write is in flight");

        release_in_flight_tx.send(()).unwrap();
        in_flight.await.unwrap().unwrap();
        priority_zero.await.unwrap().unwrap();
        priority_two.await.unwrap().unwrap();

        let order = completed_rx.try_iter().collect::<Vec<_>>();
        assert_eq!(order, vec![0, 2]);
        let final_value = executor
            .read(|conn| {
                conn.query_row("SELECT value FROM priority_test WHERE id = 1", [], |row| {
                    row.get::<_, String>(0)
                })
                .map_err(|error| error.to_string())
            })
            .await
            .unwrap();
        assert_eq!(final_value, "priority-2");
    }
}
