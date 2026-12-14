use foundation_core::eavto::identity::{
    get_or_create_identity, migrate_identity_database_offline_with_progress,
    migrate_identity_database_with_progress, resume_identity_database_offline_with_progress,
    MigrationProgress, MigrationReport,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension};
use sha2::{Digest, Sha256};
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::{Arc, Mutex, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    match run() {
        Ok(()) => log_terminal("identity_migration event=success exit_code=0"),
        Err(error) => {
            log_terminal(&format!(
                "identity_migration event=error exit_code=1 error={error}"
            ));
            std::process::exit(1);
        }
    }
}

fn log_terminal(message: &str) {
    eprintln!("{message}");
    let _ = std::io::stderr().flush();
    if let Some(log) = PERSISTENT_LOG.get() {
        if let Ok(mut log) = log.lock() {
            let _ = writeln!(log, "{message}");
            let _ = log.flush();
        }
    }
}

static PERSISTENT_LOG: OnceLock<Mutex<std::fs::File>> = OnceLock::new();

fn configure_persistent_log(path: &Path) -> Result<(), Box<dyn std::error::Error>> {
    if !path.is_absolute() {
        return Err("--log-file must be an absolute path".into());
    }
    let parent = path.parent().ok_or("--log-file has no parent directory")?;
    if parent.canonicalize()? != parent {
        return Err("--log-file parent must be canonical and contain no symlinks".into());
    }
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let log = options.open(path)?;
    PERSISTENT_LOG
        .set(Mutex::new(log))
        .map_err(|_| "persistent migration log already configured")?;
    log_terminal("identity_migration event=log_started");
    Ok(())
}

#[derive(Clone)]
struct ProgressState {
    started: Instant,
    phase: &'static str,
    processed: Option<u64>,
    total: Option<u64>,
    database_parent: PathBuf,
    staging_path: Option<PathBuf>,
    finished: bool,
}

fn emit_progress(state: &Arc<Mutex<ProgressState>>, event: MigrationProgress) {
    let mut state = state.lock().expect("migration progress lock");
    state.phase = event.phase;
    state.processed = event.processed;
    state.total = event.total;
    let snapshot = state.clone();
    let elapsed = snapshot.started.elapsed().as_secs();
    let progress = match (state.processed, state.total) {
        (Some(processed), Some(total)) => format!(" processed={processed} total={total}"),
        (Some(processed), None) => format!(" processed={processed} total=unknown"),
        _ => String::new(),
    };
    drop(state);
    log_terminal(&format!(
        "identity_migration event=progress phase={} elapsed_seconds={}{}{}",
        event.phase,
        elapsed,
        progress,
        disk_metrics(&snapshot)
    ));
}

fn disk_metrics(state: &ProgressState) -> String {
    let free = fs2::available_space(&state.database_parent).ok();
    let wal_bytes = state.staging_path.as_ref().map(|path| {
        let wal = PathBuf::from(format!("{}-wal", path.display()));
        std::fs::metadata(wal)
            .map(|metadata| metadata.len())
            .unwrap_or(0)
    });
    match (free, wal_bytes) {
        (Some(free), Some(wal)) => format!(" free_bytes={free} staging_wal_bytes={wal}"),
        (Some(free), None) => format!(" free_bytes={free}"),
        (None, Some(wal)) => format!(" staging_wal_bytes={wal}"),
        (None, None) => String::new(),
    }
}

fn start_heartbeat(state: Arc<Mutex<ProgressState>>, interval: Duration) -> thread::JoinHandle<()> {
    thread::spawn(move || loop {
        thread::sleep(interval);
        let snapshot = {
            let state = state.lock().expect("migration progress lock");
            if state.finished {
                break;
            }
            state.clone()
        };
        let progress = match (snapshot.processed, snapshot.total) {
            (Some(processed), Some(total)) => format!(" processed={processed} total={total}"),
            (Some(processed), None) => format!(" processed={processed} total=unknown"),
            _ => String::new(),
        };
        log_terminal(&format!(
            "identity_migration event=heartbeat phase={} elapsed_seconds={}{}{}",
            snapshot.phase,
            snapshot.started.elapsed().as_secs(),
            progress,
            disk_metrics(&snapshot)
        ));
    })
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let mut database: Option<PathBuf> = None;
    let mut fixture_root: Option<PathBuf> = None;
    let mut identity_dir: Option<PathBuf> = None;
    let mut log_file: Option<PathBuf> = None;
    let mut backup_dir: Option<PathBuf> = None;
    let mut verified_backup: Option<PathBuf> = None;
    let mut resume_staging: Option<PathBuf> = None;
    let mut prepare = false;
    let mut commit = false;
    let mut offline_installation = false;
    let mut confirm_foundation_stopped = false;
    let mut heartbeat_seconds = 30u64;

    while let Some(argument) = args.next() {
        match argument.to_str() {
            Some("--db") => {
                database = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--db requires a path")?,
                )
            }
            Some("--fixture-root") => {
                fixture_root = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--fixture-root requires a path")?,
                )
            }
            Some("--identity-dir") => {
                identity_dir = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--identity-dir requires a path")?,
                )
            }
            Some("--log-file") => {
                log_file = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--log-file requires a path")?,
                )
            }
            Some("--backup-dir") => {
                backup_dir = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--backup-dir requires a path")?,
                )
            }
            Some("--verified-backup") => {
                verified_backup = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--verified-backup requires a path")?,
                )
            }
            Some("--resume-staging") => {
                resume_staging = Some(
                    args.next()
                        .map(PathBuf::from)
                        .ok_or("--resume-staging requires a path")?,
                )
            }
            Some("--prepare") => prepare = true,
            Some("--commit") => commit = true,
            Some("--offline-installation") => offline_installation = true,
            Some("--confirm-foundation-stopped") => confirm_foundation_stopped = true,
            Some("--heartbeat-seconds") => {
                heartbeat_seconds = args
                    .next()
                    .and_then(|value| value.into_string().ok())
                    .ok_or("--heartbeat-seconds requires an integer")?
                    .parse()?;
                if !(1..=300).contains(&heartbeat_seconds) {
                    return Err("--heartbeat-seconds must be between 1 and 300".into());
                }
            }
            Some("--help") | Some("-h") => {
                println!("Fixture: migrate_identity_database --fixture-root <canonical-temp-dir> --db <fixture.sqlite> --identity-dir <fixture-data-dir> --log-file <new-log-file> --prepare [--commit] [--heartbeat-seconds 30]\nOffline installation: migrate_identity_database --offline-installation --confirm-foundation-stopped --db <absolute-db-path> --identity-dir <absolute-identity-dir> --backup-dir <private-dir> --log-file <new-log-file> --commit [--verified-backup <backup.sqlite>] [--resume-staging <staging.sqlite>] [--heartbeat-seconds 30]");
                return Ok(());
            }
            _ => return Err("unknown argument; pass --help for usage".into()),
        }
    }

    if offline_installation {
        if !commit || !confirm_foundation_stopped || prepare {
            return Err("offline installation requires --commit and --confirm-foundation-stopped, without --prepare".into());
        }
        let database = database.ok_or("--db is required")?;
        let identity_dir = identity_dir.ok_or("--identity-dir is required")?;
        let backup_dir = backup_dir.ok_or("--backup-dir is required")?;
        let log_file = log_file.ok_or("--log-file is required")?;
        return run_offline_installation(
            &database,
            &identity_dir,
            &backup_dir,
            &log_file,
            verified_backup.as_deref(),
            resume_staging.as_deref(),
            heartbeat_seconds,
        );
    }

    if !prepare {
        return Err("refusing to run without explicit --prepare".into());
    }
    if commit && !prepare {
        return Err("--commit requires explicit --prepare".into());
    }
    let database = database.ok_or("--db is required")?;
    let fixture_root = fixture_root.ok_or("--fixture-root is required")?;
    let identity_dir = identity_dir.ok_or("--identity-dir is required")?;
    let log_file = log_file.ok_or("--log-file is required")?;
    if backup_dir.is_some()
        || confirm_foundation_stopped
        || verified_backup.is_some()
        || resume_staging.is_some()
    {
        return Err(
            "--backup-dir and --confirm-foundation-stopped require --offline-installation".into(),
        );
    }
    validate_fixture_child(&fixture_root, &database, false)?;
    validate_fixture_child(&fixture_root, &identity_dir, true)?;
    validate_new_fixture_file(&fixture_root, &log_file)?;
    configure_persistent_log(&log_file)?;

    let identity = get_or_create_identity(&identity_dir)?;
    let state = Arc::new(Mutex::new(ProgressState {
        started: Instant::now(),
        phase: "starting",
        processed: None,
        total: None,
        database_parent: database.parent().unwrap().to_path_buf(),
        staging_path: None,
        finished: false,
    }));
    let heartbeat = start_heartbeat(Arc::clone(&state), Duration::from_secs(heartbeat_seconds));
    let report_result =
        migrate_identity_database_with_progress(&database, &fixture_root, &identity, |event| {
            emit_progress(&state, event)
        });
    state.lock().expect("migration progress lock").finished = true;
    heartbeat
        .join()
        .map_err(|_| "migration heartbeat thread failed")?;
    let report = report_result?;
    println!(
        "identity_migration event=staged legacy_facts={} local_signatures_verified_and_preserved={} foreign_signatures_preserved_unverified={}",
        report.legacy_rows_processed,
        report.local_signatures_verified_and_preserved,
        report.foreign_signatures_preserved_unverified,
    );
    println!(
        "identity_migration event=staged_iri_terms rewritten={}",
        report.local_iris_rewritten,
    );
    log_terminal("identity_migration event=backup_verified");
    log_terminal("identity_migration event=staging_verified");
    log_terminal(&format!(
        "identity_migration event=report already_migrated={}",
        report.already_migrated
    ));
    if commit {
        log_terminal("identity_migration event=promotion_start");
        commit_fixture_staging(&database, &fixture_root, &report, &identity)?;
        log_terminal("identity_migration event=promotion_verified");
    }
    log_terminal("identity_migration event=artifacts retained=true");
    Ok(())
}

fn run_offline_installation(
    database: &Path,
    identity_dir: &Path,
    backup_dir: &Path,
    log_file: &Path,
    supplied_verified_backup: Option<&Path>,
    resume_staging: Option<&Path>,
    heartbeat_seconds: u64,
) -> Result<(), Box<dyn std::error::Error>> {
    validate_offline_cli_paths(
        database,
        identity_dir,
        backup_dir,
        log_file,
        supplied_verified_backup,
        resume_staging,
    )?;
    configure_persistent_log(log_file)?;
    log_terminal("identity_migration event=mode offline_installation");
    ensure_no_process_open_database(database)?;
    let (required_backup_space, required_staging_space) = required_migration_space(database)?;
    let available_backup_space = fs2::available_space(backup_dir)?;
    let available_staging_space = fs2::available_space(
        database
            .parent()
            .ok_or("database has no parent directory")?,
    )?;
    #[cfg(unix)]
    let same_volume = {
        use std::os::unix::fs::MetadataExt;
        std::fs::metadata(backup_dir)?.dev()
            == std::fs::metadata(
                database
                    .parent()
                    .ok_or("database has no parent directory")?,
            )?
            .dev()
    };
    #[cfg(not(unix))]
    let same_volume = false;
    let insufficient = if resume_staging.is_some() {
        available_staging_space < 10 * 1024 * 1024 * 1024
    } else if same_volume {
        available_staging_space < required_backup_space.saturating_add(required_staging_space)
    } else {
        available_backup_space < required_backup_space
            || available_staging_space < required_staging_space
    };
    if insufficient {
        return Err(format!(
            "insufficient free space: backup needs {required_backup_space} bytes and staging needs {required_staging_space} bytes; resume requires at least 10 GiB headroom, and pauses at 8 GiB"
        )
        .into());
    }
    let verified_backup = if let Some(path) = supplied_verified_backup {
        verify_existing_backup(path, backup_dir)?
    } else {
        let (path, raw_backup_files) = backup_original_database(database, backup_dir)?;
        log_terminal(&format!(
            "identity_migration event=raw_backup_verified files={raw_backup_files}"
        ));
        path
    };
    checkpoint_and_close_database(database)?;
    ensure_no_process_open_database(database)?;
    if let Some(staging) = resume_staging {
        ensure_no_process_open_database(staging)?;
    }

    let identity = get_or_create_identity(identity_dir)?;
    log_terminal(&format!(
        "identity_migration event=identity_ready fingerprint={} source=existing_or_created_by_explicit_offline_command",
        identity.fingerprint()
    ));
    let state = Arc::new(Mutex::new(ProgressState {
        started: Instant::now(),
        phase: "starting",
        processed: None,
        total: None,
        database_parent: database.parent().unwrap().to_path_buf(),
        staging_path: resume_staging.map(Path::to_path_buf),
        finished: false,
    }));
    let heartbeat = start_heartbeat(Arc::clone(&state), Duration::from_secs(heartbeat_seconds));
    let report_result = if let Some(staging) = resume_staging {
        resume_identity_database_offline_with_progress(
            database,
            &verified_backup,
            staging,
            &identity,
            |event| emit_progress(&state, event),
        )
    } else {
        migrate_identity_database_offline_with_progress(
            database,
            &verified_backup,
            &identity,
            |event| emit_progress(&state, event),
        )
    };
    state.lock().expect("migration progress lock").finished = true;
    heartbeat
        .join()
        .map_err(|_| "migration heartbeat thread failed")?;
    let report = report_result?;
    log_terminal(&format!(
        "identity_migration event=staged legacy_facts={} local_signatures_verified_and_preserved={} foreign_signatures_preserved_unverified={} iri_terms_rewritten={}",
        report.legacy_rows_processed,
        report.local_signatures_verified_and_preserved,
        report.foreign_signatures_preserved_unverified,
        report.local_iris_rewritten,
    ));
    ensure_no_process_open_database(database)?;
    checkpoint_and_close_database(database)?;
    ensure_no_process_open_database(database)?;
    log_terminal("identity_migration event=promotion_start");
    commit_offline_staging(database, &report, &identity)?;
    log_terminal("identity_migration event=promotion_verified");
    log_terminal("identity_migration event=offline_installation_complete backup_retained=true");
    Ok(())
}

fn commit_fixture_staging(
    database: &Path,
    fixture_root: &Path,
    report: &MigrationReport,
    identity: &foundation_core::eavto::identity::CryptographicIdentity,
) -> Result<(), Box<dyn std::error::Error>> {
    let parent = database
        .parent()
        .ok_or("database has no parent directory")?;
    if report.staged_database.parent() != Some(parent)
        || report.verified_backup.parent() != Some(parent)
        || !parent.starts_with(fixture_root)
    {
        return Err("staging, backup, and source must share the marked fixture filesystem".into());
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = PathBuf::from(format!("{}{}", database.display(), suffix));
        if sidecar.exists() {
            return Err(format!("refusing promotion while SQLite sidecar {suffix} exists").into());
        }
    }
    let metadata = std::fs::symlink_metadata(database)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("fixture database must remain a regular file at promotion".into());
    }
    let staged_metadata = std::fs::symlink_metadata(&report.staged_database)?;
    let backup_metadata = std::fs::symlink_metadata(&report.verified_backup)?;
    if staged_metadata.file_type().is_symlink()
        || backup_metadata.file_type().is_symlink()
        || !staged_metadata.is_file()
        || !backup_metadata.is_file()
    {
        return Err("verified staging and backup must be regular files".into());
    }

    // Both files are in the same directory; rename atomically replaces the
    // source pathname while leaving its independently verified backup intact.
    std::fs::rename(&report.staged_database, database)?;
    std::fs::File::open(parent)?.sync_all()?;
    if let Err(error) = verify_promoted_database(database, identity) {
        if let Err(restore_error) = restore_fixture_backup(database, &report.verified_backup) {
            return Err(format!(
                "post-promotion verification failed ({error}); automatic restore also failed ({restore_error}); keep the fixture closed"
            ).into());
        }
        return Err(format!(
            "post-promotion verification failed; fixture was restored from its verified backup: {error}"
        ).into());
    }
    Ok(())
}

fn validate_offline_cli_paths(
    database: &Path,
    identity_dir: &Path,
    backup_dir: &Path,
    log_file: &Path,
    verified_backup: Option<&Path>,
    resume_staging: Option<&Path>,
) -> Result<(), Box<dyn std::error::Error>> {
    if !database.is_absolute() || !identity_dir.is_absolute() || !backup_dir.is_absolute() {
        return Err("offline installation paths must be absolute".into());
    }
    if database.canonicalize()? != database
        || identity_dir.canonicalize()? != identity_dir
        || backup_dir.canonicalize()? != backup_dir
        || std::fs::symlink_metadata(database)?
            .file_type()
            .is_symlink()
        || !std::fs::symlink_metadata(database)?.is_file()
        || std::fs::symlink_metadata(identity_dir)?
            .file_type()
            .is_symlink()
        || !std::fs::symlink_metadata(identity_dir)?.is_dir()
    {
        return Err("database and identity paths must be canonical regular paths".into());
    }
    let database_parent = database.parent().ok_or("database has no parent")?;
    if let Some(staging) = resume_staging {
        let name = staging
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or_default();
        if !staging.is_absolute()
            || staging.parent() != Some(database_parent)
            || staging.canonicalize()? != staging
            || !name.starts_with(".foundation-identity-staging-")
            || std::fs::symlink_metadata(staging)?.file_type().is_symlink()
            || !std::fs::symlink_metadata(staging)?.is_file()
        {
            return Err(
                "resume staging must be a canonical regular staging file beside the database"
                    .into(),
            );
        }
    }
    if backup_dir.starts_with(database_parent) || database_parent.starts_with(backup_dir) {
        return Err("private backup directory must be separate from the database directory".into());
    }
    let backup_metadata = std::fs::symlink_metadata(backup_dir)?;
    if backup_metadata.file_type().is_symlink() || !backup_metadata.is_dir() {
        return Err("backup directory must be a regular directory".into());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if backup_metadata.mode() & 0o077 != 0 {
            return Err("backup directory permissions must be private (0700 or stricter)".into());
        }
    }
    if verified_backup.is_none() && std::fs::read_dir(backup_dir)?.next().is_some() {
        return Err("backup directory must be empty to avoid overwriting prior artifacts".into());
    }
    let log_parent = log_file.parent().ok_or("log file has no parent")?;
    if log_parent != backup_dir || log_file.exists() {
        return Err("persistent log must be a new file inside the private backup directory".into());
    }
    let database_metadata = std::fs::metadata(database)?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if database_metadata.nlink() != 1 {
            return Err("refusing offline migration of a hard-linked database".into());
        }
    }
    Ok(())
}

fn verify_existing_backup(
    backup: &Path,
    backup_dir: &Path,
) -> Result<PathBuf, Box<dyn std::error::Error>> {
    if !backup.is_absolute()
        || backup.parent() != Some(backup_dir)
        || backup.canonicalize()? != backup
        || std::fs::symlink_metadata(backup)?.file_type().is_symlink()
    {
        return Err(
            "verified backup must be a canonical regular file in the private backup directory"
                .into(),
        );
    }
    let manifest_path = backup_dir.join("backup-manifest.txt");
    let manifest = std::fs::read_to_string(&manifest_path)?;
    let metadata = std::fs::symlink_metadata(&manifest_path)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err("backup manifest must be a regular file".into());
    }
    let expected_name = backup
        .file_name()
        .ok_or("backup has no filename")?
        .to_string_lossy();
    let digest = hex_digest(&file_sha256(backup)?);
    let size = std::fs::metadata(backup)?.len();
    let expected = format!("file={expected_name} size={size} sha256={digest}");
    if !manifest.lines().any(|line| line == expected) {
        return Err("verified backup does not match its integrity manifest".into());
    }
    Ok(backup.to_path_buf())
}

fn required_migration_space(database: &Path) -> Result<(u64, u64), Box<dyn std::error::Error>> {
    let db_size = std::fs::metadata(database)?.len();
    let mut backup = db_size;
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = PathBuf::from(format!("{}{}", database.display(), suffix));
        match std::fs::symlink_metadata(&sidecar) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_file() {
                    return Err(format!("unsafe SQLite sidecar {suffix}").into());
                }
                backup = backup.saturating_add(metadata.len());
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    let margin = 512 * 1024 * 1024;
    Ok((
        backup.saturating_add(margin),
        db_size.saturating_add(margin),
    ))
}

fn backup_original_database(
    database: &Path,
    backup_dir: &Path,
) -> Result<(PathBuf, usize), Box<dyn std::error::Error>> {
    ensure_no_process_open_database(database)?;
    let filename = database.file_name().ok_or("database has no filename")?;
    let destination = backup_dir.join(filename);
    copy_new_and_sync(database, &destination)?;
    let mut files = vec![(database.to_path_buf(), destination.clone())];
    for suffix in ["-wal", "-shm", "-journal"] {
        let source = PathBuf::from(format!("{}{}", database.display(), suffix));
        match std::fs::symlink_metadata(&source) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink() || !metadata.is_file() {
                    return Err(format!("unsafe SQLite sidecar {suffix}").into());
                }
                let target = PathBuf::from(format!("{}{}", destination.display(), suffix));
                copy_new_and_sync(&source, &target)?;
                files.push((source, target));
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    for (source, target) in &files {
        if file_sha256(source)? != file_sha256(target)? {
            return Err("raw backup checksum mismatch; source remains closed".into());
        }
    }
    let verified_backup = files[0].1.clone();
    checkpoint_and_close_database(&verified_backup)?;
    for (_, sidecar) in files.iter().skip(1) {
        if sidecar.exists() {
            return Err(
                "backup sidecar remained after checkpoint; refusing to use an incomplete backup"
                    .into(),
            );
        }
    }
    let digest = file_sha256(&verified_backup)?;
    let size = std::fs::metadata(&verified_backup)?.len();
    let filename = verified_backup.file_name().ok_or("backup has no name")?;
    let manifest = format!(
        "foundation_identity_backup_format=1\nfile={} size={} sha256={}\nsource_sidecars_captured={}\n",
        filename.to_string_lossy(),
        size,
        hex_digest(&digest),
        files.len() - 1,
    );
    let manifest_path = backup_dir.join("backup-manifest.txt");
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut manifest_file = options.open(manifest_path)?;
    manifest_file.write_all(manifest.as_bytes())?;
    manifest_file.sync_all()?;
    std::fs::File::open(backup_dir)?.sync_all()?;
    Ok((verified_backup, files.len()))
}

fn file_sha256(path: &Path) -> Result<Vec<u8>, Box<dyn std::error::Error>> {
    let mut file = std::fs::File::open(path)?;
    let mut hasher = Sha256::new();
    let mut buffer = [0u8; 128 * 1024];
    loop {
        let read = std::io::Read::read(&mut file, &mut buffer)?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
    }
    Ok(hasher.finalize().to_vec())
}

fn hex_digest(digest: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut output = String::with_capacity(digest.len() * 2);
    for byte in digest {
        output.push(HEX[(byte >> 4) as usize] as char);
        output.push(HEX[(byte & 0x0f) as usize] as char);
    }
    output
}

fn copy_new_and_sync(source: &Path, destination: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let mut input = std::fs::File::open(source)?;
    let mut options = std::fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut output = options.open(destination)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    Ok(())
}

fn ensure_no_process_open_database(database: &Path) -> Result<(), Box<dyn std::error::Error>> {
    #[cfg(target_os = "macos")]
    let lsof = "/usr/sbin/lsof";
    #[cfg(not(target_os = "macos"))]
    let lsof = "lsof";
    let output = Command::new(lsof).args(["-t"]).arg(database).output()?;
    if output.status.success() && !output.stdout.is_empty() {
        return Err("a process still has the database open; refusing offline migration".into());
    }
    if output.status.code() != Some(1) && !output.status.success() {
        return Err("could not verify that all database writers are closed".into());
    }
    if !output.stdout.is_empty() {
        return Err("a process still has the database open; refusing offline migration".into());
    }
    Ok(())
}

fn checkpoint_and_close_database(database: &Path) -> Result<(), Box<dyn std::error::Error>> {
    let connection = Connection::open(database)?;
    let (busy, _, _): (i64, i64, i64) =
        connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
            Ok((row.get(0)?, row.get(1)?, row.get(2)?))
        })?;
    if busy != 0 {
        return Err("SQLite checkpoint reported a busy writer; source remains closed".into());
    }
    drop(connection);
    let parent = database.parent().ok_or("database has no parent")?;
    for suffix in ["-wal", "-shm"] {
        let sidecar = PathBuf::from(format!("{}{}", database.display(), suffix));
        if let Ok(metadata) = std::fs::symlink_metadata(&sidecar) {
            if metadata.file_type().is_symlink() || !metadata.is_file() || metadata.len() != 0 {
                return Err(format!("SQLite sidecar {suffix} remains after checkpoint").into());
            }
            std::fs::remove_file(sidecar)?;
        }
    }
    let journal = PathBuf::from(format!("{}-journal", database.display()));
    if journal.exists() {
        return Err("SQLite rollback journal remains after checkpoint".into());
    }
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn commit_offline_staging(
    database: &Path,
    report: &MigrationReport,
    identity: &foundation_core::eavto::identity::CryptographicIdentity,
) -> Result<(), Box<dyn std::error::Error>> {
    let parent = database.parent().ok_or("database has no parent")?;
    if report.staged_database.parent() != Some(parent)
        || report.verified_backup.parent() == Some(parent)
    {
        return Err(
            "offline stage must be beside the source and backup must remain separate".into(),
        );
    }
    ensure_no_process_open_database(database)?;
    checkpoint_and_close_database(&report.staged_database)?;
    ensure_no_process_open_database(database)?;
    std::fs::rename(&report.staged_database, database)?;
    std::fs::File::open(parent)?.sync_all()?;
    if let Err(error) = verify_promoted_database(database, identity) {
        ensure_no_process_open_database(database)?;
        if let Err(restore_error) = restore_fixture_backup(database, &report.verified_backup) {
            return Err(format!(
                "post-promotion verification failed ({error}); automatic restore failed ({restore_error}); keep Foundation closed"
            )
            .into());
        }
        return Err(format!(
            "post-promotion verification failed; database restored from the verified backup: {error}"
        )
        .into());
    }
    Ok(())
}

fn verify_promoted_database(
    database: &Path,
    identity: &foundation_core::eavto::identity::CryptographicIdentity,
) -> Result<(), Box<dyn std::error::Error>> {
    let connection = Connection::open_with_flags(
        database,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )?;
    let attestation: (String, String) = connection.query_row(
        "SELECT processor_fingerprint, namespace_root FROM foundation_identity_migrations WHERE id=1",
        [],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    if attestation.0 != identity.fingerprint() || attestation.1 != identity.namespace() {
        return Err(
            "promoted migration attestation does not match the selected fixture identity".into(),
        );
    }
    for (name, expected_type) in [
        ("author_fingerprint", "TEXT"),
        ("signature", "BLOB"),
        ("canonicalization_version", "INTEGER"),
    ] {
        let actual: Option<String> = connection
            .query_row(
                "SELECT type FROM pragma_table_info('triples') WHERE name=?1",
                [name],
                |row| row.get(0),
            )
            .optional()?;
        if !actual
            .as_deref()
            .is_some_and(|actual| actual.eq_ignore_ascii_case(expected_type))
        {
            return Err("promoted Identity schema is incomplete".into());
        }
    }
    Ok(())
}

fn restore_fixture_backup(
    database: &Path,
    backup: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    let parent = database
        .parent()
        .ok_or("database has no parent directory")?;
    let restore = parent.join(format!(".identity-restore-{}.tmp", std::process::id()));
    let mut input = std::fs::File::open(backup)?;
    let mut output = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&restore)?;
    std::io::copy(&mut input, &mut output)?;
    output.sync_all()?;
    drop(output);
    std::fs::rename(restore, database)?;
    std::fs::File::open(parent)?.sync_all()?;
    Ok(())
}

fn validate_fixture_child(
    root: &Path,
    candidate: &Path,
    must_be_directory: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    if !root.is_absolute() || !candidate.is_absolute() || !root.is_dir() {
        return Err("fixture paths must be absolute existing paths".into());
    }
    let canonical_root = root.canonicalize()?;
    let canonical_candidate = candidate.canonicalize()?;
    if canonical_root != root
        || canonical_candidate != candidate
        || !canonical_candidate.starts_with(&canonical_root)
    {
        return Err("fixture paths must be canonical and contain no symlinks".into());
    }
    let metadata = std::fs::symlink_metadata(candidate)?;
    if metadata.file_type().is_symlink()
        || (must_be_directory && !metadata.is_dir())
        || (!must_be_directory && !metadata.is_file())
    {
        return Err("fixture target has the wrong type or is a symlink".into());
    }
    let marker = root.join(".foundation-identity-fixture");
    let marker_metadata = std::fs::symlink_metadata(marker)?;
    if marker_metadata.file_type().is_symlink() || !marker_metadata.is_file() {
        return Err(
            "fixture root must contain a regular .foundation-identity-fixture marker".into(),
        );
    }
    Ok(())
}

fn validate_new_fixture_file(
    root: &Path,
    candidate: &Path,
) -> Result<(), Box<dyn std::error::Error>> {
    if !root.is_absolute() || !candidate.is_absolute() || !root.is_dir() {
        return Err("fixture paths must be absolute existing paths".into());
    }
    let canonical_root = root.canonicalize()?;
    let parent = candidate.parent().ok_or("log file has no parent")?;
    let canonical_parent = parent.canonicalize()?;
    if canonical_root != root
        || canonical_parent != parent
        || !canonical_parent.starts_with(&canonical_root)
        || candidate.exists()
        || std::fs::symlink_metadata(candidate).is_ok()
    {
        return Err("log file must be a new canonical file inside the fixture".into());
    }
    Ok(())
}
