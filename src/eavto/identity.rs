//! Portable local cryptographic identity stored beside the database.

use super::{object_type::Object, triple_type::Triple};
use fs2::FileExt;
use p256::ecdsa::signature::Verifier;
use p256::ecdsa::{signature::Signer, Signature, SigningKey, VerifyingKey};
use p256::pkcs8::{
    DecodePrivateKey, DecodePublicKey, EncodePrivateKey, EncodePublicKey, LineEnding,
};
use rusqlite::types::ValueRef;
use rusqlite::OptionalExtension;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::fmt;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, OnceLock};

const PRIVATE_KEY_FILE: &str = "foundation-identity-private.pem";
const PUBLIC_KEY_FILE: &str = "foundation-identity-public.pem";
const MIGRATION_SPACE_GUARD_BYTES: u64 = 8 * 1024 * 1024 * 1024;
static IDENTITY_CACHE: OnceLock<Mutex<HashMap<PathBuf, Arc<CryptographicIdentity>>>> =
    OnceLock::new();
static ACTIVE_IDENTITY: OnceLock<Arc<CryptographicIdentity>> = OnceLock::new();

// @story foundation:UserStory_1797082862016
// @ac foundation:AcceptanceCriterion_1797082854939
// @ac foundation:AcceptanceCriterion_1797082854963
// @ac foundation:AcceptanceCriterion_1797082854976
/// A P-256 identity whose PEM key files travel with the Foundation data directory.
pub struct CryptographicIdentity {
    signing_key: SigningKey,
    public_key_sec1: Vec<u8>,
    fingerprint: String,
    namespace: String,
}

impl fmt::Debug for CryptographicIdentity {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CryptographicIdentity")
            .field("fingerprint", &self.fingerprint)
            .field("namespace", &self.namespace)
            .finish_non_exhaustive()
    }
}

impl CryptographicIdentity {
    fn from_signing_key(signing_key: SigningKey) -> Self {
        let public_key_sec1 = signing_key
            .verifying_key()
            .to_sec1_point(false)
            .as_bytes()
            .to_vec();
        let fingerprint = hex(&Sha256::digest(&public_key_sec1));
        // Keep the stored IRI prefix compact; the full fingerprint resolves it to the key.
        let namespace = format!("foundation:{}", &fingerprint[..40]);
        Self {
            signing_key,
            public_key_sec1,
            fingerprint,
            namespace,
        }
    }

    /// Uncompressed SEC1 public key bytes.
    pub fn public_key(&self) -> &[u8] {
        &self.public_key_sec1
    }

    /// SHA-256 fingerprint of the uncompressed SEC1 public key.
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// Compact identity-derived prefix for local Foundation IRIs.
    pub fn namespace(&self) -> &str {
        &self.namespace
    }

    /// Rewrite a logical local Foundation IRI to this identity's physical namespace.
    /// Non-Foundation vocabularies are returned unchanged.
    pub fn localize_iri(&self, iri: &str) -> String {
        let Some(local_name) = iri.strip_prefix("foundation:") else {
            return iri.to_owned();
        };
        if local_name.is_empty()
            || local_name.starts_with(&format!("{}:", &self.namespace["foundation:".len()..]))
        {
            return iri.to_owned();
        }
        format!("{}:{}", self.namespace, local_name)
    }

    /// Resolve an identity-derived local IRI back to the logical Foundation prefix.
    pub fn logicalize_iri(&self, iri: &str) -> String {
        let physical_prefix = format!("{}:", self.namespace);
        iri.strip_prefix(&physical_prefix)
            .map(|name| format!("foundation:{name}"))
            .unwrap_or_else(|| iri.to_owned())
    }

    /// Return the public-key binding that resolves this compact namespace root.
    pub fn namespace_binding(&self) -> NamespaceBinding {
        NamespaceBinding {
            namespace_root: self.namespace.clone(),
            public_key_sec1: self.public_key_sec1.clone(),
            author_fingerprint: self.fingerprint.clone(),
        }
    }

    /// Sign canonical fact bytes using deterministic ECDSA P-256/SHA-256.
    /// The returned signature is fixed-width `r || s`, with low-S normalization.
    pub fn sign(&self, canonical_fact: &[u8]) -> Vec<u8> {
        let signature: Signature = self.signing_key.sign(canonical_fact);
        signature.normalize_s().to_bytes().to_vec()
    }

    /// Verify a fixed-width P-256 signature against this identity's public key.
    pub fn verify(&self, canonical_fact: &[u8], signature: &[u8]) -> Result<(), IdentityError> {
        verify_signature(&self.public_key_sec1, canonical_fact, signature)
    }

    /// Sign an EAVTO fact's canonical RDF semantics, author fingerprint, and retraction state.
    pub fn sign_fact(&self, triple: &Triple, retracted: bool) -> SignedFact {
        let payload = canonical_fact_payload(triple, &self.fingerprint, retracted);
        SignedFact {
            author_fingerprint: self.fingerprint.clone(),
            signature: self.sign(&payload),
            canonicalization_version: CANONICALIZATION_VERSION,
            retracted,
        }
    }

    /// Verify a signed fact using this identity's public key.
    pub fn verify_fact(&self, triple: &Triple, signed: &SignedFact) -> Result<(), IdentityError> {
        verify_fact(&self.public_key_sec1, triple, signed)
    }
}

pub const CANONICALIZATION_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignedFact {
    pub author_fingerprint: String,
    pub signature: Vec<u8>,
    pub canonicalization_version: u32,
    pub retracted: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceBinding {
    pub namespace_root: String,
    pub public_key_sec1: Vec<u8>,
    pub author_fingerprint: String,
}

#[derive(Debug, Clone)]
pub struct MigrationReport {
    pub legacy_rows_processed: u64,
    pub local_signatures_verified_and_preserved: u64,
    pub foreign_signatures_preserved_unverified: u64,
    pub local_iris_rewritten: u64,
    pub verified_backup: PathBuf,
    pub staged_database: PathBuf,
    pub already_migrated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MigrationProgress {
    pub phase: &'static str,
    pub processed: Option<u64>,
    pub total: Option<u64>,
}

// @story foundation:UserStory_1797084562364
/// Backfill an explicitly marked temporary fixture. The source database is never replaced.
pub fn migrate_identity_database(
    db_path: &Path,
    fixture_root: &Path,
    identity: &CryptographicIdentity,
) -> Result<MigrationReport, IdentityError> {
    migrate_identity_database_with_progress(db_path, fixture_root, identity, |_| {})
}

/// Prepare and verify a migration while reporting phase and row progress.
/// The source fixture is never replaced; callers must explicitly promote the
/// returned staged database after verifying the migration report.
pub fn migrate_identity_database_with_progress<F>(
    db_path: &Path,
    fixture_root: &Path,
    identity: &CryptographicIdentity,
    progress: F,
) -> Result<MigrationReport, IdentityError>
where
    F: FnMut(MigrationProgress),
{
    validate_fixture_paths(db_path, fixture_root)?;
    let backup_dir = db_path.parent().ok_or_else(|| {
        IdentityError::MigrationValidation("fixture database has no parent directory".into())
    })?;
    migrate_identity_database_inner(db_path, backup_dir, None, None, identity, progress)
}

/// Prepare and verify an offline installation migration using a private backup
/// directory outside the database directory. The caller must prove that the
/// application and every writer are stopped before promotion.
pub fn migrate_identity_database_offline_with_progress<F>(
    db_path: &Path,
    verified_backup: &Path,
    identity: &CryptographicIdentity,
    progress: F,
) -> Result<MigrationReport, IdentityError>
where
    F: FnMut(MigrationProgress),
{
    validate_offline_migration_paths(db_path, verified_backup)?;
    let backup_dir = verified_backup.parent().ok_or_else(|| {
        IdentityError::MigrationValidation("verified backup has no parent directory".into())
    })?;
    migrate_identity_database_inner(
        db_path,
        backup_dir,
        Some(verified_backup),
        None,
        identity,
        progress,
    )
}

/// Resume a previously verified offline staging file. Processing intentionally
/// begins at row zero: committed prefix rows are verified and preserved, which
/// makes the retry robust even when the last progress checkpoint is ambiguous.
pub fn resume_identity_database_offline_with_progress<F>(
    db_path: &Path,
    verified_backup: &Path,
    staging_path: &Path,
    identity: &CryptographicIdentity,
    progress: F,
) -> Result<MigrationReport, IdentityError>
where
    F: FnMut(MigrationProgress),
{
    validate_offline_migration_paths(db_path, verified_backup)?;
    validate_resume_staging_path(db_path, staging_path)?;
    let backup_dir = verified_backup.parent().ok_or_else(|| {
        IdentityError::MigrationValidation("verified backup has no parent directory".into())
    })?;
    migrate_identity_database_inner(
        db_path,
        backup_dir,
        Some(verified_backup),
        Some(staging_path),
        identity,
        progress,
    )
}

fn migrate_identity_database_inner<F>(
    db_path: &Path,
    backup_dir: &Path,
    supplied_backup: Option<&Path>,
    resume_staging: Option<&Path>,
    identity: &CryptographicIdentity,
    mut progress: F,
) -> Result<MigrationReport, IdentityError>
where
    F: FnMut(MigrationProgress),
{
    let parent = db_path.parent().ok_or_else(|| {
        IdentityError::MigrationValidation("migration database has no parent directory".into())
    })?;
    let nonce = format!(
        "{}.{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos(),
        MIGRATION_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed)
    );
    let backup_path = supplied_backup
        .map(Path::to_path_buf)
        .unwrap_or_else(|| backup_dir.join(format!(".foundation-identity-backup-{nonce}.sqlite")));
    let staging_path = resume_staging
        .map(Path::to_path_buf)
        .unwrap_or_else(|| parent.join(format!(".foundation-identity-staging-{nonce}.sqlite")));

    let source = rusqlite::Connection::open_with_flags(
        db_path,
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY | rusqlite::OpenFlags::SQLITE_OPEN_NO_MUTEX,
    )
    .map_err(IdentityError::Database)?;
    report_progress(&mut progress, "source_snapshot", None, None);
    let baseline = database_snapshot_with_progress(&source, &mut progress)?;
    if supplied_backup.is_none() {
        report_progress(&mut progress, "backup_create", None, None);
        vacuum_into(&source, &backup_path)?;
    } else {
        report_progress(&mut progress, "backup_verify", None, None);
    }

    report_progress(&mut progress, "backup_verify", None, None);
    let backup = rusqlite::Connection::open(&backup_path).map_err(IdentityError::Database)?;
    if database_snapshot_with_progress(&backup, &mut progress)? != baseline {
        return Err(IdentityError::MigrationValidation(
            "backup row counts differ from the source snapshot".into(),
        ));
    }
    drop(backup);
    report_progress(&mut progress, "staging_copy", None, None);
    if resume_staging.is_none() {
        copy_new_file(&backup_path, &staging_path)?;
    }

    let mut staging = rusqlite::Connection::open(&staging_path).map_err(IdentityError::Database)?;
    let prior_migration = read_migration_record(&staging)?;
    ensure_signature_columns(&staging)?;

    if resume_staging.is_some() {
        report_progress(&mut progress, "resume_staging_verify", None, None);
        let resumed = database_snapshot_with_progress(&staging, &mut progress)?;
        if resumed.rows != baseline.rows
            || resumed.tx_head != baseline.tx_head
            || resumed.preserved_data_hash != baseline.preserved_data_hash
            || resumed.preserved_schema_hash != baseline.preserved_schema_hash
        {
            return Err(IdentityError::MigrationValidation(
                "resume staging does not match the verified backup's preserved data".into(),
            ));
        }
    }

    if let Some(record) = prior_migration {
        if record.processor != identity.fingerprint() || record.namespace != identity.namespace() {
            return Err(IdentityError::MigrationValidation(
                "fixture was already processed by a different identity; refusing to rewrite it"
                    .into(),
            ));
        }
        report_progress(&mut progress, "staging_snapshot", None, None);
        let result = database_snapshot_with_progress(&staging, &mut progress)?;
        verify_migration_attestation(identity, &record)?;
        if result.full_data_hash != record.result_digest {
            return Err(IdentityError::MigrationValidation(
                "existing migration record does not match fixture content".into(),
            ));
        }
        report_progress(
            &mut progress,
            "signature_verify",
            None,
            Some(baseline.rows as u64),
        );
        verify_signed_database_with_progress(
            &staging,
            identity,
            baseline.rows as u64,
            &mut progress,
        )?;
        report_progress(&mut progress, "source_unchanged_verify", None, None);
        if database_snapshot_with_progress(&source, &mut progress)? != baseline {
            return Err(IdentityError::MigrationValidation(
                "source fixture changed while it was being inspected".into(),
            ));
        }
        return Ok(MigrationReport {
            legacy_rows_processed: record.legacy_rows_processed,
            local_signatures_verified_and_preserved: record.local_signatures_verified_and_preserved,
            foreign_signatures_preserved_unverified: record.foreign_signatures_preserved_unverified,
            local_iris_rewritten: record.local_iris_rewritten,
            verified_backup: backup_path,
            staged_database: staging_path,
            already_migrated: true,
        });
    }

    report_progress(
        &mut progress,
        "fact_migration",
        None,
        Some(baseline.rows as u64),
    );
    let (
        legacy_rows_processed,
        local_signatures_verified_and_preserved,
        foreign_signatures_preserved_unverified,
        local_iris_rewritten,
    ) = migrate_identity_facts(&mut staging, identity, baseline.rows as u64, &mut progress)?;
    staging
        .execute_batch("DROP TABLE foundation_identity_migration_progress")
        .map_err(IdentityError::Database)?;
    report_progress(
        &mut progress,
        "signature_verify",
        None,
        Some(baseline.rows as u64),
    );
    verify_signed_database_with_progress(&staging, identity, baseline.rows as u64, &mut progress)?;
    report_progress(&mut progress, "staging_snapshot", None, None);
    let result_snapshot = database_snapshot_with_progress(&staging, &mut progress)?;
    if result_snapshot.rows != baseline.rows
        || result_snapshot.tx_head != baseline.tx_head
        || result_snapshot.preserved_data_hash != baseline.preserved_data_hash
        || result_snapshot.preserved_schema_hash != baseline.preserved_schema_hash
    {
        return Err(IdentityError::MigrationValidation(
            "staging changed fact count, provenance, or non-identity data".into(),
        ));
    }
    write_migration_attestation(
        &staging,
        identity,
        &baseline.full_data_hash,
        &result_snapshot.full_data_hash,
        legacy_rows_processed,
        local_signatures_verified_and_preserved,
        foreign_signatures_preserved_unverified,
        local_iris_rewritten,
    )?;
    drop(staging);

    report_progress(&mut progress, "source_unchanged_verify", None, None);
    if database_snapshot_with_progress(&source, &mut progress)? != baseline {
        return Err(IdentityError::MigrationValidation(
            "source fixture changed during staging; source was left untouched".into(),
        ));
    }
    report_progress(&mut progress, "staging_sync", None, None);
    sync_file(&staging_path)?;
    sync_directory(parent)?;
    sync_directory(backup_dir)?;

    report_progress(&mut progress, "staging_ready", Some(1), Some(1));

    Ok(MigrationReport {
        legacy_rows_processed,
        local_signatures_verified_and_preserved,
        foreign_signatures_preserved_unverified,
        local_iris_rewritten,
        verified_backup: backup_path,
        staged_database: staging_path,
        already_migrated: false,
    })
}

fn report_progress<F>(
    progress: &mut F,
    phase: &'static str,
    processed: Option<u64>,
    total: Option<u64>,
) where
    F: FnMut(MigrationProgress),
{
    progress(MigrationProgress {
        phase,
        processed,
        total,
    });
}

static MIGRATION_SEQUENCE: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);

fn validate_fixture_paths(db_path: &Path, fixture_root: &Path) -> Result<(), IdentityError> {
    let fail = || {
        IdentityError::MigrationValidation(
            "migration is restricted to an explicitly marked canonical temporary fixture".into(),
        )
    };
    if !db_path.is_absolute() || !fixture_root.is_absolute() {
        return Err(fail());
    }
    let temp_root = std::env::temp_dir()
        .canonicalize()
        .map_err(IdentityError::Io)?;
    let canonical_root = fixture_root.canonicalize().map_err(IdentityError::Io)?;
    let canonical_db = db_path.canonicalize().map_err(IdentityError::Io)?;
    if canonical_root != fixture_root
        || canonical_db != db_path
        || canonical_root == temp_root
        || !canonical_root.starts_with(&temp_root)
        || !canonical_db.starts_with(&canonical_root)
        || !canonical_db.is_file()
    {
        return Err(fail());
    }
    let root_meta = fs::symlink_metadata(&canonical_root).map_err(IdentityError::Io)?;
    let db_meta = fs::symlink_metadata(&canonical_db).map_err(IdentityError::Io)?;
    if root_meta.file_type().is_symlink()
        || !root_meta.is_dir()
        || db_meta.file_type().is_symlink()
        || !db_meta.is_file()
    {
        return Err(fail());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if db_meta.nlink() != 1 {
            return Err(fail());
        }
    }
    let marker = canonical_root.join(".foundation-identity-fixture");
    let marker_meta = fs::symlink_metadata(&marker).map_err(|_| fail())?;
    if marker_meta.file_type().is_symlink() || !marker_meta.is_file() {
        return Err(fail());
    }
    Ok(())
}

fn validate_offline_migration_paths(
    db_path: &Path,
    backup_path: &Path,
) -> Result<(), IdentityError> {
    let fail = || {
        IdentityError::MigrationValidation(
            "offline migration requires a canonical regular database and a separate private backup directory".into(),
        )
    };
    if !db_path.is_absolute() || !backup_path.is_absolute() {
        return Err(fail());
    }
    let canonical_db = db_path.canonicalize().map_err(IdentityError::Io)?;
    let canonical_backup = backup_path.canonicalize().map_err(IdentityError::Io)?;
    let backup_dir = backup_path.parent().ok_or_else(fail)?;
    let canonical_backup_dir = backup_dir.canonicalize().map_err(IdentityError::Io)?;
    let parent = db_path.parent().ok_or_else(fail)?;
    let canonical_parent = parent.canonicalize().map_err(IdentityError::Io)?;
    if canonical_db != db_path
        || canonical_backup != backup_path
        || canonical_backup_dir != backup_dir
        || canonical_parent != parent
        || !canonical_db.is_file()
        || !canonical_backup.is_file()
        || canonical_backup_dir == canonical_parent
        || canonical_backup_dir.starts_with(&canonical_parent)
    {
        return Err(fail());
    }
    let db_meta = fs::symlink_metadata(&canonical_db).map_err(IdentityError::Io)?;
    let backup_meta = fs::symlink_metadata(&canonical_backup).map_err(IdentityError::Io)?;
    let backup_dir_meta = fs::symlink_metadata(&canonical_backup_dir).map_err(IdentityError::Io)?;
    if db_meta.file_type().is_symlink()
        || !db_meta.is_file()
        || backup_meta.file_type().is_symlink()
        || !backup_meta.is_file()
        || backup_dir_meta.file_type().is_symlink()
        || !backup_dir_meta.is_dir()
    {
        return Err(fail());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if db_meta.nlink() != 1 || backup_dir_meta.mode() & 0o077 != 0 {
            return Err(fail());
        }
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = PathBuf::from(format!("{}{}", db_path.display(), suffix));
        if let Ok(metadata) = fs::symlink_metadata(&sidecar) {
            if metadata.file_type().is_symlink() || !metadata.is_file() {
                return Err(fail());
            }
        }
    }
    Ok(())
}

fn validate_resume_staging_path(db_path: &Path, staging_path: &Path) -> Result<(), IdentityError> {
    let fail = || {
        IdentityError::MigrationValidation(
            "resume staging must be a canonical regular staging file beside the database".into(),
        )
    };
    let db_parent = db_path.parent().ok_or_else(fail)?;
    let canonical_staging = staging_path.canonicalize().map_err(IdentityError::Io)?;
    if !staging_path.is_absolute()
        || canonical_staging != staging_path
        || staging_path.parent() != Some(db_parent)
        || !staging_path
            .file_name()
            .and_then(|name| name.to_str())
            .is_some_and(|name| name.starts_with(".foundation-identity-staging-"))
    {
        return Err(fail());
    }
    let metadata = fs::symlink_metadata(staging_path).map_err(IdentityError::Io)?;
    if metadata.file_type().is_symlink() || !metadata.is_file() {
        return Err(fail());
    }
    for suffix in ["-wal", "-shm", "-journal"] {
        let sidecar = PathBuf::from(format!("{}{}", staging_path.display(), suffix));
        if let Ok(meta) = fs::symlink_metadata(sidecar) {
            if meta.file_type().is_symlink() || !meta.is_file() {
                return Err(fail());
            }
        }
    }
    Ok(())
}

fn sync_file(path: &Path) -> Result<(), IdentityError> {
    File::open(path)
        .and_then(|file| file.sync_all())
        .map_err(IdentityError::Io)
}

fn copy_new_file(source: &Path, destination: &Path) -> Result<(), IdentityError> {
    let mut input = File::open(source).map_err(IdentityError::Io)?;
    let mut output = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(destination)
        .map_err(IdentityError::Io)?;
    std::io::copy(&mut input, &mut output).map_err(IdentityError::Io)?;
    output.sync_all().map_err(IdentityError::Io)
}

const MIGRATION_ATTESTATION_VERSION: u32 = 1;

#[derive(Debug)]
struct MigrationAttestation {
    processor: String,
    namespace: String,
    source_digest: Vec<u8>,
    result_digest: Vec<u8>,
    legacy_rows_processed: u64,
    local_signatures_verified_and_preserved: u64,
    foreign_signatures_preserved_unverified: u64,
    local_iris_rewritten: u64,
    processor_signature: Vec<u8>,
    format_version: u32,
}

fn read_migration_record(
    conn: &rusqlite::Connection,
) -> Result<Option<MigrationAttestation>, IdentityError> {
    let exists = conn
        .query_row(
            "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='foundation_identity_migrations'",
            [],
            |row| row.get::<_, i64>(0),
        )
        .map_err(IdentityError::Database)?
        > 0;
    if !exists {
        return Ok(None);
    }
    conn.query_row(
        "SELECT processor_fingerprint, namespace_root, source_digest, result_digest,
                legacy_rows_processed, local_signatures_verified_and_preserved,
                foreign_signatures_preserved_unverified, local_iris_rewritten,
                processor_signature, format_version
         FROM foundation_identity_migrations WHERE id=1",
        [],
        |row| {
            Ok(MigrationAttestation {
                processor: row.get(0)?,
                namespace: row.get(1)?,
                source_digest: row.get(2)?,
                result_digest: row.get(3)?,
                legacy_rows_processed: row.get::<_, i64>(4)? as u64,
                local_signatures_verified_and_preserved: row.get::<_, i64>(5)? as u64,
                foreign_signatures_preserved_unverified: row.get::<_, i64>(6)? as u64,
                local_iris_rewritten: row.get::<_, i64>(7)? as u64,
                processor_signature: row.get(8)?,
                format_version: row.get(9)?,
            })
        },
    )
    .optional()
    .map_err(IdentityError::Database)
}

fn migration_attestation_payload(record: &MigrationAttestation) -> Vec<u8> {
    let mut payload = b"foundation:eavto:identity-migration:v1\0".to_vec();
    append_field(&mut payload, record.processor.as_bytes());
    append_field(&mut payload, record.namespace.as_bytes());
    append_field(&mut payload, &record.source_digest);
    append_field(&mut payload, &record.result_digest);
    append_field(&mut payload, &record.legacy_rows_processed.to_be_bytes());
    append_field(
        &mut payload,
        &record.local_signatures_verified_and_preserved.to_be_bytes(),
    );
    append_field(
        &mut payload,
        &record.foreign_signatures_preserved_unverified.to_be_bytes(),
    );
    append_field(&mut payload, &record.local_iris_rewritten.to_be_bytes());
    append_field(&mut payload, &record.format_version.to_be_bytes());
    payload
}

fn verify_migration_attestation(
    identity: &CryptographicIdentity,
    record: &MigrationAttestation,
) -> Result<(), IdentityError> {
    if record.format_version != MIGRATION_ATTESTATION_VERSION
        || record.processor != identity.fingerprint()
        || record.namespace != identity.namespace()
    {
        return Err(IdentityError::MigrationValidation(
            "migration attestation does not match the selected identity or format".into(),
        ));
    }
    identity.verify(
        &migration_attestation_payload(record),
        &record.processor_signature,
    )
}

fn write_migration_attestation(
    conn: &rusqlite::Connection,
    identity: &CryptographicIdentity,
    source_digest: &[u8],
    result_digest: &[u8],
    legacy_rows_processed: u64,
    local_signatures_verified_and_preserved: u64,
    foreign_signatures_preserved_unverified: u64,
    local_iris_rewritten: u64,
) -> Result<(), IdentityError> {
    conn.execute_batch(
        "CREATE TABLE foundation_identity_migrations (
             id INTEGER PRIMARY KEY CHECK (id = 1),
             processor_fingerprint TEXT NOT NULL,
             namespace_root TEXT NOT NULL,
             source_digest BLOB NOT NULL,
             result_digest BLOB NOT NULL,
             legacy_rows_processed INTEGER NOT NULL,
             local_signatures_verified_and_preserved INTEGER NOT NULL,
             foreign_signatures_preserved_unverified INTEGER NOT NULL,
             local_iris_rewritten INTEGER NOT NULL,
             processor_signature BLOB NOT NULL,
             format_version INTEGER NOT NULL
         )",
    )
    .map_err(IdentityError::Database)?;
    let mut record = MigrationAttestation {
        processor: identity.fingerprint().to_owned(),
        namespace: identity.namespace().to_owned(),
        source_digest: source_digest.to_vec(),
        result_digest: result_digest.to_vec(),
        legacy_rows_processed,
        local_signatures_verified_and_preserved,
        foreign_signatures_preserved_unverified,
        local_iris_rewritten,
        processor_signature: Vec::new(),
        format_version: MIGRATION_ATTESTATION_VERSION,
    };
    record.processor_signature = identity.sign(&migration_attestation_payload(&record));
    conn.execute(
        "INSERT INTO foundation_identity_migrations
         (id, processor_fingerprint, namespace_root, source_digest, result_digest,
          legacy_rows_processed, local_signatures_verified_and_preserved,
          foreign_signatures_preserved_unverified, local_iris_rewritten,
          processor_signature, format_version)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
        rusqlite::params![
            record.processor,
            record.namespace,
            record.source_digest,
            record.result_digest,
            record.legacy_rows_processed as i64,
            record.local_signatures_verified_and_preserved as i64,
            record.foreign_signatures_preserved_unverified as i64,
            record.local_iris_rewritten as i64,
            record.processor_signature,
            record.format_version,
        ],
    )
    .map_err(IdentityError::Database)?;
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct DatabaseSnapshot {
    rows: i64,
    tx_head: i64,
    full_data_hash: Vec<u8>,
    preserved_data_hash: Vec<u8>,
    preserved_schema_hash: Vec<u8>,
}

#[cfg(test)]
fn database_snapshot(conn: &rusqlite::Connection) -> Result<DatabaseSnapshot, IdentityError> {
    database_snapshot_with_progress(conn, &mut |_| {})
}

fn database_snapshot_with_progress<F>(
    conn: &rusqlite::Connection,
    progress: &mut F,
) -> Result<DatabaseSnapshot, IdentityError>
where
    F: FnMut(MigrationProgress),
{
    let rows = conn
        .query_row("SELECT COUNT(*) FROM triples", [], |row| row.get(0))
        .map_err(IdentityError::Database)?;
    let tx_head = conn
        .query_row("SELECT COALESCE(MAX(tx), 0) FROM triples", [], |row| {
            row.get(0)
        })
        .map_err(IdentityError::Database)?;
    let table_names = user_table_names(conn)?;
    let mut full_data = Sha256::new();
    let mut preserved_data = Sha256::new();
    let mut preserved_schema = Sha256::new();
    for table in table_names {
        if table == "foundation_identity_migrations"
            || table == "foundation_identity_migration_progress"
        {
            continue;
        }
        append_hashed_field(&mut full_data, table.as_bytes());
        append_hashed_field(&mut preserved_data, table.as_bytes());
        if table == "triples" {
            hash_query_rows_with_progress(
                conn,
                "SELECT * FROM triples ORDER BY rowid",
                &mut full_data,
                "snapshot_rows",
                Some(rows as u64),
                progress,
            )?;
            hash_query_rows_with_progress(
                conn,
                "SELECT rowid, object_value, object_datatype, object_language, object_type,
                        object_number, object_integer, object_boolean, tx, origin_id, retracted,
                        is_current, created_at, NULL AS author_fingerprint, NULL AS signature,
                        NULL AS canonicalization_version FROM triples ORDER BY rowid",
                &mut preserved_data,
                "snapshot_rows",
                Some(rows as u64),
                progress,
            )?;
        } else {
            let quoted = quote_identifier(&table);
            let order_by = table_row_order_by(conn, &table)?;
            hash_query_rows_with_progress(
                conn,
                &format!("SELECT * FROM {quoted} ORDER BY {order_by}"),
                &mut full_data,
                "snapshot_rows",
                None,
                progress,
            )?;
            hash_query_rows_with_progress(
                conn,
                &format!("SELECT * FROM {quoted} ORDER BY {order_by}"),
                &mut preserved_data,
                "snapshot_rows",
                None,
                progress,
            )?;
            let schema_sql: Option<String> = conn
                .query_row(
                    "SELECT sql FROM sqlite_master WHERE type='table' AND name=?1",
                    [&table],
                    |row| row.get(0),
                )
                .optional()
                .map_err(IdentityError::Database)?;
            append_hashed_field(&mut preserved_schema, table.as_bytes());
            append_hashed_field(
                &mut preserved_schema,
                schema_sql.unwrap_or_default().as_bytes(),
            );
        }
    }
    Ok(DatabaseSnapshot {
        rows,
        tx_head,
        full_data_hash: full_data.finalize().to_vec(),
        preserved_data_hash: preserved_data.finalize().to_vec(),
        preserved_schema_hash: preserved_schema.finalize().to_vec(),
    })
}

/// Use SQLite's stable row identifier for ordinary tables. WITHOUT ROWID tables
/// have no rowid, so their declared primary-key columns provide the deterministic
/// ordering for content snapshots.
fn table_row_order_by(conn: &rusqlite::Connection, table: &str) -> Result<String, IdentityError> {
    let without_rowid = conn
        .query_row(
            "SELECT wr FROM pragma_table_list WHERE schema='main' AND name=?1 AND type='table'",
            [table],
            |row| row.get::<_, bool>(0),
        )
        .optional()
        .map_err(IdentityError::Database)?
        .ok_or_else(|| {
            IdentityError::MigrationValidation(
                "table metadata is unavailable while snapshotting the database".into(),
            )
        })?;

    if !without_rowid {
        return Ok("rowid".into());
    }

    let mut statement = conn
        .prepare("SELECT name FROM pragma_table_info(?1) WHERE pk > 0 ORDER BY pk")
        .map_err(IdentityError::Database)?;
    let primary_key_columns = statement
        .query_map([table], |row| row.get::<_, String>(0))
        .map_err(IdentityError::Database)?
        .collect::<rusqlite::Result<Vec<_>>>()
        .map_err(IdentityError::Database)?;
    if primary_key_columns.is_empty() {
        return Err(IdentityError::MigrationValidation(
            "WITHOUT ROWID table has no declared primary key".into(),
        ));
    }
    Ok(primary_key_columns
        .iter()
        .map(|column| quote_identifier(column))
        .collect::<Vec<_>>()
        .join(", "))
}

fn user_table_names(conn: &rusqlite::Connection) -> Result<Vec<String>, IdentityError> {
    let mut statement = conn
        .prepare("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name")
        .map_err(IdentityError::Database)?;
    let names = statement
        .query_map([], |row| row.get(0))
        .map_err(IdentityError::Database)?
        .collect::<rusqlite::Result<Vec<String>>>()
        .map_err(IdentityError::Database)?;
    Ok(names)
}

fn quote_identifier(identifier: &str) -> String {
    format!("\"{}\"", identifier.replace('"', "\"\""))
}

#[cfg(test)]
fn hash_query_rows(
    conn: &rusqlite::Connection,
    sql: &str,
    output: &mut Sha256,
) -> Result<(), IdentityError> {
    hash_query_rows_with_progress(conn, sql, output, "snapshot_rows", None, &mut |_| {})
}

fn hash_query_rows_with_progress<F>(
    conn: &rusqlite::Connection,
    sql: &str,
    output: &mut Sha256,
    phase: &'static str,
    total: Option<u64>,
    progress: &mut F,
) -> Result<(), IdentityError>
where
    F: FnMut(MigrationProgress),
{
    let mut statement = conn.prepare(sql).map_err(IdentityError::Database)?;
    let column_count = statement.column_count();
    let mut rows = statement.query([]).map_err(IdentityError::Database)?;
    let mut processed = 0u64;
    while let Some(row) = rows.next().map_err(IdentityError::Database)? {
        processed += 1;
        output.update([0xF0]);
        for index in 0..column_count {
            match row.get_ref(index).map_err(IdentityError::Database)? {
                ValueRef::Null => output.update([0]),
                ValueRef::Integer(value) => {
                    output.update([1]);
                    output.update(value.to_be_bytes());
                }
                ValueRef::Real(value) => {
                    output.update([2]);
                    output.update(value.to_bits().to_be_bytes());
                }
                ValueRef::Text(value) => {
                    output.update([3]);
                    append_hashed_field(output, value);
                }
                ValueRef::Blob(value) => {
                    output.update([4]);
                    append_hashed_field(output, value);
                }
            }
        }
        if processed % 10_000 == 0 {
            report_progress(progress, phase, Some(processed), total);
        }
    }
    report_progress(progress, phase, Some(processed), total);
    Ok(())
}

fn vacuum_into(conn: &rusqlite::Connection, destination: &Path) -> Result<(), IdentityError> {
    let quoted = destination.to_string_lossy().replace('\'', "''");
    conn.execute_batch(&format!("VACUUM INTO '{quoted}'"))
        .map_err(IdentityError::Database)
}

fn ensure_signature_columns(conn: &rusqlite::Connection) -> Result<(), IdentityError> {
    for (name, sql_type) in [
        ("author_fingerprint", "TEXT"),
        ("signature", "BLOB"),
        ("canonicalization_version", "INTEGER"),
    ] {
        let exists = conn
            .query_row(
                "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name=?1",
                [name],
                |row| row.get::<_, i64>(0),
            )
            .map_err(IdentityError::Database)?
            > 0;
        if !exists {
            conn.execute_batch(&format!("ALTER TABLE triples ADD COLUMN {name} {sql_type}"))
                .map_err(IdentityError::Database)?;
        }
    }
    Ok(())
}

fn migrate_identity_facts(
    conn: &mut rusqlite::Connection,
    identity: &CryptographicIdentity,
    total_rows: u64,
    progress: &mut impl FnMut(MigrationProgress),
) -> Result<(u64, u64, u64, u64), IdentityError> {
    let database_path = conn
        .query_row("PRAGMA database_list", [], |row| row.get::<_, String>(2))
        .map(PathBuf::from)
        .map_err(IdentityError::Database)?;
    let database_parent = database_path.parent().ok_or_else(|| {
        IdentityError::MigrationValidation("staging database has no parent directory".into())
    })?;
    conn.execute_batch(
        "CREATE TABLE IF NOT EXISTS foundation_identity_migration_progress (
             id INTEGER PRIMARY KEY CHECK (id = 1),
             last_rowid INTEGER NOT NULL,
             processed_rows INTEGER NOT NULL,
             legacy_rows_processed INTEGER NOT NULL,
             local_signatures_verified_and_preserved INTEGER NOT NULL,
             foreign_signatures_preserved_unverified INTEGER NOT NULL,
             local_iris_rewritten INTEGER NOT NULL
         );
         DELETE FROM foundation_identity_migration_progress;
         INSERT INTO foundation_identity_migration_progress
         VALUES (1, 0, 0, 0, 0, 0, 0);",
    )
    .map_err(IdentityError::Database)?;
    let mut cursor = 0i64;
    let mut processed_rows = 0u64;
    let mut legacy_rows_processed = 0u64;
    let mut local_signatures_verified_and_preserved = 0u64;
    let mut foreign_signatures_preserved_unverified = 0u64;
    let mut local_iris_rewritten = 0u64;
    loop {
        if fs2::available_space(database_parent).map_err(IdentityError::Io)?
            <= MIGRATION_SPACE_GUARD_BYTES
        {
            return Err(IdentityError::MigrationValidation(
                "staging paused at the 8 GiB free-space guard; source remains unchanged and staging is not promotable".into(),
            ));
        }
        let rows = {
            let mut stmt = conn
                .prepare(
                    "SELECT rowid, subject, predicate, object, object_value, object_datatype,
                        object_language, object_type, tx, origin_id, retracted, created_at,
                        author_fingerprint, signature, canonicalization_version
                 FROM triples WHERE rowid>?1 ORDER BY rowid LIMIT 500",
                )
                .map_err(IdentityError::Database)?;
            let page = stmt
                .query_map([cursor], |row| {
                    Ok((
                        row.get::<_, i64>(0)?,
                        row.get::<_, String>(1)?,
                        row.get::<_, String>(2)?,
                        row.get::<_, Option<String>>(3)?,
                        row.get::<_, Option<String>>(4)?,
                        row.get::<_, Option<String>>(5)?,
                        row.get::<_, Option<String>>(6)?,
                        row.get::<_, String>(7)?,
                        row.get::<_, i64>(8)?,
                        row.get::<_, i64>(9)?,
                        row.get::<_, bool>(10)?,
                        row.get::<_, i64>(11)?,
                        row.get::<_, Option<String>>(12)?,
                        row.get::<_, Option<Vec<u8>>>(13)?,
                        row.get::<_, Option<u32>>(14)?,
                    ))
                })
                .map_err(IdentityError::Database)?
                .collect::<rusqlite::Result<Vec<_>>>()
                .map_err(IdentityError::Database)?;
            page
        };
        if rows.is_empty() {
            break;
        }
        let transaction = conn.transaction().map_err(IdentityError::Database)?;
        for (
            rowid,
            subject,
            predicate,
            object,
            object_value,
            datatype,
            language,
            object_type,
            tx,
            origin_id,
            retracted,
            created_at,
            author_fingerprint,
            signature,
            canonicalization_version,
        ) in rows
        {
            cursor = rowid;
            processed_rows += 1;
            let new_subject = identity.localize_iri(&subject);
            let new_predicate = identity.localize_iri(&predicate);
            let new_object = if object_type == "iri" {
                object.as_deref().map(|iri| identity.localize_iri(iri))
            } else {
                object.clone()
            };
            local_iris_rewritten += u64::from(new_subject != subject)
                + u64::from(new_predicate != predicate)
                + u64::from(new_object.as_deref() != object.as_deref());

            let signature_state = (author_fingerprint, signature, canonicalization_version);
            match signature_state {
                (None, None, None) => {
                    if is_identity_derived_iri(&subject)
                        && !subject.starts_with(&format!("{}:", identity.namespace()))
                        || is_identity_derived_iri(&predicate)
                            && !predicate.starts_with(&format!("{}:", identity.namespace()))
                        || object.as_deref().is_some_and(|iri| {
                            is_identity_derived_iri(iri)
                                && !iri.starts_with(&format!("{}:", identity.namespace()))
                        })
                    {
                        return Err(IdentityError::MigrationValidation(
                            "fixture contains an identity namespace from another key".into(),
                        ));
                    }
                    legacy_rows_processed += 1;
                }
                (Some(author), Some(signature), Some(version)) => {
                    if new_subject != subject
                        || new_predicate != predicate
                        || new_object.as_deref() != object.as_deref()
                    {
                        return Err(IdentityError::MigrationValidation(format!(
                            "refusing to rewrite RDF terms covered by an existing signature at row {rowid}"
                        )));
                    }
                    if author == identity.fingerprint() {
                        let triple = triple_for_row(
                            &subject,
                            &predicate,
                            object.as_deref(),
                            object_type.as_str(),
                            object_value.as_deref(),
                            datatype.as_deref(),
                            language.as_deref(),
                            tx,
                            origin_id,
                            created_at,
                        )?;
                        identity.verify_fact(
                            &triple,
                            &SignedFact {
                                author_fingerprint: author,
                                signature,
                                canonicalization_version: version,
                                retracted,
                            },
                        )?;
                        local_signatures_verified_and_preserved += 1;
                    } else {
                        foreign_signatures_preserved_unverified += 1;
                    }
                    continue;
                }
                _ => {
                    return Err(IdentityError::MigrationValidation(format!(
                        "incomplete signature metadata at row {rowid}; refusing to infer authorship"
                    )));
                }
            }

            let rdf_object = match object_type.as_str() {
                "iri" => Object::Iri(new_object.clone().ok_or_else(|| {
                    IdentityError::MigrationValidation("IRI fact had no object".into())
                })?),
                "blank" => Object::Blank(object.clone().ok_or_else(|| {
                    IdentityError::MigrationValidation("blank-node fact had no object".into())
                })?),
                "literal" => Object::Literal {
                    value: object_value.ok_or_else(|| {
                        IdentityError::MigrationValidation(
                            "literal fact had no lexical value".into(),
                        )
                    })?,
                    datatype,
                    language,
                },
                other => {
                    return Err(IdentityError::MigrationValidation(format!(
                        "unsupported RDF object type {other}"
                    )))
                }
            };
            let mut triple = Triple::new(new_subject.clone(), new_predicate.clone(), rdf_object);
            triple.tx = tx;
            triple.origin_id = origin_id;
            triple.created_at = created_at;
            let signed = identity.sign_fact(&triple, retracted);
            transaction
                .execute(
                    "UPDATE triples SET subject=?1, predicate=?2, object=?3,
                    author_fingerprint=?4, signature=?5, canonicalization_version=?6
                 WHERE rowid=?7",
                    rusqlite::params![
                        new_subject,
                        new_predicate,
                        new_object,
                        signed.author_fingerprint,
                        signed.signature,
                        signed.canonicalization_version as i64,
                        rowid,
                    ],
                )
                .map_err(IdentityError::Database)?;
        }
        transaction
            .execute(
                "UPDATE foundation_identity_migration_progress SET last_rowid=?1,
                    processed_rows=?2, legacy_rows_processed=?3,
                    local_signatures_verified_and_preserved=?4,
                    foreign_signatures_preserved_unverified=?5, local_iris_rewritten=?6
                 WHERE id=1",
                rusqlite::params![
                    cursor,
                    processed_rows as i64,
                    legacy_rows_processed as i64,
                    local_signatures_verified_and_preserved as i64,
                    foreign_signatures_preserved_unverified as i64,
                    local_iris_rewritten as i64,
                ],
            )
            .map_err(IdentityError::Database)?;
        transaction.commit().map_err(IdentityError::Database)?;
        let wal_mode: String = conn
            .query_row("PRAGMA journal_mode", [], |row| row.get(0))
            .map_err(IdentityError::Database)?;
        if wal_mode.eq_ignore_ascii_case("wal") {
            let (busy, log_frames, checkpointed_frames): (i64, i64, i64) = conn
                .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                    Ok((row.get(0)?, row.get(1)?, row.get(2)?))
                })
                .map_err(IdentityError::Database)?;
            if busy != 0 || log_frames != checkpointed_frames {
                return Err(IdentityError::MigrationValidation(
                    "WAL checkpoint did not fully truncate after a committed migration batch"
                        .into(),
                ));
            }
        }
        report_progress(
            progress,
            "fact_migration",
            Some(processed_rows),
            Some(total_rows),
        );
        if fs2::available_space(database_parent).map_err(IdentityError::Io)?
            <= MIGRATION_SPACE_GUARD_BYTES
        {
            return Err(IdentityError::MigrationValidation(
                "staging paused at the 8 GiB free-space guard after a committed batch; source remains unchanged and staging is not promotable".into(),
            ));
        }
    }
    report_progress(
        progress,
        "fact_migration",
        Some(processed_rows),
        Some(total_rows),
    );
    Ok((
        legacy_rows_processed,
        local_signatures_verified_and_preserved,
        foreign_signatures_preserved_unverified,
        local_iris_rewritten,
    ))
}

fn triple_for_row(
    subject: &str,
    predicate: &str,
    object: Option<&str>,
    object_type: &str,
    value: Option<&str>,
    datatype: Option<&str>,
    language: Option<&str>,
    tx: i64,
    origin_id: i64,
    created_at: i64,
) -> Result<Triple, IdentityError> {
    let object = match object_type {
        "iri" => Object::Iri(
            object
                .ok_or_else(|| IdentityError::MigrationValidation("IRI fact had no object".into()))?
                .to_owned(),
        ),
        "blank" => Object::Blank(
            object
                .ok_or_else(|| {
                    IdentityError::MigrationValidation("blank-node fact had no object".into())
                })?
                .to_owned(),
        ),
        "literal" => Object::Literal {
            value: value
                .ok_or_else(|| {
                    IdentityError::MigrationValidation("literal fact had no lexical value".into())
                })?
                .to_owned(),
            datatype: datatype.map(str::to_owned),
            language: language.map(str::to_owned),
        },
        other => {
            return Err(IdentityError::MigrationValidation(format!(
                "unsupported RDF object type {other}"
            )))
        }
    };
    let mut triple = Triple::new(subject, predicate, object);
    triple.tx = tx;
    triple.origin_id = origin_id;
    triple.created_at = created_at;
    Ok(triple)
}

fn is_identity_derived_iri(iri: &str) -> bool {
    let Some((fingerprint, _)) = iri
        .strip_prefix("foundation:")
        .and_then(|rest| rest.split_once(':'))
    else {
        return false;
    };
    fingerprint.len() == 40 && fingerprint.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn verify_signed_database_with_progress(
    conn: &rusqlite::Connection,
    identity: &CryptographicIdentity,
    total_rows: u64,
    progress: &mut impl FnMut(MigrationProgress),
) -> Result<(), IdentityError> {
    let mut stmt = conn.prepare(
        "SELECT rowid, subject, predicate, object, object_value, object_datatype, object_language,
                object_type, tx, origin_id, retracted, created_at, author_fingerprint, signature,
                canonicalization_version FROM triples ORDER BY rowid",
    ).map_err(IdentityError::Database)?;
    let rows = stmt
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, Option<String>>(3)?,
                row.get::<_, Option<String>>(4)?,
                row.get::<_, Option<String>>(5)?,
                row.get::<_, Option<String>>(6)?,
                row.get::<_, String>(7)?,
                row.get::<_, i64>(8)?,
                row.get::<_, i64>(9)?,
                row.get::<_, bool>(10)?,
                row.get::<_, i64>(11)?,
                row.get::<_, Option<String>>(12)?,
                row.get::<_, Option<Vec<u8>>>(13)?,
                row.get::<_, Option<u32>>(14)?,
            ))
        })
        .map_err(IdentityError::Database)?;
    let mut processed_rows = 0u64;
    for row in rows {
        processed_rows += 1;
        let (
            rowid,
            subject,
            predicate,
            object,
            value,
            datatype,
            language,
            object_type,
            tx,
            origin_id,
            retracted,
            created_at,
            author,
            signature,
            version,
        ) = row.map_err(IdentityError::Database)?;
        let object = match object_type.as_str() {
            "iri" => Object::Iri(object.ok_or_else(|| {
                IdentityError::MigrationValidation("IRI fact had no object".into())
            })?),
            "blank" => Object::Blank(object.ok_or_else(|| {
                IdentityError::MigrationValidation("blank-node fact had no object".into())
            })?),
            "literal" => Object::Literal {
                value: value.ok_or_else(|| {
                    IdentityError::MigrationValidation("literal fact had no value".into())
                })?,
                datatype,
                language,
            },
            _ => {
                return Err(IdentityError::MigrationValidation(
                    "unsupported RDF object type".into(),
                ))
            }
        };
        let mut triple = Triple::new(subject.clone(), predicate.clone(), object);
        triple.tx = tx;
        triple.origin_id = origin_id;
        triple.created_at = created_at;
        let local_root = format!("{}:", identity.namespace());
        let local_iri_is_valid =
            |iri: &str| !iri.starts_with("foundation:") || iri.starts_with(&local_root);
        let object_iri_is_valid = match &triple.object {
            Object::Iri(iri) => local_iri_is_valid(iri),
            _ => true,
        };
        if !local_iri_is_valid(&subject) || !local_iri_is_valid(&predicate) || !object_iri_is_valid
        {
            return Err(IdentityError::MigrationValidation(format!(
                "local IRI root verification failed at row {rowid}"
            )));
        }
        match (author, signature, version) {
            (None, None, None) => {
                return Err(IdentityError::MigrationValidation(
                    "unsigned facts remain after migration".into(),
                ));
            }
            (Some(author), Some(signature), Some(version)) if author == identity.fingerprint() => {
                identity.verify_fact(
                    &triple,
                    &SignedFact {
                        author_fingerprint: author,
                        signature,
                        canonicalization_version: version,
                        retracted,
                    },
                )?;
            }
            (Some(_), Some(_), Some(_)) => {}
            _ => {
                return Err(IdentityError::MigrationValidation(format!(
                    "incomplete signature metadata at row {rowid}"
                )))
            }
        }
        if processed_rows % 5_000 == 0 {
            report_progress(
                progress,
                "signature_verify",
                Some(processed_rows),
                Some(total_rows),
            );
        }
    }
    report_progress(
        progress,
        "signature_verify",
        Some(processed_rows),
        Some(total_rows),
    );
    Ok(())
}

/// Canonical, length-delimited encoding used by signature version 1.
/// Local transaction IDs, row IDs, current-row flags, timestamps, and transport data are excluded.
pub fn canonical_fact_payload(
    triple: &Triple,
    author_fingerprint: &str,
    retracted: bool,
) -> Vec<u8> {
    let mut output = b"foundation:eavto:signed-fact:v1\0".to_vec();
    append_field(&mut output, triple.subject.as_bytes());
    append_field(&mut output, triple.predicate.as_bytes());
    match &triple.object {
        Object::Iri(iri) => {
            append_field(&mut output, b"iri");
            append_field(&mut output, iri.as_bytes());
            append_field(&mut output, b"");
            append_field(&mut output, b"");
        }
        Object::Blank(blank) => {
            append_field(&mut output, b"blank");
            append_field(&mut output, blank.as_bytes());
            append_field(&mut output, b"");
            append_field(&mut output, b"");
        }
        Object::Literal {
            value,
            datatype,
            language,
        } => {
            append_field(&mut output, b"literal");
            append_field(&mut output, value.as_bytes());
            append_field(
                &mut output,
                datatype.as_deref().unwrap_or("xsd:string").as_bytes(),
            );
            append_field(
                &mut output,
                language
                    .as_deref()
                    .unwrap_or("")
                    .to_ascii_lowercase()
                    .as_bytes(),
            );
        }
        Object::Integer(value) => {
            append_field(&mut output, b"literal");
            append_field(&mut output, value.to_string().as_bytes());
            append_field(&mut output, b"xsd:integer");
            append_field(&mut output, b"");
        }
        Object::Number(value) => {
            append_field(&mut output, b"literal");
            append_field(&mut output, value.to_string().as_bytes());
            append_field(&mut output, b"xsd:decimal");
            append_field(&mut output, b"");
        }
        Object::Boolean(value) => {
            append_field(&mut output, b"literal");
            append_field(&mut output, if *value { b"true" } else { b"false" });
            append_field(&mut output, b"xsd:boolean");
            append_field(&mut output, b"");
        }
        Object::DateTime(value) => {
            let normalized = chrono::DateTime::parse_from_rfc3339(value)
                .map(|dt| dt.with_timezone(&chrono::Utc).to_rfc3339())
                .unwrap_or_else(|_| value.clone());
            append_field(&mut output, b"literal");
            append_field(&mut output, normalized.as_bytes());
            append_field(&mut output, b"xsd:dateTime");
            append_field(&mut output, b"");
        }
    }
    append_field(&mut output, author_fingerprint.as_bytes());
    append_field(&mut output, if retracted { b"1" } else { b"0" });
    output
}

/// Recompute the canonical payload and verify the signature and author fingerprint.
pub fn verify_fact(
    public_key_sec1: &[u8],
    triple: &Triple,
    signed: &SignedFact,
) -> Result<(), IdentityError> {
    if signed.canonicalization_version != CANONICALIZATION_VERSION {
        return Err(IdentityError::UnsupportedCanonicalizationVersion(
            signed.canonicalization_version,
        ));
    }
    let verifying_key = VerifyingKey::from_sec1_bytes(public_key_sec1)
        .map_err(|e| IdentityError::InvalidPublicKey(e.to_string()))?;
    let public_key = verifying_key.to_sec1_point(false);
    let fingerprint = hex(&Sha256::digest(public_key.as_bytes()));
    if fingerprint != signed.author_fingerprint {
        return Err(IdentityError::AuthorFingerprintMismatch);
    }
    let payload = canonical_fact_payload(triple, &signed.author_fingerprint, signed.retracted);
    verify_signature(public_key_sec1, &payload, &signed.signature)
}

fn append_field(output: &mut Vec<u8>, field: &[u8]) {
    output.extend_from_slice(&(field.len() as u64).to_be_bytes());
    output.extend_from_slice(field);
}

fn append_hashed_field(output: &mut Sha256, field: &[u8]) {
    output.update((field.len() as u64).to_be_bytes());
    output.update(field);
}

/// Load an identity from a data directory, or create one on first use.
/// Existing partial/malformed files fail closed; this function never rotates a key.
pub fn get_or_create_identity(data_dir: &Path) -> Result<CryptographicIdentity, IdentityError> {
    fs::create_dir_all(data_dir).map_err(IdentityError::Io)?;
    let lock_path = data_dir.join(".foundation-identity.lock");
    let lock = open_private_file(&lock_path, false)?;
    lock.lock_exclusive().map_err(IdentityError::Io)?;

    let private_path = data_dir.join(PRIVATE_KEY_FILE);
    let public_path = data_dir.join(PUBLIC_KEY_FILE);
    let private_exists = private_path.exists();
    let public_exists = public_path.exists();
    let identity = match (private_exists, public_exists) {
        (true, true) => {
            let loaded = load_identity(&private_path, &public_path)?;
            remove_stale_temporary_keys(data_dir)?;
            loaded
        }
        (false, false) => {
            if has_temporary_key(data_dir)? {
                return Err(IdentityError::IdentityFilesPartial);
            }
            create_identity(data_dir, &private_path, &public_path)?
        }
        _ => return Err(IdentityError::IdentityFilesPartial),
    };

    FileExt::unlock(&lock).map_err(IdentityError::Io)?;
    Ok(identity)
}

fn has_temporary_key(data_dir: &Path) -> Result<bool, IdentityError> {
    for entry in fs::read_dir(data_dir).map_err(IdentityError::Io)? {
        let name = entry.map_err(IdentityError::Io)?.file_name();
        let name = name.to_string_lossy();
        if name.starts_with(&format!(".{PRIVATE_KEY_FILE}.")) && name.ends_with(".tmp")
            || name.starts_with(&format!(".{PUBLIC_KEY_FILE}.")) && name.ends_with(".tmp")
        {
            return Ok(true);
        }
    }
    Ok(false)
}

fn remove_stale_temporary_keys(data_dir: &Path) -> Result<(), IdentityError> {
    for entry in fs::read_dir(data_dir).map_err(IdentityError::Io)? {
        let entry = entry.map_err(IdentityError::Io)?;
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if (name.starts_with(&format!(".{PRIVATE_KEY_FILE}."))
            || name.starts_with(&format!(".{PUBLIC_KEY_FILE}.")))
            && name.ends_with(".tmp")
        {
            fs::remove_file(entry.path()).map_err(IdentityError::Io)?;
        }
    }
    Ok(())
}

/// Initialize the process identity after `paths::configure` and before exposing a writer.
pub fn initialize_local_identity() -> Result<Arc<CryptographicIdentity>, IdentityError> {
    initialize_identity_at(&crate::paths::foundation_dir())
}

/// Explicitly initialize and activate an identity for the supplied data directory.
/// The normal app startup does not call this until the identity feature is enabled.
pub fn initialize_identity_at(
    data_dir: &Path,
) -> Result<Arc<CryptographicIdentity>, IdentityError> {
    let loaded = identity_for_data_dir(data_dir)?;
    if let Some(active) = ACTIVE_IDENTITY.get() {
        if active.fingerprint() != loaded.fingerprint() {
            return Err(IdentityError::IdentityAlreadyInitialized);
        }
        return Ok(active.clone());
    }
    let _ = ACTIVE_IDENTITY.set(loaded.clone());
    ACTIVE_IDENTITY
        .get()
        .cloned()
        .ok_or(IdentityError::IdentityCachePoisoned)
}

pub(crate) fn active_identity() -> Option<&'static Arc<CryptographicIdentity>> {
    ACTIVE_IDENTITY.get()
}

pub(crate) fn identity_is_active() -> bool {
    ACTIVE_IDENTITY.get().is_some()
}

/// Identity schema states are intentionally distinct from identity activation.
/// Opening an existing legacy database never upgrades it implicitly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum IdentitySchemaState {
    New,
    Legacy,
    Migrated,
    Partial(String),
}

pub(crate) fn identity_schema_state(
    conn: &rusqlite::Connection,
) -> rusqlite::Result<IdentitySchemaState> {
    let table_exists: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name='triples')",
        [],
        |row| row.get(0),
    )?;
    if !table_exists {
        let has_user_tables: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%')",
            [],
            |row| row.get(0),
        )?;
        return Ok(if has_user_tables {
            IdentitySchemaState::Partial("triples table is missing".into())
        } else {
            IdentitySchemaState::New
        });
    }
    let mut statement = conn.prepare("PRAGMA table_info(triples)")?;
    let columns = statement
        .query_map([], |row| {
            Ok((row.get::<_, String>(1)?, row.get::<_, String>(2)?))
        })?
        .collect::<rusqlite::Result<HashMap<_, _>>>()?;
    let expected = [
        ("author_fingerprint", "TEXT"),
        ("signature", "BLOB"),
        ("canonicalization_version", "INTEGER"),
    ];
    let present = expected
        .iter()
        .filter(|(name, _)| columns.contains_key(*name))
        .count();
    if present == 0 {
        return Ok(IdentitySchemaState::Legacy);
    }
    if present != expected.len() {
        return Ok(IdentitySchemaState::Partial(
            "identity columns are incomplete".into(),
        ));
    }
    for (name, expected_type) in expected {
        if !columns[name].eq_ignore_ascii_case(expected_type) {
            return Ok(IdentitySchemaState::Partial(format!(
                "identity column {name} has an incompatible type"
            )));
        }
    }
    let unsupported_version: bool = conn.query_row(
        "SELECT EXISTS(SELECT 1 FROM triples WHERE canonicalization_version IS NOT NULL AND canonicalization_version != ?1)",
        [CANONICALIZATION_VERSION],
        |row| row.get(0),
    )?;
    if unsupported_version {
        return Ok(IdentitySchemaState::Partial(
            "identity canonicalization version is unsupported".into(),
        ));
    }
    Ok(IdentitySchemaState::Migrated)
}

fn identity_for_data_dir(data_dir: &Path) -> Result<Arc<CryptographicIdentity>, IdentityError> {
    let canonical_dir = if data_dir.exists() {
        fs::canonicalize(data_dir).map_err(IdentityError::Io)?
    } else {
        data_dir.to_path_buf()
    };
    let cache = IDENTITY_CACHE.get_or_init(Default::default);
    let mut cache = cache
        .lock()
        .map_err(|_| IdentityError::IdentityCachePoisoned)?;
    if let Some(identity) = cache.get(&canonical_dir) {
        return Ok(identity.clone());
    }
    let identity = Arc::new(get_or_create_identity(&canonical_dir)?);
    cache.insert(canonical_dir, identity.clone());
    Ok(identity)
}

fn load_identity(
    private_path: &Path,
    public_path: &Path,
) -> Result<CryptographicIdentity, IdentityError> {
    restrict_private_file(private_path)?;
    let mut private_pem = String::new();
    File::open(private_path)
        .map_err(IdentityError::Io)?
        .read_to_string(&mut private_pem)
        .map_err(IdentityError::Io)?;
    let signing_key = SigningKey::from_pkcs8_pem(&private_pem)
        .map_err(|e| IdentityError::InvalidStoredKey(e.to_string()))?;

    let mut public_pem = String::new();
    File::open(public_path)
        .map_err(IdentityError::Io)?
        .read_to_string(&mut public_pem)
        .map_err(IdentityError::Io)?;
    let stored_public_key = VerifyingKey::from_public_key_pem(&public_pem)
        .map_err(|e| IdentityError::InvalidPublicKey(e.to_string()))?;
    if stored_public_key != *signing_key.verifying_key() {
        return Err(IdentityError::IdentityKeyMismatch);
    }
    Ok(CryptographicIdentity::from_signing_key(signing_key))
}

fn restrict_private_file(path: &Path) -> Result<(), IdentityError> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let metadata = fs::metadata(path).map_err(IdentityError::Io)?;
        if metadata.permissions().mode() & 0o077 != 0 {
            fs::set_permissions(path, fs::Permissions::from_mode(0o600))
                .map_err(IdentityError::Io)?;
        }
    }
    Ok(())
}

fn create_identity(
    data_dir: &Path,
    private_path: &Path,
    public_path: &Path,
) -> Result<CryptographicIdentity, IdentityError> {
    let signing_key = generate_signing_key()?;
    let private_pem = signing_key
        .to_pkcs8_pem(LineEnding::LF)
        .map_err(|e| IdentityError::KeyEncoding(e.to_string()))?;
    let public_pem = signing_key
        .verifying_key()
        .to_public_key_pem(LineEnding::LF)
        .map_err(|e| IdentityError::KeyEncoding(e.to_string()))?;
    let nonce = format!(
        "{}.{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let private_tmp = data_dir.join(format!(".{PRIVATE_KEY_FILE}.{nonce}.tmp"));
    let public_tmp = data_dir.join(format!(".{PUBLIC_KEY_FILE}.{nonce}.tmp"));

    write_new_synced(&private_tmp, private_pem.as_bytes(), true)?;
    write_new_synced(&public_tmp, public_pem.as_bytes(), false)?;
    // Hard-link publication is atomic and refuses to replace a file created by another writer.
    fs::hard_link(&private_tmp, private_path).map_err(IdentityError::Io)?;
    fs::remove_file(&private_tmp).map_err(IdentityError::Io)?;
    fs::hard_link(&public_tmp, public_path).map_err(IdentityError::Io)?;
    fs::remove_file(&public_tmp).map_err(IdentityError::Io)?;
    sync_directory(data_dir)?;

    Ok(CryptographicIdentity::from_signing_key(signing_key))
}

fn write_new_synced(path: &Path, bytes: &[u8], secret: bool) -> Result<(), IdentityError> {
    let mut file = open_private_file(path, secret)?;
    file.write_all(bytes).map_err(IdentityError::Io)?;
    file.sync_all().map_err(IdentityError::Io)
}

fn open_private_file(path: &Path, create_new: bool) -> Result<File, IdentityError> {
    let mut options = OpenOptions::new();
    options.read(true).write(true).create(true);
    if create_new {
        options.create_new(true).create(false);
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    options.open(path).map_err(IdentityError::Io)
}

fn sync_directory(path: &Path) -> Result<(), IdentityError> {
    #[cfg(unix)]
    File::open(path)
        .and_then(|f| f.sync_all())
        .map_err(IdentityError::Io)?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

/// Verify a canonical fact signature using an uncompressed SEC1 public key.
pub fn verify_signature(
    public_key_sec1: &[u8],
    canonical_fact: &[u8],
    signature: &[u8],
) -> Result<(), IdentityError> {
    let verifying_key = VerifyingKey::from_sec1_bytes(public_key_sec1)
        .map_err(|e| IdentityError::InvalidPublicKey(e.to_string()))?;
    let signature = Signature::from_slice(signature)
        .map_err(|e| IdentityError::InvalidSignature(e.to_string()))?;
    verifying_key
        .verify(canonical_fact, &signature)
        .map_err(|_| IdentityError::SignatureMismatch)
}

fn generate_signing_key() -> Result<SigningKey, IdentityError> {
    loop {
        let mut secret = [0u8; 32];
        getrandom::fill(&mut secret).map_err(|e| IdentityError::RandomSource(e.to_string()))?;
        if let Ok(key) = SigningKey::from_slice(&secret) {
            secret.fill(0);
            return Ok(key);
        }
        secret.fill(0);
    }
}

#[derive(Debug)]
pub enum IdentityError {
    Io(std::io::Error),
    Database(rusqlite::Error),
    MigrationValidation(String),
    RandomSource(String),
    KeyEncoding(String),
    InvalidStoredKey(String),
    InvalidPublicKey(String),
    IdentityFilesPartial,
    IdentityKeyMismatch,
    IdentityAlreadyInitialized,
    IdentityCachePoisoned,
    UnsupportedCanonicalizationVersion(u32),
    AuthorFingerprintMismatch,
    InvalidSignature(String),
    SignatureMismatch,
}

impl fmt::Display for IdentityError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Io(e) => write!(f, "identity file error: {e}"),
            Self::Database(e) => write!(f, "identity database migration error: {e}"),
            Self::MigrationValidation(e) => write!(f, "identity migration validation failed: {e}"),
            Self::RandomSource(e) => write!(f, "operating system random source error: {e}"),
            Self::KeyEncoding(e) => write!(f, "cannot encode identity key: {e}"),
            Self::InvalidStoredKey(e) => write!(f, "stored identity key is invalid: {e}"),
            Self::InvalidPublicKey(e) => write!(f, "public key is invalid: {e}"),
            Self::IdentityFilesPartial => write!(
                f,
                "identity key files are incomplete; refusing to generate a replacement"
            ),
            Self::IdentityKeyMismatch => {
                write!(f, "stored public and private identity keys do not match")
            }
            Self::IdentityAlreadyInitialized => write!(
                f,
                "a different identity is already initialized in this process"
            ),
            Self::IdentityCachePoisoned => write!(f, "identity cache lock was poisoned"),
            Self::UnsupportedCanonicalizationVersion(version) => write!(
                f,
                "unsupported signed fact canonicalization version: {version}"
            ),
            Self::AuthorFingerprintMismatch => write!(
                f,
                "signed fact author fingerprint does not match the public key"
            ),
            Self::InvalidSignature(e) => write!(f, "signature is invalid: {e}"),
            Self::SignatureMismatch => write!(f, "signature does not match the canonical fact"),
        }
    }
}

impl std::error::Error for IdentityError {}

fn hex(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len() * 2);
    for byte in bytes {
        out.push(HEX[(byte >> 4) as usize] as char);
        out.push(HEX[(byte & 0x0f) as usize] as char);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::Connection;

    #[test]
    fn migration_batches_checkpoint_wal_and_restart_after_committed_prefix() {
        let temp = tempfile::tempdir().unwrap();
        let db_path = temp.path().join("batched.sqlite");
        let identity_dir = temp.path().join("identity");
        let identity = get_or_create_identity(&identity_dir).unwrap();
        let mut conn = Connection::open(&db_path).unwrap();
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;
             CREATE TABLE triples (
                 subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT,
                 object_value TEXT, object_datatype TEXT, object_language TEXT,
                 object_type TEXT NOT NULL, tx INTEGER NOT NULL, origin_id INTEGER NOT NULL,
                 retracted INTEGER NOT NULL, created_at INTEGER NOT NULL,
                 author_fingerprint TEXT, signature BLOB, canonicalization_version INTEGER
             );",
        )
        .unwrap();
        for index in 0..1_100 {
            conn.execute(
                "INSERT INTO triples(subject,predicate,object,object_value,object_type,tx,
                    origin_id,retracted,created_at) VALUES(?1,'foundation:value',NULL,?2,
                    'literal',1,1,0,?3)",
                rusqlite::params![
                    format!("foundation:Subject{index}"),
                    format!("value{index}"),
                    index
                ],
            )
            .unwrap();
        }

        let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            let _ = migrate_identity_facts(&mut conn, &identity, 1_100, &mut |event| {
                if event.phase == "fact_migration" && event.processed == Some(500) {
                    panic!("synthetic interruption after committed batch");
                }
            });
        }));
        assert!(interrupted.is_err());
        let checkpoint: (i64, i64) = conn
            .query_row(
                "SELECT last_rowid, processed_rows FROM foundation_identity_migration_progress WHERE id=1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .unwrap();
        assert_eq!(checkpoint.1, 500);
        assert!(checkpoint.0 > 0);
        let wal_path = PathBuf::from(format!("{}-wal", db_path.display()));
        assert!(
            std::fs::metadata(&wal_path)
                .map(|metadata| metadata.len())
                .unwrap_or(0)
                < 1_048_576
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE signature IS NOT NULL",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            500
        );
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='foundation_identity_migrations'",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            0,
            "interrupted staging must not carry a final promotion attestation"
        );

        let report = migrate_identity_facts(&mut conn, &identity, 1_100, &mut |_| {}).unwrap();
        assert_eq!(report.0, 600);
        assert_eq!(report.1, 500);
        assert_eq!(
            conn.query_row(
                "SELECT COUNT(*) FROM triples WHERE signature IS NOT NULL",
                [],
                |row| row.get::<_, i64>(0),
            )
            .unwrap(),
            1_100
        );
    }

    #[test]
    fn offline_resume_completes_staging_without_promoting_partial_rows() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let db_dir = root.join("database");
        fs::create_dir(&db_dir).unwrap();
        let source_path = db_dir.join("source.sqlite");
        let backup_dir = root.join("private-backup");
        let backup_path = backup_dir.join("source.sqlite");
        let staging_path = db_dir.join(".foundation-identity-staging-synthetic.sqlite");
        let identity_dir = root.join("identity");
        fs::create_dir(&backup_dir).unwrap();
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            fs::set_permissions(&backup_dir, fs::Permissions::from_mode(0o700)).unwrap();
        }
        let identity = get_or_create_identity(&identity_dir).unwrap();
        {
            let source = Connection::open(&source_path).unwrap();
            source
                .execute_batch(
                    "CREATE TABLE triples (
                     subject TEXT NOT NULL, predicate TEXT NOT NULL, object TEXT,
                     object_value TEXT, object_datatype TEXT, object_language TEXT,
                     object_type TEXT NOT NULL, object_number REAL, object_integer INTEGER,
                     object_boolean INTEGER, tx INTEGER NOT NULL, origin_id INTEGER NOT NULL,
                     retracted INTEGER NOT NULL, is_current INTEGER NOT NULL,
                     created_at INTEGER NOT NULL
                 );",
                )
                .unwrap();
            for index in 0..1_100 {
                source.execute(
                    "INSERT INTO triples(subject,predicate,object,object_value,object_type,tx,
                        origin_id,retracted,is_current,created_at) VALUES(?1,'foundation:value',NULL,?2,
                        'literal',1,1,0,1,?3)",
                    rusqlite::params![format!("foundation:Subject{index}"), format!("value{index}"), index],
                ).unwrap();
            }
        }
        fs::copy(&source_path, &backup_path).unwrap();
        fs::copy(&backup_path, &staging_path).unwrap();
        {
            let mut staging = Connection::open(&staging_path).unwrap();
            ensure_signature_columns(&staging).unwrap();
            let interrupted = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
                let _ = migrate_identity_facts(&mut staging, &identity, 1_100, &mut |event| {
                    if event.phase == "fact_migration" && event.processed == Some(500) {
                        panic!("synthetic process interruption after durable batch");
                    }
                });
            }));
            assert!(interrupted.is_err());
        }

        let report = resume_identity_database_offline_with_progress(
            &source_path,
            &backup_path,
            &staging_path,
            &identity,
            |_| {},
        )
        .unwrap();
        assert_eq!(report.staged_database, staging_path);
        let staged = Connection::open(&staging_path).unwrap();
        assert_eq!(
            staged
                .query_row(
                    "SELECT COUNT(*) FROM triples WHERE signature IS NOT NULL",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1_100
        );
        assert_eq!(
            staged
                .query_row(
                    "SELECT COUNT(*) FROM foundation_identity_migrations",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            1
        );
        let source = Connection::open(&source_path).unwrap();
        assert_eq!(
            source
                .query_row(
                    "SELECT COUNT(*) FROM pragma_table_info('triples') WHERE name='signature'",
                    [],
                    |row| row.get::<_, i64>(0),
                )
                .unwrap(),
            0,
            "the source remains unmodified; partial staging is never promoted"
        );
    }

    fn snapshot_fixture(reverse_without_rowid_inserts: bool) -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            r#"CREATE TABLE triples (
                subject TEXT, predicate TEXT, object TEXT, object_value TEXT,
                object_datatype TEXT, object_language TEXT, object_type TEXT,
                object_number REAL, object_integer INTEGER, object_boolean INTEGER,
                tx INTEGER, origin_id INTEGER, retracted INTEGER, is_current INTEGER,
                created_at INTEGER
            );
            CREATE TABLE current_links_dirty (
                generation INTEGER NOT NULL, epoch INTEGER NOT NULL, subject TEXT NOT NULL,
                PRIMARY KEY (generation, epoch, subject)
            ) WITHOUT ROWID;
            CREATE TABLE "odd""table" (
                "pk""left" TEXT NOT NULL, "pk right" TEXT NOT NULL, payload TEXT,
                PRIMARY KEY ("pk""left", "pk right")
            ) WITHOUT ROWID;
            CREATE TABLE rowid_fixture (value TEXT NOT NULL);"#,
        )
        .unwrap();

        let dirty_rows = [(2, 1, "z"), (1, 2, "b"), (1, 1, "a")];
        let odd_rows = [
            ("z", "2", "last"),
            ("a", "2", "second"),
            ("a", "1", "first"),
        ];
        let indices: &[usize] = if reverse_without_rowid_inserts {
            &[2, 1, 0]
        } else {
            &[0, 1, 2]
        };
        for index in indices {
            let (generation, epoch, subject) = dirty_rows[*index];
            conn.execute(
                "INSERT INTO current_links_dirty VALUES (?1, ?2, ?3)",
                rusqlite::params![generation, epoch, subject],
            )
            .unwrap();
            let (left, right, payload) = odd_rows[*index];
            conn.execute(
                "INSERT INTO \"odd\"\"table\" VALUES (?1, ?2, ?3)",
                rusqlite::params![left, right, payload],
            )
            .unwrap();
        }
        conn.execute("INSERT INTO rowid_fixture VALUES ('first')", [])
            .unwrap();
        conn.execute("INSERT INTO rowid_fixture VALUES ('second')", [])
            .unwrap();
        conn
    }

    #[test]
    fn database_snapshot_orders_without_rowid_tables_by_quoted_primary_key_columns() {
        let forward = snapshot_fixture(false);
        let reverse = snapshot_fixture(true);

        assert_eq!(
            table_row_order_by(&forward, "current_links_dirty").unwrap(),
            "\"generation\", \"epoch\", \"subject\""
        );
        assert_eq!(
            table_row_order_by(&forward, "odd\"table").unwrap(),
            "\"pk\"\"left\", \"pk right\""
        );
        assert_eq!(
            table_row_order_by(&forward, "rowid_fixture").unwrap(),
            "rowid"
        );
        assert_eq!(
            database_snapshot(&forward).unwrap(),
            database_snapshot(&reverse).unwrap()
        );
    }

    #[test]
    fn streaming_snapshot_hash_matches_the_previous_serialized_encoding() {
        let conn = Connection::open_in_memory().unwrap();
        let mut streamed = Sha256::new();
        hash_query_rows(&conn, "SELECT 42, 1.5, 'abc', x'00ff', NULL", &mut streamed).unwrap();

        let mut serialized = vec![0xF0, 1];
        serialized.extend_from_slice(&42_i64.to_be_bytes());
        serialized.extend_from_slice(&[2]);
        serialized.extend_from_slice(&1.5_f64.to_bits().to_be_bytes());
        serialized.extend_from_slice(&[3]);
        append_field(&mut serialized, b"abc");
        serialized.extend_from_slice(&[4]);
        append_field(&mut serialized, &[0, 0xFF]);
        serialized.push(0);

        assert_eq!(
            streamed.finalize().as_slice(),
            Sha256::digest(serialized).as_slice()
        );
    }

    #[test]
    fn p256_signature_verifies_and_detects_modified_fact() {
        let dir = tempfile::tempdir().unwrap();
        let identity = get_or_create_identity(dir.path()).unwrap();
        let fact = b"<urn:s> <urn:p> \"value\" .|author=fingerprint|retracted=false";
        let signature = identity.sign(fact);

        assert_eq!(signature.len(), 64);
        identity.verify(fact, &signature).unwrap();
        assert_eq!(
            verify_signature(identity.public_key(), b"modified", &signature)
                .unwrap_err()
                .to_string(),
            IdentityError::SignatureMismatch.to_string()
        );
    }

    #[test]
    fn compact_namespace_is_derived_from_full_public_key_fingerprint() {
        let dir = tempfile::tempdir().unwrap();
        let identity = get_or_create_identity(dir.path()).unwrap();
        assert_eq!(identity.fingerprint().len(), 64);
        assert_eq!(
            identity.namespace(),
            format!("foundation:{}", &identity.fingerprint()[..40])
        );
        assert_eq!(
            identity.localize_iri("foundation:Person"),
            format!("{}:Person", identity.namespace())
        );
        assert_eq!(identity.localize_iri("rdf:type"), "rdf:type");
        assert_eq!(
            identity.logicalize_iri(&identity.localize_iri("foundation:Person")),
            "foundation:Person"
        );
        assert_eq!(
            identity.namespace_binding().author_fingerprint,
            identity.fingerprint()
        );
    }

    #[test]
    fn signed_fact_binds_author_rdf_terms_and_retraction_state() {
        let dir = tempfile::tempdir().unwrap();
        let identity = get_or_create_identity(dir.path()).unwrap();
        let fact = Triple::new(
            "urn:subject",
            "urn:predicate",
            Object::Literal {
                value: "value".into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        );
        let signed = identity.sign_fact(&fact, false);
        identity.verify_fact(&fact, &signed).unwrap();

        let retracted = identity.sign_fact(&fact, true);
        assert!(identity.verify_fact(&fact, &retracted).is_ok());
        let mut altered = signed.clone();
        altered.retracted = true;
        assert!(matches!(
            identity.verify_fact(&fact, &altered),
            Err(IdentityError::SignatureMismatch)
        ));

        let altered_fact = Triple::new(
            "urn:subject",
            "urn:predicate",
            Object::Literal {
                value: "other".into(),
                datatype: Some("xsd:string".into()),
                language: None,
            },
        );
        assert!(matches!(
            identity.verify_fact(&altered_fact, &signed),
            Err(IdentityError::SignatureMismatch)
        ));
        let mut tx_only_changed = fact.clone();
        tx_only_changed.tx = 1000;
        tx_only_changed.created_at = 123456;
        tx_only_changed.origin_id = 77;
        // Local transaction metadata is excluded from the signed RDF semantics.
        identity.verify_fact(&tx_only_changed, &signed).unwrap();
    }

    #[test]
    fn identity_creation_is_reused_without_rotation_and_private_file_is_restricted() {
        let dir = tempfile::tempdir().unwrap();
        let first = get_or_create_identity(dir.path()).unwrap();
        let fingerprint = first.fingerprint().to_owned();
        drop(first);
        let second = get_or_create_identity(dir.path()).unwrap();
        assert_eq!(fingerprint, second.fingerprint());
        assert!(dir.path().join(PRIVATE_KEY_FILE).exists());
        assert!(dir.path().join(PUBLIC_KEY_FILE).exists());
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(dir.path().join(PRIVATE_KEY_FILE))
                    .unwrap()
                    .permissions()
                    .mode()
                    & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn copied_data_directory_keeps_the_same_identity_and_partial_files_do_not_rotate() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source");
        let copy = dir.path().join("copy");
        fs::create_dir(&source).unwrap();
        let first = get_or_create_identity(&source).unwrap();
        let fingerprint = first.fingerprint().to_owned();
        let fact = Triple::new("urn:s", "urn:p", Object::Iri("urn:o".into()));
        let signed = first.sign_fact(&fact, false);
        fs::create_dir(&copy).unwrap();
        fs::copy(source.join(PRIVATE_KEY_FILE), copy.join(PRIVATE_KEY_FILE)).unwrap();
        fs::copy(source.join(PUBLIC_KEY_FILE), copy.join(PUBLIC_KEY_FILE)).unwrap();
        let copied = get_or_create_identity(&copy).unwrap();
        assert_eq!(copied.fingerprint(), fingerprint);
        copied.verify_fact(&fact, &signed).unwrap();

        fs::remove_file(copy.join(PUBLIC_KEY_FILE)).unwrap();
        assert!(matches!(
            get_or_create_identity(&copy),
            Err(IdentityError::IdentityFilesPartial)
        ));
        assert!(copy.join(PRIVATE_KEY_FILE).exists());
    }

    #[test]
    fn concurrent_first_use_creates_one_identity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().to_path_buf();
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let path = path.clone();
                std::thread::spawn(move || {
                    get_or_create_identity(&path)
                        .unwrap()
                        .fingerprint()
                        .to_owned()
                })
            })
            .collect();
        let fingerprints: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        assert!(fingerprints
            .iter()
            .all(|fingerprint| fingerprint == &fingerprints[0]));
    }

    #[test]
    fn interrupted_first_write_does_not_silently_generate_a_replacement() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(
            dir.path()
                .join(format!(".{PRIVATE_KEY_FILE}.interrupted.tmp")),
            b"partial",
        )
        .unwrap();
        assert!(matches!(
            get_or_create_identity(dir.path()),
            Err(IdentityError::IdentityFilesPartial)
        ));
        assert!(!dir.path().join(PRIVATE_KEY_FILE).exists());
        assert!(!dir.path().join(PUBLIC_KEY_FILE).exists());
    }
}
