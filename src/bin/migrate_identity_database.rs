use foundation_core::eavto::identity::{get_or_create_identity, migrate_identity_database};
use std::path::{Path, PathBuf};

fn main() {
    if let Err(error) = run() {
        eprintln!("fixture identity migration failed: {error}");
        std::process::exit(1);
    }
}

fn run() -> Result<(), Box<dyn std::error::Error>> {
    let mut args = std::env::args_os().skip(1);
    let mut database: Option<PathBuf> = None;
    let mut fixture_root: Option<PathBuf> = None;
    let mut identity_dir: Option<PathBuf> = None;
    let mut prepare = false;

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
            Some("--prepare") => prepare = true,
            Some("--help") | Some("-h") => {
                println!("Usage: migrate_identity_database --fixture-root <canonical-temp-dir> --db <fixture.sqlite> --identity-dir <fixture-key-dir> --prepare");
                return Ok(());
            }
            _ => return Err("unknown argument; pass --help for usage".into()),
        }
    }

    if !prepare {
        return Err("refusing to run without explicit --prepare".into());
    }
    let database = database.ok_or("--db is required")?;
    let fixture_root = fixture_root.ok_or("--fixture-root is required")?;
    let identity_dir = identity_dir.ok_or("--identity-dir is required")?;
    validate_fixture_child(&fixture_root, &database, false)?;
    validate_fixture_child(&fixture_root, &identity_dir, true)?;

    let identity = get_or_create_identity(&identity_dir)?;
    let report = migrate_identity_database(&database, &fixture_root, &identity)?;
    println!(
        "Processed {} legacy facts; verified and preserved {} local signatures; preserved {} foreign signatures without claiming verification.",
        report.legacy_rows_processed,
        report.local_signatures_verified_and_preserved,
        report.foreign_signatures_preserved_unverified,
    );
    println!(
        "Rewrote {} local IRI terms; migration processor: {}.",
        report.local_iris_rewritten,
        identity.fingerprint()
    );
    println!(
        "Source unchanged. Staged database: {}",
        report.staged_database.display()
    );
    println!("Verified backup: {}", report.verified_backup.display());
    println!("Already migrated: {}", report.already_migrated);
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
