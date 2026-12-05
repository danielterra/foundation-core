//! Generic bounded database maintenance exposed through the OWL API.

use crate::eavto::{self, Connection};

/// Maximum number of superseded facts removed by one purge write.
pub const MAX_SUPERSEDED_PURGE_BATCH: usize = eavto::maintenance::MAX_SUPERSEDED_PURGE_BATCH;

/// Ensure the partial index used by bounded superseded-fact cleanup exists.
pub fn ensure_superseded_created_at_index(conn: &Connection) -> super::Result<bool> {
    eavto::maintenance::ensure_superseded_created_at_index(conn).map_err(Into::into)
}

/// Remove one bounded batch while preserving the supplied replay floors.
pub fn purge_superseded_before(
    conn: &mut Connection,
    cutoff_ms: i64,
    limit: usize,
    replay_floors: &[(String, i64)],
) -> std::result::Result<usize, String> {
    eavto::maintenance::purge_superseded_before(conn, cutoff_ms, limit, replay_floors)
}

/// Check whether eligible superseded facts remain before the cutoff.
pub fn has_superseded_before(
    conn: &Connection,
    cutoff_ms: i64,
    replay_floors: &[(String, i64)],
) -> super::Result<bool> {
    eavto::maintenance::has_superseded_before(conn, cutoff_ms, replay_floors).map_err(Into::into)
}
